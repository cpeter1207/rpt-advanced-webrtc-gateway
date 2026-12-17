use super::*;
use crate::webrtc::{
    self, CHANNEL_PROTOCOL, ChannelConfig, Direction, Reliability, SdpAnswer, SdpOffer, SeqNo,
};

#[test]
fn ice_restart_keeps_authenticated_channels_and_rtp_on_the_same_driver() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let now = Instant::now();
            let mut caller = webrtc::transport(now);
            let mut change = caller.sdp_api();
            let mid = change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            for (label, ordered, reliability) in [
                ("control", true, Reliability::Reliable),
                (
                    "timing",
                    false,
                    Reliability::MaxPacketLifetime { lifetime: 100 },
                ),
            ] {
                change.add_channel_with_config(ChannelConfig {
                    label: label.into(),
                    protocol: CHANNEL_PROTOCOL.into(),
                    ordered,
                    reliability,
                    negotiated: None,
                });
            }
            let (offer, pending) = change.apply().unwrap();
            let mut basis = IceRestartBasis::from_offer(&offer).unwrap();
            let initial = offer.to_sdp_string();
            let (answerer, answer) = webrtc::accept_offer(now, offer).unwrap();
            caller.sdp_api().accept_answer(pending, answer).unwrap();
            let socket = || UdpSocket::bind(("127.0.0.1", 0));
            let mut caller = UdpDriver::new(caller, socket().await.unwrap()).unwrap();
            let mut answerer = UdpDriver::new(answerer, socket().await.unwrap()).unwrap();
            let old_caller = caller.candidate().to_owned();
            let old_answerer = answerer.candidate().to_owned();
            caller.add_remote_candidate(&old_answerer).unwrap();
            answerer.add_remote_candidate(&old_caller).unwrap();

            tokio::time::timeout(Duration::from_secs(5), async {
                while caller.channels.contains(&None)
                    || answerer.channels.contains(&None)
                    || !caller.connection_state().secure_connected()
                    || !answerer.connection_state().secure_connected()
                {
                    tokio::select! {
                        event = caller.next_event() => record_open(&mut caller, event.unwrap()),
                        event = answerer.next_event() => record_open(&mut answerer, event.unwrap()),
                    }
                }
            })
            .await
            .expect("original ICE and both DCEP channels");
            let channel_ids = [caller.channels, answerer.channels];
            assert_eq!(
                answerer
                    .write_channel(ChannelKind::Control, false, b"", 1024, 1024)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput,
            );
            assert_eq!(answerer.channels, channel_ids[1]);

            // A refresh from a different valid RTC association must not replace this peer,
            // even when that association's own original basis accompanies its fresh offer.
            let mut other = webrtc::transport(Instant::now());
            let mut change = other.sdp_api();
            change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            let (original, pending) = change.apply().unwrap();
            let mut other_basis = IceRestartBasis::from_offer(&original).unwrap();
            let (_other_receiver, answer) = webrtc::accept_offer(Instant::now(), original).unwrap();
            other.sdp_api().accept_answer(pending, answer).unwrap();
            let mut change = other.sdp_api();
            change.ice_restart(true);
            let (refresh, _pending) = change.apply().unwrap();
            assert_eq!(
                answerer
                    .accept_restart_offer(&mut other_basis, refresh)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
            assert!(answerer.connection_state().secure_connected());
            assert_eq!(answerer.channels, channel_ids[1]);

            for omit_fingerprint in [false, true] {
                let (offer, pending) = caller.restart_offer().unwrap();
                // A new peer has a different fingerprint from the authenticated association.
                let (_, answer) = webrtc::accept_offer(Instant::now(), offer).unwrap();
                let answer = if omit_fingerprint {
                    let sdp = answer.to_sdp_string();
                    let without_fingerprint = sdp
                        .lines()
                        .filter(|line| !line.starts_with("a=fingerprint:"))
                        .collect::<Vec<_>>()
                        .join("\r\n");
                    SdpAnswer::from_sdp_string(&format!("{without_fingerprint}\r\n")).unwrap()
                } else {
                    answer
                };
                assert_eq!(
                    caller
                        .accept_restart_answer(pending, answer)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidData
                );
                assert!(caller.connection_state().secure_connected());
                assert_eq!(caller.channels, channel_ids[0]);
                assert_eq!(caller.candidate(), old_caller);
            }

            let payload = answerer.opus_payload(mid).unwrap();
            let frame = |sequence, timestamp| {
                RtpWrite::new(
                    payload,
                    SeqNo::from(sequence),
                    timestamp,
                    Instant::now(),
                    &[0xf8, 0xff, 0xfe][..],
                )
            };
            let source = answerer.write_rtp(mid, frame(1_u64, 9_600)).unwrap();

            let previous = caller.rtc.direct_api().local_ice_credentials();
            let mut restart = caller.rtc.sdp_api();
            let next = restart.ice_restart(true);
            let (offer, pending) = restart.apply().unwrap();
            let changed = offer.to_sdp_string();
            let mut fingerprint = changed
                .lines()
                .find(|line| line.starts_with("a=fingerprint:"))
                .unwrap()
                .to_owned();
            let digit = fingerprint.find(' ').unwrap() + 1;
            let other = if fingerprint.as_bytes()[digit] == b'A' {
                "B"
            } else {
                "A"
            };
            let original_fingerprint = fingerprint.clone();
            fingerprint.replace_range(digit..digit + 1, other);
            let mixed_rtp_extensions = "a=extmap-allow-mixed\r\n";
            let rtp_extension_change = changed.replacen(
                "a=rtcp-mux",
                &format!("{mixed_rtp_extensions}a=rtcp-mux"),
                1,
            );
            assert_ne!(rtp_extension_change, changed);
            for invalid in [
                initial,
                rtp_extension_change,
                changed.replace(&next.ufrag, &previous.ufrag),
                changed.replace(&next.pass, &previous.pass),
                changed.replace("a=sendrecv", "a=recvonly"),
                changed.replace(&original_fingerprint, &fingerprint),
            ] {
                let offer = SdpOffer::from_sdp_string(&invalid).unwrap();
                assert!(answerer.accept_restart_offer(&mut basis, offer).is_err());
                assert!(answerer.connection_state().secure_connected());
            }

            // Firefox echoes the mixed RTP extension flag on the SCTP
            // data-channel section after the first exchange.
            let data_channel_extension = changed.replacen(
                "a=sctp-port:",
                &format!("{mixed_rtp_extensions}a=sctp-port:"),
                1,
            );
            assert_ne!(data_channel_extension, changed);
            let offer = SdpOffer::from_sdp_string(&data_channel_extension).unwrap();
            let answer = answerer.accept_restart_offer(&mut basis, offer).unwrap();
            assert_eq!(
                answerer.connection_state().ice,
                IceConnectionState::Checking
            );
            assert!(answerer.connection_state().dtls_authenticated);
            assert_eq!(answerer.channels, channel_ids[1]);
            assert!(
                answerer
                    .write_channel(ChannelKind::Control, false, b"old", 8, 8)
                    .is_err()
            );
            assert!(answerer.add_remote_candidate(&old_caller).is_err());
            assert_ne!(answerer.candidate(), old_answerer);
            caller.accept_restart_answer(pending, answer).unwrap();

            tokio::time::timeout(Duration::from_secs(5), async {
                while !caller.connection_state().secure_connected()
                    || !answerer.connection_state().secure_connected()
                {
                    tokio::select! {
                        event = caller.next_event() => retained(event.unwrap()),
                        event = answerer.next_event() => retained(event.unwrap()),
                    }
                }
            })
            .await
            .expect("fresh ICE nomination on the retained authenticated association");
            assert_eq!([caller.channels, answerer.channels], channel_ids);
            assert!(
                answerer
                    .write_channel(ChannelKind::Control, false, b"new", 8, 8)
                    .unwrap()
            );
            assert!(
                answerer
                    .write_channel(ChannelKind::Timing, true, b"tick", 8, 8)
                    .unwrap()
            );
            assert_eq!(
                answerer.write_rtp(mid, frame(2_u64, 10_560)).unwrap(),
                source
            );
            tokio::time::timeout(Duration::from_secs(3), async {
                let mut received = [false; 3];
                while !received.into_iter().all(|seen| seen) {
                    tokio::select! {
                        event = caller.next_event() => match event.unwrap() {
                            Event::ChannelData(data) if data.id == channel_ids[0][0].unwrap() => {
                                received[0] = !data.binary && data.data.as_slice() == b"new";
                            }
                            Event::ChannelData(data) if data.id == channel_ids[0][1].unwrap() => {
                                received[1] = data.binary && data.data.as_slice() == b"tick";
                            }
                            Event::RtpPacket(packet) if packet.header.timestamp == 10_560 => {
                                received[2] = packet.header.ssrc == source;
                            }
                            event => retained(event),
                        },
                        event = answerer.next_event() => retained(event.unwrap()),
                    }
                }
            })
            .await
            .expect("both original channels and RTP operate on the new ICE pair");

            let (offer, superseded) = caller.restart_offer().unwrap();
            let answer = answerer.accept_restart_offer(&mut basis, offer).unwrap();
            let _replacement = caller.restart_offer().unwrap();
            assert_eq!(
                caller
                    .accept_restart_answer(superseded, answer)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
            let state = caller.connection_state();
            assert_eq!(state.ice, IceConnectionState::Disconnected);
            assert!(!state.dtls_authenticated);
            assert_eq!(caller.channels, [None; 2]);
        });
}

fn record_open(driver: &mut UdpDriver, event: Event) {
    if let Event::ChannelOpen(id, _) = event {
        assert!(driver.bind_channel(id, 100).is_some());
    }
}

fn retained(event: Event) {
    assert!(
        !matches!(
            event,
            Event::Connected | Event::Closed | Event::ChannelOpen(..) | Event::ChannelClose(_)
        ),
        "restart must preserve the DTLS and DCEP associations"
    );
}

#[test]
fn driver_reports_consent_loss_before_returning_disconnected() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let now = Instant::now();
            let mut caller = webrtc::transport(now);
            let mut change = caller.sdp_api();
            change.add_channel_with_config(ChannelConfig {
                label: "control".into(),
                protocol: CHANNEL_PROTOCOL.into(),
                ordered: true,
                reliability: Reliability::Reliable,
                negotiated: None,
            });
            let (offer, pending) = change.apply().unwrap();
            let (answerer, answer) = webrtc::accept_offer(now, offer).unwrap();
            caller.sdp_api().accept_answer(pending, answer).unwrap();

            let socket = || UdpSocket::bind(("127.0.0.1", 0));
            let mut caller = UdpDriver::new(caller, socket().await.unwrap()).unwrap();
            let mut answerer = UdpDriver::new(answerer, socket().await.unwrap()).unwrap();
            caller.add_remote_candidate(answerer.candidate()).unwrap();
            answerer.add_remote_candidate(caller.candidate()).unwrap();
            tokio::time::timeout(Duration::from_secs(4), async {
                while !caller.connection_state().secure_connected()
                    || !answerer.connection_state().secure_connected()
                    || caller.channels[0].is_none()
                    || answerer.channels[0].is_none()
                {
                    tokio::select! {
                        event = caller.next_event() => record_open(&mut caller, event.unwrap()),
                        event = answerer.next_event() => record_open(&mut answerer, event.unwrap()),
                    }
                }
            })
            .await
            .expect("the only ICE pair and its DCEP channel are established");

            let channel = answerer.channels[0].unwrap();
            assert!(
                answerer
                    .write_channel(ChannelKind::Control, false, b"alive", 8, 64)
                    .unwrap()
            );

            // Keep the peer socket bound and stop polling it. The real driver
            // must lose its only authenticated pair without a local socket error,
            // a DTLS close, or any signaled session teardown.
            tokio::time::timeout(Duration::from_secs(29), async {
                loop {
                    match answerer.next_event().await.unwrap() {
                        Event::IceConnectionStateChange(IceConnectionState::Disconnected) => break,
                        Event::Closed => panic!("transport closed before observing ICE loss"),
                        _ => {}
                    }
                }
            })
            .await
            .expect("the unresponsive pair fails the pinned default consent checks");
            assert_eq!(
                answerer.connection_state().ice,
                IceConnectionState::Disconnected
            );
            assert!(answerer.connection_state().dtls_authenticated);
            assert!(!answerer.connection_state().secure_connected());
            assert_eq!(
                answerer.bound_channel_kind(channel),
                Some(ChannelKind::Control)
            );
            assert_eq!(
                answerer
                    .write_channel(ChannelKind::Control, false, b"lost", 8, 64)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::NotConnected
            );
            assert!(
                answerer
                    .restart_offer()
                    .is_err_and(|error| { error.kind() == io::ErrorKind::InvalidData })
            );
            drop(caller);
        });
}

#[test]
fn unresolved_mdns_host_candidate_keeps_peer_reflexive_ice_viable() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let now = Instant::now();
            let mut caller = webrtc::transport(now);
            let mut change = caller.sdp_api();
            change.add_channel_with_config(ChannelConfig {
                label: "control".into(),
                protocol: CHANNEL_PROTOCOL.into(),
                ordered: true,
                reliability: Reliability::Reliable,
                negotiated: None,
            });
            let (offer, pending) = change.apply().unwrap();
            let (answerer, answer) = webrtc::accept_offer(now, offer).unwrap();
            caller.sdp_api().accept_answer(pending, answer).unwrap();

            let socket = || UdpSocket::bind(("127.0.0.1", 0));
            let mut caller = UdpDriver::new(caller, socket().await.unwrap()).unwrap();
            let mut answerer = UdpDriver::new(answerer, socket().await.unwrap()).unwrap();
            caller.add_remote_candidate(answerer.candidate()).unwrap();
            // The answerer never receives a signaled numeric candidate for the caller.
            let candidate = concat!(
                "candidate:1 1 udp 2122260223 ",
                "ba95bb85-aad2-4411-acc9-63722092397c.local 50000 typ host ",
                "generation 0 network-cost 999"
            );
            assert!(Candidate::from_sdp_string(candidate).is_err());
            answerer
                .add_remote_candidate(candidate)
                .expect("an unresolved mDNS host cannot retire this association");

            tokio::time::timeout(Duration::from_secs(5), async {
                while !caller.connection_state().secure_connected()
                    || !answerer.connection_state().secure_connected()
                    || caller.channels[0].is_none()
                    || answerer.channels[0].is_none()
                {
                    tokio::select! {
                        event = caller.next_event() => record_open(&mut caller, event.unwrap()),
                        event = answerer.next_event() => record_open(&mut answerer, event.unwrap()),
                    }
                }
            })
            .await
            .expect("authenticated peer-reflexive ICE and DCEP remain available");
        });
}

#[test]
fn mdns_candidate_preserves_candidate_syntax_and_restart_fences() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
            let mut driver = UdpDriver::new(webrtc::transport(Instant::now()), socket).unwrap();
            driver.restart_remote_ufrag = Some(crate::artifact_sha256(b"current"));

            for candidate in [
                "candidate:1 1 udp 1 peer.local 50000 typ host ufrag previous",
                "candidate:1 1 udp 1 -peer.local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer-.local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 .local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer_name.local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer.local 50000 kind host ufrag current",
                "candidate:1 1 udp 1 peer..local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer.room.local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer.local. 50000 typ host ufrag current",
                " candidate:1 1 udp 1 peer.local 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer.example 50000 typ host ufrag current",
                "candidate:1 1 udp 1 peer.local 50000 typ relay ufrag current",
                "candidate:1 1 udp 1 peer.local invalid typ host ufrag current",
            ] {
                assert!(
                    driver.add_remote_candidate(candidate).is_err(),
                    "{candidate}"
                );
            }
            driver
                .add_remote_candidate("candidate:1 1 udp 1 peer.LOCAL 50000 typ host ufrag current")
                .unwrap();

            let candidate = |label: &str| {
                format!("candidate:1 1 udp 1 {label}.local 50000 typ host ufrag current")
            };
            assert!(
                driver
                    .add_remote_candidate(&candidate(&"a".repeat(63)))
                    .is_ok()
            );
            assert_eq!(
                driver
                    .add_remote_candidate(&candidate(&"a".repeat(64)))
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
        });
}

#[test]
fn timing_channels_require_in_band_negotiation_and_a_positive_local_lease_bound() {
    for (lifetime, negotiated, expected) in [
        (0, None, None),
        (1, None, Some(ChannelKind::Timing)),
        (100, None, Some(ChannelKind::Timing)),
        (101, None, None),
        (100, Some(1), None),
    ] {
        let config = ChannelConfig {
            label: "timing".into(),
            protocol: CHANNEL_PROTOCOL.into(),
            ordered: false,
            reliability: Reliability::MaxPacketLifetime { lifetime },
            negotiated,
        };
        assert_eq!(webrtc::channel_kind(&config, 100), expected);
    }
}

#[test]
fn unavailable_turn_transport_and_empty_udp_keepalive_preserve_the_direct_leg() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let direct = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
            let address = direct.local_addr().unwrap();
            let mut driver = UdpDriver::new(webrtc::transport(Instant::now()), direct).unwrap();
            let candidate = driver.candidate().to_owned();
            let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
            let relay_address = peer.local_addr().unwrap();
            let incomplete = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
            incomplete.connect(relay_address).await.unwrap();
            let missing = driver
                .add_relay(
                    RelaySocket::Udp(incomplete),
                    RelayTransport::Udp,
                    "fixture",
                    "",
                    Instant::now() + Duration::from_secs(1),
                )
                .await
                .unwrap_err();
            assert_eq!(missing.kind(), io::ErrorKind::InvalidData);
            assert!(driver.relay_candidate().is_none());

            // No TURN allocation was installed. A retired or unrelated socket's transmission
            // must not overwrite the direct leg's existing output.
            let outbound = |proto, source| Transmit {
                proto,
                source,
                destination: relay_address,
                contents: b"current leg".to_vec().into(),
            };
            driver.route(outbound(Protocol::Udp, address)).unwrap();
            for (protocol, source) in [(Protocol::Tcp, address), (Protocol::Udp, relay_address)] {
                assert_eq!(
                    driver.route(outbound(protocol, source)).unwrap_err().kind(),
                    io::ErrorKind::InvalidData
                );
            }
            let retained = driver.direct.as_mut().unwrap().pending.take().unwrap();
            assert_eq!(retained.source, address);
            assert_eq!(&retained.contents[..], b"current leg");

            // A datagram polled before an allocation retired may still carry its old source.
            let retired = Candidate::relayed(relay_address, address, Protocol::Udp).unwrap();
            driver.retired_relay = Some((relay_address, retired.to_sdp_string()));
            driver
                .route(outbound(Protocol::Udp, relay_address))
                .unwrap();
            assert!(driver.direct.as_ref().unwrap().pending.is_none());

            driver
                .receive(RelayDatagram {
                    source: relay_address,
                    destination: address,
                    bytes: Vec::new(),
                })
                .unwrap();

            let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
            socket.connect(peer.local_addr().unwrap()).await.unwrap();
            let error = driver
                .add_relay(
                    RelaySocket::Udp(socket),
                    RelayTransport::Tcp,
                    "fixture",
                    "fixture",
                    Instant::now() + Duration::from_secs(1),
                )
                .await
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(driver.candidate(), candidate);
            assert_eq!(peer.send_to(&[], address).await.unwrap(), 0);
            let deadline = Instant::now() + Duration::from_secs(3);
            tokio::time::timeout(
                Duration::from_secs(1),
                driver.wait_for_input(deadline, None),
            )
            .await
            .expect("queued UDP keepalive")
            .unwrap();
            assert_eq!(driver.candidate(), candidate);
            assert!(!driver.connection_state().secure_connected());
        });
}

#[test]
fn early_ice_restart_preserves_media_admission_and_ordinary_renegotiation_is_not_a_restart() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let now = Instant::now();
            let mut rtc = webrtc::transport(now);
            let mut change = rtc.sdp_api();
            change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            let (offer, pending) = change.apply().unwrap();
            let mut basis = IceRestartBasis::from_offer(&offer).unwrap();
            let (remote, answer) = webrtc::accept_offer(now, offer).unwrap();
            rtc.sdp_api().accept_answer(pending, answer).unwrap();
            let socket = || UdpSocket::bind(("127.0.0.1", 0));
            let mut caller = UdpDriver::new(rtc, socket().await.unwrap()).unwrap();
            let mut receiver = UdpDriver::new(remote, socket().await.unwrap()).unwrap();

            // A remote can restart ICE while the initial DTLS connection is still pending.
            let mut change = caller.rtc.sdp_api();
            change.ice_restart(true);
            let (offer, pending) = change.apply().unwrap();
            let answer = receiver.accept_restart_offer(&mut basis, offer).unwrap();
            assert_eq!(
                receiver.connection_state().ice,
                IceConnectionState::Checking
            );
            assert!(!receiver.connection_state().dtls_authenticated);
            assert!(caller.rtc.direct_api().remote_dtls_fingerprint().is_none());
            // The remote initiated this offer before DTLS, so complete its native SDP exchange.
            // The controller's initiated-restart API requires an already verified certificate.
            caller.rtc.sdp_api().accept_answer(pending, answer).unwrap();
            let credentials = caller.rtc.direct_api().local_ice_credentials();
            let mut current = Candidate::from_sdp_string(caller.candidate()).unwrap();
            current.set_ufrag(&credentials.ufrag);
            caller.add_remote_candidate(receiver.candidate()).unwrap();
            receiver
                .add_remote_candidate(&current.to_sdp_string())
                .unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while !caller.connection_state().secure_connected()
                    || !receiver.connection_state().secure_connected()
                {
                    tokio::select! {
                        event = caller.next_event() => { event.unwrap(); }
                        event = receiver.next_event() => { event.unwrap(); }
                    }
                }
            })
            .await
            .expect("verified DTLS on the restarted ICE pair");

            // An ordinary SDP negotiation yields a valid pending transaction and peer answer,
            // but cannot promote the existing ICE credentials to a new transport generation.
            let mut change = caller.rtc.sdp_api();
            change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
            let (offer, pending) = change.apply().unwrap();
            let answer = receiver.rtc.sdp_api().accept_offer(offer).unwrap();
            let previous = caller.rtc.direct_api().local_ice_credentials();
            assert_eq!(
                caller
                    .accept_restart_answer(pending, answer)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
            assert!(caller.rtc.direct_api().local_ice_credentials().ufrag == previous.ufrag);
            assert_eq!(
                caller.connection_state().ice,
                IceConnectionState::Disconnected
            );
            assert!(!caller.connection_state().secure_connected());
        });
}
