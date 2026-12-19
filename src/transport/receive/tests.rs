use super::*;
use rptadv_endpoint_audio::LinkAudioQueue;
use rptadv_endpoint_audio::source_clock::SourceClock;
use tokio::time::interval;
use webrtc::{
    RtpWrite, SeqNo,
    opus::PACKET_FRAMES,
    quality::{Measurement, Quantity},
};

mod backlog;

fn test_receiver(provider: &OpusProvider) -> (Receiver, WorkKey) {
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        port: "00000000-0000-4000-8000-000000000002".parse().unwrap(),
        ice_generation: 1,
    };
    let binding: Id = "00000000-0000-4000-8000-000000000003".parse().unwrap();
    let observation = Arc::new(Mutex::new(WebRtcObservation {
        binding,
        connection_generation: key.ice_generation,
        transceive: true,
        graph_generation: 4,
        anchor: None,
        codec_input: None,
        decoded: None,
        sender_rate: None,
        receiver_quality: Vec::new(),
    }));
    let jitter = unsafe { JitterProvider::load(&jitter_path()) }.unwrap();
    (
        Receiver::new(provider, &jitter, key, binding, observation, Arc::default()).unwrap(),
        key,
    )
}

#[test]
fn the_jitter_queue_uses_the_original_arrival_deadline() {
    use super::super::playout_tests::test_provider;

    let (mut receiver, _) = test_receiver(&test_provider());
    let birth = Instant::now();
    let expiry = birth + MAX_MEDIA_AGE;
    receiver.received.insert(96_000, birth);
    receiver.received.insert(96_960, birth);

    assert_eq!(
        Receiver::take_fresh_arrival(&mut receiver.received, 96_000, expiry),
        None
    );
    let just_before_expiry = expiry - Duration::from_millis(1);
    assert_eq!(
        Receiver::take_fresh_arrival(&mut receiver.received, 96_960, just_before_expiry),
        Some(birth)
    );
    assert_eq!(
        Receiver::take_fresh_arrival(&mut receiver.received, 96_960, just_before_expiry),
        None
    );
    assert!(receiver.received.is_empty());
}

#[tokio::test]
async fn opus_concealment_waits_for_original_audio_and_then_counts_as_a_gap() {
    use super::super::playout_tests::{connected_audio_with, test_provider};
    use webrtc::{MediaTime, Rtc};

    const RTP_START: u32 = 96_000;
    let frames = u64::from(PACKET_FRAMES);
    let browser = Rtc::builder()
        .set_ice_lite(false)
        .set_fingerprint_verification(true)
        .set_rtp_mode(true)
        .clear_codecs()
        .enable_opus(true, false)
        .set_rtcp_report_interval_audio(Duration::from_millis(30))
        .build(Instant::now());
    let (mut station, mut browser, mid) = connected_audio_with(browser).await;
    let payload = station.opus_payload(mid).unwrap();
    let provider = test_provider();
    let (mut receiver, key) = test_receiver(&provider);
    let mut encoder = provider.encoder().unwrap();
    let mut encoded = vec![0; provider.encoder_bytes()];
    let pcm: Vec<_> = (0..PACKET_FRAMES)
        .map(|i| (i as f32 * 0.13).sin() * 0.2)
        .collect();
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(Arc::new(SourceClock::default()), egress);

    receiver
        .control(
            &Control::RequestObservedTalk {
                ice_generation: Coordinate(key.ice_generation),
            }
            .encode()
            .unwrap(),
            &endpoint,
            &mut station,
            Instant::now(),
        )
        .unwrap();
    let grant = Coordinate(receiver.talk.as_ref().unwrap().id);
    let mut lease = Lease {
        grant,
        epoch: grant,
        sequence: Coordinate(0),
        start: Coordinate(u64::from(RTP_START)),
        end: Coordinate(u64::from(RTP_START) + 5 * frames),
    };
    let mut renew = |receiver: &mut Receiver, endpoint: &Endpoint, now| {
        lease.sequence.0 += 1;
        receiver
            .timing(&lease.encode().unwrap(), endpoint, now)
            .unwrap();
    };
    let phases = [
        (false, None, 0), // The first packet establishes the observed RTP reference.
        (true, None, 0),
        (false, Some(frames), 1),
        (true, Some(2 * frames), 1),
        (false, Some(3 * frames), 2),
        (false, Some(3 * frames), 2), // A valid Opus unit beyond the lease stays silent.
    ];
    let mut last_admitted_packet = None;
    for (index, (concealed, expected_writer, pcm_publications)) in (0_u64..).zip(phases) {
        let start = RTP_START + u32::try_from(index * frames).unwrap();
        let bytes = if concealed {
            // This valid 20 ms TOC-only Opus packet asks the decoder to conceal the unit.
            vec![0xf8]
        } else {
            let result = encoder.encode(&pcm, &mut encoded, false).unwrap();
            assert_eq!(result.packet_frames, PACKET_FRAMES);
            encoded[..result.encoded_bytes].to_vec()
        };
        if index != 0 {
            renew(&mut receiver, &endpoint, Instant::now());
        }
        let ssrc = browser
            .write_rtp(
                mid,
                RtpWrite::new(
                    payload,
                    SeqNo::from(103 + index),
                    start,
                    Instant::now(),
                    bytes,
                ),
            )
            .unwrap();
        let mut packet = receive_opus(&mut station, &mut browser).await;
        assert_eq!((packet.header.ssrc, packet.header.timestamp), (ssrc, start));
        let mut deliver =
            |receiver: &mut Receiver, packet: &RtpPacket, endpoint: &Endpoint, now| {
                receiver
                    .packet(packet, &mut station, payload, endpoint, now)
                    .unwrap();
            };
        let now = Instant::now();
        if index == 0 {
            let agreed_payload = packet.header.payload_type;
            let other_payload = Pt::from(0);
            assert_ne!(agreed_payload, other_payload);
            packet.header.payload_type = other_payload;
            deliver(&mut receiver, &packet, &endpoint, now);
            assert!(receiver.talk.as_ref().unwrap().reference.is_none());
            packet.header.payload_type = agreed_payload;

            let agreed_time = packet.time;
            packet.time = MediaTime::new(agreed_time.numer(), Frequency::NINETY_KHZ);
            deliver(&mut receiver, &packet, &endpoint, now);
            assert!(receiver.talk.as_ref().unwrap().reference.is_none());
            packet.time = agreed_time;

            // Opus framing code 3 requires a nonzero count of frames.
            let audio = std::mem::replace(&mut packet.payload, Arc::from([0xfb, 0]));
            assert!(receiver.decoder.inspect(&packet.payload).is_err());
            deliver(&mut receiver, &packet, &endpoint, now);
            assert!(receiver.talk.as_ref().unwrap().reference.is_none());
            packet.payload = audio;

            // This media arrived but its receiver-local backlog exceeded the age bound.
            let arrival = packet.timestamp;
            packet.timestamp = now - MAX_MEDIA_AGE;
            deliver(&mut receiver, &packet, &endpoint, now);
            assert!(receiver.talk.as_ref().unwrap().reference.is_none());
            packet.timestamp = arrival;
        } else if index == 2 {
            packet.timestamp = now - Duration::from_millis(1);
        }
        deliver(&mut receiver, &packet, &endpoint, now);
        if index == 0 {
            let reference = receiver.talk.as_ref().unwrap().reference.as_ref().unwrap();
            assert_eq!(
                (reference.ssrc, reference.rtp_timestamp.0),
                (*ssrc, u64::from(start))
            );
            // A lease covering the priming unit still cannot play it below the watermark.
            renew(&mut receiver, &endpoint, now);
            deliver(&mut receiver, &packet, &endpoint, now);
            assert!(receiver.received.is_empty());
        } else if index == 5 {
            assert!(receiver.received.is_empty());
            assert!(receiver.waiting.is_none());
        } else {
            if index == 2 {
                let arrival = packet.timestamp;
                packet.timestamp = now;
                deliver(&mut receiver, &packet, &endpoint, now);
                assert_eq!(receiver.received.get(&u64::from(start)), Some(&arrival));
            }
            let end = u64::from(start) + frames;
            tokio::time::timeout(Duration::from_secs(2), async {
                let mut playout = interval(Duration::from_millis(4));
                while receiver.last_timestamp_end != Some(end) {
                    playout.tick().await;
                    let now = Instant::now();
                    renew(&mut receiver, &endpoint, now);
                    receiver.tick(now, &mut endpoint).unwrap();
                }
            })
            .await
            .unwrap_or_else(|_| panic!("receiver did not play RTP unit at {start}"));
            if index == 2 {
                let replay = Instant::now();
                packet.timestamp = replay;
                deliver(&mut receiver, &packet, &endpoint, replay);
                assert!(receiver.received.is_empty());
            }
        }
        assert_eq!(
            receiver.writer_frame, expected_writer,
            "RTP unit at {start}"
        );
        assert_eq!(endpoint.ingress.pcm_epoch(), pcm_publications);
        assert_eq!(endpoint.ingress.radio_keyed(), expected_writer.is_some());
        if index == 4 {
            last_admitted_packet = Some(packet);
        }
    }
    let sender = receiver.source.unwrap().0;
    let observation = Arc::clone(&receiver.observation);
    let (feedback, rate) = tokio::time::timeout(Duration::from_secs(2), async {
        let mut renewals = interval(Duration::from_millis(20));
        loop {
            tokio::select! {
                _ = renewals.tick() => renew(&mut receiver, &endpoint, Instant::now()),
                event = browser.next_event() => { event.unwrap(); }
                event = station.next_event() => {
                    if let Event::SenderFeedback(feedback) = event.unwrap()
                        && feedback.mid == mid
                        && feedback.sender_info.ssrc == sender
                    {
                        receiver.sender_feedback(&feedback);
                        if let Some(rate) = observation.lock().unwrap().sender_rate {
                            break (feedback, rate);
                        }
                    }
                }
            }
        }
    })
    .await
    .expect("successive native sender reports publish one rate for the active RTP source");
    assert_eq!(rate.ssrc, *sender);
    assert!(rate.rtp_ticks.0 > 0 && rate.sender_elapsed_ns.0 > 0);
    assert!(rate.receiver_elapsed_ns.0 > 0);

    let mut previous_source = feedback;
    previous_source.sender_info.ssrc = Ssrc::from(if *sender == 33 { 34 } else { 33 });
    receiver.sender_feedback(&previous_source);
    assert_eq!(observation.lock().unwrap().sender_rate, Some(rate));

    assert_eq!(receiver.receive_status().key(), Some(true));
    let release = Control::ReleaseTalk {
        grant,
        epoch: grant,
    }
    .encode()
    .unwrap();
    let deadline = receiver.deadline().unwrap();
    let now = deadline - Duration::from_millis(1);
    let receive_epoch = endpoint.ingress.receive_epoch();
    // A well-formed release has no effect when delivered to the timing channel.
    receiver.timing(&release, &endpoint, now).unwrap();
    assert_eq!(receiver.deadline(), Some(deadline));
    assert_eq!(endpoint.ingress.receive_epoch(), receive_epoch);
    assert_eq!(receiver.receive_status().key(), Some(true));
    receiver
        .control(&release, &endpoint, &mut station, now)
        .unwrap();
    assert_eq!(receiver.receive_status().key(), Some(false));
    assert!(receiver.deadline().is_none());
    receiver.sender_feedback(&feedback);
    assert!(observation.lock().unwrap().sender_rate.is_none());

    let before = endpoint.ingress.pcm_epoch();
    let last_admitted_packet = last_admitted_packet.unwrap();
    receiver
        .packet(
            &last_admitted_packet,
            &mut station,
            payload,
            &endpoint,
            Instant::now(),
        )
        .unwrap();
    assert!(receiver.received.is_empty());
    assert!(receiver.source.is_none());
    assert_eq!(endpoint.ingress.pcm_epoch(), before);
    assert_eq!(receiver.receive_status().key(), Some(false));

    enum MediaFault {
        ExtendedTimeOverflow,
        InconsistentWireTimestamp,
        TruncatedOpus,
        JitterDurationMismatch,
    }
    let clean = Arc::clone(&last_admitted_packet.payload);
    let base = receiver.last_timestamp_end.unwrap() + frames;
    let mut packet = last_admitted_packet;
    let request = Control::RequestObservedTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    for fault in [
        MediaFault::ExtendedTimeOverflow,
        MediaFault::InconsistentWireTimestamp,
        MediaFault::TruncatedOpus,
        MediaFault::JitterDurationMismatch,
    ] {
        let now = Instant::now();
        receiver
            .control(&request, &endpoint, &mut station, now)
            .unwrap();
        let grant = Coordinate(receiver.talk.as_ref().unwrap().id);
        packet.time = MediaTime::new(base, Frequency::FORTY_EIGHT_KHZ);
        packet.header.timestamp = base as u32;
        packet.timestamp = now;
        packet.payload = Arc::clone(&clean);
        receiver
            .packet(&packet, &mut station, payload, &endpoint, now)
            .unwrap();
        assert!(receiver.talk.as_ref().unwrap().reference.is_some());
        let start = base + frames;
        let arrival = now + Duration::from_millis(1);
        let lease = Lease {
            grant,
            epoch: grant,
            sequence: Coordinate(1),
            start: Coordinate(start),
            end: Coordinate(start + 4 * frames),
        };
        receiver
            .timing(&lease.encode().unwrap(), &endpoint, arrival)
            .unwrap();
        assert_eq!(receiver.deadline(), Some(arrival + KEY_LIFETIME));

        packet.timestamp = arrival;
        packet.time = MediaTime::new(start, Frequency::FORTY_EIGHT_KHZ);
        packet.header.timestamp = start as u32;
        let invalid_jitter_decision = match fault {
            MediaFault::ExtendedTimeOverflow => {
                packet.time = MediaTime::new(u64::MAX, Frequency::FORTY_EIGHT_KHZ);
                packet.header.timestamp = u32::MAX;
                false
            }
            MediaFault::InconsistentWireTimestamp => {
                packet.header.timestamp += 1;
                false
            }
            MediaFault::TruncatedOpus => {
                // A two-frame VBR TOC carries a duration, but needs a frame length octet.
                packet.payload = Arc::from([0xfa]);
                assert_eq!(
                    receiver.decoder.inspect(&packet.payload).unwrap().frames,
                    2 * PACKET_FRAMES
                );
                false
            }
            MediaFault::JitterDurationMismatch => {
                // Preserve the valid encoded unit while supplying an inconsistent duration
                // through the real jitter adapter, as a broken adapter handoff could do.
                let arrival_ns = elapsed_ns(receiver.clock, arrival);
                assert_eq!(
                    receiver
                        .jitter
                        .put(start, PACKET_FRAMES / 2, arrival_ns, &packet.payload)
                        .unwrap(),
                    Admission::Accepted
                );
                receiver.received.insert(start, arrival);
                true
            }
        };
        if !invalid_jitter_decision {
            receiver
                .packet(&packet, &mut station, payload, &endpoint, arrival)
                .unwrap();
        }
        for offset in [20, 40, 60, 80] {
            if receiver.talk.is_none() {
                break;
            }
            receiver
                .tick(arrival + Duration::from_millis(offset), &mut endpoint)
                .unwrap();
        }
        assert!(receiver.talk.is_none());
        assert!(receiver.received.is_empty() && receiver.waiting.is_none());
        assert_eq!(receiver.jitter.observe().unwrap().queued_packets, 0);
        assert_eq!(receiver.receive_status().key(), Some(false));
        assert_eq!(endpoint.ingress.pcm_epoch(), before);
    }
}

#[tokio::test]
async fn quiet_grant_expires_without_pacing_or_a_browser_event() {
    use super::super::{
        Attachment,
        playout_tests::{connected_audio, test_provider},
        wait_for_lease,
    };
    let (mut driver, _peer, _) = connected_audio().await;
    let (mut receiver, key) = test_receiver(&test_provider());
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let endpoint = Endpoint::for_playout_test(Arc::new(SourceClock::default()), egress);
    let request = Control::RequestObservedTalk {
        ice_generation: Coordinate(key.ice_generation),
    };
    receiver
        .control(
            &request.encode().unwrap(),
            &endpoint,
            &mut driver,
            Instant::now(),
        )
        .unwrap();
    let deadline = receiver.deadline().unwrap();
    let mut input = Some(receiver);
    let mut attachment = Some(Attachment {
        endpoint,
        ready: None,
    });
    wait_for_lease(deadline, &mut input, &mut attachment)
        .await
        .unwrap();
    let receiver = input.unwrap();
    assert!(receiver.deadline().is_none());
    assert_eq!(receiver.receive_status().key(), Some(false));
}

#[tokio::test]
async fn retired_ice_control_cannot_reopen_or_release_the_current_receive_grant() {
    use super::super::playout_tests::{connected_audio, test_provider};

    let (mut station, _browser, _) = connected_audio().await;
    let (mut receiver, key) = test_receiver(&test_provider());
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let endpoint = Endpoint::for_playout_test(Arc::new(SourceClock::default()), egress);
    let now = Instant::now();
    let observed = |generation| Control::RequestObservedTalk {
        ice_generation: Coordinate(generation),
    };
    let requests = |generation| {
        [
            Control::RequestTalk {
                ice_generation: Coordinate(generation),
            },
            observed(generation),
        ]
    };
    let mut send = |receiver: &mut Receiver, message: Control| {
        receiver
            .control(&message.encode().unwrap(), &endpoint, &mut station, now)
            .unwrap();
    };

    send(&mut receiver, observed(key.ice_generation));
    let retired = Coordinate(receiver.talk.as_ref().unwrap().id);
    let next = WorkKey {
        ice_generation: key.ice_generation + 1,
        ..key
    };
    receiver
        .restart(next, Arc::new(ReceiveStatus::unkeyed()))
        .unwrap();
    for request in requests(key.ice_generation) {
        send(&mut receiver, request);
        assert!(receiver.deadline().is_none());
    }

    send(&mut receiver, observed(next.ice_generation));
    let current = Coordinate(receiver.talk.as_ref().unwrap().id);
    assert!(current.0 > retired.0);
    for request in requests(next.ice_generation) {
        send(&mut receiver, request);
        let held = receiver.talk.as_ref().unwrap();
        assert_eq!(held.id, current.0);
        assert!(held.observed);
    }
    for grant in [retired, current] {
        send(
            &mut receiver,
            Control::ReleaseTalk {
                grant,
                epoch: retired,
            },
        );
        assert_eq!(receiver.talk.as_ref().unwrap().id, current.0);
        assert_eq!(receiver.deadline(), Some(now + INITIAL_KEY_WAIT));
    }

    endpoint.admitted.store(false, Ordering::Release);
    for request in requests(next.ice_generation) {
        send(&mut receiver, request);
        assert!(receiver.deadline().is_none());
        assert_eq!(receiver.receive_status().key(), Some(false));
    }
}

#[tokio::test]
async fn a_mute_between_ticks_retires_the_talk_and_its_decoded_suffix() {
    use super::super::playout_tests::{connected_audio, test_provider};
    use crate::{control::Grant, test_pcm::now_ns};
    use std::os::unix::net::UnixStream;

    let (mut station, _browser, _) = connected_audio().await;
    let (mut receiver, key) = test_receiver(&test_provider());
    let (a, b) = UnixStream::pair().unwrap();
    let grant = Grant {
        station: Id::from_u128(1),
        worker: Id::from_u128(2),
        endpoint: Id::from_u128(3),
        generation: 4,
        downlink: 0,
        uplink: 0,
        rate: CLOCK_HZ,
        expires: now_ns() + 2_000_000_000,
    };
    let offer = grant.offer(&a).unwrap();
    let (_peer, release) = tokio::net::UnixStream::pair().unwrap();
    let (_route, mut endpoint, control) = AudioRoute::accept(
        &b,
        grant,
        Direction::Transceive,
        Arc::default(),
        Some(release),
    )
    .unwrap();
    let _station_audio = offer.confirm().unwrap();

    let now = Instant::now();
    let request = Control::RequestTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    receiver
        .control(&request, &endpoint, &mut station, now)
        .unwrap();
    let grant = Coordinate(receiver.talk.as_ref().unwrap().id);
    let lease = Lease {
        grant,
        epoch: grant,
        sequence: Coordinate(1),
        start: Coordinate(96_000),
        end: Coordinate(99_840),
    };
    let anchor = Control::Anchor {
        reference: Reference {
            binding: receiver.binding.clone(),
            ssrc: 33,
            epoch: grant,
            source_generation: Coordinate(key.ice_generation),
            source_sample: lease.start,
            rtp_timestamp: lease.start,
            time_basis: None,
            time_ns: None,
            uncertainty_ns: Some(Coordinate(0)),
        },
    }
    .encode()
    .unwrap();
    receiver
        .control(&anchor, &endpoint, &mut station, now)
        .unwrap();
    receiver
        .timing(&lease.encode().unwrap(), &endpoint, now)
        .unwrap();
    assert_eq!(receiver.deadline(), Some(now + KEY_LIFETIME));
    // A decoded 60 ms packet still has an unaccepted suffix in the receiver.
    receiver.spans[0].frame_count = 2880;
    receiver.pcm[..2880].fill(0.375);
    receiver.waiting = Some(Pending {
        rtp_start: lease.start.0,
        skip: 480,
        end: 2880,
        gap: 0,
        spans: 1,
        birth: now,
    });
    receiver.received.insert(98_880, now);
    control.mute(true);
    control.mute(false);
    let later = now + Duration::from_millis(5);
    let stale = Lease {
        sequence: Coordinate(2),
        ..lease
    };
    receiver
        .timing(&stale.encode().unwrap(), &endpoint, later)
        .unwrap();
    receiver.tick(later, &mut endpoint).unwrap();
    assert_eq!(endpoint.ingress.pcm_epoch(), 0);
    assert!(!endpoint.ingress.radio_keyed());
    assert!(receiver.talk.is_none());
    assert!(receiver.waiting.is_none());
    assert!(receiver.received.is_empty());
    control.mute(true);
    receiver
        .control(&request, &endpoint, &mut station, later)
        .unwrap();
    assert!(receiver.talk.is_none());
    let observed = Control::RequestObservedTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    receiver
        .control(&observed, &endpoint, &mut station, later)
        .unwrap();
    assert!(receiver.talk.is_none());
    endpoint.ingress.set_deadline(1);
    assert_eq!(endpoint.ingress.write(&[0.5], key.ice_generation, 0, 0), 0);
    control.mute(false);
    assert_eq!(endpoint.ingress.write(&[0.5], key.ice_generation, 0, 0), 0);
    assert_eq!(endpoint.ingress.pcm_epoch(), 0);
    receiver
        .control(&request, &endpoint, &mut station, later)
        .unwrap();
    assert!(receiver.talk.as_ref().unwrap().id > grant.0);

    // Redirecting after another brief mute must not transfer this second
    // grant or its buffered data onto a pristine destination.
    control.mute(true);
    control.mute(false);
    control.retire();
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let next = Endpoint::for_playout_test(Arc::default(), egress);
    receiver.endpoint_changed();
    receiver.expire(later, &next).unwrap();
    assert!(receiver.talk.is_none());
}

#[tokio::test]
async fn sender_clock_anchor_qualifies_lease_until_expiry_or_source_change() {
    use super::super::playout_tests::{connected_audio, test_provider};
    use webrtc::channel::TimeBasis;

    let (mut station, _browser, _) = connected_audio().await;
    let (mut receiver, key) = test_receiver(&test_provider());
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let endpoint = Endpoint::for_playout_test(Arc::new(SourceClock::default()), egress);
    let now = Instant::now();
    let request = Control::RequestTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    receiver
        .control(&request, &endpoint, &mut station, now)
        .unwrap();
    let grant = Coordinate(receiver.talk.as_ref().unwrap().id);
    let lease = Lease {
        grant,
        epoch: grant,
        sequence: Coordinate(1),
        start: Coordinate(96_000),
        end: Coordinate(96_960),
    };
    let renew = |receiver: &mut Receiver, lease: Lease, at| {
        receiver
            .timing(&lease.encode().unwrap(), &endpoint, at)
            .unwrap();
    };
    renew(&mut receiver, lease, now);
    assert_eq!(receiver.deadline(), Some(now + INITIAL_KEY_WAIT));

    let reference = Reference {
        binding: receiver.binding.clone(),
        ssrc: 33,
        epoch: grant,
        source_generation: Coordinate(key.ice_generation),
        source_sample: lease.start,
        rtp_timestamp: lease.start,
        time_basis: Some(TimeBasis::SessionMonotonic),
        time_ns: Some(Coordinate(2_000_000_000)),
        uncertainty_ns: Some(Coordinate(50_000)),
    };
    let mut anchor = |receiver: &mut Receiver, reference: Reference, at| {
        let message = Control::Anchor { reference }.encode().unwrap();
        receiver
            .control(&message, &endpoint, &mut station, at)
            .unwrap();
    };
    for unqualified in [
        Reference {
            epoch: Coordinate(grant.0 + 1),
            ..reference.clone()
        },
        Reference {
            binding: "00000000-0000-4000-8000-000000000004".into(),
            ..reference.clone()
        },
        Reference {
            uncertainty_ns: None,
            ..reference.clone()
        },
    ] {
        anchor(&mut receiver, unqualified, now);
        assert!(receiver.talk.as_ref().unwrap().reference.is_none());
        assert_eq!(receiver.deadline(), Some(now + INITIAL_KEY_WAIT));
    }
    anchor(&mut receiver, reference.clone(), now);
    anchor(&mut receiver, reference.clone(), now);
    assert_eq!(
        receiver.talk.as_ref().unwrap().reference,
        Some(reference.clone())
    );
    for end in [
        lease.start,
        Coordinate(lease.start.0 + u64::from(CLOCK_HZ) + 1),
    ] {
        renew(&mut receiver, Lease { end, ..lease }, now);
        assert_eq!(receiver.deadline(), Some(now + INITIAL_KEY_WAIT));
    }
    renew(&mut receiver, lease, now);
    let expiry = now + KEY_LIFETIME;
    assert_eq!(receiver.deadline(), Some(expiry));
    let duplicate = now + Duration::from_millis(20);
    renew(&mut receiver, lease, duplicate);
    assert_eq!(receiver.deadline(), Some(expiry));

    // Clock-free sample suspension retains the grant and anchor, but retires
    // old ingress descriptors and queued decoder work before a fresh renewal.
    let queued_end = lease.start.0 + 1;
    receiver.talk.as_mut().unwrap().admitted_end = Some(queued_end);
    receiver.talk.as_mut().unwrap().last_original = Some(now);
    receiver.received.insert(lease.start.0, now);
    let prior_epoch = endpoint.ingress.receive_epoch();
    let hard_stop = endpoint.ingress.gate.hard_stop.load(Ordering::Acquire);
    receiver.expire(expiry, &endpoint).unwrap();
    assert_eq!(receiver.deadline(), Some(now + SILENCE_TIMEOUT));
    assert!(receiver.received.is_empty());
    assert!(receiver.waiting.is_none());
    assert_eq!(receiver.last_timestamp_end, Some(queued_end));
    assert_eq!(receiver.talk.as_ref().unwrap().next_rtp, None);
    assert_ne!(endpoint.ingress.receive_epoch(), prior_epoch);
    assert_eq!(
        endpoint.ingress.gate.hard_stop.load(Ordering::Acquire),
        hard_stop
    );

    let later = now + Duration::from_millis(350);
    renew(&mut receiver, lease, later);
    assert_eq!(receiver.deadline(), Some(now + SILENCE_TIMEOUT));
    renew(
        &mut receiver,
        Lease {
            sequence: Coordinate(2),
            ..lease
        },
        later,
    );
    assert_eq!(receiver.deadline(), Some(later + KEY_LIFETIME));
    let talk = receiver.talk.as_ref().unwrap();
    assert_eq!(talk.fresh_after, Some(later));
    assert_eq!(talk.resume_floor, Some(queued_end));
    assert_eq!(talk.reference.as_ref(), Some(&reference));

    anchor(
        &mut receiver,
        Reference {
            ssrc: 34,
            ..reference.clone()
        },
        later,
    );
    assert_eq!(receiver.deadline(), None);
    assert_eq!(receiver.receive_status().key(), Some(false));

    receiver
        .control(&request, &endpoint, &mut station, later)
        .unwrap();
    assert_eq!(receiver.deadline(), Some(later + INITIAL_KEY_WAIT));
    let expired = Coordinate(receiver.talk.as_ref().unwrap().id);
    let at = later + INITIAL_KEY_WAIT;
    let calibration = |epoch| {
        Control::Anchor {
            reference: Reference {
                epoch,
                ..reference.clone()
            },
        }
        .encode()
        .unwrap()
    };
    // A sender clock and a fresh lease cannot substitute for real RTP.
    let before = at - Duration::from_millis(10);
    receiver
        .control(&calibration(expired), &endpoint, &mut station, before)
        .unwrap();
    renew(
        &mut receiver,
        Lease {
            grant: expired,
            epoch: expired,
            ..lease
        },
        before,
    );
    assert_eq!(receiver.deadline(), Some(at));
    receiver.expire(at, &endpoint).unwrap();
    assert_eq!(receiver.deadline(), None);
    assert_eq!(receiver.receive_status().key(), Some(false));

    // Capture calibration can complete after the talk it describes has expired.
    receiver
        .control(&calibration(expired), &endpoint, &mut station, at)
        .unwrap();
    assert!(receiver.deadline().is_none());

    // The next talk selects station-observed timing. Only an RTP observation can
    // establish its reference, even when the browser has since calibrated its clock.
    let observed_request = Control::RequestObservedTalk {
        ice_generation: Coordinate(key.ice_generation),
    };
    receiver
        .control(
            &observed_request.encode().unwrap(),
            &endpoint,
            &mut station,
            at,
        )
        .unwrap();
    let grant = Coordinate(receiver.talk.as_ref().unwrap().id);
    assert!(grant.0 > expired.0);
    receiver
        .control(&calibration(grant), &endpoint, &mut station, at)
        .unwrap();
    renew(
        &mut receiver,
        Lease {
            grant,
            epoch: grant,
            ..lease
        },
        at,
    );
    assert!(receiver.talk.as_ref().unwrap().reference.is_none());
    assert_eq!(receiver.deadline(), Some(at + INITIAL_KEY_WAIT));
    assert_eq!(receiver.receive_status().key(), Some(false));
}

async fn receive_opus(station: &mut UdpDriver, browser: &mut UdpDriver) -> RtpPacket {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            tokio::select! {
                event = browser.next_event() => { event.unwrap(); }
                event = station.next_event() => {
                    if let Event::RtpPacket(packet) = event.unwrap() { break packet; }
                }
            }
        }
    })
    .await
    .expect("receive the browser's actual SRTP Opus packet")
}

fn encode_unit(provider: &OpusProvider) -> Vec<u8> {
    let mut coded = vec![0; provider.encoder_bytes()];
    let encoded = provider
        .encoder()
        .unwrap()
        .encode(&[0.2; PACKET_FRAMES as usize], &mut coded, false)
        .unwrap();
    assert_eq!(encoded.packet_frames, PACKET_FRAMES);
    coded.truncate(encoded.encoded_bytes);
    coded
}

#[tokio::test]
async fn capture_recalibration_reopens_receive_after_the_rtp_source_disagrees() {
    use super::super::playout_tests::{connected_audio, test_provider};
    use webrtc::channel::TimeBasis;

    let (mut station, mut browser, mid) = connected_audio().await;
    let provider = test_provider();
    let (mut receiver, key) = test_receiver(&provider);
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(Arc::new(SourceClock::default()), egress);
    let coded = encode_unit(&provider);
    let payload = browser.opus_payload(mid).unwrap();
    let audio = |index: u32| {
        RtpWrite::new(
            payload,
            SeqNo::from(u64::from(103 + index)),
            96_000 + index * PACKET_FRAMES,
            Instant::now(),
            coded.clone(),
        )
    };
    // The old calibration names the other real Opus stream in this association.
    assert_eq!(station.opus_payload(mid), Some(payload));
    let old_source = station.write_rtp(mid, audio(0)).unwrap();
    let request = Control::RequestTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();

    for index in 0..2 {
        let source = browser.write_rtp(mid, audio(index)).unwrap();
        assert_ne!(source, old_source);
        let packet = receive_opus(&mut station, &mut browser).await;
        assert_eq!(packet.header.ssrc, source);
        let start = Coordinate(packet.time.numer());
        let now = Instant::now();
        receiver
            .control(&request, &endpoint, &mut station, now)
            .unwrap();
        let grant = Coordinate(receiver.talk.as_ref().unwrap().id);
        let anchor = Control::Anchor {
            reference: Reference {
                binding: receiver.binding.clone(),
                ssrc: *(if index == 0 { old_source } else { source }),
                epoch: grant,
                source_generation: Coordinate(key.ice_generation),
                source_sample: start,
                rtp_timestamp: start,
                time_basis: Some(TimeBasis::SessionMonotonic),
                time_ns: Some(Coordinate(endpoint.clock.at_ns(now))),
                uncertainty_ns: Some(Coordinate(0)),
            },
        }
        .encode()
        .unwrap();
        receiver
            .control(&anchor, &endpoint, &mut station, now)
            .unwrap();
        let lease = Lease {
            grant,
            epoch: grant,
            sequence: Coordinate(1),
            start,
            end: Coordinate(start.0 + u64::from(PACKET_FRAMES)),
        };
        receiver
            .timing(&lease.encode().unwrap(), &endpoint, now)
            .unwrap();
        assert_eq!(receiver.deadline(), Some(now + KEY_LIFETIME));

        receiver
            .packet(&packet, &mut station, payload, &endpoint, now)
            .unwrap();
        if index == 0 {
            assert!(receiver.deadline().is_none());
            assert!(receiver.received.is_empty());
            assert_eq!(receiver.receive_status().key(), Some(false));
            assert!(!endpoint.ingress.radio_keyed());
        } else {
            assert_eq!(receiver.received.get(&start.0), Some(&packet.timestamp));
            for offset in (0..=80).step_by(4) {
                receiver
                    .tick(now + Duration::from_millis(offset), &mut endpoint)
                    .unwrap();
                if receiver.receive_status().key() == Some(true) {
                    break;
                }
            }
            assert_eq!(receiver.talk.as_ref().unwrap().id, grant.0);
            assert_eq!(receiver.receive_status().key(), Some(true));
            assert!(endpoint.ingress.radio_keyed());
            assert_eq!(receiver.last_timestamp_end, Some(lease.end.0));
        }
    }
}

#[test]
fn observations_follow_the_exact_capture_lease_and_latest_window() {
    let (mut receiver, key) = test_receiver(&super::super::playout_tests::test_provider());
    let observation = Arc::clone(&receiver.observation);
    let binding = observation.lock().unwrap().binding;
    let now = Instant::now();
    let record = ReceiverQuality {
        binding: binding.to_string(),
        epoch: Coordinate(2),
        source_generation: Coordinate(1),
        clock_epoch: Coordinate(2),
        start: Coordinate(100),
        end: Coordinate(200),
        rate_hz: CLOCK_HZ,
        timestamp: None,
        measurement: Measurement::Snr {
            db: 15.0,
            uncertainty_db: None,
        },
    };
    let observed = || observation.lock().unwrap().receiver_quality.clone();
    receiver.receiver_quality(record.clone(), now);
    let mut gate = ReceiveGate::new(2, 2, KEY_LIFETIME);
    let expires = now + KEY_LIFETIME;
    assert!(
        gate.update(
            now,
            Lease {
                grant: Coordinate(2),
                epoch: Coordinate(2),
                sequence: Coordinate(1),
                start: Coordinate(100),
                end: Coordinate(1000),
            }
            .with_local_expiry(expires)
            .unwrap()
        )
    );
    receiver.talk = Some(Talk {
        id: 2,
        input: Arc::default(),
        start_deadline: now + INITIAL_KEY_WAIT,
        last_original: None,
        observed: true,
        watermark: None,
        gate,
        sample_open: true,
        admitted_end: None,
        resume_floor: None,
        fresh_after: None,
        reference: None,
        next_rtp: None,
        last_observation: None,
    });
    receiver.receiver_quality(record.clone(), now);
    receiver.talk.as_mut().unwrap().reference = Some(Reference {
        binding: binding.to_string(),
        ssrc: 33,
        epoch: Coordinate(2),
        source_generation: Coordinate(1),
        source_sample: Coordinate(100),
        rtp_timestamp: Coordinate(100),
        time_basis: None,
        time_ns: None,
        uncertainty_ns: None,
    });
    receiver.receiver_quality(record.clone(), now);
    assert!(observed().is_empty());

    receiver.source = Some((Ssrc::from(33), 100));
    for invalid in [
        ReceiverQuality {
            rate_hz: 8000,
            ..record.clone()
        },
        ReceiverQuality {
            source_generation: Coordinate(2),
            ..record.clone()
        },
        ReceiverQuality {
            start: Coordinate(99),
            ..record.clone()
        },
    ] {
        receiver.receiver_quality(invalid, now);
    }
    assert!(observed().is_empty());
    let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
        .unwrap()
        .into_endpoints();
    let endpoint = Endpoint::for_playout_test(Arc::default(), egress);
    let report = |receiver: &mut Receiver, quality: &ReceiverQuality| {
        receiver
            .timing(&quality.encode().unwrap(), &endpoint, now)
            .unwrap();
    };
    report(&mut receiver, &record);
    assert_eq!(observed(), [record.clone()]);
    let newer = ReceiverQuality {
        end: Coordinate(300),
        ..record.clone()
    };
    report(&mut receiver, &newer);
    report(&mut receiver, &record);
    let second = ReceiverQuality {
        measurement: Measurement::Unavailable {
            quantity: Quantity::Rssi,
        },
        ..record.clone()
    };
    report(&mut receiver, &second);
    receiver.receiver_quality(
        ReceiverQuality {
            end: Coordinate(400),
            ..record
        },
        expires,
    );
    assert_eq!(observed(), [newer, second]);
    receiver.next_grant = 2;
    receiver.last_timestamp_end = Some(1000);
    receiver.writer_frame = Some(900);
    receiver.waiting = Some(Pending {
        rtp_start: 900,
        skip: 1,
        end: 100,
        gap: 0,
        spans: 1,
        birth: now,
    });
    receiver.endpoint_changed();
    assert!(receiver.writer_frame.is_none());
    assert_eq!(receiver.waiting.as_ref().unwrap().skip, 1);

    receiver
        .restart(
            WorkKey {
                ice_generation: 2,
                ..key
            },
            Arc::default(),
        )
        .unwrap();
    assert_eq!(receiver.generation, 2);
    assert_eq!(receiver.next_grant, 2);
    assert_eq!(receiver.last_timestamp_end, Some(1000));
    assert!(receiver.waiting.is_none());
    assert!(receiver.source.is_none());
    assert!(receiver.deadline().is_none());
    assert!(observed().is_empty());
}
