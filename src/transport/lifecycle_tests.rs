//! Station admission, endpoint fencing and verified media over loopback.
use super::*;

#[tokio::test]
async fn playout_drops_expired_and_retired_source_spans_before_resuming() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let now = clock.now_ns();
    let expired = AudioSpan {
        generation: 4,
        burst: 1,
        source_start: 96_000,
        stream: clock.stream(),
        born_ns: Some(now - 300_000_000),
    };
    let first = AudioSpan {
        source_start: expired.source_start + 14_400,
        born_ns: Some(now),
        ..expired
    };
    assert_eq!(source.write(expired, &[0.8; FRAMES]), 0);
    assert_eq!(source.write(first, &[0.1; FRAMES]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let first_anchor = observation.lock().unwrap().anchor.clone().unwrap();
    assert_eq!(first_anchor.source_sample.0, first.source_start);

    // The native callback queued this span before a physical reopen.
    let retired = AudioSpan {
        source_start: first.source_start + FRAMES as u64,
        born_ns: Some(clock.now_ns()),
        ..first
    };
    assert_eq!(source.write(retired, &[0.8; FRAMES]), 0);
    clock.restart();
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert!(observation.lock().unwrap().anchor.is_none());
    assert!(endpoint.egress.peek_span().is_none());

    // The next source turn was queued before an outgoing phone call took isolation.
    let queued = AudioSpan {
        source_start: retired.source_start + FRAMES as u64,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns()),
        ..retired
    };
    assert_eq!(source.write(queued, &[0.8; FRAMES]), 0);
    let call = endpoint.isolation.hold().unwrap();
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert!(endpoint.egress.peek_span().is_none());
    assert!(observation.lock().unwrap().anchor.is_none());

    // The station stamps each block with its original isolation epoch.
    let isolation = endpoint.isolation.clone();
    let mut dispatch = |source_start| {
        let span = AudioSpan {
            source_start,
            born_ns: Some(clock.now_ns()),
            ..queued
        };
        assert_eq!(
            source.write_at_isolation_epoch(span, &[0.2; FRAMES], isolation.epoch()),
            0
        );
    };
    let during = queued.source_start + FRAMES as u64;
    dispatch(during);
    let held = endpoint
        .egress
        .peek_span()
        .expect("the peer-directed notice reached the WebRTC queue");
    assert_eq!(held.isolation_epoch, endpoint.isolation.epoch());
    assert_eq!(held.isolation_epoch & 1, 1);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert!(endpoint.egress.peek_span().is_none());
    assert!(observation.lock().unwrap().anchor.is_none());

    drop(call);
    let mut next = during + FRAMES as u64;
    for checkpoint in [&BEFORE_OPUS_ENCODE, &BEFORE_RTP_HANDOFF] {
        dispatch(next);
        assert_eq!(
            endpoint.egress.peek_span().unwrap().isolation_epoch,
            endpoint.isolation.epoch()
        );

        // A new call can take isolation on either side of the Opus encode.
        let isolation = Arc::clone(&endpoint.isolation);
        let (publish, claim) = std::sync::mpsc::sync_channel(1);
        checkpoint.set(Some(Box::new(move || {
            assert!(publish.send(isolation.hold().unwrap()).is_ok());
        })));
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let call = claim
            .try_recv()
            .expect("new call took isolation in playout");
        assert!(endpoint.admitted());
        assert_eq!(endpoint.isolation.epoch() & 1, 1);
        assert!(endpoint.egress.peek_span().is_none());
        {
            let status = observation.lock().unwrap();
            assert!(status.anchor.is_none());
            assert!(status.codec_input.is_none());
        }

        drop(call);
        next += FRAMES as u64;
    }
    dispatch(next);
    let resumed = endpoint.egress.peek_span().unwrap();
    assert_eq!(resumed.isolation_epoch, endpoint.isolation.epoch());
    let fresh = resumed.span;
    assert_eq!(fresh.source_start, next);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let fresh_anchor = observation.lock().unwrap().anchor.clone().unwrap();
    assert_eq!(fresh_anchor.source_sample.0, fresh.source_start);
    assert_eq!(fresh_anchor.source_generation.0, fresh.stream);
    assert_eq!(fresh_anchor.ssrc, first_anchor.ssrc);
    assert!(fresh_anchor.epoch.0 > first_anchor.epoch.0);

    let mut packets = Vec::new();
    let mut anchors = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while packets.len() < 2 || anchors.len() < 2 {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => match event.unwrap() {
                    Event::RtpPacket(packet) => {
                        assert_eq!(*packet.header.ssrc, fresh_anchor.ssrc);
                        packets.push((*packet.seq_no, packet.time.numer()));
                    }
                    Event::ChannelData(data) => {
                        let Some(Control::Anchor { reference }) = Control::decode(&data.data) else {
                            panic!("expected a station playout anchor");
                        };
                        anchors.push(reference);
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("both fresh packets and their anchors reached the receiving peer");
    assert_eq!(anchors, [first_anchor, fresh_anchor]);
    assert_eq!(packets.len(), 2);
    assert_eq!(packets[1].0, packets[0].0 + 1);
    assert_eq!(
        packets[1].1 - packets[0].1,
        fresh.source_start - first.source_start
    );
}

fn session_key() -> WorkKey {
    WorkKey {
        session: Id::from_u128(77),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    }
}

fn session_offer(key: WorkKey, offer: &SdpOffer) -> OfferWork {
    OfferWork {
        key,
        binding: Id::from_u128(42),
        epochs: Arc::default(),
        direction: Direction::Transceive,
        sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
    }
}

#[test]
fn station_backpressure_does_not_publish_ready_or_acknowledge_excess_candidates() {
    let _serial = BROWSER_TRIAL
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let engine: Arc<dyn Station> = Arc::new(FixtureStation::default());
    let mut sessions =
        Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), None).unwrap();
    let key = session_key();
    let (rtc, _, offer, _) = browser_audio_offer(webrtc::Direction::SendRecv);
    let (paused, resume) = pause_transport_at(key, Checkpoint::BeforeWait);
    sessions
        .offer(
            session_offer(key, &offer),
            "fixture",
            42,
            Instant::now() + SETUP_LIFETIME,
        )
        .unwrap();
    let (_, address) = pending_answer(&mut sessions, key);
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), paused)
            .await
            .unwrap()
            .unwrap();
        let mut browser =
            UdpDriver::new(rtc, UdpSocket::bind(("127.0.0.1", 0)).await.unwrap()).unwrap();
        let (outbox, mut receipts) = mpsc::channel(1);
        outbox.try_send(Receipt::Closed(key)).unwrap();
        assert_eq!(
            publish_ready(
                &mut browser,
                &outbox,
                key,
                &ready(Id::from_u128(42), key).unwrap()
            ),
            Ok(false)
        );
        assert!(matches!(receipts.try_recv(),Ok(Receipt::Closed(k)) if k==key));
        assert!(receipts.is_empty());
        let capacity = sessions.running[&key.session].commands.max_capacity();
        for sequence in 0..=capacity {
            let candidate = CandidateWork {
                key: CandidateKey {
                    offer: key,
                    sequence,
                },
                contents: None,
            };
            assert_eq!(sessions.candidate(candidate), Ok(sequence < capacity));
        }
        let running = &sessions.running[&key.session];
        running.media_closed.store(true, Ordering::Release);
        running
            .authorization
            .send_modify(|auth| auth.ice_generation += 1);
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while running.commands.capacity() != capacity {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        })
        .await
        .unwrap();
        assert!(running.receipts.is_empty());
        assert!(!running.commands.is_closed());
        sessions.close(key);
    });
    require_socket_released(address);
}
async fn wait_for_ready(
    sessions: &mut Sessions,
    browser: &mut UdpDriver,
    key: WorkKey,
    binding: Id,
    wait: Duration,
) -> ChannelId {
    let running = &sessions.running[&key.session];
    let progress = Arc::clone(&running.progress);
    let server = || progress.load(Ordering::Acquire);
    let mut attached = false;
    let mut control = None;
    tokio::time::timeout(wait, async {
        while !attached || control.is_none() {
            match sessions.next_receipt() {
                Some(Receipt::CandidateAccepted(candidate)) => assert_eq!(candidate.offer, key),
                Some(Receipt::Attached(actual)) => {
                    assert_eq!(actual, key);
                    attached = true;
                }
                Some(_) => panic!("unexpected receipt while attaching generation {} (server {:?})", key.ice_generation, server()),
                None => {}
            }
            tokio::select! {
                event = browser.next_event() => match event.unwrap() {
                    Event::ChannelOpen(id, _) => assert!(browser.bind_channel(id, TIMING_LIFETIME_MS).is_some()),
                    Event::ChannelData(data) => {
                        assert_eq!(browser.bound_channel_kind(data.id), Some(ChannelKind::Control));
                        assert_eq!(Control::decode(&data.data), Some(Control::Ready {
                            binding: binding.to_string(),
                            ice_generation: webrtc::channel::Coordinate(key.ice_generation),
                        }));
                        control = Some(data.id);
                    }
                    Event::ChannelClose(_) | Event::Closed => panic!("setup must retain both channels"),
                    _ => {}
                },
                _ = tokio::time::sleep(Duration::from_millis(2)) => {}
            }
        }
    }).await.unwrap_or_else(|_| {
        let secure = browser.connection_state().secure_connected();
        let ready = control.is_some();
        panic!(
            "generation {} did not become Ready (attached={attached}, ready={ready}, browser_secure={secure}, server {:?})",
            key.ice_generation,
            server(),
        );
    });
    assert!(browser.connection_state().secure_connected());
    control.unwrap()
}

async fn queue_old_media(browser: &mut UdpDriver, mid: Mid, key: WorkKey, opus: bool) {
    use webrtc::{RtpWrite, SeqNo, channel::Coordinate};

    let request = Control::RequestObservedTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    assert!(
        browser
            .write_channel(ChannelKind::Control, false, &request, 4096, 4096)
            .unwrap()
    );
    if !opus {
        return;
    }
    loop {
        match browser.next_event().await.unwrap() {
            Event::ChannelData(data) => {
                assert_eq!(
                    browser.bound_channel_kind(data.id),
                    Some(ChannelKind::Control)
                );
                assert!(matches!(
                    Control::decode(&data.data),
                    Some(Control::TalkGranted { grant, epoch }) if grant == epoch && grant.0 > 0
                ));
                break;
            }
            Event::Closed | Event::ChannelClose(_) => panic!("the attached transceiver closed"),
            _ => {}
        }
    }
    let provider = test_provider();
    let mut encoded = vec![0; provider.encoder_bytes()];
    let mut encoder = provider.encoder().unwrap();
    let frame = encoder.encode(&[0.1; FRAMES], &mut encoded, false).unwrap();
    assert_eq!(frame.packet_frames, PACKET_FRAMES);
    encoded.truncate(frame.encoded_bytes);
    let payload = browser.opus_payload(mid).unwrap();
    browser
        .write_rtp(
            mid,
            RtpWrite::new(
                payload,
                SeqNo::from(100_u64),
                96_000,
                Instant::now(),
                encoded,
            ),
        )
        .unwrap();
}

async fn observe_sender_rate(
    browser: &mut UdpDriver,
    mid: Mid,
    status: &Mutex<WebRtcObservation>,
    key: WorkKey,
    silence_gate: Option<&ingress::Gate>,
) -> Option<tokio::sync::oneshot::Sender<()>> {
    use webrtc::{
        RtpWrite, SeqNo,
        channel::{Coordinate, Lease},
    };

    async fn control(browser: &mut UdpDriver) -> Control {
        loop {
            match browser.next_event().await.unwrap() {
                Event::ChannelOpen(id, _) => {
                    assert!(browser.bind_channel(id, TIMING_LIFETIME_MS).is_some());
                }
                Event::ChannelData(data) => return Control::decode(&data.data).unwrap(),
                Event::Closed | Event::ChannelClose(_) => panic!("the attached session closed"),
                _ => {}
            }
        }
    }

    let request = Control::RequestObservedTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    let request_talk = |browser: &mut UdpDriver| {
        assert!(
            browser
                .write_channel(ChannelKind::Control, false, &request, 4096, 4096)
                .unwrap()
        );
    };
    // The ordered channel delivers this binary request before the text request.
    // Only the text request selects observed talk and can publish ObservedRtp.
    let binary = Control::RequestTalk {
        ice_generation: Coordinate(key.ice_generation),
    }
    .encode()
    .unwrap();
    assert!(
        browser
            .write_channel(ChannelKind::Control, true, &binary, 4096, 4096)
            .unwrap()
    );
    request_talk(browser);
    let Control::TalkGranted { grant, epoch } = control(browser).await else {
        panic!("the admitted transceiver must receive a talk grant");
    };
    let provider = test_provider();
    let mut encoded = vec![0; provider.encoder_bytes()];
    let length = provider
        .encoder()
        .unwrap()
        .encode(&[0.1; FRAMES], &mut encoded, false)
        .unwrap()
        .encoded_bytes;
    encoded.truncate(length);
    let pt = browser.opus_payload(mid).unwrap();
    let origin = Instant::now();
    let packet = |index: u32| {
        RtpWrite::new(
            pt,
            SeqNo::from(100 + u64::from(index)),
            96_000 + index * PACKET_FRAMES,
            origin + Duration::from_millis(20 * u64::from(index)),
            encoded.clone(),
        )
    };
    let ssrc = browser.write_rtp(mid, packet(0)).unwrap();
    let Control::ObservedRtp { reference, .. } = control(browser).await else {
        panic!("the receiver must identify the first negotiated audio packet");
    };
    assert_eq!(reference.ssrc, *ssrc);
    let mut index = 0u32;
    let period = Duration::from_millis(20);
    let mut tick = tokio::time::interval_at((origin + period).into(), period);
    let sender_rate = || {
        let connected = status.lock().unwrap();
        assert_eq!(connected.connection_generation, key.ice_generation);
        connected.sender_rate
    };
    let send_frame = |browser: &mut UdpDriver, index: u32| {
        let sample = reference.source_sample.0 + u64::from(index) * u64::from(PACKET_FRAMES);
        let lease = Lease {
            grant,
            epoch,
            sequence: Coordinate(u64::from(index)),
            start: Coordinate(sample),
            end: Coordinate(sample + 2 * u64::from(PACKET_FRAMES)),
        };
        assert!(
            browser
                .write_channel(
                    ChannelKind::Timing,
                    false,
                    &lease.encode().unwrap(),
                    4096,
                    4096
                )
                .unwrap()
        );
        assert_eq!(browser.write_rtp(mid, packet(index)).unwrap(), ssrc);
    };
    loop {
        tokio::select! {
            _ = tick.tick() => {
                index += 1;
                send_frame(browser, index);
                if let Some(rate) = sender_rate() {
                    assert_eq!(rate.ssrc, *ssrc);
                    assert!(rate.rtp_ticks.0 > 0 && rate.sender_elapsed_ns.0 > 0 && rate.receiver_elapsed_ns.0 > 0);
                    break;
                }
            }
            event = browser.next_event() => assert!(!matches!(event.unwrap(), Event::Closed | Event::ChannelClose(_))),
        }
    }

    let Some(gate) = silence_gate else {
        let (mut held, resume) = pause_transport_at(key, Checkpoint::SenderFeedback);
        loop {
            tokio::select! {
                result = &mut held => {
                    result.unwrap();
                    return Some(resume);
                }
                _ = tick.tick() => {
                    index += 1;
                    send_frame(browser, index);
                }
                event = browser.next_event() => assert!(!matches!(
                    event.unwrap(), Event::Closed | Event::ChannelClose(_)
                )),
            }
        }
    };

    // Stop sending RTP and timing. RTCP can still update or invalidate the
    // estimate, so wait for the actual talk retirement on this attachment.
    assert_eq!(gate.hard_stop.load(Ordering::Acquire), 0);
    while gate.hard_stop.load(Ordering::Acquire) == 0 {
        tokio::select! {
            _ = tick.tick() => {},
            event = browser.next_event() => {
                assert!(!matches!(event.unwrap(), Event::Closed | Event::ChannelClose(_)));
            }
        }
    }
    request_talk(browser);
    loop {
        match control(browser).await {
            Control::ObservedRtp { reference, .. } => {
                assert_eq!(reference.epoch, epoch);
                assert_eq!(reference.ssrc, *ssrc);
                assert_eq!(reference.source_generation.0, key.ice_generation);
            }
            Control::TalkGranted {
                grant: next_grant,
                epoch: next_epoch,
            } => {
                assert!(next_grant.0 > grant.0);
                assert_eq!(next_grant, next_epoch);
                break;
            }
            _ => panic!("expected a new talk grant on the same channel"),
        }
    }
    // Issuing the next grant is serialized after resetting the old source.
    assert!(sender_rate().is_none());
    None
}

// Keep actual Opus, ICE, DTLS and SRTP. Only the station side of the
// admission barrier is controlled by tests.
#[derive(Default)]
struct TrialStation {
    inner: FixtureStation,
    revoked: Arc<AtomicBool>,
    route: Mutex<Option<mpsc::Sender<Endpoint>>>,
    gate: Mutex<Option<Arc<ingress::Gate>>>,
    deferred: AtomicBool,
}

impl Station for TrialStation {
    fn observed(&self) -> Observed {
        let mut active = self.inner.observed();
        active.status_ready = !self.revoked.load(Ordering::Acquire);
        active
    }
    fn admission(&self, request: &Binding) -> Option<Arc<AtomicBool>> {
        self.inner.admission(request).map(|_| self.revoked.clone())
    }
    fn attach(&self, request: Admission) -> Result<MediaRoutes, Fault> {
        self.admission(&request.binding).ok_or(Fault::Unavailable)?;
        let (routes, sender) = MediaRoutes::open(request.closed);
        let (_, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
        let endpoint =
            Endpoint::for_playout_test(Arc::new(SourceClock::new(Instant::now())), egress);
        if !self.deferred.load(Ordering::Acquire) {
            *self.gate.lock().unwrap() = Some(endpoint.ingress.gate.clone());
            sender.try_send(endpoint).unwrap();
        }
        request.observation.lock().unwrap().graph_generation = 1;
        *self.route.lock().unwrap() = Some(sender);
        Ok(routes)
    }
    fn notice(&self, _: &'static str) {}
}
struct Trial {
    sessions: Sessions,
    key: WorkKey,
    engine: Option<Arc<TrialStation>>,
    mid: Mid,
}
impl Trial {
    fn running(&self) -> &Running {
        &self.sessions.running[&self.key.session]
    }

    /// Restart while the old worker has already selected an event or pacing turn.
    async fn restart(
        &mut self,
        browser: &mut UdpDriver,
        resume: tokio::sync::oneshot::Sender<()>,
    ) -> ChannelId {
        let old = self.key;
        let old_media = self.running().media_closed.clone();
        let until = Instant::now() + SETUP_LIFETIME;
        let (offer, pending) = browser.restart_offer().unwrap();
        self.key.ice_generation += 1;
        self.sessions
            .restart(old, session_offer(self.key, &offer), until)
            .unwrap();
        assert!(old_media.load(Ordering::Acquire));
        assert_eq!(self.sessions.renew(old, until), Err(Fault::Gone));
        resume.send(()).unwrap();
        let (answer, candidate) = pending_answer_candidate(&mut self.sessions, self.key);
        {
            let view = self.running().observation.lock().unwrap();
            assert_eq!(view.connection_generation, self.key.ice_generation);
            assert!(view.sender_rate.is_none() && view.decoded.is_none());
        }
        browser.accept_restart_answer(pending, answer).unwrap();
        // Negotiated channels alone cannot grant media until ICE has been renominated.
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(self.running().progress.load(Ordering::Acquire), 2);
        exchange_candidate(&mut self.sessions, browser, self.key, candidate);
        // Only the successor Ready can precede new talk or Opus observations.
        self.ready(browser).await
    }
    async fn ready(&mut self, browser: &mut UdpDriver) -> ChannelId {
        wait_for_ready(
            &mut self.sessions,
            browser,
            self.key,
            Id::from_u128(42),
            Duration::from_secs(5),
        )
        .await
    }
}

fn trial(case: impl AsyncFnOnce(&mut Trial, &mut UdpDriver)) {
    trial_for(SETUP_LIFETIME, case)
}
fn trial_for(lifetime: Duration, case: impl AsyncFnOnce(&mut Trial, &mut UdpDriver)) {
    let _serial = BROWSER_TRIAL
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let engine = Arc::new(TrialStation::default());
    let station: Arc<dyn Station> = engine.clone();
    let mut sessions =
        Sessions::new(Arc::downgrade(&station), "127.0.0.1".parse().unwrap(), None).unwrap();
    drop(station);
    let key = session_key();
    let mut rtc = Rtc::builder()
        .set_ice_lite(false)
        .set_fingerprint_verification(true)
        .set_rtp_mode(true)
        .clear_codecs()
        .enable_opus(true, false)
        .set_rtcp_report_interval_audio(Duration::from_millis(30))
        .build(Instant::now());
    let mut change = rtc.sdp_api();
    let mid = change.add_media(
        MediaKind::Audio,
        webrtc::Direction::SendRecv,
        None,
        None,
        None,
    );
    for (label, ordered, reliability) in [
        ("control", true, Reliability::Reliable),
        (
            "timing",
            false,
            Reliability::MaxPacketLifetime {
                lifetime: TIMING_LIFETIME_MS,
            },
        ),
    ] {
        change.add_channel_with_config(ChannelConfig {
            label: label.into(),
            protocol: webrtc::CHANNEL_PROTOCOL.into(),
            ordered,
            reliability,
            negotiated: None,
        });
    }
    let (offer, pending) = change.apply().unwrap();
    let until = Instant::now() + lifetime;
    sessions
        .offer(session_offer(key, &offer), "fixture", 42, until)
        .unwrap();
    let (answer, candidate) = pending_answer_candidate(&mut sessions, key);
    let address = candidate.addr();
    rtc.sdp_api().accept_answer(pending, answer).unwrap();
    let mut trial = Trial {
        sessions,
        key,
        engine: Some(engine),
        mid,
    };
    runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut browser =
                UdpDriver::new(rtc, UdpSocket::bind(("127.0.0.1", 0)).await.unwrap()).unwrap();
            exchange_candidate(&mut trial.sessions, &mut browser, key, candidate);
            tokio::time::timeout(Duration::from_secs(42), case(&mut trial, &mut browser))
                .await
                .expect("bounded loopback lifecycle");
        });
    trial.sessions.close(trial.key);
    require_socket_released(address);
}

async fn selected(browser: &mut UdpDriver, mut held: tokio::sync::oneshot::Receiver<()>) {
    loop {
        tokio::select! {
            result=&mut held=>break result.unwrap(),
            event=browser.next_event()=>match event.unwrap() {
                Event::ChannelOpen(id,_)=>assert!(browser.bind_channel(id,TIMING_LIFETIME_MS).is_some()),
                Event::Closed|Event::ChannelClose(_)=>panic!("worker closed before the selected event"),
                _=>{}
            }
        }
    }
}

#[test]
fn attached_transceiver_publishes_the_negotiated_senders_relative_clock() {
    trial(async |ctx, browser| {
        ctx.ready(browser).await;
        let status = ctx.running().observation.clone();
        let station = ctx.engine.as_ref().unwrap();
        let gate = station.gate.lock().unwrap().clone().unwrap();
        assert!(
            observe_sender_rate(browser, ctx.mid, &status, ctx.key, Some(&gate))
                .await
                .is_none()
        );
    });
}

#[test]
fn restart_ignores_control_opus_and_sender_reports_selected_on_the_retired_transport() {
    for checkpoint in [
        Checkpoint::ControlMessage,
        Checkpoint::RtpPacket,
        Checkpoint::SenderFeedback,
    ] {
        trial(async |ctx, browser| {
            let control = ctx.ready(browser).await;
            let resume = if matches!(checkpoint, Checkpoint::SenderFeedback) {
                let status = ctx.running().observation.clone();
                let release = observe_sender_rate(browser, ctx.mid, &status, ctx.key, None)
                    .await
                    .unwrap();
                assert!(status.lock().unwrap().sender_rate.is_some());
                release
            } else {
                let opus = matches!(checkpoint, Checkpoint::RtpPacket);
                let (held, release) = pause_transport_at(ctx.key, checkpoint);
                queue_old_media(browser, ctx.mid, ctx.key, opus).await;
                selected(browser, held).await;
                release
            };
            assert_eq!(ctx.restart(browser, resume).await, control);
        });
    }
}

#[test]
fn transport_is_inactive_after_the_last_station_owner_is_dropped() {
    let now = Instant::now();
    let until = now + SETUP_LIFETIME;
    let key = session_key();
    let station: Arc<dyn Station> = Arc::new(TrialStation::default());
    let (_, _, offer, _) = audio_offer(webrtc::transport(now), webrtc::Direction::SendRecv, None);
    let (owner, authorization) = watch::channel(Authorization {
        until,
        ice_generation: key.ice_generation,
    });
    let opus = Arc::new(test_provider());
    let (_, observation) = test_playout(&opus);
    let start = Start {
        key,
        station: Arc::downgrade(&station),
        station_generation: 42,
        revoked: Arc::default(),
        revision: "fixture".into(),
        listen_address: "127.0.0.1".parse().unwrap(),
        turn: None,
        opus,
        direction: Direction::Transceive,
        jitter: None,
        authorization,
        binding: Id::from_u128(42),
        epochs: Arc::default(),
        observation,
        commands: mpsc::channel(1).1,
        receipts: mpsc::channel(1).0,
        closed: Arc::default(),
        media_closed: Arc::default(),
        progress: Arc::default(),
        restart_basis: IceRestartBasis::from_offer(&offer).unwrap(),
    };

    assert!(start.active_at(now, until));
    assert!(matches!(start.channel_end(key, until), MediaEnd::PeerClose));
    assert!(matches!(start.channel_end(key, now), MediaEnd::Retired));
    // Restart publishes the next generation before it fences the old gate.
    let mut next = key;
    next.ice_generation += 1;
    owner.send_replace(Authorization {
        until,
        ice_generation: next.ice_generation,
    });
    assert!(matches!(start.channel_end(key, until), MediaEnd::Retired));
    assert!(matches!(
        start.channel_end(next, until),
        MediaEnd::PeerClose
    ));
    start.media_closed.store(true, Ordering::Release);
    assert!(matches!(start.channel_end(next, until), MediaEnd::Retired));
    drop(station);
    assert!(!start.active_at(now, until));
}

/// Reuse the points at which the controller tests paused the owner before
/// or after blocking station admission and while an audio tick was selected.
#[test]
fn a_removed_station_or_media_grant_cannot_complete_a_selected_turn() {
    for (checkpoint, expected) in [
        (Checkpoint::StationOwner, 3),
        (Checkpoint::StationAdmission, 4),
        (Checkpoint::AdmissionResult, 4),
        (Checkpoint::PacedRoute, 5),
        (Checkpoint::PacedEndpoint, READY),
    ] {
        trial(async |ctx, browser| {
            let (held, resume) = pause_transport_at(ctx.key, checkpoint);
            selected(browser, held).await;
            let running = &ctx.sessions.running[&ctx.key.session];
            let initial = running.progress.load(Ordering::Acquire);
            assert_eq!(initial, expected);
            match initial {
                3 => {
                    drop(ctx.engine.take().unwrap());
                }
                4 => {
                    running.media_closed.store(true, Ordering::Release);
                }
                5 => {
                    drop(
                        ctx.engine
                            .as_ref()
                            .unwrap()
                            .route
                            .lock()
                            .unwrap()
                            .take()
                            .unwrap(),
                    );
                }
                READY => {
                    ctx.engine
                        .as_ref()
                        .unwrap()
                        .revoked
                        .store(true, Ordering::Release);
                }
                other => panic!("unexpected admission progress {other}"),
            }
            resume.send(()).unwrap();
            running.commands.closed().await;
            assert_eq!(running.progress.load(Ordering::Acquire), initial);
        });
    }
}

#[test]
fn revocation_while_admission_is_pending_cannot_publish_a_route() {
    trial(async |ctx, browser| {
        let (held, resume) = pause_transport_at(ctx.key, Checkpoint::StationAdmission);
        selected(browser, held).await;
        ctx.engine
            .as_ref()
            .unwrap()
            .revoked
            .store(true, Ordering::Release);
        resume.send(()).unwrap();
        let running = ctx.running();
        running.commands.closed().await;
        assert_eq!(running.progress.load(Ordering::Acquire), 4);
    });
}

#[test]
fn controller_inhibit_discards_a_selected_sender_report() {
    trial(async |ctx, browser| {
        ctx.ready(browser).await;
        let status = ctx.running().observation.clone();
        let resume = observe_sender_rate(browser, ctx.mid, &status, ctx.key, None)
            .await
            .unwrap();
        let previous = status.lock().unwrap().sender_rate;
        assert!(previous.is_some());
        ctx.engine
            .as_ref()
            .unwrap()
            .revoked
            .store(true, Ordering::Release);
        resume.send(()).unwrap();
        ctx.running().commands.closed().await;
        assert!(matches!(
            ctx.sessions.approve(
                &BrowserPrincipal(session_key().port),
                ctx.key.port,
                Direction::Transceive,
                "fixture",
                42,
                Instant::now()
            ),
            Err(Fault::Unavailable)
        ));
        assert_eq!(status.lock().unwrap().sender_rate, previous);
    });
}

#[test]
fn authorization_expiry_during_station_admission_releases_its_transport() {
    trial_for(Duration::from_secs(3), async |ctx, browser| {
        let until = ctx.running().authorization.borrow().until;
        let (held, resume) = pause_transport_at(ctx.key, Checkpoint::StationAdmission);
        selected(browser, held).await;
        tokio::time::sleep_until(until.into()).await;
        resume.send(()).unwrap();
        ctx.running().commands.closed().await;
        assert!(ctx.engine.as_ref().unwrap().route.lock().unwrap().is_none());
    });
}

#[test]
fn restart_during_station_admission_or_pacing_attaches_only_the_new_generation() {
    for checkpoint in [Checkpoint::StationAdmission, Checkpoint::PacedRoute] {
        trial(async |ctx, browser| {
            let (held, resume) = pause_transport_at(ctx.key, checkpoint);
            selected(browser, held).await;
            assert!(
                matches!(ctx.sessions.next_receipt(),Some(Receipt::CandidateAccepted(k)) if k.offer==ctx.key)
            );
            ctx.restart(browser, resume).await;
        });
    }
}

#[test]
fn deferred_endpoint_waits_for_station_confirmation_and_available_receipt_capacity() {
    trial(async |ctx, browser| {
        let engine = ctx.engine.as_ref().unwrap();
        engine.deferred.store(true, Ordering::Release);
        let (held, resume) = pause_transport_at(ctx.key, Checkpoint::PacedRoute);
        selected(browser, held).await;
        assert_eq!(ctx.running().progress.load(Ordering::Acquire), 5);
        resume.send(()).unwrap();
        assert!(
            matches!(ctx.sessions.next_receipt(),Some(Receipt::CandidateAccepted(k)) if k.offer==ctx.key)
        );
        let capacity = ctx.running().receipts.max_capacity();
        for sequence in 1..=capacity {
            assert_eq!(
                ctx.sessions.candidate(CandidateWork {
                    key: CandidateKey {
                        offer: ctx.key,
                        sequence
                    },
                    contents: None
                }),
                Ok(true)
            );
        }
        while ctx.running().receipts.len() != capacity {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let (_, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
        let endpoint =
            Endpoint::for_playout_test(Arc::new(SourceClock::new(Instant::now())), egress);
        let admitted = endpoint.admitted.clone();
        admitted.store(false, Ordering::Release);
        engine
            .route
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .try_send(endpoint)
            .unwrap();
        for expected in [false, true] {
            admitted.store(expected, Ordering::Release);
            // Observe a complete pacing turn with the endpoint in this state.
            for _ in 0..2 {
                let (held, release) = pause_transport_at(ctx.key, Checkpoint::PacedRoute);
                selected(browser, held).await;
                release.send(()).unwrap();
            }
            assert_eq!(ctx.running().progress.load(Ordering::Acquire), 5);
            assert_eq!(ctx.running().receipts.len(), capacity);
        }
        for sequence in 1..=capacity {
            assert!(
                matches!(ctx.sessions.next_receipt(),Some(Receipt::CandidateAccepted(k)) if k.offer==ctx.key && k.sequence==sequence)
            );
        }
        ctx.ready(browser).await;
    });
}

async fn require_station_transport_closed(sessions: &mut Sessions, key: WorkKey, wait: Duration) {
    tokio::time::timeout(wait, async {
        loop {
            match sessions.next_receipt() {
                Some(Receipt::CandidateAccepted(candidate)) => assert_eq!(candidate.offer, key),
                Some(Receipt::Closed(closed)) => {
                    assert_eq!(closed, key);
                    break;
                }
                Some(_) => panic!("the revoked station route must not announce another attachment"),
                None => tokio::time::sleep(Duration::from_millis(2)).await,
            }
        }
    })
    .await
    .expect("the native worker must release the retired station transport");
}

#[test]
fn suspended_browser_loses_its_attached_route_before_authorization_expires() {
    trial(async |ctx, browser| {
        ctx.ready(browser).await;
        // A suspended browser stops answering ICE checks without sending
        // a DTLS close or resetting either data channel. Keep its UDP
        // socket bound and its authorization current for the real timer.
        let until = Instant::now() + AUTHORIZATION_LIFETIME;
        let key = ctx.key;
        ctx.sessions.renew(key, until).unwrap();
        require_station_transport_closed(&mut ctx.sessions, key, Duration::from_secs(35)).await;
        assert!(Instant::now() < until);
        assert_eq!(ctx.sessions.renew(key, until), Err(Fault::Gone));
        assert!(browser.connection_state().secure_connected());
    });
}

#[test]
fn closing_live_control_retires_station_and_notifies_the_peer() {
    trial(async |ctx, browser| {
        let control = ctx.ready(browser).await;
        let key = ctx.key;
        let status = ctx.running().observation.clone();
        // Keep the real grant, leased Opus and sender feedback running up to the reset.
        let resume = observe_sender_rate(browser, ctx.mid, &status, key, None)
            .await
            .unwrap();
        assert!(status.lock().unwrap().sender_rate.is_some());
        let station = ctx.engine.as_ref().unwrap();
        let gate = station.gate.lock().unwrap().clone().unwrap();
        assert_eq!(gate.hard_stop.load(Ordering::Acquire), 0);
        assert!(browser.connection_state().secure_connected());
        let wait = Duration::from_secs(5);
        let until = ctx.running().authorization.borrow().until;
        assert!(Instant::now() + wait < until);

        browser.close_channel(control);
        resume.send(()).unwrap();
        // ChannelClose can be entirely local. Keep driving the browser without
        // closing its RTC and require a peer-visible transport shutdown too.
        let peer = tokio::time::timeout(wait, async {
            loop {
                if matches!(browser.next_event().await.unwrap(), Event::Closed) {
                    break;
                }
            }
        });
        let ((), observed) = tokio::join!(
            require_station_transport_closed(&mut ctx.sessions, key, wait),
            peer
        );
        observed.expect("station retired without notifying the connected browser");
        assert!(!browser.connection_state().secure_connected());
        assert!(Instant::now() < until);
        assert_eq!(ctx.sessions.renew(key, until), Err(Fault::Gone));
    });
}

#[test]
fn local_channel_reset_does_not_hide_transport_shutdown() {
    trial(async |ctx, browser| {
        let control = ctx.ready(browser).await;
        let until = ctx.running().authorization.borrow().until;
        // Leave the local ChannelClose queued. Its delivery must not end the
        // drain before the peer can receive the transport shutdown.
        browser.close_channel(control);
        tokio::time::timeout(Duration::from_millis(250), browser.drain_close())
            .await
            .expect("local shutdown must not wait for the peer")
            .unwrap();
        let wait = Duration::from_secs(5);
        require_station_transport_closed(&mut ctx.sessions, ctx.key, wait).await;
        assert!(Instant::now() < until);
    });
}
