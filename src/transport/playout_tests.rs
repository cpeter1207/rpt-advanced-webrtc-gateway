//! Source timing, interrupted leases and real Opus playout over loopback.
use super::*;
use rptadv_endpoint_audio::{AudioSpan, LinkAudioQueue, source_clock::SourceClock};
use webrtc::{
    ChannelConfig, Reliability, Rtc, SdpPendingOffer, channel::Control, opus::PACKET_FRAMES,
};
const FRAMES: usize = PACKET_FRAMES as usize;
const LOCAL: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
thread_local! {
    pub(super) static BEFORE_OPUS_ENCODE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    pub(super) static BEFORE_RTP_HANDOFF: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn audio_offer(
    mut browser: Rtc,
    direction: webrtc::Direction,
    additional_track: Option<webrtc::Direction>,
) -> (Rtc, Mid, SdpOffer, SdpPendingOffer) {
    let mut change = browser.sdp_api();
    let mid = change.add_media(MediaKind::Audio, direction, None, None, None);
    if let Some(direction) = additional_track {
        change.add_media(MediaKind::Audio, direction, None, None, None);
    }
    change.add_channel_with_config(ChannelConfig {
        label: "control".into(),
        protocol: webrtc::CHANNEL_PROTOCOL.into(),
        ordered: true,
        reliability: Reliability::Reliable,
        negotiated: None,
    });
    let (offer, pending) = change.apply().unwrap();
    (browser, mid, offer, pending)
}

pub(super) async fn connected_audio() -> (UdpDriver, UdpDriver, Mid) {
    connected_audio_with(webrtc::transport(Instant::now())).await
}

pub(super) async fn connected_audio_with(browser: Rtc) -> (UdpDriver, UdpDriver, Mid) {
    let (mut browser, mid, offer, pending) =
        audio_offer(browser, webrtc::Direction::SendRecv, None);
    let (station, answer) = webrtc::accept_offer(Instant::now(), offer).unwrap();
    browser.sdp_api().accept_answer(pending, answer).unwrap();
    let socket = || UdpSocket::bind(("127.0.0.1", 0));
    let mut browser = UdpDriver::new(browser, socket().await.unwrap()).unwrap();
    let mut station = UdpDriver::new(station, socket().await.unwrap()).unwrap();
    browser.add_remote_candidate(station.candidate()).unwrap();
    station.add_remote_candidate(browser.candidate()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                event = browser.next_event() => { event.unwrap(); }
                event = station.next_event() => {
                    if let Event::ChannelOpen(id, _) = event.unwrap() {
                        assert_eq!(station.bind_channel(id, TIMING_LIFETIME_MS), Some(ChannelKind::Control));
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("establish the authorized transport's anchor channel");
    (station, browser, mid)
}

pub(super) fn test_provider() -> OpusProvider {
    match std::env::var_os("RPTADV_TEST_WEBRTC_OPUS") {
        Some(path) => OpusProvider::load_from(Path::new(&path)),
        None => OpusProvider::load(),
    }
    .unwrap()
}

pub(super) fn test_playout(
    provider: &OpusProvider,
) -> (playout::Playout, Arc<Mutex<WebRtcObservation>>) {
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        port: "00000000-0000-4000-8000-000000000002".parse().unwrap(),
        ice_generation: 1,
    };
    let binding = "00000000-0000-4000-8000-000000000003".parse().unwrap();
    let observation = Arc::new(Mutex::new(WebRtcObservation {
        binding,
        connection_generation: key.ice_generation,
        transceive: false,
        graph_generation: 4,
        anchor: None,
        codec_input: None,
        decoded: None,
        sender_rate: None,
        receiver_quality: Vec::new(),
    }));
    let playout =
        playout::Playout::new(provider, key, binding, Arc::default(), observation.clone()).unwrap();
    (playout, observation)
}

async fn check_resume(partial: usize, expected_packets: usize) {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let decoder = provider.decoder(provider.encoder_bytes()).unwrap();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(3 * FRAMES, 4).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    // The first source turn is old enough to drain when its queue empties, but still fresh.
    let span = AudioSpan {
        generation: 4,
        burst: 5,
        source_start: 96_000,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns() - 90_000_000),
    };
    let count = FRAMES + partial;
    let pcm: Vec<_> = (0..count).map(|i| (i as f32 * 0.13).sin() * 0.2).collect();
    assert_eq!(source.write(span, &pcm), 0);
    playout
        .send(&mut endpoint, &mut station, track)
        .expect("first full packet");
    let first = observation
        .lock()
        .unwrap()
        .anchor
        .clone()
        .expect("initial anchor");
    // Exactly one empty-queue turn before fresh PCM arrives. With 800 extra samples
    // the finite flush spans two 960-tick packets because of the Opus lookahead.
    playout
        .send(&mut endpoint, &mut station, track)
        .expect("idle drain");
    let resumed = AudioSpan {
        source_start: span.source_start + count as u64,
        born_ns: Some(clock.now_ns()),
        ..span
    };
    assert_eq!(source.write(resumed, &pcm[..FRAMES]), 0);
    for _ in 0..3 {
        playout
            .send(&mut endpoint, &mut station, track)
            .expect("resume after one idle turn");
        if observation
            .lock()
            .unwrap()
            .anchor
            .as_ref()
            .is_some_and(|a| a.source_sample.0 == resumed.source_start)
        {
            break;
        }
    }
    let current = observation
        .lock()
        .unwrap()
        .anchor
        .clone()
        .expect("resumed anchor");
    assert_eq!(current.source_sample.0, resumed.source_start);
    assert_eq!(current.time_ns.map(|t| t.0), resumed.born_ns);
    assert!(current.epoch.0 > first.epoch.0);
    assert_eq!(current.source_generation, first.source_generation);
    assert_eq!(current.binding, first.binding);
    assert_eq!(current.ssrc, first.ssrc);

    let mut packets = Vec::new();
    let mut anchors = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while packets.len() < expected_packets || anchors.len() < 2 {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => match event.unwrap() {
                    Event::RtpPacket(packet) => {
                        assert_eq!(*packet.header.ssrc, current.ssrc);
                        assert_eq!(packet.header.payload_type, track.1);
                        assert_eq!(decoder.inspect(&packet.payload).unwrap().frames, PACKET_FRAMES);
                        packets.push((*packet.seq_no, packet.time.numer()));
                    }
                    Event::ChannelData(data) => {
                        let Some(Control::Anchor { reference }) = Control::decode(&data.data) else {
                            panic!("expected the Product anchor on the control channel");
                        };
                        anchors.push(reference);
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("all finite Opus packets and both anchors reached the receiving peer");
    assert_eq!(anchors, [first.clone(), current.clone()]);
    assert_eq!(packets.len(), expected_packets);
    for pair in packets.windows(2) {
        assert_eq!(
            pair[1],
            (pair[0].0 + 1, pair[0].1 + u64::from(PACKET_FRAMES))
        );
    }
    assert_eq!(first.source_sample.0, span.source_start);
    let lookahead = first.rtp_timestamp.0 - packets[0].1;
    assert!(lookahead > 0 && lookahead < u64::from(PACKET_FRAMES));
    assert_eq!(
        current.rtp_timestamp.0,
        packets.last().unwrap().1 + lookahead
    );
}

#[tokio::test]
async fn idle_full_opus_tail_resumes_at_a_new_wire_anchor() {
    check_resume(0, 3).await;
}

#[tokio::test]
async fn idle_partial_opus_tail_resumes_at_a_new_wire_anchor() {
    check_resume(800, 4).await;
}

#[tokio::test]
async fn expired_opus_tail_is_skipped_before_a_short_burst_and_fresh_anchor() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let mut decoder = provider.decoder(provider.encoder_bytes()).unwrap();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let mut send = || playout.send(&mut endpoint, &mut station, track).unwrap();
    let first = AudioSpan {
        generation: 4,
        burst: 1,
        source_start: 96_000,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns()),
    };
    assert_eq!(source.write(first, &[0.0; FRAMES]), 0);
    send();
    let anchor = || observation.lock().unwrap().anchor.clone();
    let initial = anchor().unwrap();

    // The next service turn is past the 200 ms freshness bound of the packet end.
    tokio::time::sleep(Duration::from_millis(250)).await;
    send();
    assert!(anchor().is_none());

    // Just half a frame of current audio, old enough for a regular idle flush.
    let short = AudioSpan {
        burst: 2,
        source_start: first.source_start + 8_160,
        born_ns: Some(clock.now_ns() - 80_000_000),
        ..first
    };
    let tone: Vec<_> = (0..FRAMES / 2)
        .map(|i| (i as f32 * 0.16).sin() * 0.3)
        .collect();
    assert_eq!(source.write(short, &tone), 0);
    send();
    if let Some(reported) = anchor() {
        assert!(reported.epoch.0 > initial.epoch.0);
        assert_eq!(reported.source_sample.0, short.source_start);
    }

    let resumed = AudioSpan {
        burst: 3,
        source_start: short.source_start + 4 * FRAMES as u64,
        born_ns: Some(clock.now_ns()),
        ..short
    };
    assert_eq!(source.write(resumed, &[0.0; FRAMES]), 0);
    send();
    let current = anchor().unwrap();
    assert!(current.epoch.0 > initial.epoch.0);
    assert_eq!(current.source_sample.0, resumed.source_start);

    let mut packets = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while packets.len() < 3 {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => if let Event::RtpPacket(packet) = event.unwrap() {
                    assert_eq!(*packet.header.ssrc, current.ssrc);
                    let mut pcm = [0.0; FRAMES];
                    let mut spans = [webrtc::opus::DecodeSpan::default(); 48];
                    let decoded = decoder.decode(&packet.payload, &mut pcm, &mut spans).unwrap();
                    assert_eq!(decoded.frames, FRAMES);
                    if packets.len() == 1 {
                        assert!(pcm.iter().any(|v| v.abs() > 0.01), "short burst was silent");
                    }
                    packets.push((*packet.seq_no, packet.time.numer()));
                }
            }
        }
    })
    .await
    .expect("the receiver got the three fresh packets");

    let (sequence, start) = packets[0];
    assert_eq!(
        packets[1],
        (
            sequence + 1,
            start + short.source_start - first.source_start
        )
    );
    assert_eq!(
        packets[2],
        (
            sequence + 2,
            start + resumed.source_start - first.source_start
        )
    );
    assert_eq!(
        current.rtp_timestamp.0 - packets[2].1,
        initial.rtp_timestamp.0 - start
    );
}

#[tokio::test]
async fn a_source_gap_discards_a_partial_frame_and_starts_a_new_wire_anchor() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(3 * FRAMES, 4).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let span = AudioSpan {
        generation: 4,
        burst: 7,
        source_start: 96_000,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns()),
    };
    assert_eq!(source.write(span, &[0.1; FRAMES]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let first = observation.lock().unwrap().anchor.clone().unwrap();
    assert_eq!(first.source_sample.0, span.source_start);

    let partial = AudioSpan {
        source_start: span.source_start + FRAMES as u64,
        born_ns: Some(clock.now_ns()),
        ..span
    };
    assert_eq!(source.write(partial, &[0.8; FRAMES / 2]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert_eq!(observation.lock().unwrap().anchor.as_ref(), Some(&first));

    let resumed = AudioSpan {
        source_start: partial.source_start + (FRAMES / 2) as u64 + 32,
        born_ns: Some(clock.now_ns()),
        ..span
    };
    assert_eq!(source.write(resumed, &[0.2; FRAMES]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let second = observation.lock().unwrap().anchor.clone().unwrap();
    assert_eq!(second.source_sample.0, resumed.source_start);
    assert_eq!(second.time_ns.map(|time| time.0), resumed.born_ns);
    assert_eq!(second.ssrc, first.ssrc);
    assert!(second.epoch.0 > first.epoch.0);

    let mut anchors = Vec::new();
    let mut packets = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while anchors.len() < 2 || packets.len() < 2 {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => match event.unwrap() {
                    Event::RtpPacket(packet) => {
                        assert_eq!(*packet.header.ssrc, second.ssrc);
                        packets.push((*packet.seq_no, packet.time.numer()));
                    }
                    Event::ChannelData(data) => {
                        let Some(Control::Anchor { reference }) = Control::decode(&data.data) else {
                            panic!("expected an Opus playout anchor");
                        };
                        anchors.push(reference);
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("both Opus packets and their anchors reached the browser");
    assert_eq!(anchors, [first, second]);
    assert_eq!(packets[1].0, packets[0].0 + 1);
    assert!(packets[1].1 >= packets[0].1 + u64::from(PACKET_FRAMES));
}

#[tokio::test]
async fn retired_playout_endpoint_discards_retained_and_queued_audio() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let first = AudioSpan {
        generation: 4,
        burst: 5,
        source_start: 96_000,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns() - 90_000_000),
    };
    let pcm = [0.2; FRAMES];
    assert_eq!(source.write(first, &pcm), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let expected = observation.lock().unwrap().anchor.clone().unwrap();

    // Retire while the encoder still has trailing samples from that endpoint.
    endpoint.admitted.store(false, Ordering::Release);
    assert!(!endpoint.admitted());
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let queued = AudioSpan {
        source_start: first.source_start + FRAMES as u64,
        born_ns: Some(clock.now_ns()),
        ..first
    };
    assert_eq!(source.write(queued, &pcm), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert!(endpoint.egress.peek_span().is_none());
    assert!(observation.lock().unwrap().anchor.is_none());

    let mut packets = 0;
    let mut anchors = 0;
    tokio::time::timeout(Duration::from_secs(5), async {
        while packets == 0 || anchors == 0 {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => match event.unwrap() {
                    Event::RtpPacket(packet) => {
                        assert_eq!(*packet.header.ssrc, expected.ssrc);
                        packets += 1;
                    }
                    Event::ChannelData(data) => {
                        assert_eq!(
                            Control::decode(&data.data),
                            Some(Control::Anchor { reference: expected.clone() })
                        );
                        anchors += 1;
                    }
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("the browser received the packet and anchor sent while admitted");
    assert_eq!((packets, anchors), (1, 1));

    let after_retirement = tokio::time::timeout(Duration::from_millis(60), async {
        loop {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => {
                    if matches!(event.unwrap(), Event::RtpPacket(_) | Event::ChannelData(_)) {
                        break;
                    }
                }
            }
        }
    })
    .await;
    assert!(after_retirement.is_err());
}

#[tokio::test]
async fn hot_station_mix_keeps_both_tones_below_clip_and_a_fresh_solo_run_at_unity() {
    const PACKETS: usize = 22; // Warm the 400 ms meter window and cover the final codec lookahead.
    const VOICE: f64 = 0.9375;
    const TELEMETRY: f64 = 0.5;
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let mut decoder = provider.decoder(provider.encoder_bytes()).unwrap();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::default());
    let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let mut previous_wire = None;
    let mut previous_anchor = None;
    let mut next_source = 96_000;
    let mut pcm = [0.0; FRAMES];
    let mut decoded = [0.0; FRAMES];
    let mut spans = [webrtc::opus::DecodeSpan::default(); 48];

    for hot in [true, false] {
        // A physical reopen retains the native sample position and creates a fresh media epoch.
        clock.restart();
        let run_start = next_source;
        let telemetry = if hot { TELEMETRY } else { 0.0 };
        for (index, value) in pcm.iter_mut().enumerate() {
            let phase = std::f64::consts::TAU * index as f64 / 48_000.0;
            *value = (VOICE * (1000.0 * phase).cos() + telemetry * (1500.0 * phase).cos()) as f32;
        }
        let mut saw_solo_rms = false;
        for index in 0..PACKETS {
            let span = AudioSpan {
                generation: 4,
                burst: 1,
                stream: clock.stream(),
                source_start: next_source,
                born_ns: Some(clock.now_ns()),
            };
            assert_eq!(source.write(span, &pcm), 0);
            playout.send(&mut endpoint, &mut station, track).unwrap();
            let packet = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    tokio::select! {
                        event = station.next_event() => { event.unwrap(); }
                        event = browser.next_event() => {
                            if let Event::RtpPacket(packet) = event.unwrap() { break packet; }
                        }
                    }
                }
            })
            .await
            .expect("the receiving peer got this Opus packet");
            assert_eq!(packet.header.payload_type, track.1);
            assert_eq!(
                decoder
                    .decode(&packet.payload, &mut decoded, &mut spans)
                    .unwrap()
                    .frames,
                FRAMES
            );
            let wire = (*packet.seq_no, packet.time.numer());
            if let Some((sequence, timestamp)) = previous_wire {
                assert_eq!(wire, (sequence + 1, timestamp + u64::from(PACKET_FRAMES)));
            }
            previous_wire = Some(wire);
            let status = observation.lock().unwrap();
            if index == 0 {
                let anchor = status.anchor.as_ref().unwrap();
                assert_eq!(anchor.ssrc, *packet.header.ssrc);
                assert_eq!(anchor.source_generation.0, clock.stream());
                assert_eq!(anchor.source_sample.0, run_start);
                let lead = anchor.rtp_timestamp.0 - wire.1;
                assert!((1..u64::from(PACKET_FRAMES)).contains(&lead));
                if let Some((previous_epoch, previous_lead)) = previous_anchor {
                    assert!(anchor.epoch.0 > previous_epoch);
                    assert_eq!(lead, previous_lead);
                }
                previous_anchor = Some((anchor.epoch.0, lead));
            }
            if !hot
                && let Some(reading) = status.codec_input
                && let Some(rms) = reading.rms_dbfs
            {
                let expected = 20.0 * (VOICE / 2.0_f64.sqrt()).log10();
                assert!(
                    (rms - expected).abs() < 0.01,
                    "solo RMS {rms} dBFS, expected {expected}"
                );
                saw_solo_rms = true;
            }
            next_source += u64::from(PACKET_FRAMES);
        }
        let reading = observation.lock().unwrap().codec_input.unwrap();
        assert_eq!(
            reading.quality,
            rptadv_endpoint_audio::status_meter::Quality::Valid
        );
        assert_eq!(reading.valid_samples, 19_200);
        assert_eq!(reading.source_generation, clock.stream());
        assert!(reading.end_sample > run_start && reading.end_sample <= next_source);
        assert_eq!(
            reading.clipped_samples, 0,
            "over-range samples reached the Opus encoder input"
        );
        let peak = reading.peak_dbfs.unwrap();
        if hot {
            assert!(peak < 0.0);
            // A flat-topped signal changes the ratio between its RMS and its peak.
            let expected = 20.0
                * (((VOICE * VOICE + TELEMETRY * TELEMETRY) / 2.0).sqrt() / (VOICE + TELEMETRY))
                    .log10();
            assert!((reading.rms_dbfs.unwrap() - peak - expected).abs() < 0.1);
            for hz in [1000.0, 1500.0] {
                let (mut re, mut im) = (0.0, 0.0);
                for (i, sample) in decoded.iter().enumerate() {
                    let phase = std::f64::consts::TAU * hz * i as f64 / 48_000.0;
                    re += f64::from(*sample) * phase.cos();
                    im += f64::from(*sample) * phase.sin();
                }
                assert!(
                    2.0 * re.hypot(im) / FRAMES as f64 > 0.1,
                    "{hz} Hz missing from received Opus"
                );
            }
        } else {
            assert!(saw_solo_rms);
            assert!((peak - 20.0 * VOICE.log10()).abs() < 0.01);
        }
    }
}

#[tokio::test]
async fn playout_delivers_the_current_burst_anchor_after_the_control_queue_drains() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now()));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let mut anchors = Vec::new();
    let mut bytes = 0;
    let mut cadence = tokio::time::interval(Duration::from_millis(20));

    // The station continues to produce new bursts while the browser is stalled.
    for burst in 1..=24 {
        cadence.tick().await;
        let span = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst,
            source_start: 96_000 + (burst - 1) * FRAMES as u64,
            born_ns: Some(clock.now_ns()),
        };
        assert_eq!(source.write(span, &[0.1; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let reference = observation.lock().unwrap().anchor.clone().unwrap();
        assert_eq!(reference.source_sample.0, span.source_start);
        let anchor = Control::Anchor { reference };
        bytes += anchor.encode().unwrap().len();
        anchors.push(anchor);
    }
    let current = anchors.last().unwrap();
    assert!(bytes - current.encode().unwrap().len() > 4096);

    let mut delivered = Vec::new();
    let mut retry = tokio::time::interval(Duration::from_millis(5));
    tokio::time::timeout(Duration::from_secs(5), async {
        while delivered.last() != Some(current) {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => match event.unwrap() {
                    Event::ChannelData(data) => delivered.push(Control::decode(&data.data).unwrap()),
                    Event::Closed | Event::ChannelClose(_) => panic!("the established session closed"),
                    _ => {}
                },
                _ = retry.tick() => playout.send(&mut endpoint, &mut station, track).unwrap(),
            }
        }
    }).await.expect("resume delivery of the current burst anchor");

    // Already queued anchors retain their order. The pending update follows the latest burst.
    assert!(delivered.len() > 1 && delivered.len() < anchors.len());
    let (latest, prefix) = delivered.split_last().unwrap();
    assert_eq!(prefix, &anchors[..prefix.len()]);
    assert_eq!(latest, current);
}

#[tokio::test]
async fn ready_retries_when_the_reliable_control_channel_is_full() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let (mut playout, observation) = test_playout(&test_provider());
    let clock = Arc::new(SourceClock::new(Instant::now()));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
    let span = AudioSpan {
        stream: clock.stream(),
        generation: 4,
        burst: 1,
        source_start: 96_000,
        born_ns: Some(clock.now_ns()),
    };
    assert_eq!(source.write(span, &[0.1; FRAMES]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    let reference = observation.lock().unwrap().anchor.clone().unwrap();
    let binding = reference.binding.parse().unwrap();
    let bytes = Control::Anchor { reference }.encode().unwrap();
    for _ in 0..32 {
        if !station
            .write_channel(
                ChannelKind::Control,
                false,
                &bytes,
                4096,
                4096 + bytes.len(),
            )
            .unwrap()
        {
            break;
        }
    }

    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000053".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 2,
    };
    let frame = ready(binding, key).unwrap();
    let expected = Control::decode(&frame).unwrap();
    let (outbox, mut receipts) = mpsc::channel(1);
    assert_eq!(publish_ready(&mut station, &outbox, key, &frame), Ok(false));
    assert!(matches!(
        receipts.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    let mut queued = false;
    let mut cadence = tokio::time::interval(Duration::from_millis(5));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => match event.unwrap() {
                    Event::ChannelData(data) if Control::decode(&data.data) == Some(expected.clone()) => {
                        assert!(queued);
                        break;
                    }
                    Event::Closed | Event::ChannelClose(_) => panic!("Ready must retry on the same association"),
                    _ => {}
                },
                _ = cadence.tick(), if !queued => {
                    queued = publish_ready(&mut station, &outbox, key, &frame).unwrap();
                }
            }
        }
    }).await.expect("Ready follows the already-queued controls");
    assert!(matches!(receipts.try_recv(), Ok(Receipt::Attached(actual)) if actual == key));
    assert!(matches!(
        receipts.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    drop(receipts);
    assert_eq!(publish_ready(&mut station, &outbox, key, &frame), Err(()));
}

#[tokio::test]
async fn graph_and_burst_changes_start_new_frames_on_the_negotiated_track() {
    let (mut station, mut browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now()));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let mut cursor = 96_000;
    let mut write = |generation, burst, count, skipped| {
        cursor += skipped;
        let span = AudioSpan {
            generation,
            burst,
            source_start: cursor,
            stream: clock.stream(),
            born_ns: Some(clock.now_ns()),
        };
        assert_eq!(source.write(span, &[0.2; FRAMES][..count]), 0);
        cursor += count as u64;
        span
    };
    let mut send = || playout.send(&mut endpoint, &mut station, track).unwrap();
    let anchor = || observation.lock().unwrap().anchor.clone();

    // A partial frame from the preceding graph or burst must not prefix its successor.
    write(4, 7, FRAMES / 2, 0);
    let graph = write(5, 7, FRAMES, 0);
    observation.lock().unwrap().graph_generation = graph.generation;
    send();
    let first = anchor().unwrap();
    assert_eq!(first.source_sample.0, graph.source_start);
    write(5, 7, FRAMES / 2, 0);
    let burst = write(5, 8, FRAMES, 0);
    send();
    let second = anchor().unwrap();
    assert_eq!(second.source_sample.0, burst.source_start);
    assert_eq!(second.ssrc, first.ssrc);
    assert!(second.epoch.0 > first.epoch.0);

    // Audio advances before the status reader adopts the new graph generation.
    let next = write(6, 8, FRAMES, 0);
    send();
    assert!(anchor().is_none());
    observation.lock().unwrap().graph_generation = next.generation;
    let resumed = write(6, 8, FRAMES, FRAMES as u64);
    send();
    let last = anchor().unwrap();
    assert_eq!(last.source_sample.0, resumed.source_start);
    assert_eq!(last.ssrc, first.ssrc);
    assert!(last.epoch.0 > second.epoch.0);

    let mut packets = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while packets.len() < 4 {
            tokio::select! {
                event = station.next_event() => { event.unwrap(); }
                event = browser.next_event() => if let Event::RtpPacket(packet) = event.unwrap() {
                    assert_eq!(*packet.header.ssrc, first.ssrc);
                    packets.push(*packet.seq_no);
                }
            }
        }
    })
    .await
    .expect("the browser receives audio from all four runs");
    assert!(packets.windows(2).all(|pair| pair[1] == pair[0] + 1));
}

#[tokio::test]
async fn playout_meter_waits_for_current_graph_and_source_samples() {
    let (mut station, _browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now()));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(FRAMES, 1).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
    let mut cursor = 96_000;
    let mut previous_epoch = None;

    // First switch only the RTP run, with consecutive PCM on the same
    // graph and source. Then switch the graph and finally the source clock.
    for (run, (generation, burst)) in [(4, 1), (4, 2), (5, 2), (5, 2)].into_iter().enumerate() {
        if run == 3 {
            clock.restart();
        }
        let start = cursor;
        observation.lock().unwrap().graph_generation = generation;
        for packet in 0..3 {
            let span = AudioSpan {
                generation,
                burst,
                source_start: cursor,
                stream: clock.stream(),
                born_ns: Some(clock.now_ns()),
            };
            assert_eq!(source.write(span, &[0.2; FRAMES]), 0);
            playout.send(&mut endpoint, &mut station, track).unwrap();
            cursor += FRAMES as u64;
            let observed = observation.lock().unwrap();
            if packet == 0 {
                assert!(observed.anchor.is_some());
                assert!(observed.codec_input.is_none());
            }
        }
        let reading = observation.lock().unwrap().codec_input.unwrap();
        assert_eq!(reading.graph_generation, generation);
        assert_eq!(reading.source_generation, clock.stream());
        assert_eq!(reading.end_sample, start + 2_400);
        assert_eq!(reading.valid_samples, 2_400);
        if let Some(epoch) = previous_epoch {
            assert!(reading.measurement_epoch > epoch);
        }
        previous_epoch = Some(reading.measurement_epoch);
    }
}

#[tokio::test]
async fn playout_holds_the_previous_meter_until_opus_carries_the_new_window() {
    let (mut station, _browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let (mut playout, observation) = test_playout(&test_provider());
    let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(FRAMES, 1).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let start = 96_000;
    let born = clock.now_ns() - 120_000_000;

    // Each step supplies 20 ms. At 100 ms of PCM the second 50 ms meter window
    // is complete, but the Opus lookahead still holds part of it.
    let expected_ends = [
        None,
        None,
        Some(2_400),
        Some(2_400),
        Some(2_400),
        Some(4_800),
    ];
    for (packet, end) in expected_ends.into_iter().enumerate() {
        let packet = packet as u64;
        let span = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: start + packet * FRAMES as u64,
            born_ns: Some(born + packet * 20_000_000),
        };
        assert_eq!(source.write(span, &[0.2; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let status = observation.lock().unwrap();
        assert_eq!(status.anchor.as_ref().unwrap().source_sample.0, start);
        assert_eq!(
            status.codec_input.map(|reading| reading.end_sample),
            end.map(|offset| start + offset),
            "packet {packet}"
        );
    }
}

#[tokio::test]
async fn source_restart_discards_a_partial_frame_and_a_future_span_held_behind_it() {
    let (mut station, _browser, mid) = connected_audio().await;
    let track = (mid, station.opus_payload(mid).unwrap());
    let provider = test_provider();
    let (mut playout, observation) = test_playout(&provider);
    let clock = Arc::new(SourceClock::new(Instant::now()));
    clock.restart();
    let (mut source, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
    let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
    let partial = AudioSpan {
        generation: 4,
        burst: 7,
        source_start: 96_000,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns()),
    };
    let future = AudioSpan {
        source_start: partial.source_start + (FRAMES / 2) as u64,
        born_ns: Some(clock.now_ns() + 1_000_000_000),
        ..partial
    };
    assert_eq!(source.write(partial, &[0.4; FRAMES / 2]), 0);
    assert_eq!(source.write(future, &[0.4; FRAMES]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert_eq!(endpoint.egress.peek_span().unwrap().span, future);
    assert!(observation.lock().unwrap().anchor.is_none());

    clock.restart();
    let current = AudioSpan {
        source_start: future.source_start + FRAMES as u64,
        stream: clock.stream(),
        born_ns: Some(clock.now_ns()),
        ..future
    };
    assert_eq!(source.write(current, &[0.2; FRAMES]), 0);
    playout.send(&mut endpoint, &mut station, track).unwrap();
    assert!(endpoint.egress.peek_span().is_none());
    let anchor = observation.lock().unwrap().anchor.clone().unwrap();
    assert_eq!(anchor.source_generation.0, current.stream);
    assert_eq!(anchor.source_sample.0, current.source_start);
    assert_eq!(anchor.time_ns.map(|t| t.0), current.born_ns);
}

use std::{io::ErrorKind, net::UdpSocket as LoopbackSocket, thread};
use webrtc::{Candidate, SdpAnswer};

static BROWSER_TRIAL: Mutex<()> = Mutex::new(());
#[derive(Default)]
struct FixtureStation(Arc<tokio::sync::Notify>);

impl Station for FixtureStation {
    fn observed(&self) -> Observed {
        Observed {
            status_ready: true,
            active_revision: Some("fixture".into()),
            owners: [(LOCAL.parse().unwrap(), 42)].into(),
        }
    }
    fn admission(&self, request: &Binding) -> Option<Arc<AtomicBool>> {
        (request.revision == "fixture"
            && request.station_generation == 42
            && request.key.port == LOCAL.parse::<Id>().unwrap())
        .then(|| Arc::new(AtomicBool::new(false)))
    }
    fn attach(&self, request: Admission) -> Result<MediaRoutes, Fault> {
        use crate::{
            control::Grant,
            test_pcm::{now_ns, run_owner},
        };
        use std::os::unix::net::UnixStream;

        self.admission(&request.binding).ok_or(Fault::Unavailable)?;
        if Instant::now() >= request.until || request.closed.load(Ordering::Acquire) {
            return Err(Fault::Gone);
        }
        let (station_side, worker_side) = UnixStream::pair().unwrap();
        let direction = request.binding.direction;
        let key = request.binding.key;
        let mut observation = request.observation.lock().unwrap();
        assert_eq!(observation.connection_generation, key.ice_generation);
        assert_eq!(request.keys.is_some(), direction == Direction::Transceive);
        let grant = Grant {
            worker: Id::from_u128(10),
            station: Id::from_u128(11),
            endpoint: observation.binding,
            generation: key.ice_generation,
            rate: 48_000,
            downlink: 0,
            uplink: 0,
            expires: now_ns() + 6_000_000_000,
        };
        observation.graph_generation = grant.generation;
        let offer = grant.offer(&station_side).unwrap();
        let (peer, release) = tokio::net::UnixStream::pair().unwrap();
        let (route, endpoint, _) = AudioRoute::accept(
            &worker_side,
            grant,
            direction,
            request.closed.clone(),
            (direction == Direction::Transceive).then_some(release),
        )
        .unwrap();
        let (mut owner, local) = offer.confirm().unwrap();
        let events = owner.open_events().unwrap();
        let (routes, sender) = MediaRoutes::open(request.closed);
        sender.try_send(endpoint).unwrap();
        let disconnect = self.0.clone();
        tokio::spawn(async move {
            let server = async move {
                let _channels = (local, events, peer);
                tokio::select! {
                    _ = run_owner(owner) => {},
                    _ = disconnect.notified() => {},
                }
            };
            tokio::join!(server, route.run(), sender.closed());
        });
        Ok(routes)
    }
    fn notice(&self, _stage: &'static str) {}
}
#[test]
fn unbound_data_channel_cannot_consume_a_bound_channel_budget() {
    let now = Instant::now();
    let mut rtc = webrtc::transport(now);
    let mut offer = rtc.sdp_api();
    let control = offer.add_channel("control".to_owned());
    let timing = offer.add_channel("timing".to_owned());
    let other = offer.add_channel("statistics".to_owned());
    let mut channels = DataChannels {
        ids: [Some(control), Some(timing)],
        window: now,
        received: [0; 2],
    };

    let ignored = |_| panic!("unbound or rejected messages must not reach a handler");
    let control_message = |slot| {
        assert_eq!(slot, 0);
        Ok(())
    };
    for _ in 0..DATA_MESSAGES_PER_SECOND[0] {
        channels.receive(other, now, ignored).unwrap();
        channels.receive(control, now, control_message).unwrap();
    }
    channels
        .receive(timing, now, |slot| {
            assert_eq!(slot, 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(channels.receive(control, now, ignored), Err(()));

    let next = now + Duration::from_secs(1);
    channels.receive(other, next, ignored).unwrap();
    assert_eq!(channels.window, now);
    channels.receive(control, next, control_message).unwrap();
    assert_eq!(channels.received, [1, 0]);
}

#[test]
fn ready_track_rejects_unassociated_media_and_previous_packets() {
    let now = Instant::now();
    let mut rtc = webrtc::transport(now);
    let mut offer = rtc.sdp_api();
    let mid = offer.add_media(
        MediaKind::Audio,
        webrtc::Direction::SendRecv,
        None,
        None,
        None,
    );
    let other = offer.add_media(
        MediaKind::Audio,
        webrtc::Direction::SendRecv,
        None,
        None,
        None,
    );
    assert_ne!(mid, other);
    let track = ReadyTrack {
        since: now + Duration::from_millis(10),
        mid,
        payload: Pt::from(111),
    };

    for (at, source, expected) in [
        (Some(now), Some(mid), false),
        (Some(track.since), None, false),
        (Some(track.since), Some(other), false),
        (None, Some(other), false),
        (Some(track.since), Some(mid), true),
        (None, Some(mid), true),
    ] {
        let mut applied = false;
        track
            .receive(at, source, || {
                applied = true;
                Ok(())
            })
            .unwrap();
        assert_eq!(applied, expected);
    }
    assert_eq!(track.receive(None, Some(mid), || Err(())), Err(()));
}

fn browser_audio_offer(direction: webrtc::Direction) -> (Rtc, Mid, SdpOffer, SdpPendingOffer) {
    audio_offer(webrtc::transport(Instant::now()), direction, None)
}

fn pending_answer(sessions: &mut Sessions, key: WorkKey) -> (SdpAnswer, SocketAddr) {
    let (answer, candidate) = pending_answer_candidate(sessions, key);
    (answer, candidate.addr())
}

fn pending_answer_candidate(sessions: &mut Sessions, key: WorkKey) -> (SdpAnswer, Candidate) {
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut receipt = || loop {
        if let Some(receipt) = sessions.next_receipt() {
            break receipt;
        }
        assert!(Instant::now() < deadline, "expected a session receipt");
        thread::sleep(Duration::from_millis(2));
    };
    let Receipt::Answer { key: answer, sdp } = receipt() else {
        panic!("expected the SDP answer before ICE candidates");
    };
    assert_eq!(answer, key);
    let answer = SdpAnswer::from_sdp_string(std::str::from_utf8(sdp.expose_bytes()).unwrap())
        .expect("browser accepts the native SDP syntax");
    let Receipt::LocalCandidate {
        key: candidate,
        sequence: 0,
        contents: Some(contents),
    } = receipt()
    else {
        panic!("expected the first local ICE candidate");
    };
    assert_eq!(candidate, key);
    let candidate =
        Candidate::from_sdp_string(std::str::from_utf8(contents.expose_bytes()).unwrap())
            .expect("native ICE candidate can be parsed");
    assert!(candidate.addr().ip().is_loopback());
    assert!(matches!(
        receipt(),
        Receipt::LocalCandidate { key: end, sequence: 1, contents: None } if end == key
    ));
    (answer, candidate)
}

fn require_socket_released(address: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        match LoopbackSocket::bind(address) {
            Ok(_) => break,
            Err(error) if error.kind() == ErrorKind::AddrInUse && Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(error) => panic!("closing the session must release its UDP socket: {error}"),
        }
    }
}

#[test]
fn native_session_fences_old_ice_and_releases_the_same_socket() {
    let engine: Arc<dyn Station> = Arc::new(FixtureStation::default());
    let active = engine.observed();
    let revision = active.active_revision.as_deref().unwrap();
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    };
    let binding = "00000000-0000-4000-8000-000000000003".parse().unwrap();
    let epochs = Arc::new(AtomicU64::new(0));
    let work = |key, offer: &SdpOffer| OfferWork {
        key,
        binding,
        epochs: Arc::clone(&epochs),
        direction: Direction::ReceiveOnly,
        sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
    };
    let owner = active.owners[&key.port];
    let until = Instant::now() + Duration::from_secs(30);
    let mut sessions = Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), None)
        .expect("packaged native WebRTC providers");
    let principal = BrowserPrincipal(LOCAL.parse().unwrap());
    let now = Instant::now();
    let approve = |sessions: &mut Sessions, direction, revision, generation| {
        sessions.approve(&principal, key.port, direction, revision, generation, now)
    };
    assert!(matches!(
        approve(&mut sessions, Direction::ReceiveOnly, "inactive", owner),
        Err(Fault::Unavailable)
    ));
    assert!(matches!(
        approve(&mut sessions, Direction::ReceiveOnly, revision, owner ^ 1),
        Err(Fault::Unavailable)
    ));
    let jitter = sessions.jitter.take();
    assert!(matches!(
        approve(&mut sessions, Direction::Transceive, revision, owner),
        Err(Fault::Unavailable)
    ));
    let permitted = approve(&mut sessions, Direction::ReceiveOnly, revision, owner).unwrap();
    assert_eq!(permitted.direction, Direction::ReceiveOnly);
    assert_eq!(permitted.until, now + AUTHORIZATION_LIFETIME);
    sessions.jitter = jitter;

    let (mut browser, _, offer, pending) = browser_audio_offer(webrtc::Direction::RecvOnly);
    assert_eq!(
        sessions.offer(work(key, &offer), "inactive", owner, until),
        Err(Fault::Unavailable)
    );
    sessions
        .offer(work(key, &offer), revision, owner, until)
        .unwrap();
    assert_eq!(
        sessions.offer(work(key, &offer), revision, owner, until),
        Err(Fault::Conflict)
    );
    let (answer, address) = pending_answer(&mut sessions, key);
    browser.sdp_api().accept_answer(pending, answer).unwrap();
    assert_eq!(
        LoopbackSocket::bind(address).unwrap_err().kind(),
        ErrorKind::AddrInUse
    );

    let mut restart = browser.sdp_api();
    restart.ice_restart(true);
    let (offer, pending) = restart.apply().unwrap();
    let next = WorkKey {
        ice_generation: 2,
        ..key
    };
    sessions.restart(key, work(next, &offer), until).unwrap();
    sessions.close(key);
    assert_eq!(sessions.renew(key, until), Err(Fault::Gone));
    assert_eq!(
        sessions.candidate(CandidateWork {
            key: CandidateKey {
                offer: key,
                sequence: 0
            },
            contents: None,
        }),
        Err(Fault::Gone)
    );
    let (answer, restarted_address) = pending_answer(&mut sessions, next);
    browser.sdp_api().accept_answer(pending, answer).unwrap();
    assert_eq!(restarted_address, address);
    sessions.renew(next, until).unwrap();

    sessions.close(next);
    assert_eq!(sessions.renew(next, until), Err(Fault::Gone));
    assert!(sessions.next_receipt().is_none());
    require_socket_released(address);

    // An offer can expire while its serial worker is waiting to run. A
    // terminal receipt must clear transport ownership even before ICE connects.
    let (_, _, offer, _) = browser_audio_offer(webrtc::Direction::RecvOnly);
    sessions
        .offer(work(key, &offer), revision, owner, Instant::now())
        .unwrap();
    let (_, expired_address) = pending_answer(&mut sessions, key);
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        if let Some(receipt) = sessions.next_receipt() {
            assert!(matches!(receipt, Receipt::Closed(closed) if closed == key));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expired native offer did not retire"
        );
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(sessions.renew(key, until), Err(Fault::Gone));
    assert!(sessions.next_receipt().is_none());
    require_socket_released(expired_address);

    // Starting from an address whose interface is absent is a local I/O error,
    // even though the browser supplied a normal, negotiable Opus offer.
    let missing: IpAddr = "192.0.2.254".parse().unwrap();
    assert_eq!(
        LoopbackSocket::bind((missing, 0)).unwrap_err().kind(),
        ErrorKind::AddrNotAvailable
    );
    let mut unavailable = Sessions::new(Arc::downgrade(&engine), missing, None).unwrap();
    unavailable
        .offer(work(key, &offer), revision, owner, until)
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        if let Some(receipt) = unavailable.next_receipt() {
            assert!(matches!(receipt, Receipt::Closed(closed) if closed == key));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "unbound media session did not close"
        );
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(unavailable.renew(key, until), Err(Fault::Gone));
    assert!(unavailable.next_receipt().is_none());

    // Losing one bind address does not prevent a fresh session on the live one.
    sessions
        .offer(work(key, &offer), revision, owner, until)
        .unwrap();
    let (_, recovered) = pending_answer(&mut sessions, key);
    sessions.close(key);
    require_socket_released(recovered);
}

fn exchange_candidate(
    sessions: &mut Sessions,
    browser: &mut UdpDriver,
    key: WorkKey,
    candidate: Candidate,
) {
    browser
        .add_remote_candidate(&candidate.to_sdp_string())
        .unwrap();
    sessions
        .candidate(CandidateWork {
            key: CandidateKey {
                offer: key,
                sequence: 0,
            },
            contents: Some(SecretBytes::new(browser.candidate().as_bytes().to_vec())),
        })
        .unwrap();
}

#[test]
fn native_opus_open_refusal_retires_pending_media() {
    use std::env;

    const CHILD: &str = "RPTADV_TEST_WEBRTC_OPUS_OPEN_CHILD";
    const SELECTOR: &str =
        "transport::playout_tests::native_opus_open_refusal_retires_pending_media";
    if env::var_os(CHILD).is_none() {
        // Select a constructor refusal or an unaudited backend version.
        crate::fixture::run_native_preload(
            SELECTOR,
            CHILD,
            r#"
#include <dlfcn.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdlib.h>

typedef struct OpusEncoder OpusEncoder;
typedef struct OpusDecoder OpusDecoder;

static _Atomic unsigned refused_constructor;

unsigned rptadv_test_refuse_opus_open(unsigned constructor) {
    return atomic_exchange(&refused_constructor, constructor);
}

const char *opus_get_version_string(void) {
    if (atomic_load(&refused_constructor) == 3)
        return "unreviewed libopus";
    void *library = dlopen("libopus.so.0", RTLD_NOW | RTLD_LOCAL);
    if (!library)
        abort();
    const char *(*version)(void) = dlsym(library, "opus_get_version_string");
    if (!version)
        abort();
    const char *value = version();
    dlclose(library);
    return value;
}

static int refuse(unsigned constructor, int *error) {
    if (!atomic_compare_exchange_strong(&refused_constructor, &constructor, 0))
        return 0;
    if (error)
        *error = -7; /* OPUS_ALLOC_FAIL */
    return 1;
}

OpusEncoder *opus_encoder_create(int32_t rate, int channels, int application, int *error) {
    if (refuse(1, error))
        return NULL;
    void *library = dlopen("libopus.so.0", RTLD_NOW | RTLD_LOCAL);
    if (!library)
        abort();
    OpusEncoder *(*create)(int32_t, int, int, int *) = dlsym(library, "opus_encoder_create");
    if (!create)
        abort();
    OpusEncoder *state = create(rate, channels, application, error);
    dlclose(library);
    return state;
}

OpusDecoder *opus_decoder_create(int32_t rate, int channels, int *error) {
    if (refuse(2, error))
        return NULL;
    void *library = dlopen("libopus.so.0", RTLD_NOW | RTLD_LOCAL);
    if (!library)
        abort();
    OpusDecoder *(*create)(int32_t, int, int *) = dlsym(library, "opus_decoder_create");
    if (!create)
        abort();
    OpusDecoder *state = create(rate, channels, error);
    dlclose(library);
    return state;
}
"#,
        );
        return;
    }

    let process = libloading::os::unix::Library::this();
    // SAFETY: the child preloads the fixture above, whose exported function
    // exchanges the single pending refusal across the transport worker.
    let refuse = unsafe {
        process
            .get::<unsafe extern "C" fn(u32) -> u32>(b"rptadv_test_refuse_opus_open\0")
            .unwrap()
    };
    let _serial = BROWSER_TRIAL
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let engine: Arc<dyn Station> = Arc::new(FixtureStation::default());
    let active = engine.observed();
    let revision = active.active_revision.as_deref().unwrap();
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    };
    let binding = "00000000-0000-4000-8000-000000000003".parse().unwrap();
    let owner = active.owners[&key.port];
    let mut sessions =
        Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), None).unwrap();
    let principal = BrowserPrincipal(LOCAL.parse().unwrap());
    for (constructor, direction, offer_direction) in [
        (1, Direction::ReceiveOnly, webrtc::Direction::RecvOnly),
        (2, Direction::Transceive, webrtc::Direction::SendRecv),
    ] {
        let (_, _, offer, _) = browser_audio_offer(offer_direction);
        let approval = sessions
            .approve(
                &principal,
                key.port,
                direction,
                revision,
                owner,
                Instant::now(),
            )
            .unwrap();
        // SAFETY: the test fixture accepts only its two scalar constructor IDs.
        assert_eq!(unsafe { refuse(constructor) }, 0);
        sessions
            .offer(
                OfferWork {
                    key,
                    binding,
                    epochs: Arc::default(),
                    direction,
                    sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
                },
                revision,
                owner,
                approval.until,
            )
            .unwrap();
        let observation = Arc::clone(&sessions.running[&key.session].observation);
        let (_, address) = pending_answer(&mut sessions, key);
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            if let Some(receipt) = sessions.next_receipt() {
                assert!(matches!(receipt, Receipt::Closed(closed) if closed == key));
                break;
            }
            assert!(Instant::now() < deadline, "failed Opus setup did not close");
            thread::sleep(Duration::from_millis(2));
        }
        // SAFETY: zero only reads and clears the pending refusal. A nonzero
        // result means the expected real provider call never happened.
        assert_eq!(unsafe { refuse(0) }, 0);
        assert_eq!(observation.lock().unwrap().graph_generation, 0);
        assert_eq!(sessions.renew(key, approval.until), Err(Fault::Gone));
        assert!(sessions.next_receipt().is_none());
        require_socket_released(address);
    }
    drop(sessions);

    // Hold one unaudited version from startup through the offer. The real
    // decoder still opens, but a fresh instance cannot attest PCM origin.
    // SAFETY: three selects the stable version response in the fixture.
    assert_eq!(unsafe { refuse(3) }, 0);
    let mut sessions =
        Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), None).unwrap();
    assert!(sessions.jitter.is_none());
    assert!(
        sessions
            .opus
            .decoder(receive::MAX_RTP_PAYLOAD)
            .is_ok_and(|decoder| !decoder.supports_provenance())
    );
    assert!(receive::open_provenance_decoder(&sessions.opus).is_err());
    let approve = |sessions: &mut Sessions, direction| {
        sessions.approve(
            &principal,
            key.port,
            direction,
            revision,
            owner,
            Instant::now(),
        )
    };
    assert!(matches!(
        approve(&mut sessions, Direction::Transceive),
        Err(Fault::Unavailable)
    ));
    let approval = approve(&mut sessions, Direction::ReceiveOnly).unwrap();
    let (mut browser, _, offer, pending) = browser_audio_offer(webrtc::Direction::RecvOnly);
    sessions
        .offer(
            OfferWork {
                key,
                binding,
                epochs: Arc::default(),
                direction: approval.direction,
                sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
            },
            revision,
            owner,
            approval.until,
        )
        .unwrap();
    let (answer, address) = pending_answer(&mut sessions, key);
    browser.sdp_api().accept_answer(pending, answer).unwrap();
    assert_eq!(sessions.renew(key, approval.until), Ok(()));
    sessions.close(key);
    require_socket_released(address);
    // SAFETY: zero clears the fixture selection after the session retires.
    assert_eq!(unsafe { refuse(0) }, 3);
}

#[test]
fn transceive_restart_preserves_control_and_rejects_an_incompatible_timing_channel() {
    use webrtc::{RtpWrite, SeqNo};

    let _serial = BROWSER_TRIAL
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let engine: Arc<dyn Station> = Arc::new(FixtureStation::default());
    let active = engine.observed();
    let revision = active.active_revision.as_deref().unwrap();
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    };
    let mut sessions =
        Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), None).unwrap();
    let owner = active.owners[&key.port];
    let principal = BrowserPrincipal(LOCAL.parse().unwrap());
    let until = sessions
        .approve(
            &principal,
            key.port,
            Direction::Transceive,
            revision,
            owner,
            Instant::now(),
        )
        .unwrap()
        .until;
    let epochs = Arc::new(AtomicU64::new(0));
    let work = |key, offer: &SdpOffer| OfferWork {
        key,
        binding: "00000000-0000-4000-8000-000000000003".parse().unwrap(),
        epochs: Arc::clone(&epochs),
        direction: Direction::Transceive,
        sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
    };
    let mut rtc = Rtc::builder()
        .set_ice_lite(false)
        .set_fingerprint_verification(true)
        .set_rtp_mode(true)
        .clear_codecs()
        .enable_opus(true, false)
        .set_stats_interval(Some(Duration::from_millis(20)))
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
    // A browser that uses the default reliable/ordered options for timing
    // still has a valid control channel, but no negotiated timing channel.
    for label in ["control", "timing"] {
        change.add_channel_with_config(ChannelConfig {
            label: label.into(),
            protocol: webrtc::CHANNEL_PROTOCOL.into(),
            ordered: true,
            reliability: Reliability::Reliable,
            negotiated: None,
        });
    }
    let (offer, pending) = change.apply().unwrap();
    sessions
        .offer(work(key, &offer), revision, owner, until)
        .unwrap();
    let (answer, candidate) = pending_answer_candidate(&mut sessions, key);
    let address = candidate.addr();
    rtc.sdp_api().accept_answer(pending, answer).unwrap();

    let executor = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let mut browser = UdpDriver::new(rtc, UdpSocket::bind(("127.0.0.1", 0)).await.unwrap()).unwrap();
        exchange_candidate(&mut sessions, &mut browser, key, candidate);
        let wait = Duration::from_secs(5);
        let control = tokio::time::timeout(wait, async {
            let mut control = None;
            let mut closed = None;
            loop {
                match browser.next_event().await.unwrap() {
                    Event::ChannelOpen(id, label) if label == "control" => {
                        assert_eq!(browser.bind_channel(id, TIMING_LIFETIME_MS), Some(ChannelKind::Control));
                        control = Some(id);
                    }
                    Event::ChannelClose(id) => closed = Some(id),
                    Event::ChannelData(_) | Event::Closed => panic!("incomplete setup must stay private"),
                    _ => {}
                }
                if let (Some(control), Some(unsupported)) = (control, closed) {
                    assert_ne!(control, unsupported);
                    break control;
                }
            }
        }).await.expect("peer rejects the unsuitable channel while control stays open");
        assert!(matches!(sessions.next_receipt(), Some(Receipt::CandidateAccepted(candidate)) if candidate.offer == key));
        assert!(browser.connection_state().secure_connected());
        let (offer, pending) = browser.restart_offer().unwrap();
        let next = WorkKey { ice_generation: 2, ..key };
        sessions.restart(key, work(next, &offer), until).unwrap();
        let (answer, candidate) = pending_answer_candidate(&mut sessions, next);
        assert_eq!(candidate.addr(), address);
        browser.accept_restart_answer(pending, answer).unwrap();
        exchange_candidate(&mut sessions, &mut browser, next, candidate);
        tokio::time::timeout(wait, async {
            while !browser.connection_state().secure_connected() {
                match browser.next_event().await.unwrap() {
                    Event::ChannelData(_) | Event::ChannelClose(_) | Event::Closed => panic!("restart must preserve the unready control channel"),
                    _ => {}
                }
            }
        }).await.expect("secure transport must recover on the same socket");
        assert_eq!(browser.bound_channel_kind(control), Some(ChannelKind::Control));
        let request = br#"{"type":"request_talk","ice_generation":"2"}"#;
        assert!(browser.write_channel(ChannelKind::Control, false, request, 4096, 4096).unwrap());
        // The encrypted media transport can already exchange RTP and RTCP even
        // when the missing timing channel keeps Product's station route unready.
        let provider = test_provider();
        let mut encoded = vec![0; provider.encoder_bytes()];
        let count = provider
            .encoder()
            .unwrap()
            .encode(&[0.125; FRAMES], &mut encoded, false)
            .unwrap()
            .encoded_bytes;
        assert!(count > 0);
        encoded.truncate(count);
        let payload = browser.opus_payload(mid).unwrap();
        let first_sequence = 100_u64;
        let mut sent = 0_u32;
        let mut reported = false;
        let mut pace = interval(Duration::from_millis(20));
        pace.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let observation = tokio::time::sleep(Duration::from_millis(1250));
        tokio::pin!(observation);
        let mut retried = false;
        tokio::time::timeout(Duration::from_secs(7), async {
            loop {
                tokio::select! {
                    _ = &mut observation, if !retried || (reported && sent == 3) => {
                        if retried {
                            break;
                        }
                        // A normal retry in the next accounting window still cannot grant talk.
                        assert!(browser
                            .write_channel(ChannelKind::Control, false, request, 4096, 4096)
                            .unwrap());
                        retried = true;
                        observation.as_mut().reset(
                            tokio::time::Instant::now() + Duration::from_millis(200),
                        );
                    }
                    _ = pace.tick(), if sent < 3 => {
                        let packet = RtpWrite::new(
                            payload,
                            SeqNo::from(first_sequence + u64::from(sent)),
                            96_000 + sent * PACKET_FRAMES,
                            Instant::now(),
                            encoded.clone(),
                        );
                        browser.write_rtp(mid, packet).unwrap();
                        sent += 1;
                    }
                    event = browser.next_event() => match event.unwrap() {
                        Event::MediaEgressStats(stats) if stats.mid == mid => {
                            reported |= stats.remote.as_ref().is_some_and(|report| {
                                report.maximum_sequence_number >= SeqNo::from(first_sequence)
                            });
                        }
                        Event::ChannelData(_) | Event::RtpPacket(_)
                            | Event::Closed | Event::ChannelClose(_) => {
                            panic!("unready transport must stay open without a grant or station audio");
                        }
                        _ => {}
                    }
                }
            }
        })
        .await
        .expect("the controller's RTCP receiver report confirms early Opus delivery");
        browser.close_channel(control);
        tokio::time::timeout(wait, async {
            loop {
                match sessions.next_receipt() {
                    Some(Receipt::CandidateAccepted(candidate)) => assert_eq!(candidate.offer, next),
                    Some(Receipt::Closed(closed)) => { assert_eq!(closed, next); break; }
                    Some(_) => panic!("incomplete channels must never attach a station route"),
                    None => {}
                }
                tokio::select! {
                    event = browser.next_event() => {
                        assert!(!matches!(event.unwrap(), Event::ChannelData(_)));
                    }
                    _ = tokio::time::sleep(Duration::from_millis(2)) => {}
                }
            }
        }).await.expect("closing the bound control channel must retire its session");
    });
    assert_eq!(sessions.renew(key, until), Err(Fault::Gone));
    assert_eq!(
        sessions.renew(
            WorkKey {
                ice_generation: 2,
                ..key
            },
            until
        ),
        Err(Fault::Gone)
    );
    require_socket_released(address);
}

#[test]
fn receive_only_session_closes_on_an_incompatible_or_second_audio_track() {
    use webrtc::Direction::{RecvOnly, SendRecv};

    let _serial = BROWSER_TRIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut engine: Option<Arc<dyn Station>> = Some(Arc::new(FixtureStation::default()));
    let station = Arc::downgrade(engine.as_ref().unwrap());
    let active = engine.as_ref().unwrap().observed();
    let revision = active.active_revision.as_deref().unwrap();
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000001".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    };
    let owner = active.owners[&key.port];
    let mut sessions = Sessions::new(station.clone(), "127.0.0.1".parse().unwrap(), None).unwrap();
    let principal = BrowserPrincipal(LOCAL.parse().unwrap());
    let executor = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // Reject a mismatched direction, an audio offer without Opus, and a second audio track.
    for (first, second, opus) in [
        (SendRecv, None, true),
        (RecvOnly, None, false),
        (RecvOnly, Some(RecvOnly), true),
    ] {
        let rtc = if opus {
            webrtc::transport(Instant::now())
        } else {
            Rtc::builder()
                .set_fingerprint_verification(true)
                .set_rtp_mode(true)
                .clear_codecs()
                .enable_pcmu(true, false)
                .build(Instant::now())
        };
        let (mut rtc, _, offer, pending) = audio_offer(rtc, first, second);
        let approval = sessions
            .approve(
                &principal,
                key.port,
                Direction::ReceiveOnly,
                revision,
                owner,
                Instant::now(),
            )
            .unwrap();
        let work = OfferWork {
            key,
            binding: "00000000-0000-4000-8000-000000000003".parse().unwrap(),
            epochs: Arc::new(AtomicU64::new(0)),
            direction: approval.direction,
            sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
        };
        let offered = sessions.offer(work, revision, owner, approval.until);
        if !opus {
            assert_eq!(offered, Err(Fault::Invalid));
            assert!(!sessions.running.contains_key(&key.session));
            assert!(sessions.next_receipt().is_none());
            continue;
        }
        offered.unwrap();
        let (answer, candidate) = pending_answer_candidate(&mut sessions, key);
        let address = candidate.addr();
        let running = &sessions.running[&key.session];
        let progress = Arc::clone(&running.progress);
        let canceled = Arc::clone(&running.closed);
        let notice = second
            .is_some()
            .then(|| pause_transport_at(key, Checkpoint::SetupNotice));
        rtc.sdp_api().accept_answer(pending, answer).unwrap();
        executor.block_on(async {
            let mut browser =
                UdpDriver::new(rtc, UdpSocket::bind(("127.0.0.1", 0)).await.unwrap()).unwrap();
            exchange_candidate(&mut sessions, &mut browser, key, candidate);
            if let Some((mut held, resume)) = notice {
                let reached = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        tokio::select! {
                            result = &mut held => break result,
                            event = browser.next_event() => assert!(!matches!(
                                event.unwrap(), Event::ChannelData(_)
                            )),
                        }
                    }
                })
                .await;
                drop(TRANSPORT_PAUSE.lock().unwrap().take());
                reached
                    .expect("the rejected setup reached its notice")
                    .unwrap();
                assert_eq!(progress.load(Ordering::Acquire), 3);

                // The setup failed before shutdown. Let the checked station owner
                // drain before the independent transport worker can notify it.
                drop(engine.take());
                assert!(station.upgrade().is_none());
                assert!(!canceled.load(Ordering::Acquire));
                let (checked, finish) = pause_transport_at(key, Checkpoint::SetupNoticeChecked);
                resume.send(()).unwrap();
                let checked = tokio::time::timeout(Duration::from_secs(5), checked).await;
                drop(TRANSPORT_PAUSE.lock().unwrap().take());
                checked
                    .expect("the worker checked the station owner")
                    .unwrap();
                assert!(!canceled.load(Ordering::Acquire));
                finish.send(()).unwrap();
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    match sessions.next_receipt() {
                        Some(Receipt::CandidateAccepted(accepted)) => {
                            assert_eq!(accepted.offer, key)
                        }
                        Some(Receipt::Closed(closed)) => {
                            assert_eq!(closed, key);
                            break;
                        }
                        Some(_) => {
                            panic!("incompatible audio must close before station attachment")
                        }
                        None => {}
                    }
                    tokio::select! {
                        event = browser.next_event() => {
                            assert!(!matches!(event.unwrap(), Event::ChannelData(_)));
                        }
                        _ = tokio::time::sleep(Duration::from_millis(2)) => {}
                    }
                }
            })
            .await
            .expect("negotiated audio must be rejected before the setup timeout");
        });
        assert_eq!(
            progress.load(Ordering::Acquire),
            3,
            "DTLS completed without station admission"
        );
        assert_eq!(sessions.renew(key, approval.until), Err(Fault::Gone));
        require_socket_released(address);
    }
}

#[test]
fn browser_close_retires_attached_audio() {
    check_browser_close(false, false, None, false);
}

#[test]
fn refused_relay_keeps_direct_audio_available_through_graceful_close() {
    check_browser_close(false, true, None, false);
}

#[test]
fn rejected_video_keeps_the_negotiated_audio_route() {
    check_browser_close(false, false, Some(MediaKind::Video), false);
}

#[test]
fn rejected_audio_keeps_the_negotiated_audio_route() {
    check_browser_close(false, false, Some(MediaKind::Audio), false);
}

#[test]
fn rejected_optional_data_channel_keeps_the_station_audio_route() {
    check_browser_close(false, false, None, true);
}

#[test]
fn lost_station_pcm_releases_the_browser_without_waiting_for_authorization_expiry() {
    check_browser_close(true, false, None, false);
}

fn check_browser_close(
    drop_pcm: bool,
    refuse_relay: bool,
    extra_media: Option<MediaKind>,
    extra_channel: bool,
) {
    use str0m::net::{Protocol, Receive};
    use webrtc::{Input, Output};

    let _serial = BROWSER_TRIAL
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let disconnect = Arc::new(tokio::sync::Notify::new());
    let engine: Arc<dyn Station> = Arc::new(FixtureStation(disconnect.clone()));
    let active = engine.observed();
    let revision = active.active_revision.as_deref().unwrap();
    let key = WorkKey {
        session: "00000000-0000-4000-8000-000000000048".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    };
    let binding: Id = "00000000-0000-4000-8000-000000000003".parse().unwrap();
    let owner = active.owners[&key.port];
    let relay = refuse_relay.then(|| std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap());
    let turn = relay
        .as_ref()
        .map(|listener| TurnAccess::fixture_local_tcp(listener.local_addr().unwrap()));
    let mut sessions =
        Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), turn).unwrap();
    let refused = relay.map(|listener| {
        listener.set_nonblocking(true).unwrap();
        sessions.executor.spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let (connection, peer) =
                tokio::time::timeout(Duration::from_secs(2), listener.accept())
                    .await
                    .unwrap()
                    .unwrap();
            drop(connection);
            peer
        })
    });
    let principal = BrowserPrincipal(LOCAL.parse().unwrap());
    let approval = sessions
        .approve(
            &principal,
            key.port,
            Direction::ReceiveOnly,
            revision,
            owner,
            Instant::now(),
        )
        .unwrap();
    let mut browser = if let Some(kind) = extra_media {
        Rtc::builder()
            .set_fingerprint_verification(true)
            .set_rtp_mode(true)
            .clear_codecs()
            .enable_opus(true, false)
            .enable_vp8(kind == MediaKind::Video)
            .enable_pcmu(kind == MediaKind::Audio, false)
            .build(Instant::now())
    } else {
        webrtc::transport(Instant::now())
    };
    let mut change = browser.sdp_api();
    let audio_mid = change.add_media(
        MediaKind::Audio,
        webrtc::Direction::RecvOnly,
        None,
        None,
        None,
    );
    let extra_mid = extra_media
        .map(|kind| change.add_media(kind, webrtc::Direction::RecvOnly, None, None, None));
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
            label: label.to_owned(),
            protocol: webrtc::CHANNEL_PROTOCOL.into(),
            ordered,
            reliability,
            negotiated: None,
        });
    }
    let extra_channel = extra_channel.then(|| {
        change.add_channel_with_config(ChannelConfig {
            label: "statistics".into(),
            protocol: String::new(),
            ordered: true,
            reliability: Reliability::Reliable,
            negotiated: None,
        })
    });
    let (offer, pending) = change.apply().unwrap();
    let offer = if extra_media == Some(MediaKind::Audio) {
        use str0m::format::Codec;

        // str0m's offer builder shares the codec list across all audio m-lines.
        let mut description = (*offer).clone();
        let extra = description
            .media_lines
            .iter_mut()
            .find(|line| Some(line.mid()) == extra_mid)
            .unwrap();
        let pcmu = extra
            .rtp_params()
            .into_iter()
            .find(|params| params.spec().codec == Codec::PCMU)
            .unwrap()
            .pt();
        extra.pts = vec![pcmu];
        let mapping = format!("a=rtpmap:{pcmu} ");
        extra.attrs.retain(|attribute| {
            let text = zeroize::Zeroizing::new(attribute.to_string());
            text.starts_with(&mapping)
                || !["a=rtpmap:", "a=fmtp:", "a=rtcp-fb:"]
                    .iter()
                    .any(|format| text.starts_with(format))
        });
        SdpOffer::from(description)
    } else {
        offer
    };
    let work = OfferWork {
        key,
        binding,
        epochs: Arc::new(AtomicU64::new(0)),
        direction: approval.direction,
        sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
    };
    sessions
        .offer(work, revision, owner, approval.until)
        .unwrap();
    let (answer, candidate) = pending_answer_candidate(&mut sessions, key);
    let address = candidate.addr();
    if let Some(extra_mid) = extra_mid {
        let offered_mids: Vec<_> = offer.media_lines.iter().map(|line| line.mid()).collect();
        let answered_mids: Vec<_> = answer.media_lines.iter().map(|line| line.mid()).collect();
        assert_eq!(answered_mids, offered_mids);
        assert!(
            answer
                .media_lines
                .iter()
                .any(|line| line.mid() == audio_mid && !line.disabled)
        );
        let offered = offer
            .media_lines
            .iter()
            .find(|line| line.mid() == extra_mid)
            .unwrap();
        let disabled = answer
            .media_lines
            .iter()
            .find(|line| line.mid() == extra_mid)
            .unwrap();
        assert!(disabled.disabled);
        assert_eq!(disabled.pts, offered.pts[..1]);
    }
    browser.sdp_api().accept_answer(pending, answer).unwrap();
    runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            if let Some(refused) = refused {
                assert!(refused.await.unwrap().ip().is_loopback());
            }
            let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
            let local = socket.local_addr().unwrap();
            let host = Candidate::host(local, "udp").unwrap();
            let candidate_text = host.to_sdp_string();
            browser.add_local_candidate(host).unwrap();
            browser.add_remote_candidate(candidate);
            for (sequence, contents) in [
                (0, Some(SecretBytes::new(candidate_text.into_bytes()))),
                (1, None),
            ] {
                sessions
                    .candidate(CandidateWork {
                        key: CandidateKey { offer: key, sequence },
                        contents,
                    })
                    .unwrap();
            }
            let mut data = [0; 2048];
            let mut attached = false;
            let mut ready = false;
            let mut extra_closed = extra_channel.is_none();
            let mut closing = false;
            browser.handle_input(Input::Timeout(Instant::now())).unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let receipt = if closing && !sessions.running[&key.session].commands.is_closed() {
                        None
                    } else {
                        if closing {
                            assert_eq!(
                                sessions.candidate(CandidateWork {
                                    key: CandidateKey { offer: key, sequence: 64 },
                                    contents: None,
                                }),
                                Err(Fault::Gone)
                            );
                        }
                        sessions.next_receipt()
                    };
                    match receipt {
                        Some(Receipt::CandidateAccepted(candidate)) => assert_eq!(candidate.offer, key),
                        Some(Receipt::Attached(current)) => {
                            assert_eq!(current, key);
                            attached = true;
                        }
                        Some(Receipt::Closed(current)) => {
                            assert_eq!(current, key);
                            assert!(attached && closing);
                            break;
                        }
                        Some(_) => panic!("unexpected receipt after signaling"),
                        None => {}
                    }
                    match browser.poll_output().unwrap() {
                        Output::Transmit(packet) => {
                            socket.send_to(&packet.contents, packet.destination).await.unwrap();
                        }
                        Output::Event(Event::ChannelData(data)) => {
                            assert_eq!(Control::decode(&data.data), Some(Control::Ready {
                                binding: binding.to_string(),
                                ice_generation: webrtc::channel::Coordinate(key.ice_generation),
                            }));
                            ready = true;
                        }
                        Output::Event(Event::ChannelClose(id)) if Some(id) == extra_channel => {
                            extra_closed = true;
                        }
                        Output::Event(_) => {}
                        Output::Timeout(deadline) => {
                            if ready && extra_closed && !closing {
                                if drop_pcm {
                                    let (held, release) = pause_transport_at(key, Checkpoint::BeforeWait);
                                    held.await.unwrap();
                                    disconnect.notify_one();
                                    while !sessions.running[&key.session].media_closed.load(Ordering::Acquire) {
                                        tokio::time::sleep(Duration::from_millis(1)).await;
                                    }
                                    release.send(()).unwrap();
                                } else { browser.close().unwrap();}
                                closing = true;
                                continue;
                            }
                            let wake = deadline.min(Instant::now() + Duration::from_millis(5));
                            tokio::select! {
                                packet = socket.recv_from(&mut data) => {
                                    let (size, source) = packet.unwrap();
                                    assert_eq!(source, address);
                                    let received = Receive::new(Protocol::Udp, source, local, &data[..size]).unwrap();
                                    browser.handle_input(Input::Receive(Instant::now(), received)).unwrap();
                                }
                                _ = tokio::time::sleep_until(wake.into()) => {
                                    browser.handle_input(Input::Timeout(Instant::now())).unwrap();
                                }
                            }
                        }
                    }
                }
            })
            .await
            .expect("losing either peer must release the browser and the attached station");
        });
    assert_eq!(sessions.renew(key, approval.until), Err(Fault::Gone));
    require_socket_released(address);
}
#[derive(PartialEq, Eq)]
pub(super) enum Checkpoint {
    BeforeWait,
    PacedRoute,
    PacedEndpoint,
    StationOwner,
    StationAdmission,
    AdmissionResult,
    ControlMessage,
    RtpPacket,
    SenderFeedback,
    SetupNotice,
    SetupNoticeChecked,
}

struct TransportPause {
    key: WorkKey,
    checkpoint: Checkpoint,
    entered: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
}

static TRANSPORT_PAUSE: Mutex<Option<TransportPause>> = Mutex::new(None);

fn pause_transport_at(
    key: WorkKey,
    checkpoint: Checkpoint,
) -> (
    tokio::sync::oneshot::Receiver<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (entered, held) = tokio::sync::oneshot::channel();
    let (resume, release) = tokio::sync::oneshot::channel();
    assert!(
        TRANSPORT_PAUSE
            .lock()
            .unwrap()
            .replace(TransportPause {
                key,
                checkpoint,
                entered,
                resume: release,
            })
            .is_none()
    );
    (held, resume)
}

pub(super) async fn wait_at_transport_checkpoint(key: WorkKey, checkpoint: Checkpoint) {
    let pause = {
        let mut slot = TRANSPORT_PAUSE.lock().unwrap();
        if slot
            .as_ref()
            .is_none_or(|pause| pause.key != key || pause.checkpoint != checkpoint)
        {
            return;
        }
        slot.take().unwrap()
    };
    if pause.entered.send(()).is_ok() {
        // Stopping the real fixture can consume its five-second drain budget.
        // Keep the shutdown checkpoints bounded separately.
        let seconds = if matches!(checkpoint, Checkpoint::SetupNotice) {
            10
        } else {
            5
        };
        let _ = tokio::time::timeout(Duration::from_secs(seconds), pause.resume).await;
    }
}

#[test]
fn early_control_and_opus_wait_for_the_station_route() {
    use webrtc::{RtpWrite, SeqNo, channel::Coordinate};

    let _serial = BROWSER_TRIAL
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let engine: Arc<dyn Station> = Arc::new(FixtureStation::default());
    let active = engine.observed();
    let revision = active.active_revision.as_deref().unwrap();
    let key = WorkKey {
        session: "00000000-0000-4000-8000-00000000004e".parse().unwrap(),
        port: LOCAL.parse().unwrap(),
        ice_generation: 1,
    };
    let owner = active.owners[&key.port];
    let binding = "00000000-0000-4000-8000-000000000003".parse().unwrap();
    let mut sessions =
        Sessions::new(Arc::downgrade(&engine), "127.0.0.1".parse().unwrap(), None).unwrap();
    let principal = BrowserPrincipal(LOCAL.parse().unwrap());
    let approval = sessions
        .approve(
            &principal,
            key.port,
            Direction::Transceive,
            revision,
            owner,
            Instant::now(),
        )
        .unwrap();
    // Leave the timing channel unopened, so the negotiated Opus track and control
    // channel can send data before the station begins its audio graph handoff.
    let browser = Rtc::builder()
        .set_ice_lite(false)
        .set_fingerprint_verification(true)
        .set_rtp_mode(true)
        .clear_codecs()
        .enable_opus(true, false)
        .set_rtcp_report_interval_audio(Duration::from_millis(30))
        .build(Instant::now());
    let (mut rtc, mid, offer, pending) = audio_offer(browser, webrtc::Direction::SendRecv, None);
    sessions
        .offer(
            OfferWork {
                key,
                binding,
                epochs: Arc::new(AtomicU64::new(0)),
                direction: approval.direction,
                sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
            },
            revision,
            owner,
            approval.until,
        )
        .unwrap();
    let (answer, candidate) = pending_answer_candidate(&mut sessions, key);
    let address = candidate.addr();
    rtc.sdp_api().accept_answer(pending, answer).unwrap();
    let progress = Arc::clone(&sessions.running[&key.session].progress);
    runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut browser =
                UdpDriver::new(rtc, UdpSocket::bind(("127.0.0.1", 0)).await.unwrap()).unwrap();
            exchange_candidate(&mut sessions, &mut browser, key, candidate);
            let wait = Duration::from_secs(5);
            let control = tokio::time::timeout(wait, async {
                loop {
                    if let Event::ChannelOpen(id, _) = browser.next_event().await.unwrap() {
                        assert_eq!(
                            browser.bind_channel(id, TIMING_LIFETIME_MS),
                            Some(ChannelKind::Control)
                        );
                        break id;
                    }
                }
            })
            .await
            .expect("the browser opened only its control channel");

            async fn selected(
                browser: &mut UdpDriver,
                mut arrived: tokio::sync::oneshot::Receiver<()>,
            ) {
                let result = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        tokio::select! {
                            receipt = &mut arrived => break receipt,
                            event = browser.next_event() => assert!(!matches!(
                                event.unwrap(), Event::ChannelData(_) | Event::Closed
                            )),
                        }
                    }
                })
                .await;
                drop(TRANSPORT_PAUSE.lock().unwrap().take());
                result
                    .expect("the native worker selected the early event")
                    .unwrap();
            }

            let talk = Control::RequestObservedTalk {
                ice_generation: Coordinate(key.ice_generation),
            }
            .encode()
            .unwrap();
            let (arrived, resume) = pause_transport_at(key, Checkpoint::ControlMessage);
            assert!(
                browser
                    .write_channel(ChannelKind::Control, false, &talk, 4096, 4096)
                    .unwrap()
            );
            selected(&mut browser, arrived).await;
            resume.send(()).unwrap();

            let provider = test_provider();
            let mut encoded = vec![0; provider.encoder_bytes()];
            let mut encoder = provider.encoder().unwrap();
            let frame = encoder.encode(&[0.1; FRAMES], &mut encoded, false).unwrap();
            assert_eq!(frame.packet_frames, PACKET_FRAMES);
            encoded.truncate(frame.encoded_bytes);
            let payload = browser.opus_payload(mid).unwrap();
            let (arrived, resume) = pause_transport_at(key, Checkpoint::RtpPacket);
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
            selected(&mut browser, arrived).await;
            let (report, release_report) = pause_transport_at(key, Checkpoint::SenderFeedback);
            resume.send(()).unwrap();
            selected(&mut browser, report).await;
            release_report.send(()).unwrap();

            // The reliable channel provides a following event after the RTP and RTCP guards.
            let (arrived, resume) = pause_transport_at(key, Checkpoint::ControlMessage);
            assert!(
                browser
                    .write_channel(ChannelKind::Control, false, &talk, 4096, 4096)
                    .unwrap()
            );
            selected(&mut browser, arrived).await;
            resume.send(()).unwrap();
            assert_eq!(progress.load(Ordering::Acquire), 3);
            {
                let observed = sessions.running[&key.session].observation.lock().unwrap();
                assert!(observed.sender_rate.is_none());
                assert!(observed.decoded.is_none());
            }
            {
                let status = sessions.running[&key.session].observation.lock().unwrap();
                assert_eq!(status.binding, binding);
                assert_eq!(status.graph_generation, 0);
            }
            browser.close_channel(control);
            tokio::time::timeout(wait, async {
                loop {
                    match sessions.next_receipt() {
                        Some(Receipt::CandidateAccepted(candidate)) => {
                            assert_eq!(candidate.offer, key)
                        }
                        Some(Receipt::Closed(closed)) => {
                            assert_eq!(closed, key);
                            break;
                        }
                        Some(_) => panic!("early media did not have a station attachment"),
                        None => {}
                    }
                    tokio::select! {
                        event = browser.next_event() => {
                            assert!(!matches!(event.unwrap(), Event::ChannelData(_)));
                        }
                        _ = tokio::time::sleep(Duration::from_millis(2)) => {}
                    }
                }
            })
            .await
            .expect("closing the early control channel releases the transport");
        });
    assert_eq!(sessions.renew(key, approval.until), Err(Fault::Gone));
    require_socket_released(address);
}

#[path = "lifecycle_tests.rs"]
mod lifecycle_tests;
