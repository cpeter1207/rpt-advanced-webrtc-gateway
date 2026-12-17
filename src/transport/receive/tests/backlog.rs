//! Replay one real negotiated Opus unit at controlled positions and arrival times.
use super::*;
use crate::transport::playout_tests::{connected_audio, test_provider};
use webrtc::MediaTime;

const FIRST: u64 = 96_000;
const FRAMES: u64 = PACKET_FRAMES as u64;

struct Stream {
    station: UdpDriver,
    receiver: Receiver,
    packet: RtpPacket,
    endpoint: Endpoint,
}

impl Stream {
    async fn open() -> Self {
        let (mut station, mut browser, mid) = connected_audio().await;
        let provider = test_provider();
        let (receiver, _) = test_receiver(&provider);
        let coded = encode_unit(&provider);
        let payload = browser.opus_payload(mid).unwrap();
        browser
            .write_rtp(
                mid,
                RtpWrite::new(
                    payload,
                    SeqNo::from(103_u64),
                    FIRST as u32,
                    Instant::now(),
                    coded,
                ),
            )
            .unwrap();
        let packet = receive_opus(&mut station, &mut browser).await;
        let (_, egress) = LinkAudioQueue::new(PACKET_FRAMES as usize, 2)
            .unwrap()
            .into_endpoints();
        let endpoint = Endpoint::for_playout_test(Arc::default(), egress);
        Self {
            station,
            receiver,
            packet,
            endpoint,
        }
    }

    fn deliver(&mut self, start: u64, arrival: Instant, now: Instant) {
        self.packet.time = MediaTime::new(start, Frequency::FORTY_EIGHT_KHZ);
        self.packet.header.timestamp = start as u32;
        self.packet.timestamp = arrival;
        self.receiver
            .packet(
                &self.packet,
                &mut self.station,
                self.packet.header.payload_type,
                &self.endpoint,
                now,
            )
            .unwrap();
    }

    fn request(&mut self, now: Instant) {
        let request = Control::RequestObservedTalk {
            ice_generation: Coordinate(self.receiver.generation),
        };
        self.receiver
            .control(
                &request.encode().unwrap(),
                &self.endpoint,
                &mut self.station,
                now,
            )
            .unwrap();
    }

    fn start(&mut self, now: Instant) {
        self.request(now);
        self.deliver(FIRST, now, now);
        assert_eq!(self.observation(), (FIRST + FRAMES, now));
    }

    fn observation(&self) -> (u64, Instant) {
        let last = self
            .receiver
            .talk
            .as_ref()
            .unwrap()
            .last_observation
            .as_ref()
            .unwrap();
        (last.end, last.reported_at)
    }

    fn permit(&mut self, sequence: u64, end: u64, now: Instant) {
        let grant = Coordinate(self.receiver.talk.as_ref().unwrap().id);
        let lease = Lease {
            grant,
            epoch: grant,
            sequence: Coordinate(sequence),
            start: Coordinate(FIRST + FRAMES),
            end: Coordinate(end),
        };
        self.receiver
            .timing(&lease.encode().unwrap(), &self.endpoint, now)
            .unwrap();
        assert_eq!(self.receiver.deadline(), Some(now + KEY_LIFETIME));
    }

    fn tick(&mut self, now: Instant) {
        self.receiver.tick(now, &mut self.endpoint).unwrap();
    }
}

#[tokio::test]
async fn a_full_control_channel_cannot_create_a_grant_or_rtp_reference() {
    let mut stream = Stream::open().await;
    let now = Instant::now();
    stream.request(now);
    assert!(
        stream
            .station
            .write_channel(ChannelKind::Control, false, &[b' '; 4096], 4096, 8192)
            .unwrap()
    );
    stream.deliver(FIRST, now, now);
    let talk = stream.receiver.talk.as_ref().unwrap();
    assert!(talk.reference.is_none() && talk.last_observation.is_none());
    assert!(talk.watermark.is_none());
    stream.receiver.release(&stream.endpoint).unwrap();
    stream.request(now);
    assert!(stream.receiver.talk.is_none());
    assert_eq!(stream.receiver.next_grant, 1);
}

#[tokio::test]
async fn capture_cannot_start_before_its_anchor_or_after_admission_ends() {
    let mut stream = Stream::open().await;
    let now = Instant::now();
    let request = Control::RequestTalk {
        ice_generation: Coordinate(stream.receiver.generation),
    };
    stream
        .receiver
        .control(
            &request.encode().unwrap(),
            &stream.endpoint,
            &mut stream.station,
            now,
        )
        .unwrap();
    stream.deliver(FIRST, now, now);
    stream.tick(now);
    assert!(stream.receiver.received.is_empty());
    assert!(stream.receiver.talk.as_ref().unwrap().reference.is_none());
    assert_eq!(stream.endpoint.ingress.write(&[0.5], 1, 0, 0), 0);
    stream.endpoint.admitted.store(false, Ordering::Release);
    stream.deliver(FIRST, now, now);
    assert!(stream.receiver.talk.is_none());
    assert_eq!(stream.endpoint.ingress.pcm_epoch(), 0);
}

#[tokio::test]
async fn rtp_refresh_requires_a_new_position_and_arrival_near_the_playout_cursor() {
    let mut stream = Stream::open().await;
    let now = Instant::now();
    stream.start(now);
    let second = FIRST + FRAMES;
    let next = second + FRAMES;
    let due = now + RTP_OBSERVATION_INTERVAL;
    // Neither an old arrival, nor a packet before the reporting interval, nor
    // a refresh without a playout position can replace the first observation.
    stream.deliver(second, now, now);
    let early = now + Duration::from_millis(1);
    stream.deliver(second, early, early);
    stream.deliver(second, due, due);
    assert_eq!(stream.observation(), (second, now));
    stream.permit(1, next, due);
    stream.deliver(second, due, due);
    let at = due + Duration::from_millis(60);
    stream.tick(at);
    assert_eq!(stream.receiver.last_timestamp_end, Some(next));
    stream.deliver(next - 1, at, at);
    stream.deliver(next + MAX_RTP_GAP, at, at);
    assert_eq!(stream.observation(), (second, now));
    // This packet is beyond the lease. It can refresh timing but cannot
    // enter playout. Replaying its position cannot refresh it a second time.
    stream.deliver(next, at, at);
    stream.deliver(
        next,
        at + Duration::from_millis(1),
        at + Duration::from_millis(1),
    );
    assert_eq!(stream.observation(), (next + FRAMES, at));
    assert!(stream.receiver.received.is_empty());
    assert_eq!(stream.endpoint.ingress.pcm_epoch(), 1);
}

#[tokio::test]
async fn renewing_a_lease_cannot_extend_the_age_of_queued_or_decoded_audio() {
    for decoded in [false, true] {
        let mut stream = Stream::open().await;
        let (input, mut audio) = Ingress::open(PACKET_FRAMES as usize / 2, 2);
        stream.endpoint.ingress = input;
        let now = Instant::now();
        stream.start(now);
        let end = FIRST + 3 * FRAMES;
        stream.permit(1, end, now);
        stream.deliver(FIRST + FRAMES, now, now);
        if decoded {
            let due = now + Duration::from_millis(60);
            stream.tick(due);
            stream.deliver(FIRST + 2 * FRAMES, due, due);
            assert!(stream.receiver.received.is_empty());
            stream.tick(due + Duration::from_millis(1));
            assert_eq!(
                stream.receiver.waiting.as_ref().unwrap().skip,
                PACKET_FRAMES as usize / 2
            );
            assert_eq!(stream.endpoint.ingress.pcm_epoch(), 1);
        }
        for sequence in 2..=3 {
            stream.permit(
                sequence,
                end,
                now + Duration::from_millis(80 * (sequence - 1)),
            );
        }
        let published = stream.endpoint.ingress.pcm_epoch();
        stream.tick(now + MAX_MEDIA_AGE);
        assert_eq!(stream.endpoint.ingress.pcm_epoch(), published);
        assert!(stream.receiver.waiting.is_none());
        assert!(stream.receiver.received.is_empty());
        assert_eq!(stream.receiver.jitter.observe().unwrap().queued_packets, 0);
        assert_eq!(stream.receiver.talk.is_none(), decoded);
        assert_eq!(audio.peek_span().is_some(), decoded);
        assert!(!stream.endpoint.ingress.radio_keyed());
    }
}

#[tokio::test]
async fn a_full_discontinuity_ends_receive_without_keying_the_source() {
    let mut stream = Stream::open().await;
    let now = Instant::now();
    stream.start(now);
    let start = FIRST + FRAMES + MAX_RTP_GAP;
    stream.permit(1, start + FRAMES, now);
    stream.receiver.talk.as_mut().unwrap().next_rtp = Some(FIRST + FRAMES);
    stream.deliver(start, now, now);
    stream.tick(now + Duration::from_millis(60));
    assert!(stream.receiver.talk.is_none());
    assert_eq!(stream.receiver.receive_status().key(), Some(false));
    assert_eq!(stream.endpoint.ingress.pcm_epoch(), 0);
}

#[tokio::test]
async fn retries_continue_the_same_pcm_unit_after_an_rtp_gap_even_on_redirect() {
    for redirect in [false, true] {
        let mut stream = Stream::open().await;
        let (input, mut audio) = Ingress::open(PACKET_FRAMES as usize / 2, 2);
        stream.endpoint.ingress = input;
        let now = Instant::now();
        stream.start(now);
        let end = FIRST + 4 * FRAMES;
        stream.permit(1, end, now);
        stream.deliver(FIRST + FRAMES, now, now);
        let mut samples = [0.0; PACKET_FRAMES as usize];
        for offset in [40, 41] {
            stream.tick(now + Duration::from_millis(offset));
            assert_eq!(
                audio.read_span(&mut samples).unwrap().frames,
                samples.len() / 2
            );
        }
        assert_eq!(stream.receiver.writer_frame, Some(FRAMES));
        // One unit is lost. A compatible redirect before the next unit
        // keeps the decoder but starts the new endpoint at position zero.
        if redirect {
            (stream.endpoint.ingress, audio) = Ingress::open(samples.len() / 2, 2);
            stream.receiver.endpoint_changed();
        }
        let arrival = now + Duration::from_millis(45);
        stream.permit(2, end, arrival);
        stream.deliver(FIRST + 3 * FRAMES, arrival, arrival);
        for offset in (0..=80).step_by(4) {
            stream.tick(arrival + Duration::from_millis(offset));
            if audio.peek_span().is_some() {
                break;
            }
        }
        let prefix = audio.read_span(&mut samples).unwrap();
        assert_eq!(
            prefix.span.source_start,
            if redirect { 0 } else { 2 * FRAMES }
        );
        assert_eq!(prefix.frames, samples.len() / 2);
        stream.tick(arrival + Duration::from_millis(81));
        let suffix = audio.read_span(&mut samples).unwrap();
        assert_eq!(
            suffix.span.source_start,
            prefix.span.source_start + prefix.frames as u64
        );
        assert_eq!(prefix.frames + suffix.frames, samples.len());
        assert_eq!(stream.receiver.last_timestamp_end, Some(end));
    }
}

#[tokio::test]
async fn the_decoder_reports_only_the_window_of_real_admitted_samples() {
    let mut stream = Stream::open().await;
    let now = Instant::now();
    stream.start(now);
    stream.permit(1, FIRST + 4 * FRAMES, now);
    for number in 1..=3 {
        let at = now + Duration::from_millis((number - 1) * 20);
        stream.deliver(FIRST + number * FRAMES, at, at);
    }
    for offset in (40..=92).step_by(4) {
        stream.tick(now + Duration::from_millis(offset));
    }
    let status = stream.receiver.observation.lock().unwrap().decoded.unwrap();
    assert_eq!(status.source_generation, stream.receiver.generation);
    assert_eq!(status.graph_generation, 4);
    assert_eq!(status.end_sample, FIRST + FRAMES + status.valid_samples);
    assert_eq!(status.valid_samples, u64::from(CLOCK_HZ) / 20);
}
