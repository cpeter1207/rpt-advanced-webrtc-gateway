//! Bounded native station spans handed to the WebRTC codec and RTP owner.

use super::*;
use rptadv_endpoint_audio::status_meter::{Measurement, Quality, Reader, Span, Tap};
use rptadv_endpoint_audio::{AudioSpan, PeakGuard};
use webrtc::{
    RtpWrite, SeqNo, Ssrc,
    channel::{Control, Coordinate, Reference, TimeBasis},
    opus::{Encoder, PACKET_FRAMES, Status as CodecStatus},
};

const FRAMES: usize = PACKET_FRAMES as usize;
const EXPIRY_NS: u64 = 200_000_000;
const FRAME_NS: u64 = 20_000_000;
const CONTROL_BYTES: usize = 4096;

pub(super) struct Playout {
    binding: String,
    observation: Arc<Mutex<WebRtcObservation>>,
    meter: Tap,
    readings: Reader,
    measured: Option<Measurement>,
    encoder: Encoder,
    encoded: Vec<u8>,
    pcm: [f32; FRAMES],
    used: usize,
    basis: Option<AudioSpan>,
    run: Option<Run>,
    sequence: u64,
    rtp_origin: u64,
    first_native_sample: Option<u64>,
    wire_end: u64,
    epochs: Arc<AtomicU64>,
    epoch: u64,
    route_epoch: Option<(u64, u64)>,
    anchor: Option<Control>,
}

struct Run {
    origin: AudioSpan,
    end: u64,
    wire_position: u64,
    first_packet: bool,
    rtp_start: u64,
    last_end_ns: u64,
    peak_guard: PeakGuard,
}

impl Playout {
    pub(super) fn new(
        provider: &OpusProvider,
        key: WorkKey,
        binding: Id,
        epochs: Arc<AtomicU64>,
        observation: Arc<Mutex<WebRtcObservation>>,
    ) -> Result<Self, ()> {
        let seed = key.session.as_u128();
        let (meter, readings) = Tap::new();
        Ok(Self {
            binding: binding.to_string(),
            observation,
            meter,
            readings,
            measured: None,
            encoder: provider.encoder().map_err(|_| ())?,
            encoded: vec![0; provider.encoder_bytes()],
            pcm: [0.0; FRAMES],
            used: 0,
            basis: None,
            run: None,
            sequence: (seed & 0xffff) as u64,
            rtp_origin: ((seed >> 96) as u64) & 0x7fff_ffff,
            first_native_sample: None,
            wire_end: 0,
            epochs,
            epoch: 0,
            route_epoch: None,
            anchor: None,
        })
    }

    pub(super) fn discontinue(&mut self) -> Result<(), ()> {
        self.used = 0;
        self.basis = None;
        self.clear_observation();
        if self.run.take().is_some() {
            self.encoder.reset().map_err(|_| ())?;
        }
        Ok(())
    }

    fn unexpired(endpoint: &Endpoint, span: AudioSpan, now: u64) -> bool {
        span.stream == endpoint.clock.stream()
            && span
                .born_ns
                .is_some_and(|born| now.saturating_sub(born) < EXPIRY_NS)
    }

    fn current_route(endpoint: &Endpoint, route_epoch: Option<(u64, u64)>) -> bool {
        endpoint.admitted()
            && route_epoch == Some((endpoint.clock.stream(), endpoint.isolation.epoch()))
    }

    pub(super) fn send(
        &mut self,
        endpoint: &mut Endpoint,
        driver: &mut UdpDriver,
        (mid, payload): (Mid, Pt),
    ) -> Result<(), ()> {
        let now = endpoint.clock.now_ns();
        let epoch = endpoint.isolation.epoch();
        let route_epoch = (endpoint.clock.stream(), epoch);
        if self.route_epoch.replace(route_epoch) != Some(route_epoch) {
            self.discontinue()?;
        }
        if self
            .basis
            .is_some_and(|span| !Self::unexpired(endpoint, span, now))
        {
            self.discontinue()?;
        }
        for _ in 0..8 {
            let Some(next) = endpoint.egress.peek_span() else {
                self.finish_if_idle(endpoint, driver, (mid, payload), now)?;
                break;
            };
            // A future span from the current source stays queued until its source time.
            if next.span.stream == endpoint.clock.stream()
                && next.isolation_epoch == epoch
                && epoch & 1 == 0
                && next.span.born_ns.is_some_and(|born| born > now)
            {
                break;
            }
            if !Self::unexpired(endpoint, next.span, now)
                || next.isolation_epoch != epoch
                || epoch & 1 != 0
            {
                self.discontinue()?;
                endpoint.egress.read_span(&mut self.pcm).ok_or(())?;
                continue;
            }
            if self.basis.is_some_and(|first| {
                first.stream != next.span.stream
                    || first.generation != next.span.generation
                    || first.burst != next.span.burst
                    || first.source_start.checked_add(self.used as u64)
                        != Some(next.span.source_start)
            }) {
                self.discontinue()?;
            }
            self.basis.get_or_insert(next.span);
            let read = endpoint
                .egress
                .read_span(&mut self.pcm[self.used..])
                .ok_or(())?;
            self.used += read.frames;
            #[cfg(test)]
            if self.used < FRAMES
                && let Some(restart) = tests::AFTER_PARTIAL_SPAN.take()
            {
                restart();
            }
            if self.used == FRAMES {
                let span = self.basis.take().ok_or(())?;
                self.used = 0;
                #[cfg(test)]
                if let Some(pause) = super::playout_tests::BEFORE_OPUS_ENCODE.take() {
                    pause();
                }
                if Self::current_route(endpoint, self.route_epoch) {
                    self.packet(endpoint, driver, (mid, payload), span, FRAMES, false)?;
                }
                break;
            }
        }
        if Self::current_route(endpoint, self.route_epoch)
            && let Some(anchor) = &self.anchor
        {
            let bytes = anchor.encode().ok_or(())?;
            if driver
                .write_channel(
                    ChannelKind::Control,
                    false,
                    &bytes,
                    CONTROL_BYTES,
                    CONTROL_BYTES,
                )
                .map_err(|_| ())?
            {
                self.anchor = None;
            }
        }
        Ok(())
    }

    /// The queue is empty after the ordinary next source turn. Finish the codec's
    /// retained samples without treating a scheduling gap as fresh source time.
    fn finish_if_idle(
        &mut self,
        endpoint: &Endpoint,
        driver: &mut UdpDriver,
        track: (Mid, Pt),
        now: u64,
    ) -> Result<(), ()> {
        let (span, count, last_end) = if let Some(span) = self.basis {
            let Some(last_end) = end_time_ns(span, self.used) else {
                return Ok(());
            };
            (span, self.used, last_end)
        } else if let Some(run) = &self.run {
            (run.origin, 0, run.last_end_ns)
        } else {
            return Ok(());
        };
        if now >= last_end.saturating_add(EXPIRY_NS) {
            self.discontinue()?;
        } else if now >= last_end.saturating_add(FRAME_NS) {
            self.basis = None;
            self.used = 0;
            self.packet(endpoint, driver, track, span, count, true)?;
            // The Opus provider retains less than one frame of lookahead.
            // Finish any tail and the empty completion before accepting new PCM.
            for _ in 0..2 {
                if self.run.is_none() {
                    break;
                }
                self.packet(endpoint, driver, track, span, 0, true)?;
            }
            if self.run.is_some() {
                return Err(());
            }
        }
        Ok(())
    }

    fn packet(
        &mut self,
        endpoint: &Endpoint,
        driver: &mut UdpDriver,
        (mid, payload): (Mid, Pt),
        span: AudioSpan,
        frames: usize,
        flush: bool,
    ) -> Result<(), ()> {
        if frames != 0
            && !self.run.as_ref().is_some_and(|run| {
                run.end == span.source_start
                    && run.origin.stream == span.stream
                    && run.origin.generation == span.generation
                    && run.origin.burst == span.burst
            })
        {
            self.encoder.reset().map_err(|_| ())?;
            self.epoch = self
                .epochs
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |epoch| {
                    epoch.checked_add(1)
                })
                .map_err(|_| ())?
                .checked_add(1)
                .ok_or(())?;
            self.clear_observation();
            // A rolling encoder meter cannot span two RTP anchors.
            self.meter.invalidate(Quality::Unavailable);
            let first = *self.first_native_sample.get_or_insert(span.source_start);
            let relative = span.source_start.checked_sub(first).ok_or(())?;
            let rtp_start = self
                .rtp_origin
                .checked_add(relative)
                .ok_or(())?
                .max(self.wire_end);
            self.run = Some(Run {
                origin: span,
                rtp_start,
                end: span.source_start,
                wire_position: 0,
                first_packet: true,
                last_end_ns: span.born_ns.ok_or(())?,
                peak_guard: PeakGuard::new(48_000),
            });
        }
        let run = self.run.as_mut().ok_or(())?;
        let pcm = &mut self.pcm[..frames];
        run.peak_guard.apply(pcm);
        let result = self
            .encoder
            .encode(pcm, &mut self.encoded, flush)
            .map_err(|_| ())?;
        if result.consumed_frames != frames {
            return Err(());
        }
        if frames != 0 {
            run.last_end_ns = end_time_ns(span, frames).ok_or(())?;
            self.meter.observe(
                Span {
                    graph_generation: span.generation,
                    source_generation: span.stream,
                    first_sample: span.source_start,
                    end_ms: run.last_end_ns / 1_000_000,
                },
                pcm,
            );
            if let Some(reading) = self.readings.latest() {
                self.measured = Some(reading);
            }
            run.end = run.end.checked_add(frames as u64).ok_or(())?;
        }
        if result.encoded_bytes == 0 {
            // A consumed input can produce no packet. Only an empty flush
            // acknowledged as Complete ends the run.
            if flush && frames == 0 && result.status == CodecStatus::Complete {
                self.run = None;
            }
            return Ok(());
        }
        #[cfg(test)]
        if let Some(pause) = super::playout_tests::BEFORE_RTP_HANDOFF.take() {
            pause();
        }
        if !Self::current_route(endpoint, self.route_epoch) {
            return self.discontinue();
        }
        let timestamp = run.rtp_start.checked_add(run.wire_position).ok_or(())?;
        let packet = RtpWrite::new(
            payload,
            SeqNo::from(self.sequence),
            timestamp as u32,
            Instant::now(),
            self.encoded[..result.encoded_bytes].to_vec(),
        );
        let ssrc = driver.write_rtp(mid, packet).map_err(|_| ())?;
        self.sequence = self.sequence.checked_add(1).ok_or(())?;
        run.wire_position = run
            .wire_position
            .checked_add(u64::from(result.packet_frames))
            .ok_or(())?;
        self.wire_end = timestamp
            .checked_add(u64::from(result.packet_frames))
            .ok_or(())?;
        let covered = run
            .origin
            .source_start
            .checked_add(result.source_start_frames)
            .and_then(|start| start.checked_add(u64::from(result.source_frames)))
            .ok_or(())?;
        let anchor = if run.first_packet
            && !flush
            && result.source_frames != 0
            && result.source_start_frames == 0
        {
            let lead = u64::from(result.packet_frames - result.source_frames);
            let rtp = timestamp.checked_add(lead).ok_or(())?;
            let reference = reference(&self.binding, self.epoch, run.origin, ssrc, rtp);
            self.anchor = Some(Control::Anchor {
                reference: reference.clone(),
            });
            Some(reference)
        } else {
            None
        };
        run.first_packet = false;
        let mut status = self
            .observation
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if status.graph_generation == span.generation {
            if anchor.is_some() {
                status.anchor = anchor;
            }
            // A new run clears any held reading, and the tap removes
            // measurements from its previous graph or source epoch.
            if status.anchor.is_some()
                && let Some(meter) = self.measured
                && meter.end_sample <= covered
            {
                status.codec_input = Some(meter);
                self.measured = None;
            }
        }
        Ok(())
    }

    fn clear_observation(&mut self) {
        self.anchor = None;
        self.measured = None;
        let mut status = self
            .observation
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        status.anchor = None;
        status.codec_input = None;
    }
}

fn end_time_ns(span: AudioSpan, frames: usize) -> Option<u64> {
    span.born_ns?
        .checked_add((frames as u64) * 1_000_000_000 / 48_000)
}

fn reference(binding: &str, epoch: u64, initial: AudioSpan, ssrc: Ssrc, rtp: u64) -> Reference {
    Reference {
        binding: binding.to_owned(),
        ssrc: *ssrc,
        epoch: Coordinate(epoch),
        source_generation: Coordinate(initial.stream),
        source_sample: Coordinate(initial.source_start),
        rtp_timestamp: Coordinate(rtp),
        time_basis: initial.born_ns.map(|_| TimeBasis::SessionMonotonic),
        time_ns: initial.born_ns.map(Coordinate),
        uncertainty_ns: None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::playout_tests::{connected_audio, test_playout, test_provider};
    use super::*;
    use rptadv_endpoint_audio::LinkAudioQueue;
    use rptadv_endpoint_audio::source_clock::SourceClock;
    thread_local! {
        pub(super) static AFTER_PARTIAL_SPAN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    #[tokio::test]
    async fn expired_partial_frame_cannot_complete_with_fresh_contiguous_source() {
        const HALF: usize = FRAMES / 2;
        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&test_provider());
        let clock = Arc::new(SourceClock::new(Instant::now()));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
        let span = |source_start| AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start,
            born_ns: Some(clock.now_ns()),
        };
        let previous = span(96_000);
        assert_eq!(source.write(previous, &[0.2; HALF]), 0);
        let sequence = playout.sequence;
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.basis, Some(previous));
        assert_eq!(playout.used, HALF);
        assert_eq!(playout.sequence, sequence);

        tokio::time::sleep(Duration::from_nanos(EXPIRY_NS)).await;

        // Source resumes on the same stream with no coordinate gap. The old
        // half-frame must still expire before these new samples are appended.
        let fresh = span(previous.source_start + HALF as u64);
        assert_eq!(source.write(fresh, &[0.3; HALF]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.basis, Some(fresh));
        assert_eq!(playout.used, HALF);
        assert_eq!(playout.sequence, sequence);
        assert!(observation.lock().unwrap().anchor.is_none());

        let rest = span(fresh.source_start + HALF as u64);
        assert_eq!(source.write(rest, &[0.4; HALF]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.sequence, sequence + 1);
        assert!(playout.basis.is_none());
        let reference = observation.lock().unwrap().anchor.clone().unwrap();
        assert_eq!(reference.source_generation.0, fresh.stream);
        assert_eq!(reference.source_sample.0, fresh.source_start);
    }

    #[tokio::test]
    async fn source_restart_during_frame_assembly_discards_the_old_partial_span() {
        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&test_provider());
        let clock = Arc::new(SourceClock::new(Instant::now()));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(2 * FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
        let first = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: 96_000,
            born_ns: Some(clock.now_ns()),
        };
        assert_eq!(source.write(first, &[0.2; FRAMES / 2]), 0);

        let (return_source, returned) = std::sync::mpsc::channel();
        let restarting_clock = Arc::clone(&clock);
        AFTER_PARTIAL_SPAN.set(Some(Box::new(move || {
            restarting_clock.restart();
            let next = AudioSpan {
                stream: restarting_clock.stream(),
                source_start: first.source_start + (FRAMES / 2) as u64,
                ..first
            };
            assert_eq!(source.write(next, &[0.3; FRAMES]), 0);
            assert!(return_source.send(source).is_ok());
        })));
        let sequence = playout.sequence;
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.sequence, sequence);
        assert!(endpoint.egress.peek_span().is_none());
        assert!(observation.lock().unwrap().anchor.is_none());

        let mut source = returned.try_recv().unwrap();
        let current = AudioSpan {
            stream: clock.stream(),
            source_start: first.source_start + (3 * FRAMES / 2) as u64,
            born_ns: Some(clock.now_ns()),
            ..first
        };
        assert_eq!(source.write(current, &[0.3; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.sequence, sequence + 1);
        let reference = observation.lock().unwrap().anchor.clone().unwrap();
        assert_eq!(reference.source_generation.0, current.stream);
        assert_eq!(reference.source_sample.0, current.source_start);
    }

    #[tokio::test]
    async fn a_radio_reopen_discards_the_retired_opus_tail_and_unsent_anchor() {
        use super::super::playout_tests::BEFORE_RTP_HANDOFF;

        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&test_provider());
        let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
        let first = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: 96_000,
            born_ns: Some(clock.now_ns()),
        };
        assert_eq!(source.write(first, &[0.2; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let reference = observation.lock().unwrap().anchor.clone().unwrap();
        let bytes = Control::Anchor { reference }.encode().unwrap();
        // Keep the browser stalled while its real SCTP send queue fills.
        for _ in 0..32 {
            if !station
                .write_channel(
                    ChannelKind::Control,
                    false,
                    &bytes,
                    CONTROL_BYTES,
                    CONTROL_BYTES + bytes.len(),
                )
                .unwrap()
            {
                break;
            }
        }

        let last = AudioSpan {
            burst: 2,
            source_start: first.source_start + FRAMES as u64,
            born_ns: Some(clock.now_ns() - 80_000_000),
            ..first
        };
        assert_eq!(source.write(last, &[0.6; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert!(playout.basis.is_none());
        assert!(playout.run.is_some());
        assert!(playout.anchor.is_some());
        let sequence = playout.sequence;

        // Keep the WebRTC endpoint, as a physical reopen can precede graph exchange.
        // Its old encoder tail is otherwise fresh enough for idle flushing.
        clock.restart();
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.sequence, sequence);
        assert!(playout.run.is_none() && playout.anchor.is_none());
        assert!(observation.lock().unwrap().anchor.is_none());

        let after_reopen = |offset| AudioSpan {
            stream: clock.stream(),
            source_start: last.source_start + FRAMES as u64 * offset,
            born_ns: Some(clock.now_ns()),
            ..last
        };
        let replaced = after_reopen(1);
        assert_eq!(source.write(replaced, &[0.6; FRAMES]), 0);
        let reopening_clock = Arc::clone(&clock);
        BEFORE_RTP_HANDOFF.set(Some(Box::new(move || reopening_clock.restart())));
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.sequence, sequence);
        assert!(playout.run.is_none() && playout.anchor.is_none());

        let current = after_reopen(2);
        assert_eq!(source.write(current, &[0.2; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.sequence, sequence + 1);
        let anchor = observation.lock().unwrap().anchor.clone().unwrap();
        assert_eq!(anchor.source_generation.0, current.stream);
        assert_eq!(anchor.source_sample.0, current.source_start);
    }

    #[tokio::test]
    async fn idle_opus_tail_cannot_publish_an_unrepresentable_end_time() {
        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&test_provider());
        // Simulate saturation of the service-monotonic clock. The span start
        // is still fresh, but its ten milliseconds of PCM cannot end in u64.
        let epoch = Instant::now()
            .checked_sub(Duration::from_nanos(u64::MAX))
            .unwrap();
        let clock = Arc::new(SourceClock::new(epoch));
        clock.restart();
        assert_eq!(clock.now_ns(), u64::MAX);
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
        let span = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: 96_000,
            born_ns: Some(u64::MAX - 1_000_000),
        };
        let sequence = playout.sequence;
        assert_eq!(source.write(span, &[0.2; FRAMES / 2]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();

        assert_eq!(playout.basis, Some(span));
        assert_eq!(playout.used, FRAMES / 2);
        assert_eq!(playout.sequence, sequence);
        assert!(playout.run.is_none());
        assert!(observation.lock().unwrap().anchor.is_none());
    }

    #[tokio::test]
    async fn short_opus_spurts_drain_at_the_end_of_their_accepted_source() {
        let (mut station, mut browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let provider = test_provider();
        let decoder = provider.decoder(provider.encoder_bytes()).unwrap();
        let (mut playout, observation) = test_playout(&provider);
        let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
        let first_sequence = playout.sequence;
        let mut expected = 0;
        for (burst, samples, packets) in [(1, 200, 1), (2, 800, 2)] {
            // Observe the same advancing sample clock used for native callbacks.
            clock.advance(3 * FRAMES);
            clock.advance(0);
            clock.observe();
            let stamp = clock.advance(samples);
            let span = AudioSpan {
                stream: stamp.stream,
                generation: 4,
                burst,
                source_start: stamp.sample,
                born_ns: stamp.born_ns,
            };
            let speech: Vec<_> = (0..samples)
                .map(|i| (i as f32 * 0.13).sin() * 0.25)
                .collect();
            assert_eq!(source.write(span, &speech), 0);
            playout.send(&mut endpoint, &mut station, track).unwrap();
            assert_eq!(playout.sequence, first_sequence + expected);
            tokio::time::sleep(Duration::from_millis(45)).await;
            playout.send(&mut endpoint, &mut station, track).unwrap();
            expected += packets;
            assert_eq!(playout.sequence, first_sequence + expected);
            assert!(playout.run.is_none() && playout.basis.is_none());
            assert!(observation.lock().unwrap().anchor.is_none());
        }

        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while received.len() < 3 {
                tokio::select! {
                    event = station.next_event() => { event.unwrap(); }
                    event = browser.next_event() => if let Event::RtpPacket(packet) = event.unwrap() {
                        assert_eq!(decoder.inspect(&packet.payload).unwrap().frames, PACKET_FRAMES);
                        received.push((*packet.seq_no, packet.time.numer()));
                    }
                }
            }
        }).await.expect("both short spurts must reach the negotiated track");
        assert_eq!(
            received.iter().map(|packet| packet.0).collect::<Vec<_>>(),
            [first_sequence, first_sequence + 1, first_sequence + 2]
        );
        assert_eq!(received[2].1, received[1].1 + u64::from(PACKET_FRAMES));
    }

    const OPUS_CODEC_FIXTURE: &str = r#"
#include <assert.h>
#include <dlfcn.h>
#include <rptadv-codec/rptadv_codec.h>
#include <stdlib.h>
#include <string.h>

static const rptadv_codec_descriptor_v1_table *real;
static unsigned flush_calls;
static float buffered[960];
static size_t buffered_frames;
static uint32_t next_source_offset;

uint32_t rptadv_test_opus_source_offset(uint32_t offset) {
  uint32_t previous = next_source_offset;
  next_source_offset = offset;
  return previous;
}

static int32_t encode(void *context, const float *pcm, size_t frames,
                      uint8_t *packet, size_t capacity, uint32_t flush,
                      rptadv_codec_encode_result_v1 *result) {
  if (flush && flush_calls++ < 3) {
    if (frames) {
      assert(!buffered_frames && frames <= 960);
      memcpy(buffered, pcm, frames * sizeof(float));
      buffered_frames = frames;
    }
    *result = (rptadv_codec_encode_result_v1){
        .struct_size = sizeof(*result),
        .status = RPTADV_CODEC_NEED_INPUT,
        .consumed_frames = frames,
    };
    return RPTADV_CODEC_NEED_INPUT;
  }
  if (buffered_frames) {
    assert(flush && !frames);
    int32_t status = real->encode(context, buffered, buffered_frames, packet,
                                  capacity, flush, result);
    buffered_frames = 0;
    result->consumed_frames = 0;
    return status;
  }
  int32_t status = real->encode(context, pcm, frames, packet, capacity, flush, result);
  if (!flush && status == RPTADV_CODEC_COMPLETE && result->encoded_bytes &&
      next_source_offset) {
    assert(result->source_start_frames == 0);
    if (next_source_offset == UINT32_MAX) {
      /* This priming packet has no attributable source samples. */
      result->source_frames = 0;
    } else {
      /* The report begins after an unattributed silent source prefix. */
      assert(next_source_offset < result->source_frames);
      result->source_start_frames = next_source_offset;
      result->source_frames -= next_source_offset;
    }
    next_source_offset = 0;
  }
  return status;
}

const rptadv_codec_descriptor_v1_table *rptadv_codec_descriptor_v1(void) {
  static rptadv_codec_descriptor_v1_table fixture;
  if (!real) {
    const char *path = getenv("RPTADV_TEST_WEBRTC_OPUS");
    void *library =
        dlopen(path ? path : "librptadv_codec_opus.so.1", RTLD_NOW | RTLD_LOCAL);
    assert(library);
    const rptadv_codec_descriptor_v1_table *(*descriptor)(void) =
        dlsym(library, "rptadv_codec_descriptor_v1");
    assert(descriptor && descriptor != rptadv_codec_descriptor_v1);
    real = descriptor();
    assert(real && real->struct_size >= sizeof(fixture));
    fixture = *real;
    fixture.struct_size = sizeof(fixture);
    fixture.encode = encode;
  }
  return &fixture;
}
"#;

    fn opus_fixture_provider(selector: &str, child: &str) -> Option<OpusProvider> {
        use std::{env, path::Path};

        if env::var_os(child).is_none() {
            crate::fixture::run_native_preload(selector, child, OPUS_CODEC_FIXTURE);
            return None;
        }
        let fixture = env::var_os("LD_PRELOAD").unwrap();
        Some(OpusProvider::load_from(Path::new(&fixture)).unwrap())
    }

    #[tokio::test]
    async fn stalled_opus_flush_is_bounded_even_after_source_was_accepted() {
        const CHILD: &str = "RPTADV_TEST_WEBRTC_OPUS_DRAIN_CHILD";
        const SELECTOR: &str = "transport::playout::tests::stalled_opus_flush_is_bounded_even_after_source_was_accepted";
        let Some(provider) = opus_fixture_provider(SELECTOR, CHILD) else {
            return;
        };
        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&provider);
        let clock = Arc::new(SourceClock::new(Instant::now()));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
        let span = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: 96_000,
            born_ns: Some(clock.now_ns()),
        };
        let sequence = playout.sequence;
        let pcm = [0.2; FRAMES / 2];
        assert_eq!(source.write(span, &pcm), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let idle = end_time_ns(span, pcm.len()).unwrap() + FRAME_NS;
        assert_eq!(
            playout.finish_if_idle(&endpoint, &mut station, track, idle),
            Err(())
        );
        assert_eq!(playout.sequence, sequence);
        assert_eq!(playout.wire_end, 0);
        assert!(observation.lock().unwrap().anchor.is_none());

        // The provider still owns the real samples. A fourth call would emit
        // them, but production stops the media lane at its three-step limit.
        let delayed = playout
            .encoder
            .encode(&[], &mut playout.encoded, true)
            .unwrap();
        assert_eq!(delayed.consumed_frames, 0);
        assert_eq!(delayed.source_frames as usize, pcm.len());
        assert_eq!(delayed.packet_frames, PACKET_FRAMES);
        let decoder = provider.decoder(provider.encoder_bytes()).unwrap();
        assert_eq!(
            decoder
                .inspect(&playout.encoded[..delayed.encoded_bytes])
                .unwrap()
                .frames,
            PACKET_FRAMES
        );
    }

    #[tokio::test]
    async fn real_opus_packets_without_the_first_source_sample_have_no_anchor() {
        const CHILD: &str = "RPTADV_TEST_WEBRTC_OPUS_SOURCE_CHILD";
        const SELECTOR: &str = "transport::playout::tests::real_opus_packets_without_the_first_source_sample_have_no_anchor";
        let Some(provider) = opus_fixture_provider(SELECTOR, CHILD) else {
            return;
        };
        let process = libloading::os::unix::Library::this();
        // SAFETY: the isolated fixture exports this exact scalar interface.
        let source_offset = unsafe {
            process
                .get::<unsafe extern "C" fn(u32) -> u32>(b"rptadv_test_opus_source_offset\0")
                .unwrap()
        };

        let (mut station, mut browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let decoder = provider.decoder(provider.encoder_bytes()).unwrap();
        let (mut playout, observation) = test_playout(&provider);
        let clock = Arc::new(SourceClock::new(Instant::now()));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);

        // The first encoded packet is all pre-roll or reports only the
        // source suffix after its silent prefix, respectively.
        for (burst, offset) in [(1, u32::MAX), (2, 120)] {
            let span = AudioSpan {
                stream: clock.stream(),
                generation: 4,
                burst,
                source_start: 96_000 + (burst - 1) * FRAMES as u64,
                born_ns: Some(clock.now_ns()),
            };
            let pcm: [f32; FRAMES] = std::array::from_fn(|i| {
                if (i as u32) < offset {
                    0.0
                } else {
                    (i as f32 * 0.13).sin() * 0.25
                }
            });
            let sequence = playout.sequence;
            // SAFETY: the scalar chooses a report shape for the next real packet.
            assert_eq!(unsafe { source_offset(offset) }, 0);
            assert_eq!(source.write(span, &pcm), 0);
            playout.send(&mut endpoint, &mut station, track).unwrap();
            // SAFETY: zero reads and clears the pending fixture selection.
            assert_eq!(unsafe { source_offset(0) }, 0);
            assert_eq!(playout.sequence, sequence + 1);

            let packet = tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    tokio::select! {
                        event = station.next_event() => { event.unwrap(); }
                        event = browser.next_event() => if let webrtc::Event::RtpPacket(packet) = event.unwrap() {
                            break packet;
                        }
                    }
                }
            })
            .await
            .expect("the valid Opus packet reaches the browser");
            assert_eq!(*packet.seq_no, sequence);
            assert_eq!(packet.header.payload_type, track.1);
            assert_eq!(
                decoder.inspect(&packet.payload).unwrap().frames,
                PACKET_FRAMES
            );
            let status = observation.lock().unwrap();
            assert!(status.anchor.is_none());
            assert!(status.codec_input.is_none());
        }
    }

    #[tokio::test]
    async fn buffered_opus_input_does_not_advance_playout_until_a_packet_exists() {
        const HALF: usize = FRAMES / 2;
        let (mut station, mut browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let provider = test_provider();
        let decoder = provider.decoder(provider.encoder_bytes()).unwrap();
        let (mut playout, observation) = test_playout(&provider);
        let clock = Arc::new(SourceClock::new(Instant::now() - Duration::from_secs(1)));
        clock.restart();
        let (_source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let sequence = playout.sequence;
        let first = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: 96_000,
            born_ns: Some(clock.now_ns() - FRAME_NS),
        };
        let voice: [f32; FRAMES] = std::array::from_fn(|i| (i as f32 * 0.13).sin() * 0.2);

        // Exercise the codec handoff directly. The queue normally assembles full frames.
        playout.pcm[..HALF].copy_from_slice(&voice[..HALF]);
        playout
            .packet(&endpoint, &mut station, track, first, HALF, false)
            .unwrap();
        assert_eq!(playout.sequence, sequence);
        assert_eq!(playout.wire_end, 0);
        assert!(observation.lock().unwrap().anchor.is_none());

        let second = AudioSpan {
            source_start: first.source_start + HALF as u64,
            born_ns: end_time_ns(first, HALF),
            ..first
        };
        playout.pcm[..HALF].copy_from_slice(&voice[HALF..]);
        playout
            .packet(&endpoint, &mut station, track, second, HALF, false)
            .unwrap();
        assert_eq!(playout.sequence, sequence + 1);
        let anchor = observation.lock().unwrap().anchor.clone().unwrap();
        assert_eq!(anchor.source_sample.0, first.source_start);

        let packet = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                tokio::select! {
                    event = station.next_event() => { event.unwrap(); }
                    event = browser.next_event() => if let webrtc::Event::RtpPacket(packet) = event.unwrap() {
                        break packet;
                    }
                }
            }
        }).await.expect("the completed Opus packet reaches the browser");
        assert_eq!(*packet.seq_no, sequence);
        assert_eq!(packet.header.payload_type, track.1);
        assert_eq!(
            decoder.inspect(&packet.payload).unwrap().frames,
            PACKET_FRAMES
        );
    }

    #[tokio::test]
    async fn packet_discards_a_retained_run_from_a_different_source_stream() {
        const HALF: usize = FRAMES / 2;
        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&test_provider());
        let clock = Arc::new(SourceClock::new(Instant::now()));
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(Arc::clone(&clock), egress);
        let first_span = |frames| {
            clock.restart();
            // Map the reopened source clock without leaving a sample gap.
            clock.advance(0);
            clock.observe();
            let stamp = clock.advance(frames);
            AudioSpan {
                stream: stamp.stream,
                generation: 4,
                burst: 1,
                source_start: stamp.sample,
                born_ns: Some(stamp.born_ns.unwrap()),
            }
        };

        let retired = first_span(FRAMES);
        assert_eq!(source.write(retired, &[0.2; FRAMES]), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        assert_eq!(playout.run.as_ref().unwrap().origin, retired);
        assert!(observation.lock().unwrap().anchor.is_some());
        let sequence = playout.sequence;

        // Exercise packet's own encoder boundary before send observes the
        // route change. Graph, burst and next sample match the retained run.
        let fresh = first_span(HALF);
        assert_ne!(fresh.stream, retired.stream);
        assert_eq!(fresh.source_start, playout.run.as_ref().unwrap().end);
        playout.pcm[..HALF].fill(0.3);
        playout
            .packet(&endpoint, &mut station, track, fresh, HALF, false)
            .unwrap();
        let run = playout.run.as_ref().unwrap();
        assert_eq!(run.origin, fresh);
        assert_eq!(run.end, fresh.source_start + HALF as u64);
        assert_eq!(run.wire_position, 0);
        assert_eq!(playout.sequence, sequence);
        assert!(observation.lock().unwrap().anchor.is_none());
    }

    #[tokio::test]
    async fn partial_codec_consumption_cannot_advance_the_negotiated_track() {
        let (mut station, _browser, mid) = connected_audio().await;
        let track = (mid, station.opus_payload(mid).unwrap());
        let (mut playout, observation) = test_playout(&test_provider());
        let clock = Arc::new(SourceClock::new(Instant::now()));
        clock.restart();
        let (mut source, egress) = LinkAudioQueue::new(FRAMES, 2).unwrap().into_endpoints();
        let mut endpoint = Endpoint::for_playout_test(clock.clone(), egress);
        let first = AudioSpan {
            stream: clock.stream(),
            generation: 4,
            burst: 1,
            source_start: 96_000,
            born_ns: Some(clock.now_ns()),
        };
        let voice = [0.2; FRAMES];
        assert_eq!(source.write(first, &voice), 0);
        playout.send(&mut endpoint, &mut station, track).unwrap();
        let anchor = observation.lock().unwrap().anchor.clone().unwrap();
        let expected = (
            playout.sequence,
            playout.wire_end,
            playout.run.as_ref().unwrap().end,
        );

        // Put the real encoder in a legal pending state the exact-frame owner
        // does not normally encounter. It can accept only the remaining half.
        let pending = &voice[..FRAMES / 2];
        let result = playout
            .encoder
            .encode(pending, &mut playout.encoded, false)
            .unwrap();
        assert_eq!(result.consumed_frames, pending.len());
        assert_eq!(result.encoded_bytes, 0);

        let next = AudioSpan {
            source_start: first.source_start + FRAMES as u64,
            born_ns: Some(clock.now_ns()),
            ..first
        };
        assert_eq!(source.write(next, &voice), 0);
        assert_eq!(playout.send(&mut endpoint, &mut station, track), Err(()));
        assert_eq!(
            (
                playout.sequence,
                playout.wire_end,
                playout.run.as_ref().unwrap().end
            ),
            expected
        );
        assert_eq!(observation.lock().unwrap().anchor.as_ref(), Some(&anchor));
    }
}
