//! Admit Opus only after the exact station grant and the receiver's timed sample lease.

use super::*;
use rptadv_endpoint_audio::status_meter::{Reader, Span, Tap};
use rptadv_jitter_client::{Admission, Jitter, JitterProvider, Kind};
use webrtc::{
    Frequency, ReceiveGate, RtpPacket, SenderFeedback, Ssrc,
    channel::{Control, Coordinate, Lease, Reference},
    opus::{CLOCK_HZ, DecodeSpan, OpusDecoder, RECEIVE_FRAMES},
    quality::ReceiverQuality,
    reports::SenderReports,
};

pub(super) const MAX_RTP_PAYLOAD: usize = 65_527;
const KEY_LIFETIME: Duration = Duration::from_millis(TIMING_LIFETIME_MS as u64);
const SILENCE_TIMEOUT: Duration = Duration::from_secs(1);
const INITIAL_KEY_WAIT: Duration = Duration::from_millis(500);
const MAX_MEDIA_AGE: Duration = Duration::from_millis(200);
const MAX_RTP_GAP: u64 = CLOCK_HZ as u64 / 5;
const RTP_OBSERVATION_INTERVAL: Duration = Duration::from_millis(250);
const FRAME_ORIGINS: usize = 48;

// Both clocks must show a pause, within the existing media-age tolerance.
fn short_loss(gap: u64, elapsed: Duration) -> bool {
    let tolerated =
        elapsed.saturating_add(MAX_MEDIA_AGE).as_nanos() * u128::from(CLOCK_HZ) / 1_000_000_000;
    (MAX_RTP_GAP..u64::from(CLOCK_HZ)).contains(&gap)
        && elapsed >= MAX_MEDIA_AGE
        && u128::from(gap) <= tolerated
}

pub(super) struct Receiver {
    clock: Instant,
    binding: String,
    generation: u64,
    next_grant: u64,
    observation: Arc<Mutex<WebRtcObservation>>,
    keys: Arc<ReceiveStatus>,
    decoded: Tap,
    decoded_reader: Reader,
    reports: SenderReports,
    source: Option<(Ssrc, u64)>,
    talk: Option<Talk>,
    last_timestamp_end: Option<u64>,
    writer_frame: Option<u64>,
    decoder: OpusDecoder,
    jitter: Jitter,
    received: HashMap<u64, Instant>,
    packet: Vec<u8>,
    pcm: Vec<f32>,
    spans: [DecodeSpan; FRAME_ORIGINS],
    waiting: Option<Pending>,
}

struct Talk {
    id: u64,
    input: Arc<ingress::Gate>,
    start_deadline: Instant,
    last_original: Option<Instant>,
    observed: bool,
    watermark: Option<u64>,
    gate: ReceiveGate,
    sample_open: bool,
    admitted_end: Option<u64>,
    resume_floor: Option<u64>,
    fresh_after: Option<Instant>,
    reference: Option<Reference>,
    next_rtp: Option<u64>,
    last_observation: Option<ReportedRtp>,
}

impl Talk {
    fn silence_deadline(&self) -> Instant {
        // Timing traffic alone cannot keep a silent source authorized. Until
        // both observation and permission exist the startup deadline stands.
        match (self.last_original, self.gate.silence_deadline()) {
            (Some(received), Some(lease_limit)) => lease_limit.min(received + SILENCE_TIMEOUT),
            _ => self.start_deadline,
        }
    }
}

struct ReportedRtp {
    end: u64,
    received_at: Instant,
    reported_at: Instant,
}

struct Pending {
    rtp_start: u64,
    skip: usize,
    end: usize,
    gap: u64,
    spans: usize,
    birth: Instant,
}

/// Open a fresh decoder that can attest the origin of its PCM output.
pub(super) fn open_provenance_decoder(provider: &OpusProvider) -> Result<OpusDecoder, ()> {
    let decoder = provider.decoder(MAX_RTP_PAYLOAD).map_err(|_| ())?;
    if !decoder.supports_provenance() {
        return Err(());
    }
    Ok(decoder)
}

impl Receiver {
    pub(super) fn new(
        provider: &OpusProvider,
        jitter: &Arc<JitterProvider>,
        key: WorkKey,
        binding: Id,
        observation: Arc<Mutex<WebRtcObservation>>,
        keys: Arc<ReceiveStatus>,
    ) -> Result<Self, ()> {
        let decoder = open_provenance_decoder(provider)?;
        let (decoded, decoded_reader) = Tap::new();
        Ok(Self {
            clock: Instant::now(),
            binding: binding.to_string(),
            generation: key.ice_generation,
            next_grant: 0,
            observation,
            keys,
            decoded,
            decoded_reader,
            reports: SenderReports::default(),
            source: None,
            talk: None,
            last_timestamp_end: None,
            writer_frame: None,
            decoder,
            jitter: jitter
                .create(CLOCK_HZ, CLOCK_HZ / 400, MAX_RTP_PAYLOAD, [20, 40, 100])
                .map_err(|_| ())?,
            received: HashMap::new(),
            packet: vec![0; MAX_RTP_PAYLOAD],
            pcm: vec![0.0; RECEIVE_FRAMES],
            spans: [DecodeSpan::default(); FRAME_ORIGINS],
            waiting: None,
        })
    }

    /// Share this ICE generation's receive-key observations with the station.
    pub(super) fn receive_status(&self) -> Arc<ReceiveStatus> {
        Arc::clone(&self.keys)
    }

    /// The old graph retires its accepted prefix. A compatible redirect keeps
    /// the exact connection's clock, codec history and unaccepted suffix.
    pub(super) fn endpoint_changed(&mut self) {
        self.writer_frame = None;
    }

    /// Keep the grant and RTP high-water marks while retiring the old ICE media.
    pub(super) fn restart(&mut self, key: WorkKey, keys: Arc<ReceiveStatus>) -> Result<(), ()> {
        self.generation = key.ice_generation;
        self.keys = keys;
        self.writer_frame = None;
        self.reset()
    }

    fn reset(&mut self) -> Result<(), ()> {
        self.talk = None;
        self.reports = SenderReports::default();
        self.source = None;
        {
            let mut view = self
                .observation
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            view.sender_rate = None;
            view.decoded = None;
            view.receiver_quality.clear();
        }
        self.flush_samples()
    }

    fn flush_samples(&mut self) -> Result<(), ()> {
        self.waiting = None;
        self.received.clear();
        self.jitter.reset().map_err(|_| ())?;
        self.decoder.reset().map_err(|_| ())
    }

    fn release(&mut self, endpoint: &Endpoint) -> Result<(), ()> {
        endpoint.ingress.revoke();
        self.keys
            .observe(endpoint.clock.now_ns() / 1_000_000, false);
        self.reset()
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.talk.as_ref().map(|talk| {
            let silence = talk.silence_deadline();
            if talk.sample_open {
                talk.gate
                    .deadline()
                    .map_or(silence, |sample| sample.min(silence))
            } else {
                silence
            }
        })
    }

    pub(super) fn expire(&mut self, now: Instant, endpoint: &Endpoint) -> Result<(), ()> {
        // Compatible graph redirects retain a talk, but must not hide a mute
        // on the old endpoint between the receiver's last two polls.
        if let Some(talk) = &mut self.talk
            && !Arc::ptr_eq(&talk.input, &endpoint.ingress.gate)
        {
            if talk.input.interrupted.load(Ordering::Acquire) {
                return self.release(endpoint);
            }
            talk.input = endpoint.ingress.gate.clone();
        }
        let Some(talk) = &mut self.talk else {
            return Ok(());
        };
        let silence = talk.silence_deadline();
        if now >= silence || !endpoint.admitted() || endpoint.ingress.rx_muted() {
            return self.release(endpoint);
        }
        if talk.sample_open && talk.gate.deadline().is_some_and(|sample| now >= sample) {
            talk.sample_open = false;
            talk.resume_floor = talk
                .resume_floor
                .max(talk.admitted_end)
                .max(self.last_timestamp_end);
            self.last_timestamp_end = self.last_timestamp_end.max(talk.resume_floor);
            talk.next_rtp = None;
            endpoint.ingress.suspend_samples();
            self.keys
                .observe(endpoint.clock.now_ns() / 1_000_000, false);
            self.flush_samples()?;
        }
        Ok(())
    }

    pub(super) fn control(
        &mut self,
        bytes: &[u8],
        endpoint: &Endpoint,
        driver: &mut UdpDriver,
        now: Instant,
    ) -> Result<(), ()> {
        self.expire(now, endpoint)?;
        match Control::decode(bytes) {
            Some(
                ref request @ (Control::RequestTalk { ice_generation }
                | Control::RequestObservedTalk { ice_generation }),
            ) if ice_generation.0 == self.generation
                && self.talk.is_none()
                && endpoint.admitted()
                && endpoint.ingress.begin_talk() =>
            {
                let grant = self.next_grant.checked_add(1).ok_or(())?;
                let bytes = Control::TalkGranted {
                    grant: Coordinate(grant),
                    epoch: Coordinate(grant),
                }
                .encode()
                .ok_or(())?;
                if driver
                    .write_channel(ChannelKind::Control, false, &bytes, 4096, 4096)
                    .map_err(|_| ())?
                {
                    self.next_grant = grant;
                    self.talk = Some(Talk {
                        id: grant,
                        input: endpoint.ingress.gate.clone(),
                        start_deadline: now + INITIAL_KEY_WAIT,
                        last_original: None,
                        observed: matches!(request, Control::RequestObservedTalk { .. }),
                        watermark: None,
                        gate: ReceiveGate::new_resumable(
                            grant,
                            grant,
                            KEY_LIFETIME,
                            SILENCE_TIMEOUT,
                        ),
                        sample_open: false,
                        admitted_end: None,
                        resume_floor: None,
                        fresh_after: None,
                        reference: None,
                        next_rtp: None,
                        last_observation: None,
                    });
                }
            }
            Some(Control::ReleaseTalk { grant, epoch })
                if grant == epoch && self.talk.as_ref().is_some_and(|talk| talk.id == grant.0) =>
            {
                self.release(endpoint)?;
            }
            Some(Control::Anchor { reference }) => {
                if let Some(talk) = &mut self.talk
                    && !talk.observed
                    && reference.epoch.0 == talk.id
                    && reference.binding == self.binding
                    && reference.uncertainty_ns.is_some()
                {
                    if talk
                        .reference
                        .as_ref()
                        .is_some_and(|current| current != &reference)
                    {
                        self.release(endpoint)?;
                    } else {
                        talk.reference = Some(reference);
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn sender_feedback(&mut self, feedback: &SenderFeedback) {
        if let Some((ssrc, rtp)) = self.source
            && feedback.sender_info.ssrc == ssrc
        {
            let rate = self.reports.record(feedback, ssrc, rtp);
            self.observation
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .sender_rate = rate;
        }
    }

    pub(super) fn timing(
        &mut self,
        bytes: &[u8],
        endpoint: &Endpoint,
        now: Instant,
    ) -> Result<(), ()> {
        self.expire(now, endpoint)?;
        let Some(message) = Lease::decode(bytes) else {
            if let Some(record) = ReceiverQuality::decode(bytes) {
                self.receiver_quality(record, now);
            }
            return Ok(());
        };
        if let Some(talk) = &mut self.talk
            && talk.reference.is_some()
            && message.end.0.saturating_sub(message.start.0) <= u64::from(CLOCK_HZ)
            && let Some(lease) = message.with_local_expiry(now + KEY_LIFETIME)
        {
            let deadline = endpoint.clock.at_ns(lease.expires_at);
            let resuming = !talk.sample_open && talk.gate.deadline().is_some();
            if talk.gate.update(now, lease) {
                if resuming {
                    talk.fresh_after = Some(now);
                }
                talk.sample_open = true;
                endpoint.ingress.set_deadline(deadline);
            }
        }
        Ok(())
    }

    fn receiver_quality(&mut self, record: ReceiverQuality, now: Instant) {
        let Some(talk) = &mut self.talk else { return };
        let Some(reference) = &talk.reference else {
            return;
        };
        if self.source.is_none()
            || record.rate_hz != CLOCK_HZ
            || !record.matches_source(
                &self.binding,
                Coordinate(talk.id),
                reference.source_generation,
                Coordinate(talk.id),
            )
            || !talk.gate.permits(now, Some(record.start.0..record.end.0))
        {
            return;
        }
        let mut view = self
            .observation
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let quantity = record.measurement.quantity();
        if let Some(previous) = view
            .receiver_quality
            .iter_mut()
            .find(|previous| previous.measurement.quantity() == quantity)
        {
            if record.end.0 > previous.end.0 {
                *previous = record;
            }
        } else {
            view.receiver_quality.push(record);
        }
    }

    pub(super) fn packet(
        &mut self,
        packet: &RtpPacket,
        driver: &mut UdpDriver,
        payload: Pt,
        endpoint: &Endpoint,
        now: Instant,
    ) -> Result<(), ()> {
        self.expire(now, endpoint)?;
        if self.waiting.is_some()
            || packet.header.payload_type != payload
            || packet.time.frequency() != Frequency::FORTY_EIGHT_KHZ
            || !endpoint.admitted()
        {
            return Ok(());
        }
        let Some(talk) = &mut self.talk else {
            return Ok(());
        };
        let Ok(shape) = self.decoder.inspect(&packet.payload) else {
            return Ok(());
        };
        let start = packet.time.numer();
        let Some(end) = start.checked_add(u64::from(shape.frames)) else {
            return self.release(endpoint);
        };
        if start as u32 != packet.header.timestamp {
            return self.release(endpoint);
        }
        if self
            .last_timestamp_end
            .is_some_and(|previous| end <= previous)
            || now.saturating_duration_since(packet.timestamp) >= MAX_MEDIA_AGE
        {
            return Ok(());
        }
        if talk
            .reference
            .as_ref()
            .is_some_and(|reference| reference.ssrc != *packet.header.ssrc)
        {
            return self.release(endpoint);
        }
        if talk.watermark.is_some_and(|cut| start < cut)
            || talk.resume_floor.is_some_and(|cut| start < cut)
            || talk
                .fresh_after
                .is_some_and(|fresh| packet.timestamp < fresh)
        {
            return Ok(());
        }
        let first_observation = talk.reference.is_none();
        // Keep refreshes on the current audio stream even if the browser's
        // predicted lease window no longer covers the arriving packet.
        if talk.observed
            && (first_observation
                || talk.last_observation.as_ref().is_some_and(|previous| {
                    start >= previous.end
                        && packet.timestamp > previous.received_at
                        && now.duration_since(previous.reported_at) >= RTP_OBSERVATION_INTERVAL
                        && talk
                            .next_rtp
                            .is_some_and(|next| start >= next && start - next < MAX_RTP_GAP)
                }))
        {
            let reference = Reference {
                binding: self.binding.clone(),
                ssrc: *packet.header.ssrc,
                epoch: Coordinate(talk.id),
                source_generation: Coordinate(self.generation),
                source_sample: Coordinate(start),
                rtp_timestamp: Coordinate(start),
                time_basis: None,
                time_ns: None,
                uncertainty_ns: None,
            };
            let observation = Control::ObservedRtp {
                reference: reference.clone(),
                received_at_ns: Coordinate(endpoint.clock.at_ns(packet.timestamp)),
            }
            .encode()
            .ok_or(())?;
            if driver
                .write_channel(ChannelKind::Control, false, &observation, 4096, 4096)
                .map_err(|_| ())?
            {
                talk.last_observation = Some(ReportedRtp {
                    end,
                    received_at: packet.timestamp,
                    reported_at: now,
                });
                if first_observation {
                    talk.reference = Some(reference);
                    talk.watermark = Some(end);
                    talk.last_original = Some(packet.timestamp);
                }
            }
            if first_observation {
                return Ok(());
            }
        }
        let Some(reference) = &talk.reference else {
            return Ok(());
        };
        let uncertainty = if talk.observed {
            // Relative RTP coordinates map to themselves. In this mode the
            // sender capture clock and one-way network delay are unavailable.
            Some(0)
        } else {
            reference.uncertainty_ns.map(|span| {
                (u128::from(span.0) * u128::from(CLOCK_HZ)).div_ceil(1_000_000_000) as u64
            })
        };
        let possible = uncertainty.and_then(|frames| {
            reference
                .positions()
                .possible_source_window(talk.id, start..end, frames)
        });
        if !talk.gate.permits(now, possible) {
            return Ok(());
        }
        if let (Some(next), Some(previous)) = (talk.next_rtp, talk.last_original) {
            let gap = start.saturating_sub(next);
            let elapsed = packet.timestamp.saturating_duration_since(previous);
            // A timing channel can stay healthy while audio is lost. Reset stale
            // playout only for a real pause consistent with the RTP clock. An
            // abrupt timestamp jump still takes the discontinuity path below.
            if short_loss(gap, elapsed) {
                talk.next_rtp = None;
                talk.resume_floor = Some(start);
                talk.fresh_after = Some(packet.timestamp);
                self.flush_samples()?;
            }
        }
        if self.source.is_none_or(|(_, previous)| start > previous) {
            self.source = Some((packet.header.ssrc, start));
        }
        self.received
            .retain(|_, birth| now.saturating_duration_since(*birth) < MAX_MEDIA_AGE);
        let arrival = elapsed_ns(self.clock, packet.timestamp);
        if self
            .jitter
            .put(start, shape.frames, arrival, &packet.payload)
            .map_err(|_| ())?
            == Admission::Accepted
        {
            self.received.insert(start, packet.timestamp);
            let talk = self.talk.as_mut().ok_or(())?;
            if talk.admitted_end.is_none_or(|previous| end > previous) {
                talk.admitted_end = Some(end);
                talk.last_original = talk.last_original.max(Some(packet.timestamp));
            }
        }
        Ok(())
    }

    fn take_fresh_arrival(
        received: &mut HashMap<u64, Instant>,
        timestamp: u64,
        now: Instant,
    ) -> Option<Instant> {
        received
            .remove(&timestamp)
            .filter(|birth| now.saturating_duration_since(*birth) < MAX_MEDIA_AGE)
    }

    pub(super) fn tick(&mut self, now: Instant, endpoint: &mut Endpoint) -> Result<(), ()> {
        self.expire(now, endpoint)?;
        let Some(talk) = &mut self.talk else {
            return Ok(());
        };
        if !talk.gate.current(now) {
            return Ok(());
        }
        let now_ns = elapsed_ns(self.clock, now);
        for _ in 0..8 {
            if self.waiting.is_none() {
                let decision = self
                    .jitter
                    .get(now_ns, self.jitter.release_span(), &mut self.packet)
                    .map_err(|_| ())?;
                match decision.kind {
                    Kind::NotDue => break,
                    Kind::Insertion => self.jitter.advance(now_ns, 0).map_err(|_| ())?,
                    Kind::Missing => {
                        self.jitter.advance(now_ns, 0).map_err(|_| ())?;
                        // Only real captured input can start or extend the RF source.
                        // The PCM ring owns any playout concealment of this gap.
                    }
                    Kind::Packet => {
                        let Some(birth) =
                            Self::take_fresh_arrival(&mut self.received, decision.timestamp, now)
                        else {
                            self.jitter.advance(now_ns, 0).map_err(|_| ())?;
                            continue;
                        };
                        let skip = usize::try_from(
                            self.last_timestamp_end
                                .map_or(0, |end| end.saturating_sub(decision.timestamp))
                                .max(u64::from(
                                    decision.start_offset.saturating_neg().max(0) as u32
                                )),
                        )
                        .map_err(|_| ())?;
                        let Ok(result) = self.decoder.decode(
                            &self.packet[..decision.length],
                            &mut self.pcm,
                            &mut self.spans,
                        ) else {
                            return self.release(endpoint);
                        };
                        if result.frames != decision.span as usize {
                            return self.release(endpoint);
                        }
                        let spans = result.span_count.ok_or(())?;
                        let start = decision.timestamp.checked_add(skip as u64).ok_or(())?;
                        let gap = talk.next_rtp.map_or(0, |next| start.saturating_sub(next));
                        if gap >= MAX_RTP_GAP {
                            return self.release(endpoint);
                        }
                        self.waiting = Some(Pending {
                            gap,
                            rtp_start: decision.timestamp,
                            skip: skip.min(result.frames),
                            end: result.frames,
                            spans,
                            birth,
                        });
                    }
                }
            }
            if let Some(mut claim) = self.waiting.take() {
                if now.saturating_duration_since(claim.birth) >= MAX_MEDIA_AGE {
                    return self.release(endpoint);
                }
                if claim.gap != 0
                    && let Some(cursor) = self.writer_frame
                {
                    // PCM blocks carry absolute start positions across a missing interval.
                    self.writer_frame = Some(cursor.checked_add(claim.gap).ok_or(())?);
                }
                // A redirect starts at zero. A retried suffix must never inherit the old gap.
                claim.gap = 0;
                while claim.skip < claim.end {
                    let origin = self.spans[..claim.spans]
                        .iter()
                        .find(|span| {
                            (span.offset_frames as usize
                                ..(span.offset_frames + span.frame_count) as usize)
                                .contains(&claim.skip)
                        })
                        .ok_or(())?;
                    let end = (origin.offset_frames + origin.frame_count) as usize;
                    let frames = end - claim.skip;
                    let start = self.writer_frame.unwrap_or(0);
                    let accepted = if origin.origin == 0 {
                        let accepted = endpoint.ingress.write(
                            &self.pcm[claim.skip..end],
                            self.generation,
                            start,
                            endpoint.clock.at_ns(claim.birth),
                        );
                        if accepted != 0 {
                            self.keys
                                .observe(endpoint.clock.at_ns(now) / 1_000_000, true);
                            let mut observed = self
                                .observation
                                .lock()
                                .unwrap_or_else(|error| error.into_inner());
                            self.decoded.observe(
                                Span {
                                    graph_generation: observed.graph_generation,
                                    source_generation: self.generation,
                                    first_sample: claim
                                        .rtp_start
                                        .checked_add(claim.skip as u64)
                                        .ok_or(())?,
                                    end_ms: endpoint.clock.at_ns(claim.birth) / 1_000_000,
                                },
                                &self.pcm[claim.skip..claim.skip + accepted],
                            );
                            if let Some(reading) = self.decoded_reader.latest() {
                                observed.decoded = Some(reading);
                            }
                        }
                        accepted
                    } else if self.writer_frame.is_some() {
                        // A recovered coding unit adds only a counted source gap.
                        frames
                    } else {
                        // The initial source anchor belongs to the first original sample.
                        claim.skip = end;
                        continue;
                    };
                    claim.skip += accepted;
                    self.writer_frame = Some(start.checked_add(accepted as u64).ok_or(())?);
                    if accepted < frames {
                        self.waiting = Some(claim);
                        return Ok(());
                    }
                }
                let end = claim.rtp_start.checked_add(claim.end as u64).ok_or(())?;
                let end = self.last_timestamp_end.map_or(end, |last| end.max(last));
                self.last_timestamp_end = Some(end);
                talk.next_rtp = Some(end);
                self.jitter.advance(now_ns, 0).map_err(|_| ())?;
            }
        }
        Ok(())
    }
}

fn elapsed_ns(clock: Instant, at: Instant) -> u64 {
    at.saturating_duration_since(clock)
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests;
