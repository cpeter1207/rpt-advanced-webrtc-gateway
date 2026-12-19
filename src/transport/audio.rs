//! Station PCM and, for transceivers, an independent release stream per attachment.
use super::*;
use crate::control::Grant;
#[cfg(test)]
use crate::test_pcm::now_ns;
use ingress::Gate;
use rptadv_endpoint_audio::{AudioSpan, LinkAudioProducer, LinkAudioQueue};
use rptadv_gateway_media_sdk::{
    Audio, Event as Signal, EventKind, Events, Lease, MAX_FRAMES as FRAMES, PcmGrant, Pump,
    ScheduledReceive, Sdk, Span,
};
use std::{io, num::NonZeroU64, path::Path};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

pub(crate) fn load_pcm_sdk() -> io::Result<Sdk> {
    // The service loads the installed ABI by its fixed SONAME.
    let sdk = unsafe { Sdk::load_verified(Path::new("librptadv_gateway_pcm.so.1")) }?;
    sdk.require_worker()?;
    Ok(sdk)
}

pub(crate) fn sdk_grant(grant: &Grant) -> PcmGrant {
    PcmGrant {
        station: *grant.station.as_bytes(),
        worker: *grant.worker.as_bytes(),
        endpoint: *grant.endpoint.as_bytes(),
        generation: grant.generation,
        downlink: grant.downlink,
        uplink: grant.uplink,
        expires: grant.expires,
        rate: grant.rate,
    }
}

const MAX_AGE: u64 = 200_000_000;
const TALK_WINDOW: u64 = 100_000_000;

pub struct AttachmentControl {
    pub(crate) origin_ms: u64,
    lease: Lease,
    gate: Arc<Gate>,
    admitted: Arc<AtomicBool>,
    transceive: bool,
}

impl AttachmentControl {
    pub fn mute(&self, muted: bool) {
        if !self.transceive {
            return;
        }
        if muted {
            self.gate.muted.store(true, Ordering::Release);
            self.gate.interrupted.store(true, Ordering::Release);
            self.gate.revoke();
        } else {
            self.gate.muted.store(false, Ordering::Release);
        }
    }
    pub fn renew(&self, now: u64, next: &Grant) -> bool {
        self.admitted.load(Ordering::Acquire) && self.lease.renew(now, &sdk_grant(next)).is_ok()
    }
    pub fn retire(&self) {
        self.admitted.store(false, Ordering::Release);
        self.gate.revoke();
    }
}

pub struct AudioRoute {
    worker: Pump,
    pipe: Pipe,
}

struct Pipe {
    sdk: Sdk,
    closed: Arc<AtomicBool>,
    control: Arc<AttachmentControl>,
    source: Arc<SourceClock>,
    release: Option<UnixStream>,
    pcm_floor: u64,
    down: ScheduledReceive,
    output: LinkAudioProducer,
    up: Audio,
    decoded: LinkAudioConsumer,
    events: Events,
    key_serial: u64,
    hard_stop: u64,
    grant: Grant,
    burst: u64,
    expected_token: Option<u64>,
}

impl AudioRoute {
    #[cfg(test)]
    pub fn accept(
        stream: &std::os::unix::net::UnixStream,
        grant: Grant,
        direction: Direction,
        closed: Arc<AtomicBool>,
        release: Option<UnixStream>,
    ) -> io::Result<(Self, Endpoint, Arc<AttachmentControl>)> {
        use std::os::fd::AsFd;
        let sdk = load_pcm_sdk()?;
        let accepted = sdk.accept_offer(stream.as_fd(), &sdk_grant(&grant))?;
        Self::attach(sdk, accepted, grant, direction, closed, release)
    }

    pub(crate) fn attach(
        sdk: Sdk,
        (mut worker, mut up): (Pump, Audio),
        grant: Grant,
        direction: Direction,
        closed: Arc<AtomicBool>,
        release: Option<UnixStream>,
    ) -> io::Result<(Self, Endpoint, Arc<AttachmentControl>)> {
        if grant.rate != 48_000 || closed.load(Ordering::Acquire) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if direction == Direction::Transceive {
            // The station needs the original packet arrival for the silence watchdog.
            sdk.require_timed_pcm()?;
        }
        let down = worker.open_scheduled_receive()?;
        let events = worker.open_events()?;
        let lease = worker.claim_lease(&mut up)?;
        let (output, egress) = LinkAudioQueue::new(2 * FRAMES, 8)
            .expect("nonzero PCM capacities")
            .into_endpoints();
        let (ingress, decoded) = Ingress::open(2 * FRAMES, 48);
        let origin = Instant::now()
            .checked_sub(Duration::from_nanos(MAX_AGE))
            .ok_or(io::ErrorKind::InvalidData)?;
        let source = Arc::new(SourceClock::new(origin));
        let control = Arc::new(AttachmentControl {
            origin_ms: sdk.now_ns().saturating_sub(source.now_ns()) / 1_000_000,
            gate: ingress.gate.clone(),
            lease,
            admitted: Arc::new(AtomicBool::new(true)),
            transceive: direction == Direction::Transceive,
        });
        control
            .gate
            .muted
            .store(!control.transceive, Ordering::Release);
        let endpoint = Endpoint {
            clock: source.clone(),
            ingress,
            egress,
            admitted: control.admitted.clone(),
            isolation: Arc::default(),
        };
        let pipe = Pipe {
            sdk,
            closed,
            control: control.clone(),
            source,
            release,
            pcm_floor: 0,
            down,
            output,
            up,
            decoded,
            events,
            key_serial: 0,
            hard_stop: 0,
            grant,
            burst: 0,
            expected_token: None,
        };
        Ok((Self { worker, pipe }, endpoint, control))
    }

    pub async fn run(mut self) {
        let sdk = self.pipe.sdk.clone();
        let worker = async {
            while self.worker.turn(sdk.now_ns()).is_ok() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            _=worker=>{},
            _=self.pipe.pump()=>{},
        }
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        // Intentional route replacement revokes the old endpoint first.
        if self.control.admitted.swap(false, Ordering::AcqRel) {
            self.closed.store(true, Ordering::Release);
        }
        self.control.gate.revoke();
    }
}

impl Pipe {
    async fn pump(&mut self) {
        self.pump_from(
            ScheduledReceive::receive,
            #[cfg(test)]
            Audio::publish_received,
        )
        .await;
    }

    async fn pump_from(
        &mut self,
        mut receive: impl for<'a> FnMut(
            &'a mut ScheduledReceive,
            u64,
        ) -> io::Result<Option<(NonZeroU64, Span<'a>)>>,
        #[cfg(test)] mut publish: impl FnMut(&mut Audio, u64, u64, u64, u64, &[f32]) -> io::Result<bool>,
    ) {
        #[cfg(not(test))]
        let publish = Audio::publish_received;
        let mut interval = interval(Duration::from_millis(1));
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                // The stream is one-way. EOF, an error or unexpected input
                // closes admission before another PCM block can be published.
                _ = async {
                    match &mut self.release {
                        Some(child) => child.read(&mut [0]).await,
                        None => std::future::pending().await,
                    }
                } => return,
                _ = interval.tick() => {}
            }
            let now = self.sdk.now_ns();
            if self.closed.load(Ordering::Acquire)
                || !self.control.admitted.load(Ordering::Acquire)
                || !self.up.active(now)
            {
                return;
            }
            let local = self.source.now_ns();
            let Ok(received) = receive(&mut self.down, now) else {
                return;
            };
            if let Some((token, block)) = received {
                let token = token.get();
                // A skipped submission might have carried the reset marker.
                // Never assemble samples across an unknown source boundary.
                if block.reset || self.expected_token != Some(token) {
                    self.source.restart();
                    self.burst = token;
                }
                self.expected_token = if block.samples.is_empty() {
                    None
                } else {
                    token.checked_add(1)
                };
                // The station sends the original birth plus the maximum media age.
                let age = MAX_AGE.saturating_sub(block.expires - now);
                let span = AudioSpan {
                    generation: self.grant.generation,
                    burst: self.burst,
                    stream: self.source.stream(),
                    source_start: block.position,
                    born_ns: local.checked_sub(age),
                };
                self.output.write(span, block.samples);
            }
            let Some(release) = &mut self.release else {
                continue;
            };
            let gate = &self.control.gate;
            let hard_stop = gate.hard_stop.load(Ordering::Acquire);
            let expiry = self.control.lease.expires();
            if hard_stop != self.hard_stop {
                // A missed sample lease is silence, not a hard key-off. The station
                // owns the silence watchdog. An explicit clear cannot be overtaken.
                let record = rptadv_gateway_media_sdk::HardRelease {
                    serial: hard_stop,
                    key_floor: self.key_serial,
                    pcm_floor: self.pcm_floor,
                }
                .encode();
                if !matches!(
                    tokio::time::timeout(Duration::from_millis(20), release.write_all(&record))
                        .await,
                    Ok(Ok(()))
                ) {
                    return;
                }
                self.hard_stop = hard_stop;
            }
            let mut pcm = [0.; FRAMES];
            let Some((read, original_birth)) = self.decoded.read_span_with_original_birth(&mut pcm)
            else {
                continue;
            };
            // Acquire the descriptor before sampling gate state: a new valid lease
            // may have become visible while the pipe was waiting to read this span.
            let gate = &self.control.gate;
            // Read SDK time first: the conversion can only round the original
            // receive time earlier, never move it later than actual receipt.
            let now = self.sdk.now_ns();
            let local = self.source.now_ns();
            let until = gate.until.load(Ordering::Acquire);
            if gate.muted.load(Ordering::Acquire)
                || until <= local
                || read.span.stream != gate.epoch.load(Ordering::Acquire)
                || self.hard_stop != gate.hard_stop.load(Ordering::Acquire)
            {
                continue;
            }
            let Some(birth) = read.span.born_ns else {
                continue;
            };
            let left = MAX_AGE
                .saturating_sub(local.saturating_sub(birth))
                .min(until.min(read.span.burst).saturating_sub(local))
                .min(TALK_WINDOW);
            let expires = now.saturating_add(left).min(expiry);
            let Some(position) = self.grant.uplink.checked_add(read.span.source_start) else {
                return;
            };
            if expires <= now {
                continue;
            }
            let pcm = &pcm[..read.frames];
            let Some(original_rx_ns) = original_birth
                .and_then(|original| local.checked_sub(original))
                .and_then(|age| now.checked_sub(age))
            else {
                // The receiver never enqueues concealment as an original span.
                continue;
            };
            let Some(end) = position.checked_add(read.frames as u64) else {
                return;
            };
            match publish(&mut self.up, now, position, expires, original_rx_ns, pcm) {
                Ok(true) => {
                    self.pcm_floor = self.pcm_floor.max(end);
                    self.signal(now, expires);
                }
                Ok(false) => {}
                Err(_) => return,
            }
        }
    }

    fn signal(&mut self, now: u64, expires: u64) -> bool {
        let Some(token) = self.key_serial.checked_add(1) else {
            return false;
        };
        self.key_serial = token;
        self.events
            .send(
                now,
                Signal {
                    kind: EventKind::RemoteKey(true),
                    token,
                    expires,
                },
            )
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests;
