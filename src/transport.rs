//! WebRTC station endpoint and serialized media adapters.
use crate::{
    session::{
        Approval, BrowserPrincipal, CandidateKey, CandidateWork, Direction, Fault, Observed,
        OfferWork, Receipt, Transport, WorkKey,
    },
    turn::TurnAccess,
    webrtc::{
        self, ChannelId, ChannelKind, Event, IceRestartBasis, MediaKind, Mid, Pt, SdpOffer,
        UdpDriver, opus::OpusProvider,
    },
};
use rptadv_endpoint_audio::receive_status::ReceiveStatus;
use rptadv_endpoint_audio::{LinkAudioConsumer, MediaIsolation, source_clock::SourceClock};
use rptadv_jitter_client::{JITTER_LIBRARY_NAME, JitterProvider};
use rptadv_peer_support::sealed_records::SecretBytes;
use std::collections::HashMap;
#[cfg(test)]
use std::path::Path;
use std::{
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    net::UdpSocket,
    runtime,
    sync::{mpsc, watch},
    time::{MissedTickBehavior, interval, sleep_until},
};
use uuid::Uuid as Id;

mod audio;
pub(crate) use audio::{load_pcm_sdk, sdk_grant};
mod ingress;
pub use audio::{AttachmentControl, AudioRoute};
mod playout;
mod receive;
use ingress::Ingress;

fn jitter_path() -> std::path::PathBuf {
    #[cfg(test)]
    if let Some(root) = std::env::var_os("RPT_ADVANCED_LIBDIR") {
        return std::path::PathBuf::from(root).join(JITTER_LIBRARY_NAME);
    }
    std::path::PathBuf::from(JITTER_LIBRARY_NAME)
}
#[cfg(test)]
mod playout_tests;

/// Media-owner observations for an attached WebRTC peer.
#[derive(Clone)]
pub struct WebRtcObservation {
    /// Opaque media ID also sent on this connection's control channel.
    pub binding: Id,
    pub connection_generation: u64,
    pub transceive: bool,
    pub graph_generation: u64,
    pub anchor: Option<webrtc::channel::Reference>,
    pub codec_input: Option<rptadv_endpoint_audio::status_meter::Measurement>,
    pub decoded: Option<rptadv_endpoint_audio::status_meter::Measurement>,
    pub sender_rate: Option<webrtc::reports::SenderRate>,
    pub receiver_quality: Vec<webrtc::quality::ReceiverQuality>,
}

/// A new route owns an independent queue and a revocable station admission.
pub struct Endpoint {
    ingress: Ingress,
    egress: LinkAudioConsumer,
    clock: Arc<SourceClock>,
    isolation: Arc<MediaIsolation>,
    admitted: Arc<AtomicBool>,
}

impl Endpoint {
    #[cfg(test)]
    fn for_playout_test(clock: Arc<SourceClock>, egress: LinkAudioConsumer) -> Self {
        Self {
            clock,
            egress,
            ingress: Ingress::open(48000, 512).0,
            isolation: Arc::default(),
            admitted: Arc::new(AtomicBool::new(true)),
        }
    }
    pub(crate) fn admitted(&self) -> bool {
        self.admitted.load(Ordering::Acquire)
    }
}
fn ready(binding: Id, key: WorkKey) -> Result<Vec<u8>, ()> {
    webrtc::channel::Control::Ready {
        binding: binding.to_string(),
        ice_generation: webrtc::channel::Coordinate(key.ice_generation),
    }
    .encode()
    .ok_or(())
}

fn publish_ready(
    driver: &mut UdpDriver,
    outbox: &mpsc::Sender<Receipt>,
    key: WorkKey,
    frame: &[u8],
) -> Result<bool, ()> {
    // Publish Ready only when the HAL owner can also observe the attachment.
    let receipt = match outbox.try_reserve() {
        Ok(receipt) => receipt,
        Err(mpsc::error::TrySendError::Full(_)) => return Ok(false),
        Err(mpsc::error::TrySendError::Closed(_)) => return Err(()),
    };
    if !driver
        .write_channel(ChannelKind::Control, false, frame, 4096, 4096)
        .map_err(|_| ())?
    {
        return Ok(false);
    }
    receipt.send(Receipt::Attached(key));
    Ok(true)
}

/// Exact station and ICE incarnation named by a request for media.
#[derive(Clone)]
pub struct Binding {
    pub key: WorkKey,
    pub station_generation: u64,
    pub direction: Direction,
    pub revision: String,
}

/// The owner must recheck the binding and both deadlines when an endpoint arrives.
pub struct Admission {
    pub binding: Binding,
    pub until: Instant,
    pub closed: Arc<AtomicBool>,
    pub keys: Option<Arc<ReceiveStatus>>,
    pub observation: Arc<Mutex<WebRtcObservation>>,
}

/// Implementations expose only station-approved grants. No network I/O runs in the audio callback.
pub trait Station: Send + Sync {
    fn observed(&self) -> Observed;
    fn admission(&self, request: &Binding) -> Option<Arc<AtomicBool>>;
    fn attach(&self, request: Admission) -> Result<MediaRoutes, Fault>;
    fn notice(&self, stage: &'static str);
}

/// The attachment owner may replace one graph without changing the negotiated track.
pub struct MediaRoutes {
    closed: Arc<AtomicBool>,
    next: mpsc::Receiver<Endpoint>,
}

impl MediaRoutes {
    pub fn open(closed: Arc<AtomicBool>) -> (Self, mpsc::Sender<Endpoint>) {
        let (tx, next) = mpsc::channel(1);
        (Self { closed, next }, tx)
    }
    fn live(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && !self.next.is_closed()
    }
    pub(crate) fn take(&mut self) -> Option<Endpoint> {
        let route = self.next.try_recv().ok()?;
        self.live().then_some(route)
    }
}

impl Drop for MediaRoutes {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.admitted.store(false, Ordering::Release);
        self.ingress.revoke();
    }
}

const AUTHORIZATION_LIFETIME: Duration = Duration::from_secs(60);
const SETUP_LIFETIME: Duration = Duration::from_secs(20);
const TIMING_LIFETIME_MS: u16 = 100;
const DATA_MESSAGES_PER_SECOND: [u16; 2] = [128, 256];

const READY: u8 = 6;
const SETUP_STAGES: [&str; READY as usize] = [
    "socket bind",
    "candidate exchange",
    "ICE and DTLS",
    "DCEP negotiation",
    "station admission",
    "station audio attachment",
];

enum Command {
    Candidate {
        sequence: usize,
        contents: Option<SecretBytes>,
    },
    Restart {
        key: WorkKey,
        offer: SdpOffer,
        media_closed: Arc<AtomicBool>,
    },
}

struct Authorization {
    until: Instant,
    ice_generation: u64,
}

struct Running {
    #[cfg(test)]
    observation: Arc<Mutex<WebRtcObservation>>,
    #[cfg(test)]
    progress: Arc<AtomicU8>,
    key: WorkKey,
    closed: Arc<AtomicBool>,
    media_closed: Arc<AtomicBool>,
    authorization: watch::Sender<Authorization>,
    commands: mpsc::Sender<Command>,
    receipts: mpsc::Receiver<Receipt>,
}
impl Drop for Running {
    fn drop(&mut self) {
        self.media_closed.store(true, Ordering::Release);
        self.closed.store(true, Ordering::Release);
    }
}

/// The production media owner runs one serial task per session on the shared executor.
pub struct Sessions {
    station: Weak<dyn Station>,
    binding: IpAddr,
    turn: Option<Arc<TurnAccess>>,
    opus: Arc<OpusProvider>,
    jitter: Option<Arc<JitterProvider>>,
    running: HashMap<Id, Running>,
    executor: runtime::Runtime,
}

impl Sessions {
    pub fn new(
        station: Weak<dyn Station>,
        binding: IpAddr,
        turn: Option<TurnAccess>,
    ) -> Result<Self, Fault> {
        let opus = OpusProvider::load().map_err(|_| Fault::Unavailable)?;
        let jitter = receive::open_provenance_decoder(&opus).ok().and_then(|_| {
            // This is the same trusted installation path used for native providers.
            unsafe { JitterProvider::load(&jitter_path()) }.ok()
        });
        let executor = runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("rpt-webrtc")
            .build()
            .map_err(|_| Fault::Unavailable)?;
        Ok(Self {
            station,
            binding,
            turn: turn.map(Arc::new),
            opus: Arc::new(opus),
            jitter,
            executor,
            running: HashMap::new(),
        })
    }

    fn current(&mut self, key: WorkKey) -> Result<&mut Running, Fault> {
        self.running
            .get_mut(&key.session)
            .filter(|running| running.key == key)
            .ok_or(Fault::Gone)
    }
}

impl Transport for Sessions {
    fn approve(
        &mut self,
        _principal: &BrowserPrincipal,
        port: Id,
        direction: Direction,
        revision: &str,
        station_generation: u64,
        now: Instant,
    ) -> Result<Approval, Fault> {
        let engine = self.station.upgrade().ok_or(Fault::Unavailable)?;
        let active = engine.observed();
        if !active.status_ready
            || active.active_revision.as_deref() != Some(revision)
            || active.owners.get(&port) != Some(&station_generation)
        {
            return Err(Fault::Unavailable);
        }
        if direction == Direction::Transceive && self.jitter.is_none() {
            return Err(Fault::Unavailable);
        }
        Ok(Approval {
            direction,
            until: now + AUTHORIZATION_LIFETIME,
        })
    }

    fn offer(
        &mut self,
        work: OfferWork,
        revision: &str,
        station_generation: u64,
        until: Instant,
    ) -> Result<(), Fault> {
        let key = work.key;
        let revoked = self
            .station
            .upgrade()
            .and_then(|engine| {
                engine.admission(&Binding {
                    key,
                    station_generation,
                    direction: work.direction,
                    revision: revision.to_owned(),
                })
            })
            .ok_or(Fault::Unavailable)?;
        let text = std::str::from_utf8(work.sdp.expose_bytes()).map_err(|_| Fault::Invalid)?;
        let offer = SdpOffer::from_sdp_string(text).map_err(|_| Fault::Invalid)?;
        let restart_basis = IceRestartBasis::from_offer(&offer).map_err(|_| Fault::Invalid)?;
        let (rtc, answer) =
            webrtc::accept_offer(Instant::now(), offer).map_err(|_| Fault::Invalid)?;
        if !answer.media_lines.iter().any(|line| {
            !line.disabled
                && rtc
                    .media(line.mid())
                    .is_some_and(|media| media.kind() == MediaKind::Audio)
        }) {
            return Err(Fault::Invalid);
        }
        let answer = SecretBytes::new(answer.to_sdp_string().into_bytes());
        if self.running.contains_key(&key.session) {
            return Err(Fault::Conflict);
        }
        self.running
            .try_reserve(1)
            .map_err(|_| Fault::Unavailable)?;
        let closed = Arc::new(AtomicBool::new(false));
        let media_closed = Arc::new(AtomicBool::new(false));
        let (authorization, grant) = watch::channel(Authorization {
            until,
            ice_generation: key.ice_generation,
        });
        let binding = work.binding;
        let progress = Arc::new(AtomicU8::new(0));
        let observation = Arc::new(Mutex::new(WebRtcObservation {
            binding,
            connection_generation: key.ice_generation,
            transceive: work.direction == Direction::Transceive,
            graph_generation: 0,
            anchor: None,
            codec_input: None,
            decoded: None,
            sender_rate: None,
            receiver_quality: Vec::new(),
        }));
        let (commands, incoming) = mpsc::channel(16);
        let (send_receipts, receipts) = mpsc::channel(16);
        let start = Start {
            key,
            station: self.station.clone(),
            station_generation,
            revoked,
            revision: revision.to_owned(),
            listen_address: self.binding,
            turn: self.turn.clone(),
            opus: Arc::clone(&self.opus),
            direction: work.direction,
            jitter: self.jitter.clone(),
            authorization: grant,
            binding,
            epochs: work.epochs,
            observation: observation.clone(),
            commands: incoming,
            receipts: send_receipts,
            closed: Arc::clone(&closed),
            media_closed: Arc::clone(&media_closed),
            progress: Arc::clone(&progress),
            restart_basis,
        };
        let station = self.station.clone();
        let canceled = Arc::clone(&closed);
        #[cfg(test)]
        let test_progress = Arc::clone(&progress);
        // The task owns its receipt sender. Dropping the handle leaves it running.
        drop(self.executor.spawn(async move {
            let _ = serve(start, rtc, answer).await;
            #[cfg(test)]
            playout_tests::wait_at_transport_checkpoint(
                key,
                playout_tests::Checkpoint::SetupNotice,
            )
            .await;
            if let Some(&stage) = SETUP_STAGES.get(usize::from(progress.load(Ordering::Acquire)))
                && !canceled.load(Ordering::Acquire)
                && let Some(engine) = station.upgrade()
            {
                engine.notice(stage);
            }
            #[cfg(test)]
            playout_tests::wait_at_transport_checkpoint(
                key,
                playout_tests::Checkpoint::SetupNoticeChecked,
            )
            .await;
        }));
        self.running.insert(
            key.session,
            Running {
                #[cfg(test)]
                observation,
                #[cfg(test)]
                progress: test_progress,
                key,
                closed,
                media_closed,
                authorization,
                commands,
                receipts,
            },
        );
        Ok(())
    }

    fn restart(&mut self, previous: WorkKey, work: OfferWork, until: Instant) -> Result<(), Fault> {
        let text = std::str::from_utf8(work.sdp.expose_bytes()).map_err(|_| Fault::Invalid)?;
        let offer = SdpOffer::from_sdp_string(text).map_err(|_| Fault::Invalid)?;
        let running = self.current(previous)?;
        let command = running
            .commands
            .try_reserve()
            .map_err(|_| Fault::Unavailable)?;
        running
            .authorization
            .send(Authorization {
                until,
                ice_generation: work.key.ice_generation,
            })
            .map_err(|_| Fault::Gone)?;
        let media_closed = Arc::new(AtomicBool::new(false));
        // Retire the RF gate before the actor can process either the offer or more RTP.
        running.media_closed.store(true, Ordering::Release);
        running.media_closed = Arc::clone(&media_closed);
        running.key = work.key;
        command.send(Command::Restart {
            key: work.key,
            offer,
            media_closed,
        });
        Ok(())
    }

    fn candidate(&mut self, work: CandidateWork) -> Result<bool, Fault> {
        // The serialized owner queues the restart before any candidate for that generation.
        // The transport reads both commands from the same ordered queue.
        match self
            .current(work.key.offer)?
            .commands
            .try_send(Command::Candidate {
                sequence: work.key.sequence,
                contents: work.contents,
            }) {
            Ok(()) => Ok(true),
            Err(mpsc::error::TrySendError::Full(_)) => Ok(false),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Fault::Gone),
        }
    }

    fn renew(&mut self, key: WorkKey, until: Instant) -> Result<(), Fault> {
        self.current(key)?
            .authorization
            .send(Authorization {
                until,
                ice_generation: key.ice_generation,
            })
            .map_err(|_| Fault::Gone)
    }

    fn close(&mut self, key: WorkKey) {
        if self.current(key).is_ok() {
            self.running.remove(&key.session);
        }
    }

    fn next_receipt(&mut self) -> Option<Receipt> {
        let mut ended = None;
        for running in self.running.values_mut() {
            match running.receipts.try_recv() {
                Ok(receipt) => return Some(receipt),
                // The task may enqueue its last receipt immediately after an empty read.
                // A disconnected receiver has no remaining receipts to deliver.
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    ended = Some(running.key);
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
        }
        ended.map(|key| {
            self.running.remove(&key.session);
            Receipt::Closed(key)
        })
    }
}

struct Start {
    key: WorkKey,
    station: Weak<dyn Station>,
    station_generation: u64,
    revoked: Arc<AtomicBool>,
    revision: String,
    listen_address: IpAddr,
    turn: Option<Arc<TurnAccess>>,
    opus: Arc<OpusProvider>,
    direction: Direction,
    jitter: Option<Arc<JitterProvider>>,
    authorization: watch::Receiver<Authorization>,
    binding: Id,
    epochs: Arc<AtomicU64>,
    observation: Arc<Mutex<WebRtcObservation>>,
    commands: mpsc::Receiver<Command>,
    receipts: mpsc::Sender<Receipt>,
    closed: Arc<AtomicBool>,
    media_closed: Arc<AtomicBool>,
    progress: Arc<AtomicU8>,
    restart_basis: IceRestartBasis,
}

enum MediaEnd {
    Retired,
    PeerClose,
}

impl Start {
    fn active_at(&self, now: Instant, wake: Instant) -> bool {
        now < wake
            && !self.closed.load(Ordering::Acquire)
            && !self.revoked.load(Ordering::Acquire)
            && self.station.strong_count() != 0
    }

    fn accepts_ingress(&self, now: Instant, relay_expiry: Option<Instant>) -> bool {
        let until = self.authorization.borrow().until;
        let until = relay_expiry.map_or(until, |expiry| expiry.min(until));
        self.active_at(now, until) && !self.media_closed.load(Ordering::Acquire)
    }

    fn channel_end(&self, key: WorkKey, wake: Instant) -> MediaEnd {
        // A restart or revocation may have won while the event was being selected.
        let authority = self.authorization.borrow();
        if authority.ice_generation == key.ice_generation
            && self.active_at(Instant::now(), wake.min(authority.until))
            && !self.media_closed.load(Ordering::Acquire)
        {
            MediaEnd::PeerClose
        } else {
            MediaEnd::Retired
        }
    }
}

fn report(outbox: &mpsc::Sender<Receipt>, receipt: Receipt) -> Result<(), ()> {
    outbox.try_send(receipt).map_err(|_| ())
}

async fn serve(session: Start, rtc: webrtc::Rtc, answer: SecretBytes) -> Result<(), ()> {
    let key = session.key;
    let socket = UdpSocket::bind(SocketAddr::new(session.listen_address, 0))
        .await
        .map_err(|_| ())?;
    let mut driver = UdpDriver::new(rtc, socket).map_err(|_| ())?;
    session.progress.store(1, Ordering::Release);
    report(&session.receipts, Receipt::Answer { key, sdp: answer })?;
    report_candidate(&session.receipts, key, 0, Some(driver.candidate()))?;
    let relay_expiry = if let Some(turn) = &session.turn
        && turn
            .gather(&mut driver, session.listen_address)
            .await
            .is_ok()
    {
        Some(turn.expires())
    } else {
        None
    };
    let mut sequence = 1;
    if let Some(relay) = driver.relay_candidate() {
        report_candidate(&session.receipts, key, sequence, Some(relay))?;
        sequence += 1;
    }
    report_candidate(&session.receipts, key, sequence, None)?;
    session.progress.store(2, Ordering::Release);
    let outcome = media(session, &mut driver, relay_expiry).await;
    // The endpoint and station receipts have already been dropped. Share
    // the existing withdrawal budget and never wait for a remote reply.
    let deadline = Instant::now() + Duration::from_millis(250);
    if let Ok(MediaEnd::PeerClose) = outcome {
        let _ = tokio::time::timeout_at(deadline.into(), driver.drain_close()).await;
    }
    let _ = driver.close_relay(deadline).await;
    outcome.map(|_| ())
}

fn report_candidates(
    outbox: &mpsc::Sender<Receipt>,
    key: WorkKey,
    driver: &UdpDriver,
) -> Result<(), ()> {
    let candidate = driver.candidate();
    for (sequence, candidate) in std::iter::once(Some(candidate))
        .chain(driver.relay_candidate().map(Some))
        .chain(std::iter::once(None))
        .enumerate()
    {
        report_candidate(outbox, key, sequence, candidate)?;
    }
    Ok(())
}

fn report_candidate(
    outbox: &mpsc::Sender<Receipt>,
    key: WorkKey,
    sequence: usize,
    candidate: Option<&str>,
) -> Result<(), ()> {
    report(
        outbox,
        Receipt::LocalCandidate {
            key,
            sequence,
            contents: candidate.map(|text| SecretBytes::new(text.as_bytes().to_vec())),
        },
    )
}

struct Attachment {
    endpoint: Endpoint,
    ready: Option<ReadyTrack>,
}

#[derive(Clone, Copy)]
struct ReadyTrack {
    since: Instant,
    mid: Mid,
    payload: Pt,
}

impl ReadyTrack {
    /// Dispatch only events from the track and receive epoch that published Ready.
    fn receive(
        self,
        packet_at: Option<Instant>,
        source: Option<Mid>,
        apply: impl FnOnce() -> Result<(), ()>,
    ) -> Result<(), ()> {
        if packet_at.is_none_or(|at| at >= self.since) && source == Some(self.mid) {
            apply()
        } else {
            Ok(())
        }
    }
}

struct DataChannels {
    ids: [Option<ChannelId>; 2],
    window: Instant,
    received: [u16; 2],
}

impl DataChannels {
    fn receive(
        &mut self,
        id: ChannelId,
        now: Instant,
        handle: impl FnOnce(usize) -> Result<(), ()>,
    ) -> Result<(), ()> {
        let Some(slot) = self
            .ids
            .iter()
            .position(|id_in_slot| *id_in_slot == Some(id))
        else {
            return Ok(());
        };
        if now.duration_since(self.window) >= Duration::from_secs(1) {
            self.window = now;
            self.received.fill(0);
        }
        self.received[slot] += 1;
        if self.received[slot] > DATA_MESSAGES_PER_SECOND[slot] {
            return Err(());
        }
        handle(slot)
    }
}

/// Inbound events share the receive owner and the exact route that published Ready.
fn ready_receive<'a>(
    input: &'a mut Option<receive::Receiver>,
    attachment: &'a Option<Attachment>,
) -> Option<(&'a mut receive::Receiver, &'a Endpoint, ReadyTrack)> {
    let input = input.as_mut()?;
    let route = attachment.as_ref()?;
    Some((input, &route.endpoint, route.ready?))
}

// No other event is required to retire a quiet browser. A receive lease
// starts on an attached endpoint and ICE restart clears both together.
async fn wait_for_lease(
    deadline: Instant,
    input: &mut Option<receive::Receiver>,
    attachment: &mut Option<Attachment>,
) -> Result<(), ()> {
    sleep_until(deadline.into()).await;
    let input = input.as_mut().expect("receive lease owner");
    let route = attachment.as_ref().expect("receive lease attachment");
    input.expire(Instant::now(), &route.endpoint)
}

async fn media(
    mut session: Start,
    driver: &mut UdpDriver,
    relay_expiry: Option<Instant>,
) -> Result<MediaEnd, ()> {
    let mut key = session.key;
    let mut channels = DataChannels {
        ids: [None; 2],
        window: Instant::now(),
        received: [0; 2],
    };
    let mut track = None::<(Mid, Pt)>;
    let mut routes = None::<MediaRoutes>;
    let mut playout = playout::Playout::new(
        &session.opus,
        key,
        session.binding,
        Arc::clone(&session.epochs),
        Arc::clone(&session.observation),
    )?;
    let mut ready_frame = ready(session.binding, key)?;
    let mut input = if session.direction == Direction::Transceive {
        Some(receive::Receiver::new(
            &session.opus,
            session.jitter.as_ref().ok_or(())?,
            key,
            session.binding,
            Arc::clone(&session.observation),
            Arc::new(ReceiveStatus::unkeyed()),
        )?)
    } else {
        None
    };
    let mut attachment = None::<Attachment>;
    let mut start_deadline = Instant::now() + SETUP_LIFETIME;
    let mut pace = interval(Duration::from_millis(10));
    pace.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        #[cfg(test)]
        playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::BeforeWait)
            .await;
        let until = session.authorization.borrow_and_update().until;
        let until = relay_expiry.map_or(until, |expiry| expiry.min(until));
        let wake = if attachment
            .as_ref()
            .is_some_and(|route| route.ready.is_some())
        {
            until
        } else {
            until.min(start_deadline)
        };
        // Running marks the session closed before dropping its authorization
        // sender. The watch still wakes a worker already waiting in select.
        if !session.active_at(Instant::now(), wake)
            || (routes.is_some()
                && !session.media_closed.load(Ordering::Acquire)
                && !driver.connection_state().secure_connected())
        {
            return Ok(MediaEnd::Retired);
        }
        let lease_wakeup = input
            .as_ref()
            .and_then(receive::Receiver::deadline)
            .unwrap_or(wake);
        tokio::select! {
            _ = sleep_until(wake.into()) => return Ok(MediaEnd::Retired),
            result = wait_for_lease(lease_wakeup, &mut input, &mut attachment), if lease_wakeup < wake => result?,
            authorized = session.authorization.changed() => authorized.map_err(|_| ())?,
            command = session.commands.recv() => match command.ok_or(())? {
                Command::Candidate { sequence, contents } => {
                    if !session.media_closed.load(Ordering::Acquire) {
                        if let Some(contents) = contents {
                            let text = std::str::from_utf8(contents.expose_bytes()).map_err(|_| ())?;
                            driver.add_remote_candidate(text).map_err(|_| ())?;
                        }
                        report(&session.receipts, Receipt::CandidateAccepted(CandidateKey {
                            offer: key, sequence,
                        }))?;
                    }
                }
                Command::Restart { key: next, offer, media_closed } => {
                    // The peer association stays alive. Replace only its media grant,
                    // graph, sample eligibility, and generation-scoped signaling.
                    routes = None;
                    attachment = None;
                    playout.discontinue()?;
                    if let Some(input) = &mut input {
                        input.restart(next, Arc::new(ReceiveStatus::unkeyed()))?;
                    }
                    {
                        let mut view = session.observation.lock().unwrap_or_else(|error| error.into_inner());
                        view.connection_generation = next.ice_generation;
                        view.graph_generation = 0;
                        view.anchor = None;
                        view.codec_input = None;
                        view.decoded = None;
                    }
                    session.progress.store(2, Ordering::Release);
                    let answer = driver.accept_restart_offer(&mut session.restart_basis, offer).map_err(|_| ())?;
                    key = next;
                    session.media_closed = media_closed;
                    start_deadline = Instant::now() + SETUP_LIFETIME;
                    ready_frame = ready(session.binding, key)?;
                    report(&session.receipts, Receipt::Answer {
                        key, sdp: SecretBytes::new(answer.to_sdp_string().into_bytes()),
                    })?;
                    report_candidates(&session.receipts, key, driver)?;
                }
            },
            _ = pace.tick() => {
                // A PCM disconnect can happen between the last check and select.
                // Keep the tick armed until the old ICE route has a queued successor.
                if session.media_closed.load(Ordering::Acquire) {
                    if session.authorization.borrow().ice_generation > key.ice_generation {
                        continue;
                    }
                    return Ok(MediaEnd::Retired);
                }
                let Some(track) = track else { continue };
                if let Some(routes) = &mut routes {
                    #[cfg(test)]
                    playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::PacedRoute).await;
                    if !routes.live() {
                        // The tick may have been selected just as restart retired this route.
                        if session.authorization.borrow().ice_generation > key.ice_generation {
                            continue;
                        }
                        return Ok(MediaEnd::Retired);
                    }
                    if let Some(next) = routes.take() {
                        if let Some(input) = &mut input {
                            input.endpoint_changed();
                        }
                        // Graph redirects keep the session's original Ready boundary.
                        let ready = attachment.take().and_then(|route| route.ready);
                        attachment = Some(Attachment { endpoint: next, ready });
                        playout.discontinue()?;
                    }
                    if let Some(Attachment { endpoint, ready }) = &mut attachment
                        && endpoint.admitted()
                    {
                        if ready.is_none() {
                            if !publish_ready(driver, &session.receipts, key, &ready_frame)? {
                                continue;
                            }
                            *ready = Some(ReadyTrack {
                                since: Instant::now(),
                                mid: track.0,
                                payload: track.1,
                            });
                            session.progress.store(READY, Ordering::Release);
                        }
                        #[cfg(test)]
                        playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::PacedEndpoint).await;
                        if !session.active_at(Instant::now(), wake) {
                            return Ok(MediaEnd::Retired);
                        }
                        if let Some(input) = &mut input {
                            input.tick(Instant::now(), endpoint)?;
                        }
                        playout.send(endpoint, driver, track)?;
                    }
                } else if channels.ids.iter().all(Option::is_some)
                    && driver.connection_state().secure_connected()
                {
                    #[cfg(test)]
                    playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::StationOwner).await;
                    let Some(engine) = session.station.upgrade() else { return Ok(MediaEnd::Retired) };
                    let station = session.station_generation;
                    let revision = session.revision.clone();
                    let direction=session.direction;
                    session.progress.store(4, Ordering::Release);
                    #[cfg(test)]
                    playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::StationAdmission).await;
                    let closed = Arc::clone(&session.media_closed);
                    let observation = Arc::clone(&session.observation);
                    let keys = input.as_ref().map(receive::Receiver::receive_status);
                    let result = tokio::task::spawn_blocking(move || {
                        if closed.load(Ordering::Acquire) || Instant::now()>=wake {
                            return Err(Fault::Gone);
                        }
                        engine.attach(Admission {
                            binding:Binding {key, revision, station_generation:station, direction},
                            until:wake, closed, observation, keys
                        })
                    }).await.map_err(|_| ())?;
                    if session.authorization.borrow().ice_generation > key.ice_generation {
                        continue;
                    }
                    // Failed admission can close its own media grant as it unwinds.
                    let admitted = result.map_err(|_| ())?;
                    if !session.active_at(Instant::now(),wake) { return Ok(MediaEnd::Retired); }
                    #[cfg(test)]
                    playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::AdmissionResult).await;
                    if !session.media_closed.load(Ordering::Acquire) {
                        routes = Some(admitted);
                        session.progress.store(5, Ordering::Release);
                    }
                }
            }
            event = driver.next_event() => {
                match event.map_err(|_| ())? {
                    Event::MediaAdded(media) if media.kind == MediaKind::Audio => {
                        // str0m reports offered tracks even when the answer rejected their format.
                        let Some(pt) = driver.opus_payload(media.mid) else { continue };
                        let expected = if session.direction == Direction::Transceive {
                            webrtc::Direction::SendRecv
                        } else {
                            webrtc::Direction::SendOnly
                        };
                        if track.is_some() || media.direction != expected {
                            return Err(());
                        }
                        track = Some((media.mid, pt));
                    }
                    Event::Connected => {
                        session.progress.fetch_max(3, Ordering::Release);
                    }
                    Event::ChannelOpen(id, _) => match driver.bind_channel(id, TIMING_LIFETIME_MS) {
                        Some(ChannelKind::Control) => channels.ids[0] = Some(id),
                        Some(ChannelKind::Timing) => channels.ids[1] = Some(id),
                        None => {}
                    },
                    Event::ChannelData(message) => {
                        let received_at = Instant::now();
                        #[cfg(test)]
                        if channels.ids.contains(&Some(message.id)) {
                            playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::ControlMessage).await;
                        }
                        channels.receive(message.id, received_at, |slot| {
                            let now = Instant::now();
                            if !message.binary
                                && session.accepts_ingress(now, relay_expiry)
                                && let Some((input, endpoint, _)) = ready_receive(&mut input, &attachment)
                            {
                                if slot == 0 {
                                    input.control(&message.data, endpoint, driver, now)?;
                                } else {
                                    input.timing(&message.data, endpoint, now)?;
                                }
                            }
                            Ok(())
                        })?;
                    }
                    Event::RtpPacket(packet) => {
                        #[cfg(test)]
                        playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::RtpPacket).await;
                        let now = Instant::now();
                        if session.accepts_ingress(now, relay_expiry)
                            && let Some((input, endpoint, track)) =
                                ready_receive(&mut input, &attachment)
                        {
                            let source = driver.receive_track(packet.header.ssrc);
                            track.receive(Some(packet.timestamp), source, || {
                                input.packet(&packet, driver, track.payload, endpoint, now)
                            })?;
                        }
                    }
                    Event::SenderFeedback(report) => {
                        #[cfg(test)]
                        playout_tests::wait_at_transport_checkpoint(key, playout_tests::Checkpoint::SenderFeedback).await;
                        if session.accepts_ingress(Instant::now(), relay_expiry)
                            && let Some((input, _, track)) = ready_receive(&mut input, &attachment)
                        {
                            track.receive(None, Some(report.mid), || {
                                input.sender_feedback(&report);
                                Ok(())
                            })?;
                        }
                    }
                    Event::ChannelClose(id) if channels.ids.contains(&Some(id)) => {
                        return Ok(session.channel_end(key, wake));
                    }
                    Event::Closed => return Ok(MediaEnd::Retired),
                    _ => {}
                }
            }
        }
    }
}
