//! Drive one RTC generation through its local UDP and optional TURN sockets.

use std::{
    future::pending,
    io,
    net::SocketAddr,
    time::{Duration, Instant},
};

use str0m::{
    Candidate, Event, IceConnectionState, Input, Output, Rtc,
    channel::ChannelId,
    format::Codec,
    media::{Frequency, MediaKind, Mid, Pt},
    net::{Protocol, Receive, Transmit},
    rtp::{RtpWrite, Ssrc},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};

use super::relay::{Relay, RelayDatagram, RelayError, RelayOutput, RelaySend, RelayTransport};
use super::{ChannelKind, channel_kind};

mod restart;
pub use restart::IceRestartBasis;
#[cfg(test)]
#[path = "driver/restart_tests.rs"]
mod restart_tests;

const TURN_WRITE_TIME: Duration = Duration::from_secs(2);

/// One connected socket for a TURN client. A TCP socket carries plain or TLS
/// bytes as selected by the authenticated session's TURN configuration.
pub enum RelaySocket {
    /// A datagram socket already connected to the TURN server.
    Udp(UdpSocket),
    /// A stream socket already connected to the TURN server.
    Tcp(TcpStream),
}

impl RelaySocket {
    fn addresses(&self, transport: &RelayTransport) -> io::Result<(SocketAddr, SocketAddr)> {
        match (self, transport) {
            (Self::Udp(socket), RelayTransport::Udp) => {
                Ok((socket.local_addr()?, socket.peer_addr()?))
            }
            (Self::Tcp(socket), RelayTransport::Tcp | RelayTransport::Tls { .. }) => {
                Ok((socket.local_addr()?, socket.peer_addr()?))
            }
            _ => Err(invalid_transport()),
        }
    }

    async fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Udp(socket) => socket.recv(buffer).await,
            Self::Tcp(socket) => match socket.read(buffer).await? {
                0 => Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "TURN stream closed",
                )),
                count => Ok(count),
            },
        }
    }

    async fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::Udp(socket) => socket.send(bytes).await,
            Self::Tcp(socket) => socket.write(bytes).await,
        }
    }
}

struct DirectLeg {
    socket: UdpSocket,
    local: SocketAddr,
    candidate: String,
    receiver: Box<[u8]>,
    pending: Option<Transmit>,
}

struct PendingWrite {
    bytes: Vec<u8>,
    offset: usize,
    expires: Instant,
}

struct RelayLeg {
    socket: RelaySocket,
    relay: Relay,
    candidate: Candidate,
    candidate_text: String,
    receiver: Box<[u8]>,
    pending: Option<PendingWrite>,
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => pending::<()>().await,
    }
}

fn leg_for_source<T>(
    leg: Option<&mut T>,
    source: SocketAddr,
    local: impl FnOnce(&T) -> SocketAddr,
) -> Option<&mut T> {
    if let Some(leg) = leg
        && source == local(leg)
    {
        Some(leg)
    } else {
        None
    }
}

fn invalid_transport() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid WebRTC transport state")
}

fn validate_unresolved_mdns_candidate(text: &str) -> Option<Candidate> {
    let mut fields = text.split_whitespace();
    let address = fields.nth(4)?;
    let _port = fields.next()?;
    if fields.next() != Some("typ") || fields.next() != Some("host") {
        return None;
    }
    let (label, suffix) = address.split_once('.')?;
    if !suffix.eq_ignore_ascii_case("local")
        || label.is_empty()
        || label.len() > 63
        || label.starts_with('-')
        || label.ends_with('-')
        || !label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return None;
    }
    // Change only the address slice to validate the other fields with the
    // pinned parser. The placeholder never enters the ICE agent.
    let start = address.as_ptr().addr() - text.as_ptr().addr();
    let mut validation = text.to_owned();
    validation.replace_range(start..start + address.len(), "192.0.2.1");
    Candidate::from_sdp_string(&validation).ok()
}

fn relay_error(error: RelayError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("TURN relay {error:?}"))
}

fn relay_closed() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "TURN allocation closed")
}

enum ActiveRelayOutput {
    Consumed,
    Peer(RelayDatagram),
    WaitUntil(Option<Instant>),
}

impl ActiveRelayOutput {
    fn from_poll(
        result: Result<RelayOutput, RelayError>,
        pending: &mut Option<PendingWrite>,
    ) -> io::Result<Self> {
        match result.map_err(relay_error)? {
            RelayOutput::Network(bytes) => {
                queue(pending, bytes);
                Ok(Self::Consumed)
            }
            RelayOutput::Peer(packet) => Ok(Self::Peer(packet)),
            RelayOutput::WaitUntil(deadline) => Ok(Self::WaitUntil(deadline)),
            RelayOutput::Closed => Err(relay_closed()),
            RelayOutput::Candidate(_) => Err(invalid_transport()),
        }
    }
}

fn queue(pending: &mut Option<PendingWrite>, bytes: Vec<u8>) {
    debug_assert!(pending.is_none());
    *pending = Some(PendingWrite {
        bytes,
        offset: 0,
        expires: Instant::now() + TURN_WRITE_TIME,
    });
}

impl PendingWrite {
    fn advance(&mut self, count: usize) -> io::Result<()> {
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "TURN stream stopped writing",
            ));
        }
        self.offset += count;
        Ok(())
    }
}

async fn flush(socket: &mut RelaySocket, pending: &mut Option<PendingWrite>) -> io::Result<()> {
    if let Some(write) = pending {
        tokio::time::timeout_at(write.expires.into(), async {
            while write.offset < write.bytes.len() {
                let count = socket.write(&write.bytes[write.offset..]).await?;
                write.advance(count)?;
            }
            Ok::<(), io::Error>(())
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TURN write timed out"))??;
    }
    *pending = None;
    Ok(())
}

impl RelayLeg {
    async fn allocate(
        mut socket: RelaySocket,
        transport: RelayTransport,
        username: &str,
        password: &str,
    ) -> io::Result<Self> {
        let (local, server) = socket.addresses(&transport)?;
        let mut relay = Relay::new(local, server, transport, username, password, Instant::now())
            .map_err(relay_error)?;
        let mut receiver = vec![0; super::relay::SERVER_CHUNK].into_boxed_slice();
        let mut write = None;
        let candidate = socket
            .drive_control(ControlPhase::Gather, &mut relay, &mut write, &mut receiver)
            .await?
            .ok_or_else(relay_closed)?;
        let candidate_text = candidate.to_sdp_string();
        Ok(Self {
            socket,
            relay,
            candidate,
            candidate_text,
            receiver,
            pending: None,
        })
    }
}

#[derive(Clone, Copy)]
enum ControlPhase {
    Gather,
    Withdraw,
}

enum ControlStep {
    PollAgain,
    WaitUntil(Option<Instant>),
    Complete(Option<Candidate>),
}

impl ControlPhase {
    fn accept(self, output: RelayOutput, pending: &mut Option<PendingWrite>) -> ControlStep {
        match output {
            RelayOutput::Network(bytes) => queue(pending, bytes),
            RelayOutput::WaitUntil(deadline) => return ControlStep::WaitUntil(deadline),
            RelayOutput::Closed => return ControlStep::Complete(None),
            RelayOutput::Candidate(candidate) if matches!(self, Self::Gather) => {
                return ControlStep::Complete(Some(candidate));
            }
            RelayOutput::Candidate(_) | RelayOutput::Peer(_) => {}
        }
        ControlStep::PollAgain
    }
}

impl RelaySocket {
    async fn receive_relay(
        &mut self,
        relay: &mut Relay,
        receiver: &mut [u8],
    ) -> io::Result<Option<RelayDatagram>> {
        let size = self.read(receiver).await?;
        relay
            .receive(&receiver[..size], Instant::now())
            .map_err(relay_error)
    }

    async fn withdraw(
        &mut self,
        relay: &mut Relay,
        pending: &mut Option<PendingWrite>,
        receiver: &mut [u8],
    ) -> io::Result<()> {
        // The caller has retired media. Drop the socket if it still owns
        // unsent bytes, including a partially written TLS record.
        if pending.is_some() {
            return Ok(());
        }
        relay.close(Instant::now());
        self.drive_control(ControlPhase::Withdraw, relay, pending, receiver)
            .await
            .map(|_| ())
    }

    async fn drive_control(
        &mut self,
        phase: ControlPhase,
        relay: &mut Relay,
        pending: &mut Option<PendingWrite>,
        receiver: &mut [u8],
    ) -> io::Result<Option<Candidate>> {
        loop {
            flush(self, pending).await?;
            let output = relay.poll(Instant::now()).map_err(relay_error)?;
            match phase.accept(output, pending) {
                ControlStep::PollAgain => {}
                ControlStep::Complete(candidate) => return Ok(candidate),
                ControlStep::WaitUntil(deadline) => {
                    tokio::select! {
                        _ = wait_until(deadline) => {}
                        received = self.receive_relay(relay, receiver) => { received?; }
                    }
                }
            }
        }
    }
}

/// Connectivity facts observed for the current transport generation.
#[derive(Clone, Copy)]
pub struct ConnectionState {
    /// ICE state reported by the transport, including nomination and loss.
    pub ice: IceConnectionState,
    /// DTLS was established and validated against the signaled fingerprint.
    pub dtls_authenticated: bool,
}

impl ConnectionState {
    /// The browser and controller share a nominated authenticated transport.
    pub fn secure_connected(&self) -> bool {
        self.ice.is_connected() && self.dtls_authenticated
    }

    const INITIAL: Self = Self {
        ice: IceConnectionState::New,
        dtls_authenticated: false,
    };

    const LOST: Self = Self {
        ice: IceConnectionState::Disconnected,
        dtls_authenticated: false,
    };
}

impl ChannelKind {
    fn slot(self) -> usize {
        match self {
            Self::Control => 0,
            Self::Timing => 1,
        }
    }
}

/// One RTC association driven serially by its direct socket, its TURN socket,
/// or both. The station owner authorizes and consumes the resulting events.
pub struct UdpDriver {
    rtc: Rtc,
    direct: Option<DirectLeg>,
    relay: Option<RelayLeg>,
    retired_relay: Option<(SocketAddr, String)>,
    connection: ConnectionState,
    restart_remote_ufrag: Option<[u8; 32]>,
    initial_tick: bool,
    channels: [Option<ChannelId>; 2],
}

impl UdpDriver {
    /// Register the already-bound direct UDP socket's actual host candidate.
    pub fn new(mut rtc: Rtc, socket: UdpSocket) -> io::Result<Self> {
        let local = socket.local_addr()?;
        let candidate = Candidate::host(local, "udp").map_err(|_| invalid_transport())?;
        let candidate = rtc
            .add_local_candidate(candidate)
            .ok_or_else(invalid_transport)?
            .to_sdp_string();
        Ok(Self {
            rtc,
            direct: Some(DirectLeg {
                socket,
                local,
                candidate,
                receiver: vec![0; usize::from(u16::MAX)].into_boxed_slice(),
                pending: None,
            }),
            relay: None,
            retired_relay: None,
            connection: ConnectionState::INITIAL,
            restart_remote_ufrag: None,
            initial_tick: true,
            channels: [None; 2],
        })
    }

    /// Construct a relay-only driver and gather one UDP relay candidate.
    pub async fn new_relay(
        rtc: Rtc,
        socket: RelaySocket,
        transport: RelayTransport,
        username: &str,
        password: &str,
        deadline: Instant,
    ) -> io::Result<Self> {
        let mut driver = Self {
            rtc,
            direct: None,
            relay: None,
            retired_relay: None,
            connection: ConnectionState::INITIAL,
            restart_remote_ufrag: None,
            initial_tick: true,
            channels: [None; 2],
        };
        driver
            .add_relay(socket, transport, username, password, deadline)
            .await?;
        Ok(driver)
    }

    /// Gather the one configured TURN leg. With a direct leg present, str0m
    /// keeps both candidates and chooses the pair through its normal ICE policy.
    /// The direct path stays available if gathering fails.
    pub async fn add_relay(
        &mut self,
        socket: RelaySocket,
        transport: RelayTransport,
        username: &str,
        password: &str,
        deadline: Instant,
    ) -> io::Result<()> {
        if self.relay.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "TURN leg already present",
            ));
        }
        let leg = tokio::time::timeout_at(
            deadline.into(),
            RelayLeg::allocate(socket, transport, username, password),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TURN allocation timed out"))??;
        self.rtc
            .add_local_candidate(leg.candidate.clone())
            .ok_or_else(invalid_transport)?;
        self.relay = Some(leg);
        Ok(())
    }

    /// Primary SDP candidate initially advertised by the driver.
    /// Use relay_candidate to inspect whether its TURN leg still exists.
    pub fn candidate(&self) -> &str {
        self.direct
            .as_ref()
            .map(|leg| leg.candidate.as_str())
            .or_else(|| self.relay_candidate())
            .or_else(|| self.retired_relay.as_ref().map(|(_, text)| text.as_str()))
            .expect("live transport has a candidate")
    }

    /// Additional or sole SDP TURN candidate to publish over authorized signaling.
    pub fn relay_candidate(&self) -> Option<&str> {
        self.relay.as_ref().map(|leg| leg.candidate_text.as_str())
    }

    /// Apply already-authorized Trickle ICE input to the active transport.
    pub fn add_remote_candidate(&mut self, text: &str) -> io::Result<()> {
        let (candidate, register) = match Candidate::from_sdp_string(text) {
            Ok(candidate) => (candidate, true),
            Err(_) => (
                validate_unresolved_mdns_candidate(text).ok_or_else(invalid_transport)?,
                false,
            ),
        };
        if let (Some(expected), Some(ufrag)) = (self.restart_remote_ufrag, candidate.ufrag())
            && crate::artifact_sha256(ufrag.as_bytes()) != expected
        {
            return Err(invalid_transport());
        }
        if register {
            self.rtc.add_remote_candidate(candidate);
        }
        Ok(())
    }

    /// Snapshot the latest provider-observed ICE and DTLS connectivity.
    pub fn connection_state(&self) -> ConnectionState {
        self.connection
    }

    /// Admit one DCEP channel per purpose using the verified peer descriptor.
    /// Close unsupported or duplicate openings while preserving the first binding.
    pub fn bind_channel(
        &mut self,
        id: ChannelId,
        max_timing_lifetime_ms: u16,
    ) -> Option<ChannelKind> {
        let kind = self.rtc.channel(id).and_then(|channel| {
            channel
                .config()
                .and_then(|config| channel_kind(config, max_timing_lifetime_ms))
        });
        if let Some(kind) = kind {
            let slot = &mut self.channels[kind.slot()];
            if slot.is_none_or(|current| current == id) {
                *slot = Some(id);
                return Some(kind);
            }
        }
        self.close_channel(id);
        None
    }

    /// Find the validated purpose of a channel on an incoming data event.
    pub fn bound_channel_kind(&self, id: ChannelId) -> Option<ChannelKind> {
        [ChannelKind::Control, ChannelKind::Timing]
            .into_iter()
            .find(|kind| self.channels[kind.slot()] == Some(id))
    }

    /// Enqueue one bounded message on the validated channel for a purpose.
    /// A false result means the caller retains ownership under backpressure.
    pub fn write_channel(
        &mut self,
        kind: ChannelKind,
        binary: bool,
        bytes: &[u8],
        maximum_message_bytes: usize,
        maximum_buffered_bytes: usize,
    ) -> io::Result<bool> {
        if bytes.is_empty() || bytes.len() > maximum_message_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid WebRTC channel message size",
            ));
        }
        let mut channel = self.channels[kind.slot()]
            .filter(|_| self.connection.secure_connected())
            .and_then(|id| self.rtc.channel(id))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotConnected, "WebRTC channel is unavailable")
            })?;
        let available = maximum_buffered_bytes.saturating_sub(channel.buffered_amount());
        if bytes.len() > available {
            return Ok(false);
        }
        channel
            .write(binary, bytes)
            .map_err(|_| invalid_transport())
    }

    fn forget_channel(&mut self, id: ChannelId) {
        if let Some(kind) = self.bound_channel_kind(id) {
            self.channels[kind.slot()] = None;
        }
    }

    /// Retire the channel and request SCTP stream reset.
    pub fn close_channel(&mut self, id: ChannelId) {
        self.forget_channel(id);
        self.rtc.direct_api().close_data_channel(id);
    }

    /// Exact Opus payload type accepted on the negotiated audio media track.
    pub fn opus_payload(&self, mid: Mid) -> Option<Pt> {
        let media = self.rtc.media(mid)?;
        if media.kind() != MediaKind::Audio {
            return None;
        }
        media.remote_pts().iter().copied().find(|pt| {
            self.rtc.codec_config().params().iter().any(|payload| {
                payload.pt() == *pt
                    && payload.spec().codec == Codec::Opus
                    && payload.spec().clock_rate == Frequency::FORTY_EIGHT_KHZ
            })
        })
    }

    /// Exact receive track already associated with this authenticated RTP source.
    pub fn receive_track(&mut self, source: Ssrc) -> Option<Mid> {
        self.rtc
            .direct_api()
            .stream_rx(&source)
            .map(|stream| stream.mid())
    }

    /// Queue prepared RTP for a negotiated track and return its actual SSRC.
    /// This only transfers ownership to the transport.
    pub fn write_rtp(&mut self, media: Mid, packet: RtpWrite) -> io::Result<Ssrc> {
        let mut direct = self.rtc.direct_api();
        let stream = direct
            .stream_tx_by_mid(media, None)
            .ok_or_else(invalid_transport)?;
        stream.write_rtp(packet);
        Ok(stream.ssrc())
    }

    fn detach_relay(&mut self) -> Option<RelayLeg> {
        let relay = self.relay.take()?;
        self.retired_relay = Some((relay.candidate.addr(), relay.candidate_text.clone()));
        self.rtc.direct_api().invalidate_candidate(&relay.candidate);
        Some(relay)
    }

    fn relay_failed(&mut self, error: io::Error) -> io::Result<()> {
        self.detach_relay();
        if self.direct.is_some() {
            Ok(())
        } else {
            Err(error)
        }
    }

    /// Stop relay ingress for this generation and attempt to withdraw the
    /// allocation before the owner's deadline. Cancellation still drops the leg.
    pub async fn close_relay(&mut self, deadline: Instant) -> io::Result<()> {
        let Some(mut relay) = self.detach_relay() else {
            return Ok(());
        };
        tokio::time::timeout_at(
            deadline.into(),
            relay
                .socket
                .withdraw(&mut relay.relay, &mut relay.pending, &mut relay.receiver),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TURN withdrawal timed out"))?
    }

    fn receive(&mut self, packet: RelayDatagram) -> io::Result<()> {
        if let Ok(input) = Receive::new(
            Protocol::Udp,
            packet.source,
            packet.destination,
            &packet.bytes,
        ) {
            self.rtc
                .handle_input(Input::Receive(Instant::now(), input))
                .map_err(|_| invalid_transport())?;
        }
        Ok(())
    }

    fn apply_relay_output(
        &mut self,
        receipt: io::Result<ActiveRelayOutput>,
    ) -> io::Result<std::ops::ControlFlow<Option<Instant>>> {
        match receipt {
            Ok(ActiveRelayOutput::WaitUntil(deadline)) => {
                return Ok(std::ops::ControlFlow::Break(deadline));
            }
            Ok(ActiveRelayOutput::Peer(packet)) => self.receive(packet)?,
            Ok(ActiveRelayOutput::Consumed) => {}
            Err(error) => self.relay_failed(error)?,
        }
        Ok(std::ops::ControlFlow::Continue(()))
    }

    fn route(&mut self, packet: Transmit) -> io::Result<()> {
        if packet.proto != Protocol::Udp {
            return Err(invalid_transport());
        }
        if let Some(leg) = leg_for_source(self.direct.as_mut(), packet.source, |leg| leg.local) {
            leg.pending = Some(packet);
        } else if let Some(leg) = leg_for_source(self.relay.as_mut(), packet.source, |leg| {
            leg.candidate.addr()
        }) {
            let receipt = leg
                .relay
                .send(&packet, Instant::now())
                .map(|result| {
                    match result {
                        RelaySend::Network(bytes) => queue(&mut leg.pending, bytes),
                        RelaySend::Queued | RelaySend::AwaitingPermission => {}
                    }
                    ActiveRelayOutput::Consumed
                })
                .map_err(relay_error);
            let _ = self.apply_relay_output(receipt)?;
        } else if self.retired_relay.as_ref().map(|(address, _)| *address) != Some(packet.source) {
            return Err(invalid_transport());
        }
        Ok(())
    }

    /// Run network I/O and monotonic timers until one transport event.
    /// Cancelling the wait preserves an owned datagram and any partial TURN write.
    pub async fn next_event(&mut self) -> io::Result<Event> {
        let result = self.next_transport_event().await;
        match &result {
            Ok(Event::IceConnectionStateChange(state)) => self.connection.ice = *state,
            Ok(Event::Connected) => self.connection.dtls_authenticated = true,
            Ok(Event::ChannelClose(id)) => self.forget_channel(*id),
            Ok(Event::Closed) | Err(_) => {
                self.connection = ConnectionState::LOST;
                self.channels = [None; 2];
            }
            _ => {}
        }
        result
    }

    // A channel event can precede its queued SCTP response. Close RTP
    // first to discard unsent media, then deliver only local shutdown
    // output. Never process another input or publish another event.
    pub(crate) async fn drain_close(&mut self) -> io::Result<()> {
        self.rtc.close().map_err(|_| invalid_transport())?;
        while self.local_output().await?.is_continue() {}
        Ok(())
    }

    async fn local_output(&mut self) -> io::Result<std::ops::ControlFlow<Instant, Event>> {
        loop {
            if let Some(leg) = &mut self.direct
                && let Some(packet) = &leg.pending
            {
                leg.socket
                    .send_to(&packet.contents, packet.destination)
                    .await?;
                leg.pending = None;
            }
            if let Some(leg) = &mut self.relay
                && let Err(error) = flush(&mut leg.socket, &mut leg.pending).await
            {
                self.relay_failed(error)?;
            }
            match self.rtc.poll_output().map_err(|_| invalid_transport())? {
                Output::Event(event) => return Ok(std::ops::ControlFlow::Continue(event)),
                Output::Transmit(packet) => self.route(packet)?,
                Output::Timeout(deadline) => return Ok(std::ops::ControlFlow::Break(deadline)),
            }
        }
    }

    async fn next_transport_event(&mut self) -> io::Result<Event> {
        // The ICE agent needs its first tick before it can request a deadline.
        // A passive TURN path may receive nothing until its first check creates permission.
        if std::mem::take(&mut self.initial_tick) {
            self.rtc
                .handle_input(Input::Timeout(Instant::now()))
                .map_err(|_| invalid_transport())?;
        }
        loop {
            let rtc_deadline = match self.local_output().await? {
                std::ops::ControlFlow::Continue(event) => return Ok(event),
                std::ops::ControlFlow::Break(deadline) => deadline,
            };
            let relay_deadline = if let Some(leg) = &mut self.relay {
                let receipt =
                    ActiveRelayOutput::from_poll(leg.relay.poll(Instant::now()), &mut leg.pending);
                match self.apply_relay_output(receipt)? {
                    std::ops::ControlFlow::Break(deadline) => deadline,
                    std::ops::ControlFlow::Continue(()) => continue,
                }
            } else {
                None
            };
            self.wait_for_input(rtc_deadline, relay_deadline).await?;
        }
    }

    async fn wait_for_input(
        &mut self,
        rtc_deadline: Instant,
        relay_deadline: Option<Instant>,
    ) -> io::Result<()> {
        let direct = async {
            match &mut self.direct {
                Some(leg) => leg.socket.recv_from(&mut leg.receiver).await,
                None => pending().await,
            }
        };
        let relay = async {
            match &mut self.relay {
                Some(leg) => {
                    leg.socket
                        .receive_relay(&mut leg.relay, &mut leg.receiver)
                        .await
                }
                None => pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = wait_until(Some(rtc_deadline)) => {
                self.rtc.handle_input(Input::Timeout(Instant::now())).map_err(|_| invalid_transport())
            }
            _ = wait_until(relay_deadline) => Ok(()),
            received = direct => {
                let (size, source) = received?;
                let leg = self.direct.as_ref().expect("receiving direct socket");
                if let Ok(packet) = Receive::new(Protocol::Udp, source, leg.local, &leg.receiver[..size]) {
                    self.rtc.handle_input(Input::Receive(Instant::now(), packet)).map_err(|_| invalid_transport())?;
                }
                Ok(())
            }
            received = relay => self.apply_relay_output(received.map(|packet|
                packet.map_or(ActiveRelayOutput::Consumed, ActiveRelayOutput::Peer)
            )).map(|_| ())
        }
    }
}

#[cfg(test)]
mod write_tests {
    use super::*;

    #[test]
    fn relay_control_discards_unpublished_peer_and_late_candidate_receipts() {
        let local = "127.0.0.1:51000".parse().unwrap();
        let allocated = "127.0.0.1:49160".parse().unwrap();
        let mut pending = None;
        for phase in [ControlPhase::Gather, ControlPhase::Withdraw] {
            let peer = RelayDatagram {
                source: local,
                destination: allocated,
                bytes: b"fixture audio".to_vec(),
            };
            assert!(matches!(
                phase.accept(RelayOutput::Peer(peer), &mut pending),
                ControlStep::PollAgain
            ));
            assert!(pending.is_none());
        }
        let candidate = Candidate::relayed(allocated, local, Protocol::Udp).unwrap();
        assert!(matches!(
            ControlPhase::Withdraw.accept(RelayOutput::Candidate(candidate.clone()), &mut pending),
            ControlStep::PollAgain
        ));
        assert!(pending.is_none());
        let ControlStep::Complete(Some(published)) =
            ControlPhase::Gather.accept(RelayOutput::Candidate(candidate), &mut pending)
        else {
            panic!("gather must publish its first candidate")
        };
        assert_eq!(published.addr(), allocated);
    }

    #[test]
    fn active_relay_preserves_distinct_terminal_causes() {
        let local = "127.0.0.1:51000".parse().unwrap();
        let allocated = "127.0.0.1:49160".parse().unwrap();
        let candidate = Candidate::relayed(allocated, local, Protocol::Udp).unwrap();
        for (receipt, kind, detail) in [
            (
                Ok(RelayOutput::Closed),
                io::ErrorKind::ConnectionAborted,
                "TURN allocation closed",
            ),
            (
                Err(RelayError::Protocol),
                io::ErrorKind::InvalidData,
                "TURN relay Protocol",
            ),
            (
                Ok(RelayOutput::Candidate(candidate)),
                io::ErrorKind::InvalidData,
                "invalid WebRTC transport state",
            ),
        ] {
            let Err(error) = ActiveRelayOutput::from_poll(receipt, &mut None) else {
                panic!("active relay must retire")
            };
            assert_eq!((error.kind(), error.to_string().as_str()), (kind, detail));
        }
    }

    #[test]
    fn pending_write_keeps_partial_progress_when_transport_writes_zero() {
        let mut pending = None;
        queue(&mut pending, b"payload".to_vec());
        let mut write = pending.unwrap();
        let deadline = write.expires;
        write.advance(2).unwrap();
        assert_eq!(&write.bytes[write.offset..], b"yload");
        assert_eq!(
            write.advance(0).unwrap_err().kind(),
            io::ErrorKind::WriteZero
        );
        assert_eq!(write.offset, 2);
        assert_eq!(write.expires, deadline);
        write.advance(write.bytes.len() - write.offset).unwrap();
        assert_eq!(write.offset, write.bytes.len());
    }

    #[test]
    fn withdrawal_discards_an_owned_turn_write_before_flushing_or_requesting_more_data() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
                let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
                let remote = server.local_addr().unwrap();
                socket.connect(remote).await.unwrap();
                let now = Instant::now();
                let mut relay = Relay::new(
                    socket.local_addr().unwrap(),
                    remote,
                    RelayTransport::Udp,
                    "fixture",
                    "fixture",
                    now,
                )
                .unwrap();
                let Ok(RelayOutput::Network(request)) = relay.poll(now) else {
                    panic!("native Allocate request")
                };
                let mut pending = None;
                queue(&mut pending, request.clone());
                let mut socket = RelaySocket::Udp(socket);
                tokio::time::timeout(
                    Duration::from_secs(1),
                    socket.withdraw(&mut relay, &mut pending, &mut [0; 256]),
                )
                .await
                .expect("owned unsent data must end withdrawal immediately")
                .unwrap();
                let retained = pending.unwrap();
                assert_eq!((retained.bytes, retained.offset), (request, 0));
                assert_eq!(
                    server
                        .into_std()
                        .unwrap()
                        .recv(&mut [0; 256])
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::WouldBlock
                );
            });
    }

    #[test]
    fn a_local_tcp_write_shutdown_preserves_failed_pending_bytes() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                    .await
                    .unwrap();
                let (stream, held_peer) = tokio::join!(
                    TcpStream::connect(listener.local_addr().unwrap()),
                    listener.accept()
                );
                let mut peer = held_peer.unwrap().0;
                let stream = stream.unwrap().into_std().unwrap();
                let shutdown = stream.try_clone().unwrap();
                let mut socket = RelaySocket::Tcp(TcpStream::from_std(stream).unwrap());
                let mut pending = None;
                queue(&mut pending, b"first".to_vec());
                flush(&mut socket, &mut pending).await.unwrap();
                let mut first = [0; 5];
                tokio::time::timeout(Duration::from_secs(1), peer.read_exact(&mut first))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(&first, b"first");
                assert!(pending.is_none());

                queue(&mut pending, b"second".to_vec());
                let expires = pending.as_ref().unwrap().expires;
                shutdown.shutdown(std::net::Shutdown::Write).unwrap();
                assert_eq!(
                    flush(&mut socket, &mut pending).await.unwrap_err().kind(),
                    io::ErrorKind::BrokenPipe
                );
                let retained = pending.unwrap();
                assert_eq!(retained.bytes, b"second");
                assert_eq!(retained.offset, 0);
                assert_eq!(retained.expires, expires);
                // The peer did not disconnect; the other direction remains usable.
                peer.write_all(b"r").await.unwrap();
                let mut response = [0; 1];
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(1), socket.read(&mut response))
                        .await
                        .unwrap()
                        .unwrap(),
                    1
                );
                assert_eq!(&response, b"r");
            });
    }
}
