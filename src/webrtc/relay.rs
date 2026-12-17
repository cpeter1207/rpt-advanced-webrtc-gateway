//! One TURN allocation on the RTC owner's serial I/O loop.

use std::{net::SocketAddr, sync::Arc, time::Instant};

use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use str0m::{
    Candidate,
    net::{Protocol, Transmit as RtcTransmit},
};
use turn_client_proto::{
    api::{
        CreatePermissionError, SendError, TurnConfig, TurnEvent, TurnPeerData, TurnPollRet,
        TurnRecvRet,
    },
    prelude::TurnClientApi,
    stun::agent::Transmit,
    tcp::TurnClientTcp,
    types::{Instant as TurnTime, TransportType, TurnCredentials},
    udp::TurnClientUdp,
};
use turn_client_rustls::TurnClientRustls;

turn_client_proto::impl_client!(
    Client,
    (Udp, TurnClientUdp),
    (Tcp, TurnClientTcp),
    (Tls, TurnClientRustls)
);

const UDP: TransportType = TransportType::Udp;
pub(super) const SERVER_CHUNK: usize = 16 * 1024 + 256;
const PEER_DATAGRAM: usize = 4096;

/// How the owner connects to the TURN service. The allocation itself relays UDP.
#[derive(Clone)]
pub enum RelayTransport {
    /// One connected datagram socket.
    Udp,
    /// One connected stream socket.
    Tcp,
    /// One connected stream socket, protected by this adapter's TLS client.
    Tls {
        /// Configured, certificate-verified TURN service name.
        name: ServerName<'static>,
        /// Trust roots approved for this TURN service.
        roots: RootCertStore,
    },
}

impl RelayTransport {
    /// Select the exact TLS server name and an explicitly trusted certificate issuer.
    pub fn tls(
        name: String,
        issuer: rustls::pki_types::CertificateDer<'static>,
    ) -> Result<Self, RelayError> {
        let name = ServerName::try_from(name).map_err(|_| RelayError::Configuration)?;
        let mut roots = RootCertStore::empty();
        roots.add(issuer).map_err(|_| RelayError::Configuration)?;
        Ok(Self::Tls { name, roots })
    }
}

/// Failure categories carrying no credentials, packet data or addresses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RelayError {
    /// The connected server socket or credentials were incomplete.
    Configuration,
    /// TLS client configuration could not be prepared.
    Tls,
    /// The input exceeded the permitted server read or peer datagram size.
    TooLarge,
    /// The RTC transmission does not use this allocation.
    Route,
    /// An allocation was refused or could not form an ICE candidate.
    Allocation,
    /// The TURN client could not advance the requested operation.
    Protocol,
}

/// One TURN-carried datagram ready for str0m's UDP receive input.
pub struct RelayDatagram {
    /// Peer address observed by the relay.
    pub source: SocketAddr,
    /// This session's allocated relay address.
    pub destination: SocketAddr,
    /// The unmodified ICE, DTLS or SRTP datagram.
    pub bytes: Vec<u8>,
}

impl RelayDatagram {
    fn from_peer(
        allocation: Option<SocketAddr>,
        closing: bool,
        transport: TransportType,
        source: SocketAddr,
        bytes: &[u8],
    ) -> Option<Self> {
        if closing || transport != UDP || bytes.len() > PEER_DATAGRAM {
            return None;
        }
        Some(Self {
            source,
            destination: allocation?,
            bytes: bytes.to_vec(),
        })
    }
}

fn allocation_deadline(receipt: TurnPollRet) -> Result<Option<TurnTime>, RelayError> {
    match receipt {
        TurnPollRet::WaitUntil(at) => Ok(Some(at)),
        TurnPollRet::Closed => Ok(None),
        _ => Err(RelayError::Protocol),
    }
}

/// One item from the relay's serial poll.
pub enum RelayOutput {
    /// Write these bytes on the connected socket. TLS bytes are already encrypted.
    Network(Vec<u8>),
    /// Add and trickle this UDP relay candidate in the RTC generation.
    Candidate(Candidate),
    /// Deliver this datagram to the RTC instance.
    Peer(RelayDatagram),
    /// Wait on the socket and, when present, the monotonic deadline.
    WaitUntil(Option<Instant>),
    /// The allocation and its candidate are no longer usable.
    Closed,
}

/// Result of submitting a validated str0m transmission.
pub enum RelaySend {
    /// Write these bytes now on the connected server socket.
    Network(Vec<u8>),
    /// The TURN client will supply network bytes on a subsequent poll.
    Queued,
    /// Permission is pending. The RTC protocol can retry its own check.
    AwaitingPermission,
}

/// Own one allocation and its TLS state, with no additional send or receive queue.
pub struct Relay {
    client: Client,
    start: Instant,
    allocated: Option<SocketAddr>,
    closing: bool,
    closed: bool,
}

impl Relay {
    /// Prepare a TURN client for an already connected server leg.
    ///
    /// The caller owns endpoint selection and socket I/O. Supply the actual
    /// connected socket addresses and short-lived credentials for this session.
    pub fn new(
        local: SocketAddr,
        server: SocketAddr,
        transport: RelayTransport,
        username: &str,
        password: &str,
        now: Instant,
    ) -> Result<Self, RelayError> {
        if local.port() == 0
            || server.port() == 0
            || local.ip().is_unspecified()
            || server.ip().is_unspecified()
            || username.is_empty()
            || password.is_empty()
        {
            return Err(RelayError::Configuration);
        }
        let config = TurnConfig::new(TurnCredentials::new(username, password));
        let client = match transport {
            RelayTransport::Udp => Client::Udp(TurnClientUdp::allocate(local, server, config)),
            RelayTransport::Tcp => Client::Tcp(TurnClientTcp::allocate(local, server, config)),
            RelayTransport::Tls { name, roots } => {
                let tls = ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(|_| RelayError::Tls)?
                .with_root_certificates(roots)
                .with_no_client_auth();
                Client::Tls(TurnClientRustls::allocate(
                    local,
                    server,
                    config,
                    name,
                    Arc::new(tls),
                ))
            }
        };
        Ok(Self {
            client,
            start: now,
            allocated: None,
            closing: false,
            closed: false,
        })
    }

    fn turn_time(&self, now: Instant) -> TurnTime {
        TurnTime::ZERO + now.saturating_duration_since(self.start)
    }

    fn network<T: AsRef<[u8]>>(&self, packet: Transmit<T>) -> Result<Vec<u8>, RelayError> {
        if packet.transport != self.client.transport()
            || packet.from != self.client.local_addr()
            || packet.to != self.client.remote_addr()
        {
            return Err(RelayError::Route);
        }
        Ok(packet.data.as_ref().to_vec())
    }

    fn peer<T: AsRef<[u8]> + std::fmt::Debug>(
        &self,
        packet: TurnPeerData<T>,
    ) -> Option<RelayDatagram> {
        RelayDatagram::from_peer(
            self.allocated,
            self.closing,
            packet.transport,
            packet.peer,
            packet.data(),
        )
    }

    /// Consume a bounded read from the exact connected server socket.
    ///
    /// Drain poll output before another read. A peer datagram returned directly
    /// here precedes any further peer output from that read.
    pub fn receive(
        &mut self,
        data: &[u8],
        now: Instant,
    ) -> Result<Option<RelayDatagram>, RelayError> {
        if data.len() > SERVER_CHUNK {
            return Err(RelayError::TooLarge);
        }
        if self.closed || data.is_empty() {
            return Ok(None);
        }
        let input = Transmit::new(
            data,
            self.client.transport(),
            self.client.remote_addr(),
            self.client.local_addr(),
        );
        let time = self.turn_time(now);
        match self.client.recv(input, time) {
            TurnRecvRet::PeerData(packet) => Ok(self.peer(packet)),
            _ => Ok(None),
        }
    }

    /// Poll one item. Keep polling after an item until a deadline or closure.
    pub fn poll(&mut self, now: Instant) -> Result<RelayOutput, RelayError> {
        if self.closed {
            return Ok(RelayOutput::Closed);
        }
        let time = self.turn_time(now);
        let Some(deadline) = allocation_deadline(self.client.poll(time))? else {
            self.closed = true;
            self.allocated = None;
            return Ok(RelayOutput::Closed);
        };
        let event = self.client.poll_event();
        match event {
            Some(TurnEvent::AllocationCreated(UDP, address)) if !self.closing => {
                let candidate =
                    Candidate::relayed(address, self.client.local_addr(), Protocol::Udp)
                        .map_err(|_| RelayError::Allocation)?;
                self.allocated = Some(address);
                return Ok(RelayOutput::Candidate(candidate));
            }
            Some(TurnEvent::AllocationCreateFailed(_)) => return Err(RelayError::Allocation),
            _ => {}
        }
        let peer = self.client.poll_recv(time);
        let drained_peer = peer.is_some();
        if let Some(datagram) = peer.and_then(|packet| self.peer(packet)) {
            return Ok(RelayOutput::Peer(datagram));
        }
        if let Some(packet) = self.client.poll_transmit(time) {
            return self.network(packet).map(RelayOutput::Network);
        }
        Ok(RelayOutput::WaitUntil(self.next_poll(
            now,
            deadline,
            event.is_some(),
            drained_peer,
        )))
    }

    fn next_poll(
        &self,
        now: Instant,
        deadline: TurnTime,
        drained_event: bool,
        drained_peer: bool,
    ) -> Option<Instant> {
        if drained_event || drained_peer {
            return Some(now);
        }
        deadline
            .checked_duration_since(TurnTime::ZERO)
            .and_then(|duration| self.start.checked_add(duration))
    }

    /// Route one str0m UDP datagram with this allocation as its source.
    ///
    /// An initial check may arrive before TURN creates permission. The adapter
    /// does not retain the datagram, and str0m keeps ownership of ICE retries.
    pub fn send(&mut self, packet: &RtcTransmit, now: Instant) -> Result<RelaySend, RelayError> {
        if self.closing || packet.proto != Protocol::Udp || Some(packet.source) != self.allocated {
            return Err(RelayError::Route);
        }
        if packet.contents.len() > PEER_DATAGRAM {
            return Err(RelayError::TooLarge);
        }
        let destination = packet.destination;
        let time = self.turn_time(now);
        if !self.client.have_permission(UDP, destination.ip()) {
            return match self.client.create_permission(UDP, destination.ip(), time) {
                Ok(()) | Err(CreatePermissionError::AlreadyExists) => {
                    Ok(RelaySend::AwaitingPermission)
                }
                Err(_) => Err(RelayError::Protocol),
            };
        }
        let receipt = self
            .client
            .send_to(UDP, destination, &packet.contents[..], time);
        self.sent(receipt.map(|packet| packet.map(|packet| packet.build())))
    }

    fn sent(
        &self,
        receipt: Result<Option<Transmit<Vec<u8>>>, SendError>,
    ) -> Result<RelaySend, RelayError> {
        match receipt {
            Ok(Some(packet)) => self.network(packet).map(RelaySend::Network),
            Ok(None) => Ok(RelaySend::Queued),
            Err(_) => Err(RelayError::Protocol),
        }
    }

    /// Withdraw the allocation on shutdown, without holding the session open indefinitely.
    pub fn close(&mut self, now: Instant) {
        if self.closing || self.closed {
            return;
        }
        self.closing = true;
        let time = self.turn_time(now);
        if self.client.delete(time).is_err() {
            self.closed = true;
            self.allocated = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn udp_allocation_delivers_only_live_peer_data_and_rejects_tcp_peer_lifecycle() {
        let relay: SocketAddr = "127.0.0.1:49160".parse().unwrap();
        let peer = "127.0.0.1:51000".parse().unwrap();
        let bytes = b"queued fixture audio";
        let current = RelayDatagram::from_peer(Some(relay), false, UDP, peer, bytes).unwrap();
        assert_eq!((current.source, current.destination), (peer, relay));
        assert_eq!(current.bytes, bytes);
        assert!(RelayDatagram::from_peer(Some(relay), true, UDP, peer, bytes).is_none());
        assert!(
            RelayDatagram::from_peer(Some(relay), false, TransportType::Tcp, peer, bytes).is_none()
        );
        assert!(RelayDatagram::from_peer(None, false, UDP, peer, bytes).is_none());
        assert_eq!(
            allocation_deadline(TurnPollRet::TcpClose {
                local_addr: relay,
                remote_addr: peer
            }),
            Err(RelayError::Protocol)
        );
    }

    #[test]
    fn consumed_turn_receipts_repoll_immediately_and_queued_sends_stay_owned() {
        let start = Instant::now();
        let local = "127.0.0.1:51000".parse().unwrap();
        let server = "127.0.0.1:3478".parse().unwrap();
        let mut relay = Relay::new(
            local,
            server,
            RelayTransport::Tcp,
            "fixture",
            "fixture",
            start,
        )
        .unwrap();
        let now = start + std::time::Duration::from_secs(1);
        let deadline = start + std::time::Duration::from_secs(5);
        let native_deadline = relay.turn_time(deadline);
        for (event, peer, expected) in [
            (false, false, deadline),
            (true, false, now),
            (false, true, now),
            (true, true, now),
        ] {
            assert_eq!(
                relay.next_poll(now, native_deadline, event, peer),
                Some(expected)
            );
        }

        assert!(matches!(relay.sent(Ok(None)), Ok(RelaySend::Queued)));
        let refused = relay
            .client
            .send_to(UDP, local, b"fixture".as_slice(), TurnTime::ZERO)
            .expect_err("a new client has no peer permission");
        assert!(matches!(refused, SendError::NoPermission));
        for failure in [refused, SendError::NoTcpSocket] {
            assert!(matches!(
                relay.sent(Err(failure)),
                Err(RelayError::Protocol)
            ));
        }
    }

    #[test]
    fn failed_allocations_report_the_transport_fault_and_close_without_another_request() {
        let now = Instant::now();
        let mut relay = Relay::new(
            "127.0.0.1:51000".parse().unwrap(),
            "127.0.0.1:3478".parse().unwrap(),
            RelayTransport::Udp,
            "fixture",
            "fixture",
            now,
        )
        .unwrap();
        assert!(matches!(relay.poll(now), Ok(RelayOutput::Network(_))));
        // This is the pinned TURN client's public notification for a lost underlying transport.
        // It queues the allocation failure event before reporting permanent closure.
        relay.client.protocol_error();
        assert!(matches!(relay.poll(now), Err(RelayError::Allocation)));
        assert!(matches!(relay.poll(now), Ok(RelayOutput::Closed)));
        relay.close(now);
        assert!(matches!(relay.poll(now), Ok(RelayOutput::Closed)));
    }

    #[test]
    fn prepared_turn_requests_belong_to_their_exact_transport_and_socket_pair() {
        let now = Instant::now();
        let local: SocketAddr = "127.0.0.1:51000".parse().unwrap();
        let server: SocketAddr = "127.0.0.1:3478".parse().unwrap();
        let open = |local, server, transport| {
            Relay::new(local, server, transport, "fixture", "fixture", now).unwrap()
        };
        let selected = open(local, server, RelayTransport::Udp);
        for (transport, source, destination, matches) in [
            (RelayTransport::Udp, local, server, true),
            (RelayTransport::Tcp, local, server, false),
            (
                RelayTransport::Udp,
                "127.0.0.1:51001".parse().unwrap(),
                server,
                false,
            ),
            (
                RelayTransport::Udp,
                local,
                "127.0.0.1:3479".parse().unwrap(),
                false,
            ),
        ] {
            let mut candidate = open(source, destination, transport);
            let time = candidate.turn_time(now);
            let _ = candidate.client.poll(time);
            let request = candidate
                .client
                .poll_transmit(time)
                .expect("initial Allocate request");
            let bytes = request.data.as_ref().to_vec();
            assert!(!bytes.is_empty());
            let result = selected.network(request);
            if matches {
                assert_eq!(result.unwrap(), bytes);
            } else {
                assert_eq!(result.unwrap_err(), RelayError::Route);
            }
        }
    }
}
