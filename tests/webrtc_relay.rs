//! Exercise the controller relay adapter against an isolated coturn instance.

#![cfg(target_os = "linux")]

use std::{
    io::{self, Read, Write},
    net::{SocketAddr, TcpStream, UdpSocket},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use rpt_advanced_webrtc_gateway::webrtc::relay::{
    Relay, RelayDatagram, RelayError, RelayOutput, RelaySend, RelayTransport,
};
use rpt_advanced_webrtc_gateway::webrtc::{self, Event, RelaySocket, UdpDriver};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, ServerName},
};
use str0m::{
    media::{Direction, Frequency, MediaKind, MediaTime},
    net::{Protocol, Transmit},
    rtp::{RtpWrite, SeqNo},
};

const WAIT: Duration = Duration::from_secs(5);
const TICK: Duration = Duration::from_millis(10);

enum Socket {
    Udp(UdpSocket),
    Tcp(TcpStream),
}

impl Socket {
    fn connect(server: SocketAddr, udp: bool) -> Self {
        if udp {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.connect(server).unwrap();
            socket.set_read_timeout(Some(TICK)).unwrap();
            socket.set_write_timeout(Some(WAIT)).unwrap();
            Self::Udp(socket)
        } else {
            let socket = TcpStream::connect_timeout(&server, WAIT).unwrap();
            socket.set_read_timeout(Some(TICK)).unwrap();
            socket.set_write_timeout(Some(WAIT)).unwrap();
            Self::Tcp(socket)
        }
    }

    fn local(&self) -> SocketAddr {
        match self {
            Self::Udp(socket) => socket.local_addr().unwrap(),
            Self::Tcp(socket) => socket.local_addr().unwrap(),
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        match self {
            Self::Udp(socket) => assert_eq!(socket.send(bytes).unwrap(), bytes.len()),
            Self::Tcp(socket) => socket.write_all(bytes).unwrap(),
        }
    }

    fn read(&mut self, bytes: &mut [u8]) -> Option<usize> {
        let result = match self {
            Self::Udp(socket) => socket.recv(bytes),
            Self::Tcp(socket) => socket.read(bytes),
        };
        match result {
            Ok(0) => panic!("TURN leg ended before the test completed"),
            Ok(count) => Some(count),
            Err(error) if temporary(error.kind()) => None,
            Err(error) => panic!("TURN leg read failed: {error}"),
        }
    }
}

fn temporary(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

struct Leg {
    socket: Socket,
    relay: Relay,
    address: Option<SocketAddr>,
    inbound: Option<RelayDatagram>,
    closed: bool,
}

impl Leg {
    fn pump(&mut self) {
        for _ in 0..64 {
            match self.relay.poll(Instant::now()).unwrap() {
                RelayOutput::Network(bytes) => self.socket.write(&bytes),
                RelayOutput::Candidate(candidate) => {
                    assert!(self.address.replace(candidate.addr()).is_none());
                }
                RelayOutput::Peer(datagram) => self.receive(datagram),
                RelayOutput::Closed => {
                    self.closed = true;
                    return;
                }
                RelayOutput::WaitUntil(Some(deadline)) if deadline <= Instant::now() => continue,
                RelayOutput::WaitUntil(_) => {
                    let mut buffer = [0; 8192];
                    if let Some(size) = self.socket.read(&mut buffer)
                        && let Some(datagram) =
                            self.relay.receive(&buffer[..size], Instant::now()).unwrap()
                    {
                        self.receive(datagram);
                    }
                    return;
                }
            }
        }
        panic!("relay exceeded its poll budget");
    }

    fn receive(&mut self, datagram: RelayDatagram) {
        assert!(self.inbound.replace(datagram).is_none());
    }

    fn until<T>(&mut self, stage: &str, mut ready: impl FnMut(&mut Self) -> Option<T>) -> T {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(result) = ready(self) {
                return result;
            }
            assert!(
                Instant::now() < deadline && !self.closed,
                "relay failed at {stage}"
            );
            self.pump();
        }
    }
}

#[test]
fn relay_requires_both_socket_addresses_and_both_credentials() {
    let local = "127.0.0.1:51000".parse().unwrap();
    let server = "127.0.0.1:3478".parse().unwrap();
    for (local, server, username, password) in [
        ("127.0.0.1:0".parse().unwrap(), server, "relay", "test"),
        (local, "127.0.0.1:0".parse().unwrap(), "relay", "test"),
        ("0.0.0.0:51000".parse().unwrap(), server, "relay", "test"),
        (local, "[::]:3478".parse().unwrap(), "relay", "test"),
        (local, server, "", "test"),
        (local, server, "relay", ""),
    ] {
        assert_eq!(
            Relay::new(
                local,
                server,
                RelayTransport::Udp,
                username,
                password,
                Instant::now()
            )
            .err(),
            Some(RelayError::Configuration)
        );
    }
}

fn exercise(directory: &Path, name: &str, address: &str, transport: RelayTransport) {
    let server = address.parse().unwrap();
    let credentials =
        std::fs::read_to_string(directory.join(format!("{name}.credentials"))).unwrap();
    let mut credentials = credentials.lines();
    let username = credentials.next().unwrap();
    let password = credentials.next().unwrap();
    if matches!(&transport, RelayTransport::Udp) {
        let now = Instant::now();
        let mut pending_socket = Socket::connect(server, true);
        let mut pending = Relay::new(
            pending_socket.local(),
            server,
            RelayTransport::Udp,
            username,
            password,
            now,
        )
        .unwrap();
        let RelayOutput::Network(allocate) = pending.poll(now).unwrap() else {
            panic!("TURN allocation did not send its first request");
        };
        pending_socket.write(&allocate);
        let mut reply = [0; 8192];
        let deadline = Instant::now() + WAIT;
        let count = loop {
            if let Some(count) = pending_socket.read(&mut reply) {
                break count;
            }
            assert!(
                Instant::now() < deadline,
                "TURN allocation received no challenge"
            );
        };
        pending.close(Instant::now());
        assert!(
            pending
                .receive(&reply[..count], Instant::now())
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            pending.poll(Instant::now()).unwrap(),
            RelayOutput::Closed
        ));

        // The authenticated Allocate response can reach the owner just as its session retires.
        // Stop after the real server success enters the client, before the next poll could publish it.
        let socket = Socket::connect(server, true);
        let relay = Relay::new(
            socket.local(),
            server,
            RelayTransport::Udp,
            username,
            password,
            Instant::now(),
        )
        .unwrap();
        let mut closing = Leg {
            socket,
            relay,
            address: None,
            inbound: None,
            closed: false,
        };
        let until = Instant::now() + WAIT;
        let mut buffer = [0; 8192];
        loop {
            assert!(
                Instant::now() < until,
                "TURN server never completed allocation"
            );
            match closing.relay.poll(Instant::now()).unwrap() {
                RelayOutput::Network(request) => closing.socket.write(&request),
                RelayOutput::WaitUntil(_) => {
                    if let Some(n) = closing.socket.read(&mut buffer) {
                        // STUN success class, TURN Allocate method.
                        let allocated = buffer[..n].starts_with(&[0x01, 0x03]);
                        assert!(
                            closing
                                .relay
                                .receive(&buffer[..n], Instant::now())
                                .unwrap()
                                .is_none()
                        );
                        if allocated {
                            break;
                        }
                    }
                }
                _ => panic!("allocation published before the authenticated response"),
            }
        }
        closing.relay.close(Instant::now());
        closing.until("withdrawal before candidate publication", |leg| {
            leg.closed.then_some(())
        });
        assert!(closing.address.is_none());
        assert!(closing.inbound.is_none());
    }

    let socket = Socket::connect(server, matches!(&transport, RelayTransport::Udp));
    let relay = Relay::new(
        socket.local(),
        server,
        transport,
        username,
        password,
        Instant::now(),
    )
    .unwrap();
    let mut leg = Leg {
        relay,
        socket,
        address: None,
        inbound: None,
        closed: false,
    };
    let relay = leg.until("allocation", |leg| leg.address);
    assert!(relay.ip().is_loopback());
    assert!((49160..=49175).contains(&relay.port()));
    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    peer.set_read_timeout(Some(TICK)).unwrap();
    let peer_addr = peer.local_addr().unwrap();

    let mut outgoing = Transmit {
        proto: Protocol::Udp,
        source: leg.socket.local(),
        destination: peer_addr,
        contents: b"outbound".to_vec().into(),
    };
    assert!(matches!(
        leg.relay.send(&outgoing, Instant::now()),
        Err(RelayError::Route)
    ));
    outgoing.source = relay;
    outgoing.proto = Protocol::Tcp;
    assert!(matches!(
        leg.relay.send(&outgoing, Instant::now()),
        Err(RelayError::Route)
    ));
    let oversized = Transmit {
        proto: Protocol::Udp,
        source: relay,
        destination: peer_addr,
        contents: vec![0; 4097].into(),
    };
    assert!(matches!(
        leg.relay.send(&oversized, Instant::now()),
        Err(RelayError::TooLarge)
    ));
    assert!(matches!(
        leg.relay.receive(&[0; 17_000], Instant::now()),
        Err(RelayError::TooLarge)
    ));
    assert!(leg.relay.receive(&[], Instant::now()).unwrap().is_none());
    outgoing.proto = Protocol::Udp;
    // This TURN allocation is IPv4-only. An IPv6 peer cannot acquire permission
    // through it; an ordinary IPv4 peer must still be able to use the allocation.
    assert!(relay.is_ipv4());
    outgoing.destination = SocketAddr::new(std::net::Ipv6Addr::LOCALHOST.into(), peer_addr.port());
    assert!(matches!(
        leg.relay.send(&outgoing, Instant::now()),
        Err(RelayError::Protocol)
    ));
    outgoing.destination = peer_addr;
    assert!(matches!(
        leg.relay.send(&outgoing, Instant::now()).unwrap(),
        RelaySend::AwaitingPermission
    ));
    leg.until("peer permission", |leg| {
        match leg.relay.send(&outgoing, Instant::now()).unwrap() {
            RelaySend::AwaitingPermission => None,
            RelaySend::Queued => Some(()),
            RelaySend::Network(bytes) => {
                leg.socket.write(&bytes);
                Some(())
            }
        }
    });
    let mut data = [0; 32];
    let (size, source) = leg.until("outbound datagram", |_| match peer.recv_from(&mut data) {
        Ok(received) => Some(received),
        Err(error) if temporary(error.kind()) => None,
        Err(error) => panic!("test peer could not receive: {error}"),
    });
    assert_eq!(source, relay);
    assert_eq!(&data[..size], b"outbound");

    assert_eq!(peer.send_to(b"return", relay).unwrap(), 6);
    let datagram = leg.until("peer datagram", |leg| leg.inbound.take());
    assert_eq!(datagram.destination, relay);
    assert_eq!(datagram.source, peer_addr);
    assert_eq!(datagram.bytes, b"return");

    if matches!(&leg.socket, Socket::Udp(_)) {
        // Keep the native UDP allocation in place while crossing its delivery boundary.
        // Capture the server's actual datagram so scheduling cannot make the final check vacuous.
        let capture = |leg: &mut Leg, message: &[u8]| {
            assert_eq!(peer.send_to(message, relay).unwrap(), message.len());
            let deadline = Instant::now() + WAIT;
            let mut buffer = [0; 8192];
            loop {
                assert!(
                    Instant::now() < deadline,
                    "coturn did not forward the fixture marker"
                );
                if let Some(size) = leg.socket.read(&mut buffer) {
                    if buffer[..size]
                        .windows(message.len())
                        .any(|bytes| bytes == message)
                    {
                        break buffer[..size].to_vec();
                    }
                    assert!(
                        leg.relay
                            .receive(&buffer[..size], Instant::now())
                            .unwrap()
                            .is_none()
                    );
                }
            }
        };
        let maximum = vec![0x55; 4096];
        assert_eq!(peer.send_to(&maximum, relay).unwrap(), maximum.len());
        let accepted = leg.until("maximum peer datagram", |leg| leg.inbound.take());
        assert_eq!(accepted.source, peer_addr);
        assert_eq!(accepted.destination, relay);
        assert_eq!(accepted.bytes, maximum);

        let oversized = vec![0x56; 4097];
        let wire = capture(&mut leg, &oversized);
        assert!(leg.relay.receive(&wire, Instant::now()).unwrap().is_none());
        assert_eq!(peer.send_to(b"still-active", relay).unwrap(), 12);
        let next = leg.until("traffic after oversized peer datagram", |leg| {
            leg.inbound.take()
        });
        assert_eq!(next.bytes, b"still-active");

        let wire = capture(&mut leg, b"queued-before-withdrawal");
        leg.relay.close(Instant::now());
        assert!(leg.relay.receive(&wire, Instant::now()).unwrap().is_none());
    } else {
        leg.relay.close(Instant::now());
    }
    assert!(matches!(
        leg.relay.send(&outgoing, Instant::now()),
        Err(RelayError::Route)
    ));
    leg.relay.close(Instant::now());
    leg.until("withdrawal", |leg| leg.closed.then_some(()));
    assert!(
        leg.inbound.is_none(),
        "withdrawal cannot publish a queued peer datagram"
    );
    assert!(matches!(
        leg.relay.poll(Instant::now()).unwrap(),
        RelayOutput::Closed
    ));
    if name == "tcp" {
        // A second real allocation loses its refresh interval while the transport owner is idle.
        // Dropping the TCP control socket also releases the server side of this fixture.
        let socket = Socket::connect(server, false);
        let relay = Relay::new(
            socket.local(),
            server,
            RelayTransport::Tcp,
            username,
            password,
            Instant::now(),
        )
        .unwrap();
        let mut idle = Leg {
            socket,
            relay,
            address: None,
            inbound: None,
            closed: false,
        };
        idle.until("allocation before owner idle", |leg| leg.address);
        // The pinned client requests 1,800 seconds from this coturn instance.
        let elapsed = Duration::from_secs(24 * 60 * 60);
        assert!(matches!(
            idle.relay.poll(Instant::now() + elapsed),
            Ok(RelayOutput::Closed)
        ));
    }

    println!("{name}: candidate, permission, bidirectional delivery, and withdrawal verified");
}

fn fixture_directory() -> PathBuf {
    let interfaces = std::fs::read_to_string("/proc/net/dev").unwrap();
    assert_eq!(
        interfaces
            .lines()
            .skip(2)
            .filter_map(|line| line.split_once(':').map(|(name, _)| name.trim()))
            .collect::<Vec<_>>(),
        ["lo"]
    );
    PathBuf::from(std::env::var_os("RPTADV_TURN_FIXTURE_DIR").expect("use run-turn.py"))
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn relay_adapter_uses_udp_tcp_and_verified_tls() {
    let directory = fixture_directory();
    exercise(&directory, "udp", "127.0.0.1:3478", RelayTransport::Udp);
    exercise(&directory, "tcp", "127.0.0.1:3478", RelayTransport::Tcp);
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(
            std::fs::read(directory.join("ca.der")).unwrap(),
        ))
        .unwrap();
    exercise(
        &directory,
        "tls",
        "127.0.0.1:5349",
        RelayTransport::Tls {
            name: ServerName::try_from("localhost").unwrap(),
            roots,
        },
    );
}

mod rustls_lifecycle {
    use super::{
        Instant, Path, RootCertStore, ServerName, Socket, UdpSocket, WAIT, fixture_directory,
    };
    use rustls::{
        ClientConfig, ServerConfig, ServerConnection,
        crypto::ring::default_provider,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    };
    use std::{
        io::{Cursor, Read, Write},
        net::{Shutdown, SocketAddr, TcpListener},
        sync::Arc,
    };
    use turn_client_proto::{
        api::{
            SendError, TurnClientApi, TurnConfig, TurnEvent, TurnPeerData, TurnPollRet, TurnRecvRet,
        },
        stun::agent::Transmit,
        types::{Instant as TurnTime, TransportType, TurnCredentials},
    };
    use turn_client_rustls::TurnClientRustls;

    const UDP: TransportType = TransportType::Udp;
    const TCP: TransportType = TransportType::Tcp;

    fn client(directory: &Path, local: SocketAddr, remote: SocketAddr) -> TurnClientRustls {
        client_for(directory, local, remote, UDP)
    }

    fn client_for(
        directory: &Path,
        local: SocketAddr,
        remote: SocketAddr,
        allocation: TransportType,
    ) -> TurnClientRustls {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(
                std::fs::read(directory.join("ca.der")).unwrap(),
            ))
            .unwrap();
        let config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let credentials = std::fs::read_to_string(directory.join("tls.credentials")).unwrap();
        let mut credentials = credentials.lines();
        let mut turn = TurnConfig::new(TurnCredentials::new(
            credentials.next().unwrap(),
            credentials.next().unwrap(),
        ));
        turn.set_allocation_transport(allocation);
        TurnClientRustls::allocate(
            local,
            remote,
            turn,
            ServerName::try_from("localhost").unwrap(),
            Arc::new(config),
        )
    }

    fn receive(
        client: &mut TurnClientRustls,
        bytes: Vec<u8>,
        now: TurnTime,
    ) -> Option<TurnPeerData<Vec<u8>>> {
        let local = client.local_addr();
        receive_on(client, local, bytes, now)
    }

    fn receive_on(
        client: &mut TurnClientRustls,
        local: SocketAddr,
        bytes: Vec<u8>,
        now: TurnTime,
    ) -> Option<TurnPeerData<Vec<u8>>> {
        let wire = Transmit::new(bytes, client.transport(), client.remote_addr(), local);
        match client.recv(wire, now) {
            TurnRecvRet::Handled => None,
            TurnRecvRet::PeerData(packet) => Some(packet),
            _ => panic!("expected a TURN control record or peer datagram"),
        }
    }

    fn drive_until<T>(
        client: &mut TurnClientRustls,
        socket: &mut Socket,
        start: Instant,
        mut ready: impl FnMut(&mut TurnClientRustls, Option<TurnPeerData<Vec<u8>>>) -> Option<T>,
    ) -> T {
        let deadline = Instant::now() + WAIT;
        let mut buffer = [0; 8192];
        loop {
            assert!(Instant::now() < deadline, "TURN TLS lifecycle stalled");
            let now = TurnTime::ZERO + start.elapsed();
            assert!(matches!(client.poll(now), TurnPollRet::WaitUntil(_)));
            while let Some(packet) = client.poll_transmit(now) {
                socket.write(packet.data.as_ref());
            }
            let data = client.poll_recv(now).or_else(|| {
                let length = socket.read(&mut buffer)?;
                receive(client, buffer[..length].to_vec(), now)
            });
            if let Some(value) = ready(client, data) {
                return value;
            }
        }
    }

    #[test]
    #[ignore = "requires the loopback-only coturn fixture"]
    fn authenticated_tls_binds_a_udp_peer_channel() {
        let directory = fixture_directory();
        let remote = "127.0.0.1:5349".parse().unwrap();
        let mut socket = Socket::connect(remote, false);
        let mut client = client(&directory, socket.local(), remote);
        let start = Instant::now();
        let relay = drive_until(&mut client, &mut socket, start, |client, _| {
            match client.poll_event()? {
                TurnEvent::AllocationCreated(UDP, address) => Some(address),
                _ => panic!("expected an authenticated UDP allocation"),
            }
        });
        assert_eq!(
            client.relayed_addresses().collect::<Vec<_>>(),
            [(UDP, relay)]
        );
        assert!(client.permissions(UDP, relay).next().is_none());

        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        peer.set_read_timeout(Some(WAIT)).unwrap();
        let destination = peer.local_addr().unwrap();
        client
            .bind_channel(UDP, destination, TurnTime::ZERO + start.elapsed())
            .unwrap();
        let mut permitted = false;
        drive_until(&mut client, &mut socket, start, |client, _| {
            match client.poll_event()? {
                TurnEvent::PermissionCreated(UDP, ip) => {
                    assert_eq!(ip, destination.ip());
                    permitted = true;
                    None
                }
                TurnEvent::ChannelCreated(UDP, address) => {
                    assert_eq!(address, destination);
                    Some(())
                }
                _ => panic!("expected a permission or channel confirmation"),
            }
        });
        assert!(permitted);
        assert_eq!(
            client.permissions(UDP, relay).collect::<Vec<_>>(),
            [destination.ip()]
        );

        let packet = client
            .send_to(
                UDP,
                destination,
                b"bound channel",
                TurnTime::ZERO + start.elapsed(),
            )
            .unwrap()
            .expect("bound channel writes an authenticated record");
        socket.write(packet.build().data.as_ref());
        let mut buffer = [0; 32];
        let (length, source) = peer.recv_from(&mut buffer).unwrap();
        assert_eq!((source, &buffer[..length]), (relay, &b"bound channel"[..]));
        let datagram = Transmit::new(&buffer[..length], UDP, source, destination);
        let TurnRecvRet::Ignored(datagram) =
            client.recv(datagram, TurnTime::ZERO + start.elapsed())
        else {
            panic!("the TLS control client must leave UDP for its owner");
        };
        assert_eq!((datagram.from, datagram.to), (relay, destination));
        assert_eq!(datagram.data, b"bound channel");
        peer.send_to(b"return on channel", relay).unwrap();
        let returned = drive_until(&mut client, &mut socket, start, |_, data| data);
        assert_eq!(returned.peer, destination);
        assert_eq!(returned.transport, UDP);
        assert_eq!(returned.data(), b"return on channel");
    }

    #[test]
    #[ignore = "uses the isolated TURN fixture PKI"]
    fn authenticated_tls_peer_shutdown_returns_close_notify_and_retires_the_socket() {
        let directory = fixture_directory();
        let local = "127.0.0.1:5348".parse().unwrap();
        let remote = "127.0.0.1:5349".parse().unwrap();
        let other_local = "127.0.0.1:5347".parse().unwrap();
        let mut other = client(&directory, other_local, remote);
        let mut client = client(&directory, local, remote);
        let config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from_pem_file(directory.join("server.pem")).unwrap()],
                PrivateKeyDer::from_pem_file(directory.join("server.key")).unwrap(),
            )
            .unwrap();
        let mut server = ServerConnection::new(Arc::new(config)).unwrap();
        let now = TurnTime::ZERO;
        for _ in 0..8 {
            if !server.is_handshaking() {
                break;
            }
            let packet = client.poll_transmit(now).expect("client handshake records");
            server
                .read_tls(&mut Cursor::new(packet.data.as_ref()))
                .unwrap();
            server.process_new_packets().unwrap();
            let mut records = Vec::new();
            server.write_tls(&mut records).unwrap();
            if !records.is_empty() {
                assert!(receive(&mut client, records, now).is_none());
            }
        }
        assert!(!server.is_handshaking());

        // The TLS peer closes normally before producing a TURN allocation.
        server.send_close_notify();
        let mut records = Vec::new();
        server.write_tls(&mut records).unwrap();
        let notify = Transmit::new(records, TCP, remote, local);
        let TurnRecvRet::Ignored(notify) = other.recv(notify, now) else {
            panic!("another TURN socket must leave this close-notify for its owner");
        };
        assert_eq!((notify.from, notify.to), (remote, local));
        assert!(matches!(client.recv(notify, now), TurnRecvRet::Handled));
        assert_eq!(
            other.poll_transmit(now).unwrap().from,
            other_local,
            "the other socket can still start its own TLS handshake"
        );
        assert!(matches!(client.poll(now), TurnPollRet::WaitUntil(at) if at == now));
        let reply = client
            .poll_transmit(now)
            .expect("reciprocal TLS close-notify");
        server
            .read_tls(&mut Cursor::new(reply.data.as_ref()))
            .unwrap();
        assert!(server.process_new_packets().unwrap().peer_has_closed());
        assert!(matches!(
            client.poll(now),
            TurnPollRet::TcpClose { local_addr, remote_addr } if local_addr == local && remote_addr == remote
        ));
        client.tcp_closed(local, remote, now);
        assert!(client.poll_transmit(now).is_none());
        assert!(matches!(client.poll(now), TurnPollRet::Closed));
        assert!(client.relayed_addresses().next().is_none());
    }

    fn write_tcp_record(sockets: &mut [Socket], from: SocketAddr, bytes: &[u8]) {
        sockets
            .iter_mut()
            .find(|socket| socket.local() == from)
            .expect("TURN writes on its owned TCP socket")
            .write(bytes);
    }

    fn drive_tcp_peer<T>(
        client: &mut TurnClientRustls,
        sockets: &mut Vec<Socket>,
        start: Instant,
        peer: SocketAddr,
        mut open_data: impl FnMut(SocketAddr) -> Option<Socket>,
        mut ready: impl FnMut(&mut TurnClientRustls, Option<TurnPeerData<Vec<u8>>>) -> Option<T>,
    ) -> T {
        let deadline = Instant::now() + WAIT;
        let mut buffer = [0; 8192];
        loop {
            assert!(Instant::now() < deadline, "TCP peer lifecycle stalled");
            let now = TurnTime::ZERO + start.elapsed();
            match client.poll(now) {
                TurnPollRet::AllocateTcpSocket {
                    id,
                    socket,
                    peer_addr,
                } => {
                    assert_eq!(sockets.len(), 1);
                    assert_eq!(peer_addr, peer);
                    assert_eq!(socket.from, sockets[0].local());
                    assert_eq!(socket.to, client.remote_addr());
                    assert_eq!(socket.transport, TCP);
                    let connection = open_data(socket.to);
                    let local = connection.as_ref().map(Socket::local);
                    assert_ne!(local, Some(socket.from));
                    client
                        .allocated_tcp_socket(id, socket, peer, local, now)
                        .unwrap();
                    sockets.extend(connection);
                }
                TurnPollRet::WaitUntil(_) => {}
                _ => panic!("TURN closed before the TCP peer exchange completed"),
            }
            while let Some(record) = client.poll_transmit(now) {
                assert_eq!(record.to, client.remote_addr());
                write_tcp_record(sockets, record.from, record.data.as_ref());
            }
            let pending = client.poll_recv(now);
            if let Some(value) = ready(client, pending) {
                return value;
            }
            for socket in &mut *sockets {
                if let Some(length) = socket.read(&mut buffer) {
                    let data = receive_on(client, socket.local(), buffer[..length].to_vec(), now);
                    if let Some(value) = ready(client, data) {
                        return value;
                    }
                }
            }
        }
    }

    #[test]
    #[ignore = "requires the separate loopback-only coturn TCP peer fixture"]
    fn authenticated_tls_connects_a_tcp_peer_on_a_distinct_socket() {
        let directory = fixture_directory();
        let remote = "127.0.0.1:5349".parse().unwrap();
        let mut control = Socket::connect(remote, false);
        let mut client = client_for(&directory, control.local(), remote, TCP);
        let start = Instant::now();
        let relay = drive_until(&mut client, &mut control, start, |client, _| {
            match client.poll_event()? {
                TurnEvent::AllocationCreated(TCP, address) => Some(address),
                _ => panic!("expected an authenticated TCP allocation"),
            }
        });
        assert_eq!(
            client.relayed_addresses().collect::<Vec<_>>(),
            [(TCP, relay)]
        );

        let peer = TcpListener::bind("127.0.0.1:0").unwrap();
        peer.set_nonblocking(true).unwrap();
        let destination = peer.local_addr().unwrap();
        client
            .create_permission(TCP, destination.ip(), TurnTime::ZERO + start.elapsed())
            .unwrap();
        drive_until(&mut client, &mut control, start, |client, _| {
            match client.poll_event()? {
                TurnEvent::PermissionCreated(TCP, ip) => {
                    assert_eq!(ip, destination.ip());
                    Some(())
                }
                _ => panic!("expected TCP peer permission"),
            }
        });
        // Keep this peer address reserved without a listener while coturn tries it.
        let offline = tokio::net::TcpSocket::new_v4().unwrap();
        offline.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let unavailable = offline.local_addr().unwrap();
        client
            .tcp_connect(unavailable, TurnTime::ZERO + start.elapsed())
            .unwrap();
        drive_until(&mut client, &mut control, start, |client, _| {
            match client.poll_event()? {
                TurnEvent::TcpConnectFailed(address) => {
                    assert_eq!(address, unavailable);
                    Some(())
                }
                event => panic!("expected the unavailable TCP peer, got {event:?}"),
            }
        });
        assert!(client.have_permission(TCP, destination.ip()));
        assert_eq!(
            client.relayed_addresses().collect::<Vec<_>>(),
            [(TCP, relay)]
        );

        // Definitive peer CONNECT success can still be followed by local refusal of
        // the additional data socket. The authenticated control allocation survives.
        let declined_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let declined = declined_listener.local_addr().unwrap();
        client
            .tcp_connect(declined, TurnTime::ZERO + start.elapsed())
            .unwrap();
        let mut sockets = vec![control];
        let allocation_offered = std::cell::Cell::new(false);
        drive_tcp_peer(
            &mut client,
            &mut sockets,
            start,
            declined,
            |_| {
                allocation_offered.set(true);
                None
            },
            |_, _| allocation_offered.get().then_some(()),
        );
        assert_eq!(sockets.len(), 1);
        assert!(matches!(
            client.send_to(TCP, declined, b"declined", TurnTime::ZERO + start.elapsed()),
            Err(SendError::NoTcpSocket)
        ));

        client
            .tcp_connect(destination, TurnTime::ZERO + start.elapsed())
            .unwrap();
        let open_data = |server| Some(Socket::connect(server, false));
        drive_tcp_peer(
            &mut client,
            &mut sockets,
            start,
            destination,
            open_data,
            |client, _| match client.poll_event()? {
                TurnEvent::TcpConnected(address) => {
                    assert_eq!(address, destination);
                    Some(())
                }
                _ => panic!("expected the bound TCP peer connection"),
            },
        );
        let (mut peer_stream, source) = peer.accept().expect("coturn connected to the peer");
        assert_eq!(source, relay);
        peer_stream.set_nonblocking(false).unwrap();
        peer_stream.set_read_timeout(Some(WAIT)).unwrap();
        peer_stream.set_write_timeout(Some(WAIT)).unwrap();
        let data_local = sockets[1].local();
        let outgoing = b"on the bound TCP socket";
        let record = client
            .send_to(TCP, destination, outgoing, TurnTime::ZERO + start.elapsed())
            .unwrap()
            .expect("connected peer yields a TLS record")
            .build();
        assert_eq!((record.from, record.to), (data_local, remote));
        write_tcp_record(&mut sockets, record.from, record.data.as_ref());
        let mut received = [0; b"on the bound TCP socket".len()];
        peer_stream.read_exact(&mut received).unwrap();
        assert_eq!(&received, outgoing);

        // A zero-byte stream write leaves no TLS data to transmit on the bound socket.
        assert!(
            client
                .send_to(TCP, destination, b"", TurnTime::ZERO + start.elapsed())
                .unwrap()
                .is_none()
        );

        let reply = b"return on bound TCP socket";
        peer_stream.write_all(reply).unwrap();
        let mut received = Vec::new();
        drive_tcp_peer(
            &mut client,
            &mut sockets,
            start,
            destination,
            open_data,
            |_, packet| {
                let packet = packet?;
                assert_eq!((packet.transport, packet.peer), (TCP, destination));
                received.extend_from_slice(packet.data());
                assert!(reply.starts_with(&received));
                (received.len() == reply.len()).then_some(())
            },
        );
        assert_eq!(&received, reply);

        let Socket::Tcp(data) = sockets.pop().unwrap() else {
            unreachable!()
        };
        data.shutdown(Shutdown::Both).unwrap();
        client.tcp_closed(data_local, remote, TurnTime::ZERO + start.elapsed());
        assert!(matches!(
            client.send_to(TCP, destination, outgoing, TurnTime::ZERO + start.elapsed()),
            Err(SendError::NoTcpSocket)
        ));
        match peer_stream.read(&mut [0; 1]) {
            Ok(0) => {}
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
            _ => panic!("expected the closed data socket to terminate the peer stream"),
        }
        assert_eq!(
            client.relayed_addresses().collect::<Vec<_>>(),
            [(TCP, relay)]
        );
        let Socket::Tcp(control) = sockets.pop().unwrap() else {
            unreachable!()
        };
        control.shutdown(Shutdown::Both).unwrap();
    }
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn wrong_turn_tls_identity_preserves_the_direct_candidate_and_allows_retry() {
    let directory = fixture_directory();
    let issuer = CertificateDer::from(std::fs::read(directory.join("ca.der")).unwrap());
    let credentials = std::fs::read_to_string(directory.join("tls.credentials")).unwrap();
    let mut credentials = credentials.lines();
    let username = credentials.next().unwrap();
    let password = credentials.next().unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let direct = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let mut driver = UdpDriver::new(webrtc::transport(Instant::now()), direct).unwrap();
            let direct_candidate = driver.candidate().to_owned();
            let connect = || async {
                RelaySocket::Tcp(
                    tokio::net::TcpStream::connect("127.0.0.1:5349")
                        .await
                        .unwrap(),
                )
            };
            let tls = |name: &str| RelayTransport::tls(name.to_owned(), issuer.clone()).unwrap();

            // The fixture certificate covers localhost, and the listener accepts loopback by IP.
            let denied = driver
                .add_relay(
                    connect().await,
                    tls("127.0.0.1"),
                    username,
                    password,
                    Instant::now() + WAIT,
                )
                .await
                .unwrap_err();
            assert_eq!(denied.kind(), io::ErrorKind::ConnectionAborted, "{denied}");
            assert_eq!(driver.candidate(), direct_candidate);
            assert!(driver.relay_candidate().is_none());

            driver
                .add_relay(
                    connect().await,
                    tls("localhost"),
                    username,
                    password,
                    Instant::now() + WAIT,
                )
                .await
                .unwrap();
            assert!(driver.relay_candidate().unwrap().contains(" typ relay"));
            assert_eq!(driver.candidate(), direct_candidate);
            driver.close_relay(Instant::now() + WAIT).await.unwrap();
            assert!(driver.relay_candidate().is_none());
            assert_eq!(driver.candidate(), direct_candidate);
        });
}

async fn relay_driver(
    rtc: webrtc::Rtc,
    directory: &Path,
    leg: &str,
    direct_bind: Option<&str>,
) -> UdpDriver {
    let plain = "127.0.0.1:3478";
    let (socket, transport) = match leg {
        "udp" => {
            let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            socket.connect(plain).await.unwrap();
            (RelaySocket::Udp(socket), RelayTransport::Udp)
        }
        "tcp" => {
            let socket = tokio::net::TcpStream::connect(plain).await.unwrap();
            (RelaySocket::Tcp(socket), RelayTransport::Tcp)
        }
        "tls" => {
            let socket = tokio::net::TcpStream::connect("127.0.0.1:5349")
                .await
                .unwrap();
            let mut roots = RootCertStore::empty();
            roots
                .add(CertificateDer::from(
                    std::fs::read(directory.join("ca.der")).unwrap(),
                ))
                .unwrap();
            let transport = RelayTransport::Tls {
                name: ServerName::try_from("localhost").unwrap(),
                roots,
            };
            (RelaySocket::Tcp(socket), transport)
        }
        _ => unreachable!(),
    };
    let credentials =
        std::fs::read_to_string(directory.join(format!("{leg}.credentials"))).unwrap();
    let mut credentials = credentials.lines();
    let username = credentials.next().unwrap();
    let password = credentials.next().unwrap();
    let deadline = Instant::now() + WAIT;
    if let Some(bind) = direct_bind {
        let direct = tokio::net::UdpSocket::bind(bind).await.unwrap();
        let mut driver = UdpDriver::new(rtc, direct).unwrap();
        driver
            .add_relay(socket, transport, username, password, deadline)
            .await
            .unwrap();
        driver
    } else {
        UdpDriver::new_relay(rtc, socket, transport, username, password, deadline)
            .await
            .unwrap()
    }
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn mixed_turn_legs_nominate_when_the_answerer_has_a_blocked_direct_path() {
    let directory = fixture_directory();
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        let now = Instant::now();
        let mut caller = webrtc::transport(now);
        let mut change = caller.sdp_api();
        change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
        let (offer, pending) = change.apply().unwrap();
        let (answerer, answer) = webrtc::accept_offer(now, offer).unwrap();
        caller.sdp_api().accept_answer(pending, answer).unwrap();
        let (mut caller, mut answerer) = tokio::join!(
            relay_driver(caller, &directory, "udp", None),
            relay_driver(answerer, &directory, "tls", Some("127.0.0.2:0")),
        );

        assert!(answerer.candidate().contains(" typ host"));
        // The caller grants TURN permission only to the advertised relay's IP.
        // The answerer's direct candidate uses a separate loopback IP.
        caller
            .add_remote_candidate(answerer.relay_candidate().unwrap())
            .unwrap();
        answerer
            .add_remote_candidate(caller.relay_candidate().unwrap())
            .unwrap();

        let ready = tokio::time::timeout(WAIT, async {
            while !(caller.connection_state().secure_connected()
                && answerer.connection_state().secure_connected())
            {
                tokio::select! {
                    event = caller.next_event() => {
                        event.map_err(|error| ("caller", error.kind()))?;
                    }
                    event = answerer.next_event() => {
                        event.map_err(|error| ("answerer", error.kind()))?;
                    }
                }
            }
            Ok::<(), (&'static str, io::ErrorKind)>(())
        })
        .await;
        if !matches!(ready, Ok(Ok(()))) {
            let caller_state = caller.connection_state();
            let answerer_state = answerer.connection_state();
            panic!(
                "mixed TURN setup {ready:?}; caller ice={:?} dtls={} relay={}; answerer ice={:?} dtls={} relay={}",
                caller_state.ice,
                caller_state.dtls_authenticated,
                caller.relay_candidate().is_some(),
                answerer_state.ice,
                answerer_state.dtls_authenticated,
                answerer.relay_candidate().is_some()
            );
        }
        assert!(caller.relay_candidate().is_some());
        assert!(answerer.relay_candidate().is_some());
        let closing = Instant::now() + WAIT;
        let (caller_closed, answerer_closed) = tokio::join!(
            caller.close_relay(closing),
            answerer.close_relay(closing),
        );
        caller_closed.unwrap();
        answerer_closed.unwrap();
    });
}

async fn wait_for_secure_pair(caller: &mut UdpDriver, remote: &mut UdpDriver) {
    tokio::time::timeout(WAIT, async {
        while !caller.connection_state().secure_connected()
            || !remote.connection_state().secure_connected()
        {
            tokio::select! {
                event = caller.next_event() => { event.unwrap(); }
                event = remote.next_event() => { event.unwrap(); }
            }
        }
    })
    .await
    .expect("ICE nomination and DTLS");
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn turn_tls_read_shutdown_retires_the_authenticated_relay_only_driver() {
    let directory = fixture_directory();
    let issuer = CertificateDer::from(std::fs::read(directory.join("ca.der")).unwrap());
    let credentials = std::fs::read_to_string(directory.join("tls.credentials")).unwrap();
    let mut credentials = credentials.lines();
    let username = credentials.next().unwrap();
    let password = credentials.next().unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for half in [std::net::Shutdown::Read, std::net::Shutdown::Write] {
                let now = Instant::now();
                let mut caller = webrtc::transport(now);
                let mut change = caller.sdp_api();
                let media =
                    change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
                let (offer, pending) = change.apply().unwrap();
                let (remote, answer) = webrtc::accept_offer(now, offer).unwrap();
                caller.sdp_api().accept_answer(pending, answer).unwrap();
                let opus = caller.codec_config().params()[0].pt();
                let server = tokio::net::TcpStream::connect("127.0.0.1:5349")
                    .await
                    .unwrap();
                let (stream, proxy) = if half == std::net::Shutdown::Write {
                    // Forward unmodified TLS records but keep the upstream write half alive after
                    // local FIN. Thus coturn cannot send EOF in response to this local shutdown.
                    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
                        .await
                        .unwrap();
                    let (client, accepted) = tokio::join!(
                        tokio::net::TcpStream::connect(listener.local_addr().unwrap()),
                        listener.accept()
                    );
                    let mut downstream = accepted.unwrap().0;
                    let proxy = tokio::spawn(async move {
                        let mut upstream = server;
                        let (mut from_app, mut to_app) = downstream.split();
                        let (mut from_turn, mut to_turn) = upstream.split();
                        tokio::try_join!(
                            tokio::io::copy(&mut from_app, &mut to_turn),
                            tokio::io::copy(&mut from_turn, &mut to_app),
                        )
                    });
                    (client.unwrap(), Some(proxy))
                } else {
                    (server, None)
                };
                let stream = stream.into_std().unwrap();
                let shutdown = stream.try_clone().unwrap();
                let mut caller = UdpDriver::new_relay(
                    caller,
                    RelaySocket::Tcp(tokio::net::TcpStream::from_std(stream).unwrap()),
                    RelayTransport::tls("localhost".into(), issuer.clone()).unwrap(),
                    username,
                    password,
                    Instant::now() + WAIT,
                )
                .await
                .unwrap();
                let mut remote = relay_driver(remote, &directory, "tls", None).await;
                caller.add_remote_candidate(remote.candidate()).unwrap();
                remote.add_remote_candidate(caller.candidate()).unwrap();
                wait_for_secure_pair(&mut caller, &mut remote).await;
                assert!(caller.relay_candidate().is_some());

                if half == std::net::Shutdown::Write {
                    verify_peer_rtp(&mut caller, &mut remote, media, opus, 9, 9600).await;
                    let next = RtpWrite::new(
                        opus,
                        SeqNo::from(10u64),
                        10560,
                        Instant::now(),
                        &[0xf8, 0xff, 0xfe][..],
                    );
                    caller.write_rtp(media, next).unwrap();
                }
                shutdown.shutdown(half).unwrap();
                drop(shutdown);
                let error = tokio::time::timeout(WAIT, async {
                    loop {
                        if let Err(error) = caller.next_event().await {
                            break error;
                        }
                    }
                })
                .await
                .expect("half-close reaches the relay owner");
                if let Some(proxy) = proxy {
                    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
                    assert!(
                        !proxy.is_finished(),
                        "upstream connection must still be open"
                    );
                    proxy.abort();
                    assert!(proxy.await.unwrap_err().is_cancelled());
                } else {
                    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
                }
                assert!(caller.relay_candidate().is_none());
                assert_eq!(
                    caller.connection_state().ice,
                    webrtc::IceConnectionState::Disconnected
                );
                assert!(!caller.connection_state().dtls_authenticated);
                assert!(remote.relay_candidate().is_some());
                remote.close_relay(Instant::now() + WAIT).await.unwrap();
            }
        });
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn turn_tls_retirement_preserves_an_established_direct_media_route() {
    let directory = fixture_directory();
    let issuer = CertificateDer::from(std::fs::read(directory.join("ca.der")).unwrap());
    let credentials = std::fs::read_to_string(directory.join("tls.credentials")).unwrap();
    let mut credentials = credentials.lines();
    let username = credentials.next().unwrap();
    let password = credentials.next().unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let now = Instant::now();
            let mut caller = webrtc::transport(now);
            let mut change = caller.sdp_api();
            let media = change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            let (offer, pending) = change.apply().unwrap();
            let (remote, answer) = webrtc::accept_offer(now, offer).unwrap();
            caller.sdp_api().accept_answer(pending, answer).unwrap();
            let opus = caller.codec_config().params()[0].pt();
            let bind = || tokio::net::UdpSocket::bind("127.0.0.1:0");
            let mut caller = UdpDriver::new(caller, bind().await.unwrap()).unwrap();
            let mut remote = UdpDriver::new(remote, bind().await.unwrap()).unwrap();
            let direct = caller.candidate().to_owned();
            caller.add_remote_candidate(remote.candidate()).unwrap();
            remote.add_remote_candidate(&direct).unwrap();
            wait_for_secure_pair(&mut caller, &mut remote).await;
            let source = verify_peer_rtp(&mut caller, &mut remote, media, opus, 9, 9_600).await;

            let connect = || tokio::net::TcpStream::connect("127.0.0.1:5349");
            let tls = || RelayTransport::tls("localhost".into(), issuer.clone()).unwrap();
            let stream = connect().await.unwrap().into_std().unwrap();
            let shutdown = stream.try_clone().unwrap();
            caller
                .add_relay(
                    RelaySocket::Tcp(tokio::net::TcpStream::from_std(stream).unwrap()),
                    tls(),
                    username,
                    password,
                    Instant::now() + WAIT,
                )
                .await
                .unwrap();
            let installed = caller.relay_candidate().unwrap().to_owned();

            let duplicate = caller
                .add_relay(
                    RelaySocket::Tcp(connect().await.unwrap()),
                    tls(),
                    username,
                    password,
                    Instant::now() + WAIT,
                )
                .await
                .unwrap_err();
            assert_eq!(duplicate.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(caller.relay_candidate(), Some(installed.as_str()));

            shutdown.shutdown(std::net::Shutdown::Read).unwrap();
            drop(shutdown);
            tokio::time::timeout(WAIT, async {
                while caller.relay_candidate().is_some() {
                    if let Ok(event) = tokio::time::timeout(TICK, caller.next_event()).await {
                        event.unwrap();
                    }
                }
            })
            .await
            .expect("read shutdown retires the TURN leg");
            assert_eq!(caller.candidate(), direct);
            assert!(caller.connection_state().secure_connected());
            assert_eq!(
                verify_peer_rtp(&mut caller, &mut remote, media, opus, 10, 10_560).await,
                source
            );
        });
}

async fn verify_peer_rtp(
    caller: &mut UdpDriver,
    remote: &mut UdpDriver,
    media: webrtc::Mid,
    opus: webrtc::Pt,
    sequence: u64,
    timestamp: u32,
) -> webrtc::Ssrc {
    let payload = [0xf8, 0xff, 0xfe];
    let frame = RtpWrite::new(
        opus,
        SeqNo::from(sequence),
        timestamp,
        Instant::now(),
        &payload[..],
    );
    let source = caller.write_rtp(media, frame).unwrap();
    tokio::time::timeout(WAIT, async {
        loop {
            tokio::select! {
                event = caller.next_event() => { event.unwrap(); }
                event = remote.next_event() => {
                    if let Event::RtpPacket(packet) = event.unwrap() {
                        assert_eq!(packet.header.ssrc, source);
                        assert_eq!(packet.header.timestamp, timestamp);
                        assert_eq!(packet.time, MediaTime::new(timestamp.into(), Frequency::FORTY_EIGHT_KHZ));
                        assert_eq!(packet.payload.as_ref(), payload);
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("protected RTP reached the peer");
    source
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn driver_exchanges_ice_dtls_and_rtp_using_only_relays() {
    let directory = fixture_directory();
    let executor = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    executor.block_on(async {
        for leg in ["udp", "tcp", "tls"] {
            let now = Instant::now();
            let mut caller = webrtc::transport(now);
            let mut change = caller.sdp_api();
            let media = change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
            let (offer, pending) = change.apply().unwrap();
            let mut restart_basis = webrtc::IceRestartBasis::from_offer(&offer).unwrap();
            let (remote, answer) = webrtc::accept_offer(now, offer).unwrap();
            caller.sdp_api().accept_answer(pending, answer).unwrap();
            let opus = caller.codec_config().params()[0].pt();
            let (mut caller, mut remote) = tokio::join!(
                relay_driver(caller, &directory, leg, None),
                relay_driver(remote, &directory, leg, None),
            );
            assert!(caller.candidate().contains(" typ relay"));
            assert!(remote.candidate().contains(" typ relay"));
            assert_ne!(caller.candidate(), remote.candidate());
            caller.add_remote_candidate(remote.candidate()).unwrap();
            remote.add_remote_candidate(caller.candidate()).unwrap();

            wait_for_secure_pair(&mut caller, &mut remote).await;
            let source = verify_peer_rtp(&mut caller, &mut remote, media, opus, 9, 9_600).await;

            if leg == "tls" {
                let old_caller = caller.candidate().to_owned();
                let old_remote = remote.candidate().to_owned();
                let (offer, pending) = caller.restart_offer().unwrap();
                let answer = remote
                    .accept_restart_offer(&mut restart_basis, offer)
                    .unwrap();
                caller.accept_restart_answer(pending, answer).unwrap();
                for (driver, old) in [(&caller, &old_caller), (&remote, &old_remote)] {
                    assert_eq!(
                        driver.connection_state().ice,
                        webrtc::IceConnectionState::Checking
                    );
                    assert!(driver.connection_state().dtls_authenticated);
                    let before = webrtc::Candidate::from_sdp_string(old).unwrap();
                    let after = webrtc::Candidate::from_sdp_string(driver.candidate()).unwrap();
                    assert_eq!(after.addr(), before.addr());
                    assert!(after.ufrag().is_some());
                    assert_ne!(after.ufrag(), before.ufrag());
                }
                caller.add_remote_candidate(remote.candidate()).unwrap();
                remote.add_remote_candidate(caller.candidate()).unwrap();
                wait_for_secure_pair(&mut caller, &mut remote).await;
                assert_eq!(
                    verify_peer_rtp(&mut caller, &mut remote, media, opus, 10, 10_560).await,
                    source
                );
            }

            // Signaling can deliver a legitimate re-offer after both media legs have retired.
            let (late_restart, _pending) = caller.restart_offer().unwrap();
            let closing = Instant::now() + WAIT;
            let (left, right) =
                tokio::join!(caller.close_relay(closing), remote.close_relay(closing));
            left.unwrap();
            right.unwrap();
            assert!(caller.relay_candidate().is_none());
            assert!(remote.relay_candidate().is_none());
            assert_eq!(
                remote
                    .accept_restart_offer(&mut restart_basis, late_restart)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidData
            );
            assert!(remote.relay_candidate().is_none());
            println!("{leg}: both relay-only RTC endpoints connected and exchanged protected RTP");
        }
    });
}

#[test]
#[ignore = "requires the loopback-only coturn fixture"]
fn gateway_session_reports_host_and_authenticated_relay_before_the_terminal_candidate() {
    use rpt_advanced_webrtc_gateway::{
        session::{Direction as Mode, Observed, OfferWork, Receipt, Transport, WorkKey},
        station::Bridge,
        transport::{Sessions, Station},
        turn::TurnAccess,
    };
    use rptadv_peer_support::sealed_records::SecretBytes;
    use std::sync::Arc;
    use uuid::Uuid;

    let _directory = fixture_directory();
    let key = WorkKey {
        session: Uuid::from_u128(1),
        port: Uuid::from_u128(2),
        ice_generation: 1,
    };
    // SAFETY: the fixture loader path contains the same verified provider as the worker.
    let sdk = unsafe {
        rptadv_gateway_media_sdk::Sdk::load_verified(std::path::Path::new(
            "librptadv_gateway_pcm.so.1",
        ))
    }
    .unwrap();
    sdk.require_worker().unwrap();
    let station: Arc<dyn Station> = Arc::new(Bridge::new(
        Uuid::from_u128(3),
        Uuid::from_u128(4),
        Observed {
            status_ready: true,
            active_revision: Some("fixture".into()),
            owners: [(key.port, 1)].into(),
        },
        sdk,
    ));
    let mut sessions = Sessions::new(
        Arc::downgrade(&station),
        "127.0.0.1".parse().unwrap(),
        Some(TurnAccess::load("relay").unwrap()),
    )
    .unwrap();
    let mut rtc = webrtc::transport(Instant::now());
    let mut change = rtc.sdp_api();
    change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
    change.add_channel("control".into());
    let (offer, _) = change.apply().unwrap();
    sessions
        .offer(
            OfferWork {
                key,
                binding: Uuid::from_u128(5),
                epochs: Arc::default(),
                direction: Mode::ReceiveOnly,
                sdp: SecretBytes::new(offer.to_sdp_string().into_bytes()),
            },
            "fixture",
            1,
            Instant::now() + WAIT,
        )
        .unwrap();

    let deadline = Instant::now() + WAIT;
    let mut receipt = || loop {
        if let Some(receipt) = sessions.next_receipt() {
            break receipt;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(TICK);
    };
    assert!(matches!(receipt(), Receipt::Answer {key: answer,..} if answer==key));
    for (sequence, kind) in [" typ host", " typ relay"].into_iter().enumerate() {
        let Receipt::LocalCandidate {
            key: actual,
            sequence: index,
            contents: Some(text),
        } = receipt()
        else {
            panic!("missing local ICE candidate");
        };
        assert_eq!((actual, index), (key, sequence));
        let candidate = std::str::from_utf8(text.expose_bytes()).unwrap();
        let addr = webrtc::Candidate::from_sdp_string(candidate)
            .unwrap()
            .addr();
        assert!(addr.ip().is_loopback());
        assert!(candidate.contains(kind));
        if sequence == 1 {
            assert!((49160..=49175).contains(&addr.port()));
        }
    }
    assert!(
        matches!(receipt(),Receipt::LocalCandidate{key: actual,sequence:2,contents: None} if actual==key)
    );
    sessions.close(key);
}
