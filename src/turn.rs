//! Service-provisioned short-lived TURN access. Signaling remains on local mTLS.

use crate::webrtc::{RelaySocket, UdpDriver, relay::RelayTransport};
use rptadv_json::{BorrowedChildren, BorrowedValue, decode_borrowed};
use rptadv_peer_support::{
    https::CertificateDer,
    sealed_records::{KeyId, SecretBytes, load_systemd_tls, load_systemd_turn},
};
use std::{
    net::SocketAddr,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::net::{TcpStream, UdpSocket};

/// A missing, invalid or unavailable TURN configuration or relay.
#[derive(Debug)]
pub struct TurnError;

pub struct TurnAccess {
    pub(crate) credential: String,
    server: SocketAddr,
    transport: RelayTransport,
    username: SecretBytes,
    password: SecretBytes,
    expires: Instant,
}

impl TurnAccess {
    pub fn load(id: &str) -> Result<Self, TurnError> {
        let credential = KeyId::new(id).map_err(|_| TurnError)?;
        let bytes = load_systemd_turn(&credential).map_err(|_| TurnError)?;
        let decoded = decode_borrowed(&bytes).map_err(|_| TurnError)?;
        let BorrowedChildren::Object(fields) = decoded.children else {
            return Err(TurnError);
        };
        let raw = |name| fields.get(name).map(BorrowedValue::raw).ok_or(TurnError);
        let secret = |name| decode_secret_json_string(raw(name)?.as_bytes());
        let server: SocketAddr = serde_json::from_str(raw("server")?).map_err(|_| TurnError)?;
        let expires: u64 = serde_json::from_str(raw("expires_unix")?).map_err(|_| TurnError)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TurnError)?;
        let left = Duration::from_secs(expires).saturating_sub(now);
        if left.is_zero()
            || server.port() == 0
            || server.ip().is_unspecified()
            || server.ip().is_multicast()
        {
            return Err(TurnError);
        }
        let transport = match serde_json::from_str::<&str>(raw("transport")?)
            .map_err(|_| TurnError)?
        {
            "udp" if fields.len() == 5 => RelayTransport::Udp,
            "tcp" if fields.len() == 5 => RelayTransport::Tcp,
            "tls" if fields.len() == 7 => {
                let name = serde_json::from_str(raw("tls_name")?).map_err(|_| TurnError)?;
                let ca: String = serde_json::from_str(raw("tls_issuer")?).map_err(|_| TurnError)?;
                let ca = KeyId::new(&ca).map_err(|_| TurnError)?;
                let der = load_systemd_tls(&ca).map_err(|_| TurnError)?;
                RelayTransport::tls(name, CertificateDer::from(der.to_vec()))
                    .map_err(|_| TurnError)?
            }
            _ => return Err(TurnError),
        };
        let username = secret("username")?;
        let password = secret("password")?;
        if username.expose_bytes().is_empty() || password.expose_bytes().is_empty() {
            return Err(TurnError);
        }
        Ok(Self {
            credential: id.to_owned(),
            server,
            transport,
            username,
            password,
            expires: Instant::now().checked_add(left).ok_or(TurnError)?,
        })
    }

    #[cfg(test)]
    pub fn fixture_local_tcp(server: SocketAddr) -> Self {
        assert!(server.ip().is_loopback());
        Self {
            credential: "test".into(),
            server,
            transport: RelayTransport::Tcp,
            username: SecretBytes::new(b"fixture".to_vec()),
            password: SecretBytes::new(b"fixture".to_vec()),
            expires: Instant::now() + Duration::from_secs(2),
        }
    }

    pub fn expires(&self) -> Instant {
        self.expires
    }

    pub async fn gather(
        &self,
        driver: &mut UdpDriver,
        binding: std::net::IpAddr,
    ) -> Result<(), TurnError> {
        let now = Instant::now();
        let deadline = self.expires.min(now + Duration::from_secs(5));
        if deadline <= now {
            return Err(TurnError);
        }
        let socket = tokio::time::timeout_at(deadline.into(), async {
            match &self.transport {
                RelayTransport::Udp => {
                    let socket = UdpSocket::bind(SocketAddr::new(binding, 0)).await?;
                    socket.connect(self.server).await?;
                    Ok(RelaySocket::Udp(socket))
                }
                RelayTransport::Tcp | RelayTransport::Tls { .. } => {
                    TcpStream::connect(self.server).await.map(RelaySocket::Tcp)
                }
            }
        })
        .await
        .map_err(|_| TurnError)?
        .map_err(|_| TurnError)?;
        let username = std::str::from_utf8(self.username.expose_bytes()).map_err(|_| TurnError)?;
        let password = std::str::from_utf8(self.password.expose_bytes()).map_err(|_| TurnError)?;
        driver
            .add_relay(socket, self.transport.clone(), username, password, deadline)
            .await
            .map_err(|_| TurnError)
    }
}

/// Decode a private JSON string without intermediate plaintext allocations.
pub(crate) fn decode_secret_json_string(bytes: &[u8]) -> Result<SecretBytes, TurnError> {
    use serde_json::de::{Read, SliceRead};
    let Some(tail) = bytes.strip_prefix(b"\"") else {
        return Err(TurnError);
    };
    // SliceRead borrows an unescaped string, or unescapes into our preallocated
    // zeroizing scratch. The decoded UTF-8 never exceeds the original token.
    SecretBytes::try_fill(tail.len(), |scratch| {
        let mut reader = SliceRead::new(tail);
        let len = reader.parse_str(scratch).map_err(|_| TurnError)?.len();
        if reader.byte_offset() != tail.len() {
            return Err(TurnError);
        }
        if scratch.is_empty() {
            scratch.extend_from_slice(&tail[..len]);
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests;
