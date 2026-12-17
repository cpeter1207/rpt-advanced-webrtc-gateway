//! Browser audio transport owned by the standalone WebRTC gateway.

pub mod control;
#[cfg(test)]
mod fixture;
pub mod session;
pub mod station;
pub mod transport;
pub mod turn;
pub mod webrtc;

use ring::digest;

fn artifact_sha256(bytes: &[u8]) -> [u8; 32] {
    let mut sha256 = [0; 32];
    sha256.copy_from_slice(digest::digest(&digest::SHA256, bytes).as_ref());
    sha256
}

#[cfg(test)]
#[path = "tests/pcm.rs"]
mod test_pcm;
