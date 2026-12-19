//! WebRTC transport setup and data-channel negotiation for an authorized controller session.

use std::time::Instant;

/// Versioned controller records for the negotiated data channels.
pub mod channel;
mod driver;
/// Released mono Opus codec for the WebRTC media owner.
pub mod opus;
/// Sample-timed receiver RF quality observations.
pub mod quality;
/// Connection-owned TURN allocation and relayed datagrams.
pub mod relay;
/// Relative clock intervals reported by authenticated RTCP sender feedback.
pub mod reports;
pub use driver::{ConnectionState, IceRestartBasis, RelaySocket, UdpDriver};
pub use rptadv_endpoint_audio::webrtc_timing::{
    MediaAnchor, ReceiveGate, ReceiveLease, native_delta_ns,
};

pub use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
pub use str0m::channel::{ChannelConfig, ChannelId, Reliability};
pub use str0m::media::{Direction, Frequency, MediaKind, MediaTime, Mid, Pt, SenderFeedback};
pub use str0m::rtp::{RtpPacket, RtpWrite, SeqNo, Ssrc};
pub use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc, RtcError};

/// Protocol announced in both DCEP channel descriptors.
pub const CHANNEL_PROTOCOL: &str = "rptadv.webrtc.v1";

/// Purpose of a supported in-band data channel.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChannelKind {
    /// Reliable ordered decisions, media anchors and explicit release.
    Control,
    /// Unordered, expiring sample-key lease updates.
    Timing,
}

/// Prepare an Opus RTP endpoint using full ICE and verified DTLS fingerprints.
pub fn transport(now: Instant) -> Rtc {
    Rtc::builder()
        .set_ice_lite(false)
        .set_fingerprint_verification(true)
        .set_rtp_mode(true)
        .clear_codecs()
        .enable_opus(true, false)
        .build(now)
}

/// Accept a bounded offer already admitted by the session owner. Connection
/// establishment, media permission and attachment are separate decisions.
pub fn accept_offer(now: Instant, offer: SdpOffer) -> Result<(Rtc, SdpAnswer), RtcError> {
    let mut connection = transport(now);
    let answer = accept_radio_offer(&mut connection, offer)?;
    Ok((connection, answer))
}

fn accept_radio_offer(connection: &mut Rtc, offer: SdpOffer) -> Result<SdpAnswer, RtcError> {
    // Keep the first offered format and its RTP map without retaining ICE or DTLS attributes.
    let mut offered_formats: Vec<_> = offer
        .media_lines
        .iter()
        .map(|line| {
            let payload = *line.pts.first()?;
            let prefix = format!("a=rtpmap:{payload} ");
            let mapping = line
                .attrs
                .iter()
                .find(|attr| zeroize::Zeroizing::new(attr.to_string()).starts_with(&prefix))
                .cloned();
            Some((line.mid(), payload, mapping))
        })
        .collect();
    let answer = connection.sdp_api().accept_offer(offer)?;
    let mut repaired = None;
    for index in missing_rejected_rtp_formats(&answer, offered_formats.len()) {
        let repaired = repaired.get_or_insert_with(|| (*answer).clone());
        let line = &mut repaired.media_lines[index];
        let (_, payload, mapping) = offered_formats[index]
            .take()
            .filter(|(mid, _, _)| *mid == line.mid())
            .ok_or_else(|| RtcError::RemoteSdp("Missing format for rejected media".into()))?;
        line.pts.push(payload);
        line.attrs.extend(mapping);
    }
    Ok(repaired.map(SdpAnswer::from).unwrap_or(answer))
}

fn missing_rejected_rtp_formats(
    answer: &SdpAnswer,
    offered_lines: usize,
) -> impl Iterator<Item = usize> + '_ {
    // str0m 0.24 can omit every payload type from a rejected RTP section.
    // RFC 3264 §6 still requires a format on the port-zero line.
    answer
        .media_lines
        .iter()
        .take(offered_lines)
        .enumerate()
        .filter_map(|(index, line)| {
            (line.disabled && line.typ.is_media() && line.pts.is_empty()).then_some(index)
        })
}

/// Classify an in-band channel only when its reliability and version match the
/// owner's timing contract. The owner still binds the channel to a live grant.
pub fn channel_kind(
    config: &ChannelConfig,
    maximum_timing_lifetime_ms: u16,
) -> Option<ChannelKind> {
    if config.protocol != CHANNEL_PROTOCOL || config.negotiated.is_some() {
        return None;
    }
    match (config.label.as_str(), config.ordered, config.reliability) {
        ("control", true, Reliability::Reliable) => Some(ChannelKind::Control),
        ("timing", false, Reliability::MaxPacketLifetime { lifetime })
            if lifetime > 0 && lifetime <= maximum_timing_lifetime_ms =>
        {
            Some(ChannelKind::Timing)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_timing_updates_leave_the_current_grant_and_deadline_intact() {
        use super::channel::{Coordinate, Lease};
        use std::{ops::Range, time::Duration};

        let now = Instant::now();
        let tick = |millis| now + Duration::from_millis(millis);
        let lease = |grant, sequence, samples: Range<u64>, expires_at| {
            let wire = Lease {
                grant: Coordinate(grant),
                epoch: Coordinate(grant),
                sequence: Coordinate(sequence),
                start: Coordinate(samples.start),
                end: Coordinate(samples.end),
            }
            .encode()
            .unwrap();
            Lease::decode(&wire)
                .unwrap()
                .with_local_expiry(expires_at)
                .unwrap()
        };
        let mut gate = ReceiveGate::new(16, 16, Duration::from_millis(20));
        assert!(gate.update(tick(0), lease(16, 1, 1_000..1_960, tick(12))));

        let previous_grant = lease(15, 14, 40_000..40_960, tick(18));
        assert!(!gate.update(tick(3), previous_grant));
        let queued_renewal = lease(16, 2, 1_960..2_920, tick(5));
        assert!(!gate.update(tick(5), queued_renewal));
        assert_eq!(gate.deadline(), Some(tick(12)));
        assert!(gate.permits(tick(5), Some(1_000..1_960)));
        assert!(!gate.permits(tick(5), Some(1_960..2_920)));

        assert!(gate.update(tick(6), lease(16, 3, 1_960..2_920, tick(18))));
        assert_eq!(gate.deadline(), Some(tick(18)));
        assert!(!gate.permits(tick(6), Some(1_000..1_960)));
        assert!(gate.permits(tick(6), Some(1_960..2_920)));
        assert!(!gate.current(tick(18)));
    }

    #[test]
    fn only_rejected_rtp_without_a_format_needs_sdp_repair() {
        let now = Instant::now();
        let mut browser = Rtc::builder()
            .set_rtp_mode(true)
            .clear_codecs()
            .enable_opus(true, false)
            .enable_vp8(true)
            .build(now);
        let mut change = browser.sdp_api();
        change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
        let formatted = change.add_media(MediaKind::Audio, Direction::SendRecv, None, None, None);
        change.add_channel("control".into());
        let missing = change.add_media(MediaKind::Video, Direction::SendRecv, None, None, None);
        let (offer, _) = change.apply().unwrap();
        let offered_lines = offer.media_lines.len();
        let answer = transport(now).sdp_api().accept_offer(offer).unwrap();
        let mut mixed = (*answer).clone();

        // Supply two port-zero sections alongside str0m's rejected video.
        let formatted = mixed
            .media_lines
            .iter_mut()
            .find(|line| line.mid() == formatted)
            .unwrap();
        assert!(!formatted.pts.is_empty());
        formatted.disabled = true;
        let application = mixed
            .media_lines
            .iter_mut()
            .find(|line| !line.typ.is_media())
            .unwrap();
        assert!(application.pts.is_empty());
        application.disabled = true;

        let mixed = SdpAnswer::from(mixed);
        let repaired: Vec<_> = missing_rejected_rtp_formats(&mixed, offered_lines)
            .map(|index| mixed.media_lines[index].mid())
            .collect();
        assert_eq!(repaired, [missing]);
    }
}
