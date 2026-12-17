//! A best-effort observation of the exact advertised media descriptor.
use super::Route;
use crate::webrtc::{channel::Reference, quality::ReceiverQuality, reports::SenderRate};
use rptadv_endpoint_audio::status_meter::{Measurement, Quality, SignalState};
use serde::Serialize;

// Keep the native callback types independent of serde.
#[derive(Serialize)]
#[serde(remote = "Quality", rename_all = "snake_case")]
enum MeterQuality {
    Warming,
    Valid,
    Fault,
    Unavailable,
}

#[derive(Serialize)]
#[serde(remote = "SignalState", rename_all = "snake_case")]
enum MeterSignal {
    Unknown,
    Present,
    Silence,
}

#[derive(Serialize)]
#[serde(remote = "Measurement", deny_unknown_fields)]
struct NativeMeter {
    graph_generation: u64,
    measurement_epoch: u64,
    source_generation: u64,
    end_sample: u64,
    monotonic_ms: u64,
    valid_samples: u64,
    clipped_samples: u64,
    dropped_snapshots: u64,
    peak_dbfs: Option<f64>,
    rms_dbfs: Option<f64>,
    lufs: Option<f64>,
    peak_hold_dbfs: Option<f64>,
    #[serde(with = "MeterQuality")]
    quality: Quality,
    #[serde(with = "MeterSignal")]
    signal_state: SignalState,
}

#[derive(Serialize)]
struct Meter(#[serde(with = "NativeMeter")] Measurement);

#[derive(Serialize)]
pub(super) struct Observation {
    graph_generation: u64,
    anchor: Option<Reference>,
    codec_input: Option<Meter>,
    decoded: Option<Meter>,
    sender_rate: Option<SenderRate>,
    receiver_quality: Vec<ReceiverQuality>,
}

impl Observation {
    pub(super) fn capture(route: &Route) -> Option<Self> {
        let (grant, control) = route.installed.as_ref()?;
        // ICE restart reuses the observer. Never label new transport
        // statistics with a route that has not yet left the inventory.
        let view = route.request.observation.try_lock().ok()?;
        if (view.connection_generation, view.graph_generation)
            != (route.request.binding.key.ice_generation, grant.generation)
        {
            return None;
        }
        let meter = |mut sample: Measurement| {
            // Measurements use the endpoint's private origin. The wire
            // carries host monotonic time so IPC delay cannot renew a sample.
            sample.monotonic_ms = sample.monotonic_ms.saturating_add(control.origin_ms);
            Meter(sample)
        };
        Some(Self {
            graph_generation: view.graph_generation,
            anchor: view.anchor.clone(),
            codec_input: view.codec_input.map(meter),
            decoded: view.decoded.map(meter),
            sender_rate: view.sender_rate,
            receiver_quality: view.receiver_quality.clone(),
        })
    }
}
