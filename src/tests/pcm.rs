//! Station side of tests. Uses the same verified media SDK, not a second transport.
use crate::{
    control::Grant,
    transport::{load_pcm_sdk, sdk_grant},
};
use rptadv_gateway_media_sdk::{Audio, Offer, Pump, ScheduledSend, Sdk, Span};
use std::{io, os::fd::AsFd, sync::OnceLock, time::Duration};

fn sdk() -> &'static Sdk {
    static SDK: OnceLock<Sdk> = OnceLock::new();
    SDK.get_or_init(|| load_pcm_sdk().unwrap())
}

pub(crate) fn now_ns() -> u64 {
    sdk().now_ns()
}

impl Grant {
    pub(crate) fn offer(&self, channel: impl AsFd) -> io::Result<Offer> {
        sdk().offer(channel.as_fd(), &sdk_grant(self))
    }
}

pub(crate) async fn run_owner(mut pump: Pump) -> io::Result<()> {
    loop {
        pump.turn(now_ns())?;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

pub(crate) struct ReceivedPcm {
    pub position: u64,
    samples: Vec<f32>,
}

impl ReceivedPcm {
    pub fn samples(&self) -> &[f32] {
        &self.samples
    }
}

pub(crate) fn receive_audio(audio: &mut Audio) -> Option<ReceivedPcm> {
    audio.receive(now_ns()).unwrap().map(|block| ReceivedPcm {
        position: block.position(),
        samples: block.samples().to_owned(),
    })
}

pub(crate) fn submit(
    sender: &mut ScheduledSend,
    now: u64,
    expires: u64,
    position: u64,
    timestamp_ms: u32,
    reset: bool,
    samples: &[f32],
) -> io::Result<u64> {
    sender
        .submit(
            now,
            Span {
                expires,
                position,
                timestamp_ms,
                reset,
                samples,
            },
        )?
        .map(|token| token.get())
        .ok_or(io::ErrorKind::WouldBlock.into())
}
