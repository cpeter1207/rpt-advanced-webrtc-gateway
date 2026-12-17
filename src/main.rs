//! Socket activation supplies exactly one already connected private control
//! stream. The unit supplies only the trusted station user. Configuration is
//! bound once by the authenticated station; secrets remain worker credentials.
use rpt_advanced_webrtc_gateway::control;
use rptadv_station_ipc::local_service_uid;
use std::{
    env, io,
    os::{fd::AsFd, unix::net::UnixStream},
    process::ExitCode,
};

fn main() -> ExitCode {
    match serve() {
        Some(()) => ExitCode::SUCCESS,
        None => ExitCode::FAILURE,
    }
}

fn serve() -> Option<()> {
    let mut args = env::args_os().skip(1);
    let uid = local_service_uid(args.next()?.to_str()?).ok()?;
    if args.next().is_some() {
        return None;
    }
    let stream = UnixStream::from(io::stdin().as_fd().try_clone_to_owned().ok()?);
    control::run(stream, uid).ok()
}
