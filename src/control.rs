//! Authenticated, bounded browser signaling on an inherited station channel.
use crate::{
    session::{
        Access, BrowserPrincipal, Direction, Fault, Observed, State, WorkKey,
        signaling::{Scope, Signaling},
    },
    station::{Bridge, Request},
    transport::{Sessions, Station},
    turn::{TurnAccess, decode_secret_json_string},
};
use rptadv_peer_support::{sealed_records::SecretBytes, working_files::transaction::new_identity};
use rptadv_station_ipc::Channel;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{
    io,
    net::IpAddr,
    os::unix::net::UnixStream,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    runtime,
    time::{MissedTickBehavior, interval},
};
use uuid::Uuid as Id;

#[cfg(test)]
mod tests;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub(crate) station: Id,
    pub(crate) worker: Id,
    pub(crate) endpoint: Id,
    pub(crate) generation: u64,
    pub(crate) downlink: u64,
    pub(crate) uplink: u64,
    pub(crate) rate: u32,
    pub(crate) expires: u64,
}

type Control = Channel<2_097_152>;
const EXCHANGE: Duration = Duration::from_secs(2);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Start {
    station: Id,
    active: Observed,
    rtc: Policy,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    version: u8,
    bind: IpAddr,
    turn: Option<String>,
}

impl Policy {
    fn prepare(self) -> io::Result<(IpAddr, Option<TurnAccess>)> {
        if self.version != 1 || self.bind.is_unspecified() || self.bind.is_multicast() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let turn = self
            .turn
            .as_deref()
            .map(TurnAccess::load)
            .transpose()
            .map_err(|_| io::ErrorKind::PermissionDenied)?;
        Ok((self.bind, turn))
    }
}
#[derive(Serialize)]
struct Hello {
    worker: Id,
    bind: IpAddr,
    turn: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Op<'a> {
    Offer {
        principal: Id,
        port: Id,
        listen: bool,
        ptt: bool,
        direction: Direction,
        #[serde(borrow)]
        sdp: &'a RawValue,
    },
    Get {
        principal: Id,
        port: Id,
        session: Id,
    },
    Renew {
        principal: Id,
        key: WorkKey,
        listen: bool,
        ptt: bool,
    },
    Restart {
        principal: Id,
        key: WorkKey,
        listen: bool,
        ptt: bool,
        #[serde(borrow)]
        sdp: &'a RawValue,
    },
    Close {
        principal: Id,
        key: WorkKey,
    },
    Candidates {
        principal: Id,
        port: Id,
        session: Id,
    },
    Candidate {
        principal: Id,
        key: WorkKey,
        sequence: usize,
        #[serde(borrow)]
        contents: &'a RawValue,
    },
    Revalidate {
        principal: Id,
        port: Id,
        listen: bool,
        ptt: bool,
    },
    Refresh {
        active: Observed,
    },
    Routes {},
    Install {
        key: WorkKey,
        grant: Grant,
        muted: bool,
        #[serde(default)]
        release: bool,
    },
    Extend {
        key: WorkKey,
        grant: Grant,
    },
    Mute {
        key: WorkKey,
        endpoint: Id,
        muted: bool,
    },
    Reject {
        key: WorkKey,
    },
    Stop {},
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Reply<'a> {
    Fault(Fault),
    Session {
        key: WorkKey,
        binding: Id,
        phase: &'static str,
        answer: Option<&'a str>,
    },
    Candidates {
        key: WorkKey,
        items: Vec<Option<&'a str>>,
    },
    Routes(Vec<Request>),
    Ok(bool),
}

fn private(value: &RawValue) -> Result<SecretBytes, Fault> {
    decode_secret_json_string(value.get().as_bytes()).map_err(|_| Fault::Invalid)
}
fn text(value: &SecretBytes) -> Result<&str, Fault> {
    std::str::from_utf8(value.expose_bytes()).map_err(|_| Fault::Unavailable)
}

/// Send from the control task itself. A stalled or stopped worker must
/// never have a separate timer still claiming progress on its behalf.
fn watchdog(starting: bool) -> std::io::Result<()> {
    use std::{
        env,
        os::{
            linux::net::SocketAddrExt,
            unix::{
                ffi::OsStrExt,
                net::{SocketAddr, UnixDatagram},
            },
        },
    };
    let Some(path) = env::var_os("NOTIFY_SOCKET") else {
        return Ok(());
    };
    let target = match path.as_bytes().strip_prefix(b"@") {
        Some(name) => SocketAddr::from_abstract_name(name)?,
        None => SocketAddr::from_pathname(path)?,
    };
    let message: &[u8] = if starting {
        b"READY=1\nWATCHDOG=1"
    } else {
        b"WATCHDOG=1"
    };
    let socket = UnixDatagram::unbound()?;
    socket.set_nonblocking(true)?;
    socket.send_to_addr(message, &target)?;
    Ok(())
}

struct Client {
    bridge: Arc<Bridge>,
    signaling: Signaling,
    active: Observed,
}

// Installing a descriptor requires one more read on the same authenticated
// channel. All other operations finish with an ordinary framed reply.
enum Dispatch<'a> {
    Reply(Reply<'a>),
    Install(WorkKey, Grant, bool, bool),
}

fn candidates<'a>(
    owner: &'a mut Signaling,
    access: Access<'_>,
    key: WorkKey,
) -> Result<Dispatch<'a>, Fault> {
    let items = owner
        .local_candidates(access, key)?
        .iter()
        .map(|entry| entry.as_ref().map(text).transpose())
        .collect::<Result<_, _>>()?;
    Ok(Dispatch::Reply(Reply::Candidates { key, items }))
}

impl Client {
    fn dispatch(&mut self, op: Op<'_>) -> Result<Dispatch<'_>, Fault> {
        let now = Instant::now();
        let principal = match &op {
            Op::Offer { principal, .. }
            | Op::Get { principal, .. }
            | Op::Renew { principal, .. }
            | Op::Restart { principal, .. }
            | Op::Close { principal, .. }
            | Op::Candidates { principal, .. }
            | Op::Candidate { principal, .. }
            | Op::Revalidate { principal, .. } => Some(BrowserPrincipal(*principal)),
            _ => None,
        };
        let live = &self.active;
        let owner = &mut self.signaling;
        let access = || -> Result<Access<'_>, Fault> {
            let principal = principal
                .as_ref()
                .filter(|p| !p.0.is_nil())
                .ok_or(Fault::Forbidden)?;
            Ok(Access {
                principal,
                active: live,
                now,
            })
        };
        let scope = |port, listen, ptt| -> Result<Scope<'_>, Fault> {
            Ok(Scope {
                principal: access()?.principal,
                port,
                listen,
                ptt,
            })
        };
        let ok = Dispatch::Reply(Reply::Ok(true));
        let key = match op {
            Op::Offer {
                port,
                listen,
                ptt,
                direction,
                sdp,
                ..
            } => owner.open(
                access()?,
                scope(port, listen, ptt)?,
                port,
                direction,
                private(sdp)?,
            )?,
            Op::Get { port, session, .. } => owner.current_key(access()?, port, session)?,
            Op::Close { key, .. } => {
                owner.close(access()?, key)?;
                key
            }
            Op::Renew {
                key, listen, ptt, ..
            } => owner.update(access()?, scope(key.port, listen, ptt)?, key, None)?,
            Op::Restart {
                key,
                listen,
                ptt,
                sdp,
                ..
            } => owner.update(
                access()?,
                scope(key.port, listen, ptt)?,
                key,
                Some(private(sdp)?),
            )?,
            Op::Revalidate {
                port, listen, ptt, ..
            } => {
                owner.revalidate(scope(port, listen, ptt)?, live, now);
                return Ok(ok);
            }
            Op::Candidates { port, session, .. } => {
                let access = access()?;
                let key = owner.current_key(access, port, session)?;
                return candidates(owner, access, key);
            }
            Op::Candidate {
                key,
                sequence,
                contents,
                ..
            } => {
                let access = access()?;
                let candidate = (contents.get() != "null")
                    .then(|| private(contents))
                    .transpose()?;
                owner.candidate(access, key, sequence, candidate)?;
                return candidates(owner, access, key);
            }
            Op::Refresh { active } => {
                self.bridge.refresh(active.clone());
                self.active = active;
                owner.poll(&self.active, now);
                return Ok(ok);
            }
            Op::Routes {} => return Ok(Dispatch::Reply(Reply::Routes(self.bridge.inventory()))),
            Op::Install {
                key,
                grant,
                muted,
                release,
            } => return Ok(Dispatch::Install(key, grant, muted, release)),
            Op::Extend { key, grant } => {
                return self
                    .bridge
                    .renew(key, &grant)
                    .then_some(ok)
                    .ok_or(Fault::Gone);
            }
            Op::Mute {
                key,
                endpoint,
                muted,
            } => {
                return self
                    .bridge
                    .mute(key, endpoint, muted)
                    .then_some(ok)
                    .ok_or(Fault::Gone);
            }
            Op::Reject { key } => return self.bridge.reject(key).then_some(ok).ok_or(Fault::Gone),
            Op::Stop {} => return Ok(ok),
        };
        let access = access()?;
        let binding = owner.binding(access, key)?;
        let (phase, answer) = match owner.state(access, key)? {
            State::Pending(answer) => ("pending", answer.as_ref()),
            State::Active(answer) => ("active", Some(answer)),
            State::Closed => ("closed", None),
        };
        Ok(Dispatch::Reply(Reply::Session {
            key,
            binding,
            phase,
            answer: answer.map(text).transpose()?,
        }))
    }

    // Keep the same I/O future pinned across polls. Reading a new length
    // after a partial frame or marker would desynchronize this stream.
    async fn wait<T>(
        &mut self,
        poll: &mut tokio::time::Interval,
        deadline: tokio::time::Instant,
        io: impl std::future::Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        tokio::pin!(io);
        loop {
            tokio::select! {
                biased;
                _=tokio::time::sleep_until(deadline)=>return Err(io::ErrorKind::TimedOut.into()),
                result=&mut io=>return result,
                _=poll.tick()=>{self.signaling.poll(&self.active,Instant::now());}
            }
        }
    }

    async fn serve(&mut self, mut channel: Control) -> io::Result<()> {
        watchdog(true)?;
        let mut progress = Instant::now();
        let mut poll = interval(Duration::from_millis(10));
        poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            let deadline = tokio::time::Instant::now() + EXCHANGE;
            let input = self
                .wait(&mut poll, deadline, channel.receive_bytes())
                .await?;
            let op: Op = decode(&input)?;
            let stop = matches!(op, Op::Stop {});
            self.signaling.poll(&self.active, Instant::now());
            let reply = match self.dispatch(op) {
                Ok(Dispatch::Reply(reply)) => reply,
                Err(fault) => Reply::Fault(fault),
                Ok(Dispatch::Install(key, grant, muted, release)) => {
                    let socket = channel.as_ref();
                    let mut release = if release {
                        let bridge = Arc::clone(&self.bridge);
                        Some(
                            self.wait(
                                &mut poll,
                                deadline,
                                socket.async_io(tokio::io::Interest::READABLE, || {
                                    bridge.take_release(socket)
                                }),
                            )
                            .await?,
                        )
                    } else {
                        None
                    };
                    // A late but fully received descriptor only fails its own attachment.
                    let bridge = Arc::clone(&self.bridge);
                    let installed = self
                        .wait(
                            &mut poll,
                            deadline,
                            socket.async_io(tokio::io::Interest::READABLE, || {
                                bridge.install(socket, key, grant.clone(), muted, &mut release)
                            }),
                        )
                        .await;
                    match installed {
                        Ok(route) => {
                            tokio::spawn(route.run());
                            Reply::Ok(true)
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::NotConnected
                                    | io::ErrorKind::ResourceBusy
                                    | io::ErrorKind::PermissionDenied
                                    | io::ErrorKind::InvalidInput
                            ) =>
                        {
                            Reply::Fault(Fault::Gone)
                        }
                        Err(e) => return Err(e),
                    }
                }
            };
            // Release borrowed signaling data before servicing more receipts.
            let bytes = zeroize::Zeroizing::new(serde_json::to_vec(&reply)?);
            self.wait(&mut poll, deadline, channel.send_bytes(&bytes))
                .await?;
            if progress.elapsed() >= Duration::from_secs(1) {
                watchdog(false)?;
                progress = Instant::now();
            }
            if stop {
                return Ok(());
            }
        }
    }
}

fn decode<'a, T: Deserialize<'a>>(input: &'a [u8]) -> io::Result<T> {
    rptadv_json::decode_borrowed(input).map_err(|_| io::ErrorKind::InvalidData)?;
    serde_json::from_slice(input).map_err(|_| io::ErrorKind::InvalidData.into())
}

/// Keep ownership of the transport runtime outside the control executor.
/// Process lifetime is bounded by its single authenticated station connection.
pub fn run(socket: UnixStream, uid: u32) -> io::Result<()> {
    socket.set_nonblocking(true)?;
    let rt = runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let deadline = tokio::time::Instant::now() + EXCHANGE;
    let (mut channel, start) = rt.block_on(async {
        tokio::time::timeout_at(deadline, async {
            let mut channel =
                Control::negotiate(tokio::net::UnixStream::from_std(socket)?, uid).await?;
            let start: Start = decode(&channel.receive_bytes().await?)?;
            if start.station.is_nil() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            Ok::<_, io::Error>((channel, start))
        })
        .await
        .map_err(|_| io::ErrorKind::TimedOut)?
    })?;
    let (bind, turn) = start.rtc.prepare()?;
    let worker = new_identity().map_err(|_| io::ErrorKind::Other)?;
    let bridge = Arc::new(Bridge::new(
        start.station,
        worker,
        start.active.clone(),
        crate::transport::load_pcm_sdk()?,
    ));
    let station: Arc<dyn Station> = bridge.clone();
    let hello = Hello {
        worker,
        bind,
        turn: turn.as_ref().map(|access| access.credential.clone()),
    };
    let sessions =
        Sessions::new(Arc::downgrade(&station), bind, turn).map_err(|_| io::ErrorKind::NotFound)?;
    let mut client = Client {
        bridge,
        signaling: Signaling::new(Box::new(sessions)),
        active: start.active,
    };
    rt.block_on(async {
        tokio::time::timeout_at(deadline, channel.send(&hello))
            .await
            .map_err(|_| io::ErrorKind::TimedOut)??;
        client.serve(channel).await
    })
}
