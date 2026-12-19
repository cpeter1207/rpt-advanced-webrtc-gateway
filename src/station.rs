//! Lifetime and routing of station-approved browser media.
//! The transport posts an admission. Only the authenticated control loop can
//! take a descriptor for it. Socket work never runs in the station audio graph.
use crate::control::Grant;
#[cfg(test)]
use crate::test_pcm::now_ns;
use crate::{
    session::{Direction, Fault, Observed, WorkKey},
    transport::{
        Admission, AttachmentControl, AudioRoute, Binding, Endpoint, MediaRoutes, Station,
    },
};
use rptadv_gateway_media_sdk::Sdk;
use std::{
    collections::HashMap,
    io,
    os::fd::AsFd,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::mpsc;
use uuid::Uuid as Id;

mod observation;
#[cfg(test)]
mod tests;

fn check_release_peer(parent: (u32, Option<i32>), child: (u32, Option<i32>)) -> io::Result<()> {
    if parent.1.is_none() || parent != child {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub struct Bridge {
    station: Id,
    worker: Id,
    sdk: Sdk,
    state: Mutex<Live>,
}

struct Live {
    observed: Observed,
    permits: HashMap<Id, Arc<AtomicBool>>,
    routes: HashMap<Id, Route>,
}

struct Route {
    request: Admission,
    binding: Id,
    tx: mpsc::Sender<Endpoint>,
    installed: Option<(Grant, Arc<AttachmentControl>)>,
}

#[derive(serde::Serialize)]
pub struct Request {
    pub binding: Id,
    pub key: WorkKey,
    pub direction: Direction,
    pub station_generation: u64,
    pub endpoint: Option<Id>,
    #[serde(skip_serializing_if = "Option::is_none")]
    observation: Option<observation::Observation>,
}

impl Drop for Route {
    fn drop(&mut self) {
        self.request.closed.store(true, Ordering::Release);
        if let Some((_, control)) = self.installed.take() {
            control.retire();
        }
    }
}

impl Route {
    fn live(&self) -> bool {
        !self.request.closed.load(Ordering::Acquire)
            && !self.tx.is_closed()
            && (self.installed.is_some() || Instant::now() < self.request.until)
    }

    fn finish_install(
        &mut self,
        slot: mpsc::OwnedPermit<Endpoint>,
        grant: Grant,
        muted: bool,
        (route, endpoint, control): (AudioRoute, Endpoint, Arc<AttachmentControl>),
    ) -> io::Result<AudioRoute> {
        if !self.live() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        control.mute(muted);
        // Revoke before publishing a redirect. The retired pump must never
        // close its successor when it next polls the old descriptor.
        let generation = grant.generation;
        if let Some((_, old)) = self.installed.replace((grant, control)) {
            old.retire();
        }
        {
            let mut view = self.request.observation.lock().unwrap();
            view.graph_generation = generation;
            view.anchor = None;
            view.codec_input = None;
            view.decoded = None;
        }
        slot.send(endpoint);
        Ok(route)
    }
}

impl Live {
    fn allows(&self, b: &Binding) -> bool {
        self.observed.status_ready
            && self.observed.active_revision.as_ref() == Some(&b.revision)
            && self.observed.owners.get(&b.key.port) == Some(&b.station_generation)
    }
    fn route(&mut self, key: WorkKey) -> Option<&mut Route> {
        self.routes
            .get_mut(&key.session)
            .filter(|r| r.live() && r.request.binding.key == key)
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        for v in self.permits.values() {
            v.store(true, Ordering::Release);
        }
    }
}

impl Bridge {
    pub fn new(station: Id, worker: Id, observed: Observed, sdk: Sdk) -> Self {
        Self {
            station,
            worker,
            sdk,
            state: Mutex::new(Live {
                observed,
                permits: HashMap::new(),
                routes: HashMap::new(),
            }),
        }
    }
    pub fn refresh(&self, observed: Observed) {
        let mut state = self.state.lock().unwrap();
        let live = &mut *state;
        let same =
            observed.status_ready && observed.active_revision == live.observed.active_revision;
        live.permits.retain(|port, v| {
            let keep = same && observed.owners.get(port) == live.observed.owners.get(port);
            if !keep {
                v.store(true, Ordering::Release);
            }
            keep
        });
        live.routes.retain(|_, r| {
            same && r.live()
                && observed.owners.get(&r.request.binding.key.port)
                    == Some(&r.request.binding.station_generation)
        });
        live.observed = observed;
    }
    pub fn inventory(&self) -> Vec<Request> {
        let mut state = self.state.lock().unwrap();
        state.routes.retain(|_, r| r.live());
        state
            .routes
            .values()
            .map(|r| Request {
                key: r.request.binding.key,
                binding: r.binding,
                direction: r.request.binding.direction,
                station_generation: r.request.binding.station_generation,
                endpoint: r.installed.as_ref().map(|(g, _)| g.endpoint),
                observation: observation::Observation::capture(r),
            })
            .collect()
    }
    pub fn reject(&self, key: WorkKey) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.route(key).is_none() {
            return false;
        }
        state.routes.remove(&key.session);
        true
    }
    pub fn renew(&self, key: WorkKey, next: &Grant) -> bool {
        let mut state = self.state.lock().unwrap();
        let Some((grant, ctl)) = state.route(key).and_then(|r| r.installed.as_mut()) else {
            return false;
        };
        if !ctl.renew(self.sdk.now_ns(), next) {
            return false;
        }
        grant.expires = next.expires;
        true
    }
    pub fn mute(&self, key: WorkKey, endpoint: Id, muted: bool) -> bool {
        let mut state = self.state.lock().unwrap();
        let Some((grant, ctl)) = state.route(key).and_then(|r| r.installed.as_ref()) else {
            return false;
        };
        if grant.endpoint != endpoint {
            return false;
        }
        ctl.mute(muted);
        true
    }

    pub(crate) fn take_release(
        &self,
        parent: &tokio::net::UnixStream,
    ) -> io::Result<tokio::net::UnixStream> {
        let expected = parent.peer_cred()?;
        let child = self.sdk.require_release_sideband()?.take(parent.as_fd())?;
        let child = std::os::unix::net::UnixStream::from(child);
        child.set_nonblocking(true)?;
        let child = tokio::net::UnixStream::from_std(child)?;
        let observed = child.peer_cred()?;
        check_release_peer(
            (expected.uid(), expected.pid()),
            (observed.uid(), observed.pid()),
        )?;
        Ok(child)
    }

    /// Consume one descriptor marker between frames. All socket operations here use DONTWAIT.
    pub fn install(
        &self,
        stream: impl AsFd,
        key: WorkKey,
        grant: Grant,
        muted: bool,
        release: &mut Option<tokio::net::UnixStream>,
    ) -> io::Result<AudioRoute> {
        // Consume the marker even for stale ICE so the next frame stays aligned.
        let accepted = self
            .sdk
            .accept_offer(stream.as_fd(), &crate::transport::sdk_grant(&grant))?;
        let mut state = self.state.lock().unwrap();
        let row = state.route(key).ok_or(io::ErrorKind::NotConnected)?;
        if (row.request.binding.direction == Direction::Transceive) != release.is_some()
            || grant.worker != self.worker
            || grant.station != self.station
            || row.installed.as_ref().is_some_and(|(prev, _)| {
                grant.generation <= prev.generation || grant.endpoint == prev.endpoint
            })
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let slot = row
            .tx
            .clone()
            .try_reserve_owned()
            .map_err(|_| io::ErrorKind::ResourceBusy)?;
        let prepared = AudioRoute::attach(
            self.sdk.clone(),
            accepted,
            grant.clone(),
            row.request.binding.direction,
            row.request.closed.clone(),
            release.take(),
        )?;
        row.finish_install(slot, grant, muted, prepared)
    }
}

impl Station for Bridge {
    fn observed(&self) -> Observed {
        self.state.lock().unwrap().observed.clone()
    }
    fn admission(&self, request: &Binding) -> Option<Arc<AtomicBool>> {
        let mut state = self.state.lock().unwrap();
        if !state.allows(request) {
            return None;
        }
        Some(state.permits.entry(request.key.port).or_default().clone())
    }
    fn attach(&self, request: Admission) -> Result<MediaRoutes, Fault> {
        let mut state = self.state.lock().unwrap();
        let key = request.binding.key;
        if !state.allows(&request.binding)
            || Instant::now() >= request.until
            || request.closed.load(Ordering::Acquire)
        {
            return Err(Fault::Gone);
        }
        if state.routes.get(&key.session).is_some_and(|old| {
            old.live() || old.request.binding.key.ice_generation >= key.ice_generation
        }) {
            return Err(Fault::Conflict);
        }
        let binding = {
            let observed = request.observation.lock().unwrap();
            if observed.connection_generation != key.ice_generation
                || observed.transceive != (request.binding.direction == Direction::Transceive)
                || observed.transceive != request.keys.is_some()
            {
                return Err(Fault::Forbidden);
            }
            observed.binding
        };
        let (routes, tx) = MediaRoutes::open(request.closed.clone());
        state.routes.insert(
            key.session,
            Route {
                request,
                binding,
                tx,
                installed: None,
            },
        );
        Ok(routes)
    }
    fn notice(&self, stage: &'static str) {
        eprintln!("WebRTC setup stopped at {stage}");
    }
}
