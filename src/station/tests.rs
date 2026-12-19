use super::*;
use crate::transport::{Binding, WebRtcObservation};
use std::os::unix::net::UnixStream;
use std::time::Duration;

fn id(n: u128) -> Id {
    Id::from_u128(n)
}
fn live(owner: u64) -> Observed {
    Observed {
        active_revision: Some("current".into()),
        status_ready: true,
        owners: [(id(7), owner), (id(8), 1)].into(),
    }
}
fn binding(session: u128, ice_generation: u64) -> Binding {
    Binding {
        key: WorkKey {
            port: id(7),
            session: id(session),
            ice_generation,
        },
        station_generation: 77,
        revision: "current".into(),
        direction: Direction::ReceiveOnly,
    }
}
fn admission(binding: Binding) -> Admission {
    let observation = WebRtcObservation {
        binding: id(23),
        connection_generation: binding.key.ice_generation,
        graph_generation: 0,
        transceive: false,
        anchor: None,
        codec_input: None,
        decoded: None,
        sender_rate: None,
        receiver_quality: vec![],
    };
    Admission {
        binding,
        observation: Arc::new(Mutex::new(observation)),
        closed: Arc::default(),
        until: Instant::now() + Duration::from_secs(5),
        keys: None,
    }
}
fn grant(generation: u64) -> Grant {
    Grant {
        station: id(1),
        worker: id(2),
        endpoint: id(100 + generation as u128),
        rate: 48000,
        downlink: 0,
        uplink: 0,
        generation,
        expires: now_ns() + 2_000_000_000,
    }
}

#[test]
fn replacing_a_port_or_the_station_revokes_only_affected_grants() {
    let bridge = Bridge::new(
        id(1),
        id(2),
        live(77),
        crate::transport::load_pcm_sdk().unwrap(),
    );
    let request = binding(33, 1);
    let other = Binding {
        key: WorkKey {
            port: id(8),
            ..request.key
        },
        station_generation: 1,
        ..request.clone()
    };
    let first = bridge.admission(&request).unwrap();
    let second = bridge.admission(&other).unwrap();
    bridge.refresh(live(77));
    assert!(!first.load(Ordering::Acquire));
    let pending = admission(request.clone());
    let closed = pending.closed.clone();
    let _route = bridge.attach(pending).unwrap();
    assert_eq!(bridge.inventory().len(), 1);
    bridge.refresh(live(78));
    assert!(first.load(Ordering::Acquire));
    assert!(closed.load(Ordering::Acquire));
    assert!(bridge.inventory().is_empty());
    assert!(!second.load(Ordering::Acquire));
    assert!(bridge.admission(&request).is_none());
    assert!(bridge.attach(admission(request.clone())).is_err());
    bridge.refresh(Observed {
        active_revision: Some("next".into()),
        ..live(78)
    });
    assert!(second.load(Ordering::Acquire));
    assert!(bridge.admission(&other).is_none());
}

#[test]
fn release_requires_the_same_identifiable_station_process() {
    let parent = (1001, Some(42));
    assert!(check_release_peer(parent, parent).is_ok());
    for child in [(1002, Some(42)), (1001, Some(43)), (1001, None)] {
        assert_eq!(
            check_release_peer(parent, child).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
    assert!(check_release_peer((1001, None), (1001, None)).is_err());
}

#[tokio::test]
async fn release_socket_must_come_from_the_control_process() {
    use std::os::fd::OwnedFd;
    use std::process::Command;

    const CHILD: &str = "RPTADV_TEST_RELEASE_CHILD";
    const CASE: &str = "station::tests::release_socket_must_come_from_the_control_process";
    let sdk = crate::transport::load_pcm_sdk().unwrap();
    let sideband = sdk.require_release_sideband().unwrap();
    if std::env::var_os(CHILD).is_some() {
        // Only the control socket was inherited. This pair belongs to the child.
        let (_peer, release) = UnixStream::pair().unwrap();
        sideband
            .offer(io::stdin().as_fd(), release.as_fd())
            .unwrap();
        return;
    }

    let bridge = Bridge::new(id(1), id(2), live(77), sdk);
    let (control, sender) = tokio::net::UnixStream::pair().unwrap();
    let sender = sender.into_std().unwrap();
    assert!(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", CASE])
            .env(CHILD, "1")
            .stdin(OwnedFd::from(sender.try_clone().unwrap()))
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(
        bridge.take_release(&control).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );

    // The rejected marker was consumed. A pair from the original process works.
    let (_peer, release) = UnixStream::pair().unwrap();
    sideband.offer(sender.as_fd(), release.as_fd()).unwrap();
    let accepted = bridge.take_release(&control).unwrap();
    let expected = control.peer_cred().unwrap();
    let actual = accepted.peer_cred().unwrap();
    assert_eq!(expected.pid(), Some(std::process::id() as i32));
    assert_eq!(actual.uid(), expected.uid());
    assert_eq!(actual.pid(), expected.pid());
}

#[tokio::test]
async fn only_transceivers_require_a_release_stream() {
    use rptadv_endpoint_audio::receive_status::ReceiveStatus;
    for direction in [Direction::ReceiveOnly, Direction::Transceive] {
        let bridge = Bridge::new(
            id(1),
            id(2),
            live(77),
            crate::transport::load_pcm_sdk().unwrap(),
        );
        let mut pending = admission(Binding {
            direction,
            ..binding(33, 1)
        });
        let key = pending.binding.key;
        let transceive = direction == Direction::Transceive;
        pending.observation.lock().unwrap().transceive = transceive;
        pending.keys = transceive.then(|| Arc::new(ReceiveStatus::unkeyed()));
        let mut routes = bridge.attach(pending).unwrap();
        let (a, b) = UnixStream::pair().unwrap();
        let g = grant(41);
        let _offer = g.offer(&a).unwrap();
        let (_parent, child) = tokio::net::UnixStream::pair().unwrap();
        let mut wrong = (!transceive).then_some(child);
        assert_eq!(
            bridge
                .install(&b, key, g.clone(), false, &mut wrong)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(routes.take().is_none());
        assert_eq!(bridge.inventory()[0].endpoint, None);

        let g = grant(42);
        let offer = g.offer(&a).unwrap();
        let (_parent, child) = tokio::net::UnixStream::pair().unwrap();
        let mut release = transceive.then_some(child);
        let _route = bridge
            .install(&b, key, g.clone(), false, &mut release)
            .unwrap();
        let _owner = offer.confirm().unwrap();
        assert!(release.is_none());
        assert!(routes.take().unwrap().admitted());
        assert_eq!(bridge.inventory()[0].endpoint, Some(g.endpoint));
    }
}

#[tokio::test]
async fn redirect_fences_the_old_descriptor_before_successor_delivery() {
    let bridge = Bridge::new(
        id(1),
        id(2),
        live(77),
        crate::transport::load_pcm_sdk().unwrap(),
    );
    let request = binding(33, 1);
    let key = request.key;
    let pending = admission(request.clone());
    let closed = pending.closed.clone();
    let observation = pending.observation.clone();
    let mut routes = bridge.attach(pending).unwrap();
    assert!(bridge.attach(admission(request.clone())).is_err());
    assert_eq!(bridge.inventory()[0].endpoint, None);
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant(41);
    assert!(!bridge.renew(key, &g));
    assert!(!bridge.mute(key, g.endpoint, true));
    let missing = Grant {
        endpoint: Id::nil(),
        ..g.clone()
    };
    let offer = missing.offer(&a).unwrap();
    assert_eq!(
        bridge
            .install(&b, key, missing, false, &mut None)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(offer.confirm().is_err());
    let narrow = Grant {
        rate: 8000,
        ..g.clone()
    };
    let _narrow = narrow.offer(&a).unwrap();
    assert_eq!(
        bridge
            .install(&b, key, narrow, false, &mut None)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(observation.lock().unwrap().graph_generation, 0);
    let offer = g.offer(&a).unwrap();
    let pump = bridge
        .install(&b, key, g.clone(), false, &mut None)
        .unwrap();
    let (_station, _audio) = offer.confirm().unwrap();
    let next = grant(42);
    let _busy = next.offer(&a).unwrap();
    assert_eq!(
        bridge
            .install(&b, key, next.clone(), false, &mut None)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::ResourceBusy
    );
    assert_eq!(observation.lock().unwrap().graph_generation, 41);
    assert!(!bridge.mute(key, next.endpoint, true));
    assert!(bridge.mute(key, g.endpoint, true));
    let old = routes.take().unwrap();
    let running = tokio::spawn(pump.run());
    assert!(old.admitted());
    assert_eq!(bridge.inventory()[0].endpoint, Some(g.endpoint));
    let snapshot = || serde_json::to_value(&bridge.inventory()[0]).unwrap();
    {
        let mut record = observation.lock().unwrap();
        record.codec_input = Some(rptadv_endpoint_audio::status_meter::Measurement {
            graph_generation: g.generation,
            source_generation: 3,
            measurement_epoch: 4,
            monotonic_ms: 100,
            end_sample: 960,
            valid_samples: 960,
            peak_dbfs: Some(-7.0),
            quality: rptadv_endpoint_audio::status_meter::Quality::Valid,
            signal_state: rptadv_endpoint_audio::status_meter::SignalState::Present,
            ..Default::default()
        });
        assert!(
            snapshot().get("observation").is_none(),
            "inventory must not wait for a media callback"
        );
    }
    let sample = &snapshot()["observation"];
    assert_eq!(sample["graph_generation"], 41);
    assert_eq!(sample["codec_input"]["signal_state"], "present");
    assert_eq!(sample["codec_input"]["quality"], "valid");
    assert_eq!(sample["codec_input"]["peak_dbfs"], -7.0);
    assert!(sample["codec_input"]["monotonic_ms"].as_u64().unwrap() > 100);
    observation.lock().unwrap().connection_generation += 1;
    assert!(snapshot().get("observation").is_none());
    observation.lock().unwrap().connection_generation -= 1;
    let changed = Grant {
        expires: g.expires + 100_000_000,
        ..g.clone()
    };
    assert!(bridge.renew(key, &changed));
    assert!(!bridge.renew(key, &changed));
    for stale in [
        g.clone(),
        Grant {
            worker: id(4),
            ..next.clone()
        },
        Grant {
            station: id(3),
            ..next.clone()
        },
        Grant {
            endpoint: g.endpoint,
            ..next.clone()
        },
    ] {
        let _wrong = stale.offer(&a).unwrap();
        assert!(bridge.install(&b, key, stale, false, &mut None).is_err());
        assert!(old.admitted());
    }
    let offer = next.offer(&a).unwrap();
    let _route = bridge
        .install(&b, key, next.clone(), true, &mut None)
        .unwrap();
    let (_station2, _audio2) = offer.confirm().unwrap();
    assert!(!old.admitted());
    let current = routes.take().unwrap();
    assert!(current.admitted());
    assert_eq!(observation.lock().unwrap().graph_generation, 42);
    assert_eq!(snapshot()["observation"]["graph_generation"], 42);
    assert!(snapshot()["observation"]["codec_input"].is_null());
    tokio::time::timeout(Duration::from_secs(1), running)
        .await
        .unwrap()
        .unwrap();
    assert!(!closed.load(Ordering::Acquire));
    assert!(!bridge.renew(
        key,
        &Grant {
            expires: changed.expires + 1,
            ..changed
        }
    ));
    drop(routes);
    assert!(bridge.inventory().is_empty());
    assert!(!current.admitted());
    let _next = bridge.attach(admission(binding(33, 2))).unwrap();
    assert!(!bridge.reject(key));
    assert!(bridge.reject(binding(33, 2).key));
    assert!(bridge.inventory().is_empty());
}

#[test]
fn an_admission_must_match_the_live_connection_and_transmit_keys() {
    let bridge = Bridge::new(
        id(1),
        id(2),
        live(77),
        crate::transport::load_pcm_sdk().unwrap(),
    );
    let request = binding(33, 1);
    let closed = admission(request.clone());
    closed.closed.store(true, Ordering::Release);
    assert!(matches!(bridge.attach(closed), Err(Fault::Gone)));
    let stale = admission(request.clone());
    stale.observation.lock().unwrap().connection_generation = 2;
    assert!(matches!(bridge.attach(stale), Err(Fault::Forbidden)));
    let mismatched = admission(request.clone());
    mismatched.observation.lock().unwrap().transceive = true;
    assert!(matches!(bridge.attach(mismatched), Err(Fault::Forbidden)));
    let missing_keys = admission(Binding {
        direction: Direction::Transceive,
        ..request.clone()
    });
    missing_keys.observation.lock().unwrap().transceive = true;
    assert!(matches!(bridge.attach(missing_keys), Err(Fault::Forbidden)));
    assert!(bridge.inventory().is_empty());
    let pending = admission(request.clone());
    let closed = pending.closed.clone();
    let _routes = bridge.attach(pending).unwrap();
    bridge.refresh(Observed {
        status_ready: false,
        ..live(77)
    });
    assert!(closed.load(Ordering::Acquire));
    assert!(bridge.admission(&request).is_none());
    bridge.notice("station admission");
}

#[test]
fn only_a_later_ice_generation_can_replace_a_closed_pending_admission() {
    let bridge = Bridge::new(
        id(1),
        id(2),
        live(77),
        crate::transport::load_pcm_sdk().unwrap(),
    );
    let request = binding(33, 1);
    let old = bridge.attach(admission(request.clone())).unwrap();
    drop(old);
    assert!(!bridge.reject(request.key));
    assert!(matches!(
        bridge.attach(admission(request)),
        Err(Fault::Conflict)
    ));
    let next = bridge.attach(admission(binding(33, 2))).unwrap();
    drop(next);
    bridge.refresh(live(77));
    assert!(bridge.state.lock().unwrap().routes.is_empty());
}

#[test]
fn a_disconnected_media_receiver_releases_its_pending_route() {
    let (tx, receiver) = mpsc::channel(1);
    let row = Route {
        request: admission(binding(33, 1)),
        binding: id(23),
        tx,
        installed: None,
    };
    assert!(row.live());
    drop(receiver);
    assert!(!row.live());
}

#[test]
fn closing_during_descriptor_setup_prevents_publication() {
    let bridge = Bridge::new(
        id(1),
        id(2),
        live(77),
        crate::transport::load_pcm_sdk().unwrap(),
    );
    let request = binding(33, 1);
    let pending = admission(request.clone());
    let closed = pending.closed.clone();
    let mut routes = bridge.attach(pending).unwrap();
    let mut state = bridge.state.lock().unwrap();
    let row = state.route(request.key).unwrap();
    let slot = row.tx.clone().try_reserve_owned().unwrap();
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant(41);
    let _offer = g.offer(&a).unwrap();
    let prepared =
        AudioRoute::accept(&b, g.clone(), request.direction, closed.clone(), None).unwrap();
    closed.store(true, Ordering::Release);
    assert_eq!(
        row.finish_install(slot, g, false, prepared)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::NotConnected
    );
    assert!(row.installed.is_none());
    assert_eq!(row.request.observation.lock().unwrap().graph_generation, 0);
    assert!(routes.take().is_none());
}

#[test]
fn pending_routes_expire_and_station_loss_revokes_the_attachment() {
    let bridge = Bridge::new(
        id(1),
        id(2),
        live(77),
        crate::transport::load_pcm_sdk().unwrap(),
    );
    let request = binding(33, 1);
    let mut expired = admission(request.clone());
    expired.until = Instant::now();
    assert!(bridge.attach(expired).is_err());
    let pending = admission(request.clone());
    let closed = pending.closed.clone();
    let token = bridge.admission(&request).unwrap();
    let _route = bridge.attach(pending).unwrap();
    drop(bridge);
    assert!(closed.load(Ordering::Acquire));
    assert!(token.load(Ordering::Acquire));
}
