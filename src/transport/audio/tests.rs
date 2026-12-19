use super::*;
use crate::test_pcm::{receive_audio, run_owner, submit};
use rptadv_gateway_media_sdk::HardRelease;
use std::os::unix::net::UnixStream;
use tokio::io::AsyncReadExt;
use tokio::net::UnixStream as ReleaseStream;
use tokio::time::{sleep, timeout};

fn grant() -> Grant {
    Grant {
        station: Id::from_u128(1),
        worker: Id::from_u128(2),
        endpoint: Id::from_u128(3),
        generation: 42,
        downlink: 110,
        uplink: 321,
        rate: 48_000,
        expires: now_ns() + 2_000_000_000,
    }
}

#[tokio::test]
async fn fresh_talk_permission_never_revives_buffered_audio() {
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&a).unwrap();
    let (_peer, release) = ReleaseStream::pair().unwrap();
    let (route, mut endpoint, ctl) = AudioRoute::accept(
        &b,
        g.clone(),
        Direction::Transceive,
        Arc::default(),
        Some(release),
    )
    .unwrap();
    let (mut station, mut local) = offer.confirm().unwrap();
    let _events = station.open_events().unwrap();
    let start = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(start + 1_000_000);
    assert_eq!(endpoint.ingress.write(&[0.625; 480], 1, 0, start), 480);
    sleep(Duration::from_millis(3)).await;
    let fresh = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(fresh + 100_000_000);
    assert_eq!(endpoint.ingress.write(&[0.25; 480], 1, 480, fresh), 480);
    let pump = tokio::spawn(route.run());
    let owner = tokio::spawn(run_owner(station));
    let block = timeout(Duration::from_secs(1), async {
        loop {
            if let Some(block) = receive_audio(&mut local) {
                break block;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(block.position, g.uplink + 480);
    assert_eq!(block.samples(), &[0.25; 480]);
    ctl.mute(true);
    endpoint.ingress.set_deadline(fresh + 150_000_000);
    ctl.mute(false);
    assert_eq!(endpoint.ingress.write(&[0.4; 960], 1, 960, fresh), 0);
    ctl.retire();
    timeout(Duration::from_secs(1), pump)
        .await
        .unwrap()
        .unwrap();
    owner.abort();
}

#[tokio::test]
async fn bidirectional_pcm_respects_source_time_mute_and_revocation() {
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&a).unwrap();
    let closed = Arc::new(AtomicBool::new(false));
    let (mut peer, release) = ReleaseStream::pair().unwrap();
    let (route, mut endpoint, ctl) = AudioRoute::accept(
        &b,
        g.clone(),
        Direction::Transceive,
        Arc::clone(&closed),
        Some(release),
    )
    .unwrap();
    let (mut station, mut local) = offer.confirm().unwrap();
    let lease = station.claim_lease(&mut local).unwrap();
    let renewed = Grant {
        expires: g.expires + 1_000_000_000,
        ..g.clone()
    };
    assert!(ctl.renew(now_ns(), &renewed));
    lease.renew(now_ns(), &sdk_grant(&renewed)).unwrap();
    assert!(!ctl.renew(now_ns(), &renewed));
    let mut tx = station.open_scheduled_send().unwrap();
    let mut events = station.open_events().unwrap();
    let pump = tokio::spawn(route.run());
    let owner = tokio::spawn(run_owner(station));
    let now = now_ns();
    submit(
        &mut tx,
        now,
        now + 190_000_000,
        g.downlink,
        0,
        true,
        &[0.25; 480],
    )
    .unwrap();
    let mut out = [0.; 960];
    let read = timeout(Duration::from_secs(1), async {
        loop {
            if let Some(r) = endpoint.egress.read_span(&mut out) {
                break r;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        (read.frames, read.span.source_start, read.span.generation),
        (480, g.downlink, 42)
    );
    assert_eq!(&out[..480], &[0.25; 480]);
    assert!(endpoint.clock.now_ns() - read.span.born_ns.unwrap() >= 10_000_000);
    let now = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(now + 100_000_000);
    assert_eq!(endpoint.ingress.write(&[0.375; 960], 1, 8, now), 960);
    let (frame, start) = timeout(Duration::from_secs(1), async {
        let mut event = None;
        loop {
            event = event.or_else(|| events.receive(now_ns()).unwrap());
            if let Some(block) = receive_audio(&mut local) {
                break (block, event.or_else(|| events.receive(now_ns()).unwrap()));
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(frame.position, g.uplink + 8);
    assert_eq!(frame.samples(), &[0.375; 960]);
    assert_eq!(start.unwrap().kind, EventKind::RemoteKey(true));
    endpoint.ingress.suspend_samples();
    let mut wire = [0; HardRelease::LEN];
    assert!(
        timeout(Duration::from_millis(5), peer.readable())
            .await
            .is_err()
    );
    assert!(events.receive(now_ns()).unwrap().is_none());
    ctl.mute(true);
    assert_eq!(endpoint.ingress.write(&[0.1; 960], 1, 968, now), 0);
    timeout(Duration::from_secs(1), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        HardRelease::decode(wire),
        Some(HardRelease {
            serial: 1,
            key_floor: start.unwrap().token,
            pcm_floor: frame.position + frame.samples().len() as u64,
        })
    );
    assert!(events.receive(now_ns()).unwrap().is_none());
    ctl.mute(false);
    assert_eq!(endpoint.ingress.write(&[0.1; 960], 1, 968, now), 0);
    drop(peer);
    timeout(Duration::from_secs(1), pump)
        .await
        .unwrap()
        .unwrap();
    assert!(closed.load(Ordering::Acquire));
    assert!(!endpoint.admitted());
    assert!(!ctl.renew(
        now_ns(),
        &Grant {
            expires: renewed.expires + 1,
            ..g
        }
    ));
    assert!(receive_audio(&mut local).is_none());
    owner.abort();
}

#[tokio::test]
async fn receive_only_cannot_return_audio_and_a_non_native_grant_is_rejected() {
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant();
    assert!(
        AudioRoute::accept(
            &b,
            Grant {
                rate: 8000,
                ..g.clone()
            },
            Direction::ReceiveOnly,
            Arc::default(),
            None,
        )
        .is_err()
    );
    // Complete the real descriptor transfer. A missing descriptor would
    // fail before the route checks the admission and negotiated rate.
    for (rate, closed) in [(8000, false), (48_000, true)] {
        let candidate = Grant { rate, ..g.clone() };
        let _offer = candidate.offer(&a).unwrap();
        let refused = AudioRoute::accept(
            &b,
            candidate,
            Direction::ReceiveOnly,
            Arc::new(AtomicBool::new(closed)),
            None,
        );
        assert!(matches!(refused, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
    }
    let offer = g.offer(&a).unwrap();
    let (route, mut endpoint, ctl) =
        AudioRoute::accept(&b, g, Direction::ReceiveOnly, Arc::default(), None).unwrap();
    ctl.mute(false);
    assert!(endpoint.ingress.rx_muted());
    let (station, mut local) = offer.confirm().unwrap();
    let task = tokio::spawn(route.run());
    let peer = tokio::spawn(run_owner(station));
    let now = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(now + 100_000_000);
    assert_eq!(endpoint.ingress.write(&[0.5; 480], 1, 0, now), 0);
    sleep(Duration::from_millis(15)).await;
    assert!(receive_audio(&mut local).is_none());
    drop(endpoint);
    timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    peer.abort();
}

#[tokio::test]
async fn expired_reset_marker_cannot_join_two_half_frames() {
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&a).unwrap();
    let (route, mut endpoint, _ctl) =
        AudioRoute::accept(&b, g.clone(), Direction::ReceiveOnly, Arc::default(), None).unwrap();
    let (mut station, _local) = offer.confirm().unwrap();
    let mut tx = station.open_scheduled_send().unwrap();
    let now = now_ns();
    let end = now + MAX_AGE;
    let pos = g.downlink;
    submit(&mut tx, now, end, pos, 0, false, &[0.1; 240]).unwrap();
    submit(&mut tx, now, now + 1, pos + 240, 5, true, &[]).unwrap();
    // The writer retires the expired submission before the peer sees it.
    sleep(Duration::from_millis(2)).await;
    let task = tokio::spawn(route.run());
    let owner = tokio::spawn(run_owner(station));
    let spans = timeout(Duration::from_secs(1), async {
        let mut spans = Vec::new();
        while spans.len() < 5 {
            let mut pcm = [0.; 240];
            if let Some(read) = endpoint.egress.read_span(&mut pcm) {
                assert_eq!(read.frames, 240);
                spans.push((read.span.stream, read.span.burst));
                let i = spans.len();
                if i == 4 {
                    // An empty boundary consumes a token without advancing
                    // the sample cursor. The next span starts a new burst.
                    assert_eq!(
                        submit(&mut tx, now_ns(), end, pos + 960, 20, false, &[]).unwrap(),
                        6
                    );
                }
                if i < 5 {
                    submit(
                        &mut tx,
                        now_ns(),
                        end,
                        pos + 240 * i as u64,
                        (5 * i) as u32,
                        i == 3,
                        &[0.25; 240],
                    )
                    .unwrap();
                }
            }
            sleep(Duration::from_millis(1)).await;
        }
        spans
    })
    .await
    .unwrap();
    assert_ne!(spans[0].0, 0);
    assert_ne!(spans[0].0, spans[1].0);
    assert_eq!(spans[1].1, 3);
    assert_eq!(spans[1], spans[2]);
    assert_ne!(spans[2].0, spans[3].0);
    assert_ne!(spans[3].0, spans[4].0);
    assert_eq!(spans[4].1, 7);
    drop(endpoint);
    timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
    owner.abort();
}

fn transceiver() -> (AudioRoute, Endpoint, Pump, Audio, ReleaseStream) {
    let (a, b) = UnixStream::pair().unwrap();
    let g = grant();
    let offer = g.offer(&a).unwrap();
    let (peer, release) = ReleaseStream::pair().unwrap();
    let (route, endpoint, _) =
        AudioRoute::accept(&b, g, Direction::Transceive, Arc::default(), Some(release)).unwrap();
    let (station, local) = offer.confirm().unwrap();
    (route, endpoint, station, local, peer)
}

#[tokio::test]
async fn a_lost_descriptor_retires_the_pump_even_before_the_endpoint_is_dropped() {
    let (AudioRoute { worker, mut pipe }, endpoint, _station, _local, _peer) = transceiver();
    let closed = pipe.closed.clone();
    drop(worker);
    timeout(Duration::from_secs(1), pipe.pump()).await.unwrap();
    assert!(!pipe.up.active(now_ns()));
    drop(pipe);
    assert!(!endpoint.admitted());
    assert!(closed.load(Ordering::Acquire));
}

#[tokio::test]
async fn a_broken_release_path_closes_admission_even_with_healthy_pcm() {
    let (route, endpoint, _station, _local, peer) = transceiver();
    let peer = peer.into_std().unwrap();
    peer.shutdown(std::net::Shutdown::Read).unwrap();
    endpoint.ingress.revoke();
    let closed = route.pipe.closed.clone();
    timeout(Duration::from_secs(1), route.run()).await.unwrap();
    assert!(closed.load(Ordering::Acquire));
    assert!(!endpoint.admitted());
}

#[tokio::test]
async fn pcm_must_have_a_representable_exclusive_release_floor() {
    let (mut route, mut endpoint, _station, _local, _peer) = transceiver();
    let now = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(now + TALK_WINDOW);
    let start = u64::MAX - route.pipe.grant.uplink - 47;
    assert_eq!(endpoint.ingress.write(&[0.25; 48], 1, start, now), 48);
    timeout(Duration::from_secs(1), route.pipe.pump())
        .await
        .unwrap();
    assert_eq!((route.pipe.key_serial, route.pipe.pcm_floor), (0, 0));
}

#[tokio::test]
async fn revoked_and_unclocked_samples_cannot_key_a_new_talk_or_move_its_position() {
    let (mut route, endpoint, _station, _local, _peer) = transceiver();
    let now = endpoint.clock.now_ns();
    let deadline = now + 1_000_000_000;
    endpoint.ingress.set_deadline(deadline);
    let original = endpoint.ingress.receive_epoch();
    endpoint.ingress.revoke();
    endpoint.ingress.set_deadline(deadline);
    let current = endpoint.ingress.receive_epoch();
    assert_ne!(current, original);

    // Model the decoder's queue directly to include a missing source timestamp.
    let (mut decoded, reader) = LinkAudioQueue::new(480, 8).unwrap().into_endpoints();
    route.pipe.decoded = reader;
    for (stream, born_ns, source_start) in [
        (original, Some(now), 0),
        (current, None, 48),
        (current, Some(deadline), 48), // Arrival is in the future.
        (current, Some(now), 96),
        (current, Some(now), 96),            // duplicate source position
        (current, Some(now), u64::MAX - 48), // overflow adding the uplink origin
    ] {
        let span = AudioSpan {
            generation: 42,
            stream,
            source_start,
            born_ns,
            burst: deadline,
        };
        assert_eq!(decoded.write(span, &[0.25; 48]), 0);
    }
    // Only the fresh span can key. Overflow stops the pump without wrapping.
    timeout(Duration::from_secs(1), route.pipe.pump())
        .await
        .unwrap();
    assert!(route.pipe.decoded.peek_span().is_none());
    assert_eq!(route.pipe.key_serial, 1);
    assert_eq!(route.pipe.pcm_floor, route.pipe.grant.uplink + 96 + 48);
}

#[tokio::test]
async fn muted_buffered_audio_is_drained_without_keying() {
    check_buffered_audio(|route, _| route.pipe.control.mute(true), 1).await;
}

#[tokio::test]
async fn sample_suspension_discards_queued_pcm_without_a_hard_release() {
    check_buffered_audio(|_, endpoint| endpoint.ingress.suspend_samples(), 0).await;
}

async fn check_buffered_audio(stop: impl FnOnce(&AudioRoute, &Endpoint), releases: u64) {
    let (mut route, mut endpoint, _station, _local, _peer) = transceiver();
    let now = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(now + TALK_WINDOW);
    assert_eq!(endpoint.ingress.write(&[0.25; 480], 1, 0, now), 480);
    stop(&route, &endpoint);
    // The live pump must keep accepting future turns after intake closes.
    tokio::select! {
        biased;
        _ = route.pipe.pump() => panic!("closing intake must not retire the attachment"),
        _ = sleep(Duration::from_millis(20)) => {}
    }
    assert!(route.pipe.decoded.peek_span().is_none());
    assert_eq!(route.pipe.key_serial, 0);
    assert_eq!(route.pipe.pcm_floor, 0);
    assert_eq!(route.pipe.hard_stop, releases);
}

#[tokio::test]
async fn a_second_release_cannot_be_overtaken_by_new_pcm() {
    let (mut route, mut endpoint, _station, _local, mut peer) = transceiver();
    // Block the first release on the real Unix send queue.
    // The peer will remove exactly this padding before reading either record.
    let tx = route.pipe.release.as_ref().unwrap();
    tx.writable().await.unwrap();
    let mut queued = 0;
    loop {
        match tx.try_write(&[0; 4096]) {
            Ok(0) => panic!("release stream closed"),
            Ok(n) => queued += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => panic!("{e}"),
        }
    }
    assert!(queued > 0);
    let mut padding = vec![0; queued];
    peer.readable().await.unwrap();
    endpoint.ingress.revoke();
    let selected = tokio::sync::Notify::new();
    let pump = route.pipe.pump_from(
        |down, now| {
            selected.notify_one();
            down.receive(now)
        },
        Audio::publish_received,
    );
    let station = async {
        selected.notified().await;
        // No release bytes may follow the padding. Both futures run on this
        // task, so the writer cannot resume until we yield after revoke #2.
        let mut left = &mut padding[..];
        while !left.is_empty() {
            let n = peer.try_read(left).unwrap();
            assert!(n > 0);
            left = &mut left[n..];
        }
        assert_eq!(
            peer.try_read(&mut [0]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        endpoint.ingress.revoke();
        let local = endpoint.clock.now_ns();
        endpoint.ingress.set_deadline(local + TALK_WINDOW);
        for start in [0, 48] {
            assert_eq!(endpoint.ingress.write(&[0.25; 48], 1, start, local), 48);
        }
        for serial in [1, 2] {
            let mut wire = [0; HardRelease::LEN];
            peer.read_exact(&mut wire).await.unwrap();
            assert_eq!(
                HardRelease::decode(wire),
                Some(HardRelease {
                    serial,
                    key_floor: 0,
                    pcm_floor: 0,
                })
            );
        }
    };
    tokio::select! {
        biased;
        _ = pump => panic!("the attachment retired during release"),
        _ = station => {},
        _ = sleep(Duration::from_secs(1)) => panic!("release stalled"),
    }
    // The first span could have overtaken release #2. Only the next may key.
    assert!(route.pipe.decoded.peek_span().is_none());
    assert_eq!(route.pipe.key_serial, 1);
    assert_eq!(route.pipe.pcm_floor, route.pipe.grant.uplink + 96);
}

#[tokio::test]
async fn full_event_queue_and_exhausted_tokens_never_extend_a_key() {
    let (mut route, mut endpoint, _station, _local, mut peer) = transceiver();
    let now = now_ns();
    // Keep the worker idle to apply real backpressure on its bounded event queue.
    let pipe = &mut route.pipe;
    assert!((0..64).any(|_| !pipe.signal(now, now + TALK_WINDOW)));
    let previous = pipe.key_serial;
    endpoint.ingress.revoke();
    let local = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(local + 1_000_000_000);
    assert_eq!(endpoint.ingress.write(&[0.25; 48], 1, 0, local), 48);
    // Stop on a position that cannot be represented after adding the grant origin.
    assert_eq!(
        endpoint.ingress.write(&[0.5; 48], 1, u64::MAX - 48, local),
        48
    );
    timeout(Duration::from_secs(1), pipe.pump()).await.unwrap();
    // An explicit release remains deliverable even when key events cannot be queued.
    let mut wire = [0; HardRelease::LEN];
    timeout(Duration::from_secs(1), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        HardRelease::decode(wire),
        Some(HardRelease {
            serial: 1,
            key_floor: previous,
            pcm_floor: 0,
        })
    );
    assert_eq!(pipe.key_serial, previous + 1);
    pipe.key_serial = u64::MAX;
    assert!(!pipe.signal(now_ns(), pipe.grant.expires));
    assert_eq!(pipe.key_serial, u64::MAX);
}

#[tokio::test]
async fn publication_rejection_preserves_the_route_but_an_error_retires_it() {
    let (mut route, mut endpoint, _station, _local, mut peer) = transceiver();
    let control = route.pipe.control.clone();
    let closed = route.pipe.closed.clone();
    let grant = route.pipe.grant.clone();
    let start = endpoint.clock.now_ns();
    endpoint.ingress.set_deadline(start + TALK_WINDOW);
    for position in [0, 48, 96, 144] {
        assert_eq!(endpoint.ingress.write(&[0.25; 48], 1, position, start), 48);
    }
    let mut attempts = 0;
    timeout(
        Duration::from_secs(1),
        route.pipe.pump_from(
            ScheduledReceive::receive,
            |audio, now, position, expires, original, pcm| {
                assert_eq!(position, grant.uplink + attempts * 48);
                assert!(original <= now && now < expires);
                assert_eq!(pcm, &[0.25; 48]);
                attempts += 1;
                match attempts {
                    1 => Ok(false),
                    2 => audio.publish_received(now, position, expires, original, pcm),
                    // Model a provider fault at the SDK boundary with valid PCM.
                    3 => Err(io::ErrorKind::InvalidInput.into()),
                    _ => panic!("publication continued after an error"),
                }
            },
        ),
    )
    .await
    .unwrap();
    assert_eq!(attempts, 3);
    assert_eq!(route.pipe.key_serial, 1);
    assert_eq!(route.pipe.pcm_floor, grant.uplink + 96);
    assert_eq!(
        route.pipe.decoded.peek_span().unwrap().span.source_start,
        144
    );
    drop(route);
    assert!(closed.load(Ordering::Acquire));
    assert!(!endpoint.admitted());
    assert_eq!(endpoint.ingress.gate.until.load(Ordering::Acquire), 0);
    let next = Grant {
        expires: grant.expires + 1_000_000_000,
        ..grant
    };
    assert!(!control.renew(now_ns(), &next));
    assert_eq!(
        timeout(Duration::from_secs(1), peer.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn malformed_provider_receive_retires_an_otherwise_live_route() {
    let (
        AudioRoute {
            worker: _worker,
            mut pipe,
        },
        endpoint,
        _station,
        _local,
        _peer,
    ) = transceiver();
    let closed = pipe.closed.clone();
    let mut reads = 0;
    assert!(pipe.up.active(now_ns()));
    timeout(
        Duration::from_secs(1),
        pipe.pump_from(
            |_, _| {
                reads += 1;
                Err(io::ErrorKind::InvalidData.into())
            },
            Audio::publish_received,
        ),
    )
    .await
    .unwrap();
    assert_eq!(reads, 1);
    drop(pipe);
    assert!(!endpoint.admitted());
    assert!(closed.load(Ordering::Acquire));
}
