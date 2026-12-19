use super::*;
use crate::webrtc;
use rptadv_station_ipc::service_uid;
use serde_json::{Value, json};
use std::os::unix::net::UnixStream;
use std::thread;
use tokio::time::{sleep, timeout};

fn fixture(uid: u32) -> (tokio::net::UnixStream, thread::JoinHandle<io::Result<()>>) {
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    let join = thread::spawn(move || run(b, uid));
    (tokio::net::UnixStream::from_std(a).unwrap(), join)
}
async fn call(ch: &mut Control, msg: Value) -> Value {
    ch.send(&msg).await.unwrap();
    timeout(Duration::from_secs(2), ch.receive())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn reject_a_different_station_uid_before_reading_version() {
    let (sock, thread) = fixture(service_uid().wrapping_add(1));
    assert!(Control::connect(sock, service_uid(), None).await.is_err());
    assert_eq!(
        thread.join().unwrap().unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[tokio::test]
async fn station_channel_keeps_exact_identity_revocation_and_trickle_state() {
    let (sock, worker) = fixture(service_uid());
    let mut ch = Control::connect(sock, service_uid(), None).await.unwrap();
    let station = Id::from_u128(1);
    let port = Id::from_u128(2);
    let principal = Id::from_u128(3);
    let live =
        json!({"status_ready":true,"active_revision":"current","owners":{port.to_string():7}});
    let hello = call(
        &mut ch,
        json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":station,"active":live}),
    )
    .await;
    assert_ne!(
        hello["worker"].as_str().unwrap().parse::<Id>().unwrap(),
        station
    );
    let mut browser = webrtc::transport(Instant::now());
    let mut change = browser.sdp_api();
    change.add_media(
        webrtc::MediaKind::Audio,
        webrtc::Direction::RecvOnly,
        None,
        None,
        None,
    );
    change.add_channel("control".into());
    let (sdp, _) = change.apply().unwrap();
    let mut offer = json!({"offer":{"principal":principal,"port":port,"listen":false,"ptt":false,
        "direction":"receive_only","sdp":sdp.to_sdp_string()}});
    assert_eq!(
        call(&mut ch, offer.clone()).await,
        json!({"fault":"forbidden"})
    );
    offer["offer"]["listen"] = json!(true);
    let opened = call(&mut ch, offer.clone()).await;
    let key = &opened["session"]["key"];
    assert_eq!(key["port"], port.to_string());
    assert_eq!(key["ice_generation"], 1);
    assert_eq!(opened["session"]["phase"], "pending");
    let request = |who| json!({"get":{"principal":who,"port":port,"session":key["session"]}});
    assert_eq!(
        call(&mut ch, request(station)).await,
        json!({"fault":"forbidden"})
    );
    timeout(Duration::from_secs(3), async {
        loop {
            let state = call(&mut ch, request(principal)).await;
            if let Some(answer) = state["session"]["answer"].as_str() {
                webrtc::SdpAnswer::from_sdp_string(answer).unwrap();
                assert_eq!(state["session"]["binding"], opened["session"]["binding"]);
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let candidates = call(
        &mut ch,
        json!({"candidates":{"principal":principal,"port":port,"session":key["session"]}}),
    )
    .await;
    assert_eq!(candidates["candidates"]["key"], *key);
    let list = candidates["candidates"]["items"].as_array().unwrap();
    assert!(list[0].as_str().unwrap().starts_with("candidate:"));
    assert!(list.last().unwrap().is_null());
    assert_eq!(
        call(&mut ch, json!({"refresh":{"active":live}})).await,
        json!({"ok":true})
    );
    let renewed = call(
        &mut ch,
        json!({"renew":{"principal":principal,"key":key,"listen":true,"ptt":false}}),
    )
    .await;
    assert_eq!(renewed["session"]["key"], *key);
    let submitted = call(
        &mut ch,
        json!({"candidate":{"principal":principal,"key":key,"sequence":0,"contents":null}}),
    )
    .await;
    assert_eq!(submitted, candidates);
    assert_eq!(
        call(&mut ch, request(Id::nil())).await,
        json!({"fault":"forbidden"})
    );
    let mut stale = key.clone();
    stale["ice_generation"] = json!(2);
    assert_eq!(
        call(
            &mut ch,
            json!({"close":{"key":stale,"principal":principal}})
        )
        .await,
        json!({"fault":"conflict"})
    );
    assert_eq!(
        call(
            &mut ch,
            json!({"revalidate":{"principal":principal,"port":port,"listen":false,"ptt":false}})
        )
        .await,
        json!({"ok":true})
    );
    let closed = call(&mut ch, request(principal)).await;
    assert_eq!(closed["session"]["phase"], "closed");
    let reopen = call(&mut ch, offer.clone()).await;
    let again = &reopen["session"]["key"];
    let deleted = call(
        &mut ch,
        json!({"close":{"key":again,"principal":principal}}),
    )
    .await;
    assert_eq!(deleted["session"]["phase"], "closed");
    let restart=call(&mut ch,json!({"restart":{"principal":principal,"key":again,"listen":true,"ptt":false,"sdp":sdp.to_sdp_string()}})).await;
    assert_eq!(restart, json!({"fault":"gone"}));
    assert!(closed["session"]["answer"].is_null());
    assert_eq!(call(&mut ch, json!({"stop":{}})).await, json!({"ok":true}));
    worker.join().unwrap().unwrap();
}

#[tokio::test]
async fn duplicated_grant_members_close_only_the_private_channel() {
    let (sock, worker) = fixture(service_uid());
    let mut ch = Control::connect(sock, service_uid(), None).await.unwrap();
    ch.send_bytes(br#"{"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":"00000000-0000-4000-8000-000000000111","active":{"status_ready":true,"active_revision":"a","owners":{"00000000-0000-4000-8000-000000000001":4,"00000000-0000-4000-8000-000000000001":5}}}"#).await.unwrap();
    assert!(ch.receive().await.is_err());
    assert!(worker.join().unwrap().is_err());
}

fn grant_value(g: &crate::control::Grant) -> Value {
    json!({"station":g.station,"worker":g.worker,"endpoint":g.endpoint,
        "generation":g.generation,"expires":g.expires,"rate":g.rate,"downlink":g.downlink,"uplink":g.uplink})
}

async fn pending_install(
    wait: Duration,
    release: bool,
) -> (
    Control,
    thread::JoinHandle<io::Result<()>>,
    crate::control::Grant,
) {
    let (sock, worker) = fixture(service_uid());
    let mut ch = Control::connect(sock, service_uid(), None).await.unwrap();
    let station = Id::from_u128(1);
    let port = Id::from_u128(2);
    let active =
        json!({"status_ready":true,"active_revision":"current","owners":{port.to_string():7}});
    let hello = call(&mut ch, json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":station,"active":active})).await;
    let key = WorkKey {
        port,
        session: Id::from_u128(4),
        ice_generation: 2,
    };
    let grant = crate::control::Grant {
        station,
        worker: hello["worker"].as_str().unwrap().parse().unwrap(),
        endpoint: Id::from_u128(5),
        generation: 6,
        rate: 48000,
        downlink: 4,
        uplink: 11,
        expires: crate::test_pcm::now_ns() + 4_000_000_000,
    };
    sleep(wait).await;
    ch.send(
        &json!({"install":{"key":key,"grant":grant_value(&grant),"muted":false,"release":release}}),
    )
    .await
    .unwrap();
    (ch, worker, grant)
}

#[tokio::test]
async fn descriptor_wait_cannot_restart_the_exchange_budget() {
    let (mut ch, worker, _grant) = pending_install(Duration::from_millis(1200), false).await;
    // No marker yet. An independent descriptor timeout would give this
    // connection 3.2 seconds even though the station has stopped.
    let closed = timeout(Duration::from_millis(1500), ch.receive()).await;
    assert!(matches!(closed, Ok(Err(_))));
    assert_eq!(
        worker.join().unwrap().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
}

#[tokio::test]
async fn a_stalled_reply_cannot_restart_the_exchange_budget() {
    use std::io::Write;
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    let mut fill = b.try_clone().unwrap();
    let worker = thread::spawn(move || run(b, service_uid()));
    let mut ch = Control::connect(
        tokio::net::UnixStream::from_std(a).unwrap(),
        service_uid(),
        None,
    )
    .await
    .unwrap();
    let _hello=call(&mut ch,json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":Id::from_u128(1),"active":{"status_ready":false,"active_revision":null,"owners":{}}})).await;
    // Fill the worker's send queue without reading the response.
    while fill.write(&[0u8; 4096]).is_ok() {}
    sleep(Duration::from_millis(1200)).await;
    ch.send(&json!({"routes":{}})).await.unwrap();
    timeout(Duration::from_millis(1500), async {
        while !worker.is_finished() {
            sleep(Duration::from_millis(20)).await
        }
    })
    .await
    .unwrap();
    assert_eq!(
        worker.join().unwrap().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
}

#[tokio::test]
async fn late_descriptor_is_consumed_before_next_frame() {
    use std::os::fd::AsFd;
    let (mut ch, worker, grant) = pending_install(Duration::ZERO, true).await;
    let (_peer, release) = UnixStream::pair().unwrap();
    crate::transport::load_pcm_sdk()
        .unwrap()
        .require_release_sideband()
        .unwrap()
        .offer(ch.as_ref().as_fd(), release.as_fd())
        .unwrap();
    let _pending = grant.offer(ch.as_ref()).unwrap();
    assert_eq!(ch.receive().await.unwrap(), json!({"fault":"gone"}));
    let key = WorkKey {
        port: Id::from_u128(2),
        session: Id::from_u128(4),
        ice_generation: 2,
    };
    for req in [
        json!({"extend":{"key":key,"grant":grant_value(&grant)}}),
        json!({"mute":{"key":key,"endpoint":grant.endpoint,"muted":true}}),
        json!({"reject":{"key":key}}),
    ] {
        assert_eq!(call(&mut ch, req).await, json!({"fault":"gone"}))
    }
    assert_eq!(
        call(&mut ch, json!({"routes":{}})).await,
        json!({"routes":[]})
    );
    assert_eq!(call(&mut ch, json!({"stop":{}})).await, json!({"ok":true}));
    worker.join().unwrap().unwrap();
}

#[tokio::test]
async fn silent_station_never_holds_a_worker_open() {
    let (sock, worker) = fixture(service_uid());
    let mut ch = Control::connect(sock, service_uid(), None).await.unwrap();
    let hello=call(&mut ch,json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":Id::from_u128(1),"active":{"status_ready":false,"active_revision":null,"owners":{}}})).await;
    assert!(hello["worker"].is_string());
    assert!(
        timeout(EXCHANGE + Duration::from_secs(2), ch.receive())
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        worker.join().unwrap().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
}

#[test]
fn private_field_must_be_exactly_one_json_string() {
    assert!(decode_secret_json_string(b"false").is_err());
    assert!(decode_secret_json_string(br#""text"0"#).is_err());
}

#[tokio::test]
async fn reject_a_missing_station_identity_before_starting_media() {
    let (sock, worker) = fixture(service_uid());
    let mut ch = Control::connect(sock, service_uid(), None).await.unwrap();
    ch.send(&json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":Id::nil(),"active":{"status_ready":false,"active_revision":null,"owners":{}}})).await.unwrap();
    assert!(ch.receive().await.is_err());
    assert_eq!(
        worker.join().unwrap().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}
