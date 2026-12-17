//! Real process, private station control and browser PCM on loopback.
use rpt_advanced_webrtc_gateway::webrtc::{
    self, ChannelConfig, Direction, Event, MediaKind, Reliability, SdpAnswer, UdpDriver,
};
use rptadv_gateway_media_sdk::{PcmGrant, Sdk, Span};
use rptadv_station_ipc::{Channel, service_uid};
use serde_json::{Value, json};
use std::{
    fs,
    os::{
        fd::{AsFd, OwnedFd},
        unix::net::UnixStream,
    },
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::{
    net::UdpSocket,
    time::{sleep, timeout},
};
use uuid::Uuid as Id;

type Station = Channel<2097152>;
struct Gateway(Child);
impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn account() -> String {
    let users = fs::read_to_string("/etc/passwd").unwrap();
    users
        .lines()
        .find_map(|row| {
            let mut fields = row.split(':');
            let name = fields.next()?;
            (fields.nth(1)?.parse::<u32>().ok()? == service_uid()).then_some(name)
        })
        .unwrap()
        .to_owned()
}
fn binary() -> std::ffi::OsString {
    std::env::var_os("WEBRTC_WORKER_UNDER_TEST")
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_rpt-advanced-webrtc-gateway").into())
}

async fn start() -> (Gateway, Station, tokio::net::UnixDatagram) {
    use std::os::{
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixDatagram},
    };
    let notify = format!("rptadv-webrtc-{}", std::process::id());
    let datagram =
        UnixDatagram::bind_addr(&SocketAddr::from_abstract_name(notify.as_bytes()).unwrap())
            .unwrap();
    datagram.set_nonblocking(true).unwrap();
    let account = account();
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    let child = Gateway(
        Command::new(binary())
            .env("NOTIFY_SOCKET", format!("@{notify}"))
            .arg(account.as_str())
            .stdin(Stdio::from(OwnedFd::from(b)))
            .spawn()
            .unwrap(),
    );
    let station = Station::connect(
        tokio::net::UnixStream::from_std(a).unwrap(),
        service_uid(),
        None,
    )
    .await
    .unwrap();
    (
        child,
        station,
        tokio::net::UnixDatagram::from_std(datagram).unwrap(),
    )
}

async fn call(station: &mut Station, request: Value) -> Value {
    station.send(&request).await.unwrap();
    station.receive().await.unwrap()
}

async fn exercise(reject: bool) {
    // SAFETY: the fixture loads the same verified local provider as the worker.
    let sdk =
        unsafe { Sdk::load_verified(std::path::Path::new("librptadv_gateway_pcm.so.1")) }.unwrap();
    sdk.require_worker().unwrap();
    let now_ns = || sdk.now_ns();
    let (mut child, mut station, notifications) = start().await;
    let boot = Id::from_u128(1);
    let port = Id::from_u128(2);
    let principal = Id::from_u128(3);
    let active =
        json!({"status_ready":true,"active_revision":"current","owners":{port.to_string():7}});
    let hello = call(
        &mut station,
        json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":boot,"active":active}),
    )
    .await;
    assert_eq!(hello["bind"], "127.0.0.1");
    assert_eq!(hello.get("turn"), Some(&serde_json::Value::Null));
    let worker = hello["worker"].as_str().unwrap().parse::<Id>().unwrap();
    let mut browser = webrtc::transport(Instant::now());
    let mut change = browser.sdp_api();
    change.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
    for (label, ordered, reliability) in [
        ("control", true, Reliability::Reliable),
        (
            "timing",
            false,
            Reliability::MaxPacketLifetime { lifetime: 100 },
        ),
    ] {
        change.add_channel_with_config(ChannelConfig {
            label: label.to_owned(),
            protocol: webrtc::CHANNEL_PROTOCOL.into(),
            ordered,
            reliability,
            negotiated: None,
        });
    }
    let (sdp, pending) = change.apply().unwrap();
    let response=call(&mut station,json!({"offer":{"principal":principal,"port":port,"listen":true,"ptt":false,"direction":"receive_only","sdp":sdp.to_sdp_string()}})).await;
    let key = &response["session"]["key"];
    let session = &key["session"];
    let binding = &response["session"]["binding"];
    assert!(binding.is_string());
    let query = json!({"principal":principal,"port":port,"session":session});
    loop {
        let reply = call(&mut station, json!({"get":query})).await;
        if let Some(answer) = reply["session"]["answer"].as_str() {
            browser
                .sdp_api()
                .accept_answer(pending, SdpAnswer::from_sdp_string(answer).unwrap())
                .unwrap();
            break;
        }
        sleep(Duration::from_millis(3)).await;
    }
    let mut browser =
        UdpDriver::new(browser, UdpSocket::bind(("127.0.0.1", 0)).await.unwrap()).unwrap();
    let candidates = call(&mut station, json!({"candidates":query})).await;
    for entry in candidates["candidates"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
    {
        browser.add_remote_candidate(entry).unwrap();
    }
    for (sequence, contents) in [Some(browser.candidate()), None].into_iter().enumerate() {
        let answer=call(&mut station,json!({"candidate":{"principal":principal,"key":key,"sequence":sequence,"contents":contents}})).await;
        assert_eq!(answer["candidates"]["key"], *key);
    }
    let mut ticker = tokio::time::interval(Duration::from_millis(10));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let endpoint = Id::from_u128(4);
    let grant = PcmGrant {
        station: *boot.as_bytes(),
        worker: *worker.as_bytes(),
        endpoint: *endpoint.as_bytes(),
        generation: 5,
        downlink: 0,
        uplink: 0,
        rate: 48000,
        expires: now_ns() + 8_000_000_000,
    };
    let wire = json!({"station":boot,"worker":worker,"endpoint":endpoint,"generation":5,"downlink":0,"uplink":0,"rate":48000,"expires":grant.expires});
    let mut attached: Option<(_, rptadv_gateway_media_sdk::ScheduledSend, _, _)> = None;
    let mut ready = false;
    let mut anchor = None;
    let mut frames = 0;
    let mut measured = false;
    let mut pos = 0;
    let mut closed = false;
    loop {
        tokio::select! {
            event=browser.next_event()=>match event.unwrap(){
                Event::ChannelOpen(id,_)=>{browser.bind_channel(id,100).unwrap();}
                Event::ChannelData(data)=>{
                    let message=webrtc::channel::Control::decode(&data.data).unwrap();
                    if let webrtc::channel::Control::Anchor { reference }=message{
                        assert!(ready);
                        assert_eq!(reference.binding,binding.as_str().unwrap());
                        assert_ne!(reference.source_generation.0,0);
                        assert!(reference.source_sample.0<pos);
                        anchor=Some(reference);
                        continue;
                    }
                    assert_eq!(message,webrtc::channel::Control::Ready{binding:binding.as_str().unwrap().to_owned(),ice_generation:webrtc::channel::Coordinate(1)});
                    assert!(attached.is_some());
                    ready=true;
                }
                Event::RtpPacket(_)=>{frames+=1;}
                _=>{}
            },
            _=ticker.tick()=>{
                let result=call(&mut station,json!({"routes":{}})).await;
                let routes=result["routes"].as_array().unwrap();
                if closed{
                    if routes.is_empty(){break;}
                }else if let Some((_,audio,_,_))=&mut attached{
                    assert_eq!(routes.len(),1);
                    assert_eq!(routes[0]["endpoint"],endpoint.to_string());
                    if let Some(observation) = routes[0].get("observation") {
                        assert_eq!(observation["graph_generation"],grant.generation);
                        if observation["codec_input"].is_object() {
                            assert_eq!(observation["anchor"]["binding"],*binding);
                            assert_eq!(observation["codec_input"]["graph_generation"],grant.generation);
                            measured=true;
                        }
                    }
                    let now=now_ns();
                    match audio.submit(now, Span { position: pos, expires: now+200_000_000, timestamp_ms: (pos/48) as u32, reset: pos==0, samples: &[0.15;480] }) {
                        Ok(Some(_)) => pos+=480,
                        Ok(None) => (),
                        Err(error) => panic!("station PCM submission failed: {error}"),
                    }
                    if frames>=3 && ready && anchor.is_some() && measured{
                        let state=call(&mut station,json!({"get":query})).await;
                        if state["session"]["phase"]=="pending" {continue;}
                        assert_eq!(state["session"]["phase"],"active");
                        let request=if reject{json!({"reject":{"key":key}})}
                                    else {json!({"revalidate":{"port":port,"principal":principal,"listen":false,"ptt":false}})};
                        let reply=call(&mut station,request).await;
                        assert_eq!(reply,json!({"ok":true}));
                        closed=true;
                    }
                }else if let Some(route)=routes.first(){
                    assert_eq!(route["key"],*key);
                    assert_eq!(route["binding"],*binding);
                    assert_eq!(route["station_generation"],7);
                    assert_eq!(route["direction"],"receive_only");
                    assert!(route["endpoint"].is_null());
                    // A same-peer but invalid grant must not tear down the station channel.
                    let refused = PcmGrant { endpoint: [0;16], ..grant };
                    let mut rejected_wire = wire.clone();
                    rejected_wire["endpoint"] = json!(Id::nil());
                    station.send(&json!({"install":{"key":key,"grant":rejected_wire,"muted":false}})).await.unwrap();
                    let rejected_offer = sdk.offer(station.as_ref().as_fd(), &refused).unwrap();
                    assert_eq!(station.receive().await.unwrap(),json!({"fault":"gone"}));
                    assert!(rejected_offer.confirm().is_err());
                    station.send(&json!({"install":{"key":key,"grant":wire,"muted":false}})).await.unwrap();
                    let offer=sdk.offer(station.as_ref().as_fd(), &grant).unwrap();
                    assert_eq!(station.receive().await.unwrap(),json!({"ok":true}));
                    let mut renewal=wire.clone();
                    renewal["expires"]=json!(grant.expires+1_000_000_000);
                    assert_eq!(call(&mut station,json!({"extend":{"key":key,"grant":renewal}})).await,json!({"ok":true}));
                    for muted in [true,false]{
                        assert_eq!(call(&mut station,json!({"mute":{"key":key,"endpoint":endpoint,"muted":muted}})).await,json!({"ok":true}));
                    }
                    let (mut pipe,local)=offer.confirm().unwrap();
                    let audio=pipe.open_scheduled_send().unwrap();
                    let events=pipe.open_events().unwrap();
                    let clock = sdk.clone();
                    let owner = tokio::spawn(async move {
                        loop {
                            if let Err(error) = pipe.turn(clock.now_ns()) { break error; }
                            sleep(Duration::from_millis(1)).await;
                        }
                    });
                    attached=Some((owner,audio,events,local));
                }
            }
        }
    }
    assert!(ready && frames >= 3 && anchor.is_some() && measured);
    let mut notification = [0; 64];
    let n = timeout(
        Duration::from_millis(500),
        notifications.recv(&mut notification),
    )
    .await
    .expect("worker readiness")
    .unwrap();
    assert_eq!(&notification[..n], b"READY=1\nWATCHDOG=1");
    timeout(Duration::from_secs(1), async {
        loop {
            let status = call(&mut station, json!({"get":query})).await;
            if status["session"]["phase"] == "closed" {
                break;
            }
            assert!(reject && status["session"]["phase"] == "active");
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let (pump, _sender, _events, local) = attached.unwrap();
    let ended = timeout(Duration::from_secs(1), pump)
        .await
        .unwrap()
        .unwrap();
    // The shared pump normalizes terminal socket outcomes to ConnectionAborted.
    assert_eq!(ended.kind(), std::io::ErrorKind::ConnectionAborted);
    assert!(!local.active(now_ns()));
    assert_eq!(
        call(&mut station, json!({"stop":{}})).await,
        json!({"ok":true})
    );
    while child.0.try_wait().unwrap().is_none() {
        sleep(Duration::from_millis(2)).await;
    }
    assert!(child.0.wait().unwrap().success());
}

#[tokio::test]
async fn browser_reaches_opus_only_over_an_admitted_station_descriptor() {
    for reject in [false, true] {
        timeout(Duration::from_secs(10), exercise(reject))
            .await
            .unwrap();
    }
}

#[test]
fn a_missing_station_or_obsolete_invocation_cannot_start_the_gateway() {
    let account = account();
    for args in [
        vec![],
        vec![account.as_str(), "127.0.0.1", "test-credential", "extra"],
        vec![account.as_str(), "127.0.0.1", "test-credential"],
    ] {
        let result = Command::new(binary())
            .args(args)
            .env_remove("CREDENTIALS_DIRECTORY")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty() && result.stderr.is_empty());
    }
}

#[tokio::test]
async fn a_live_worker_notifies_the_filesystem_watchdog_after_progress() {
    let path = std::env::temp_dir().join(format!("rtc-watchdog-{}.sock", std::process::id()));
    let monitor = tokio::net::UnixDatagram::bind(&path).unwrap();
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    let mut child = Gateway(
        Command::new(binary())
            .env("NOTIFY_SOCKET", &path)
            .arg(account().as_str())
            .stdin(Stdio::from(OwnedFd::from(b)))
            .spawn()
            .unwrap(),
    );
    let mut station = Station::connect(
        tokio::net::UnixStream::from_std(a).unwrap(),
        service_uid(),
        None,
    )
    .await
    .unwrap();
    let hello=call(&mut station,json!({"rtc":{"version":1,"bind":"127.0.0.1","turn":null},"station":Id::from_u128(1),"active":{"status_ready":false,"active_revision":null,"owners":{}}})).await;
    assert!(hello["worker"].is_string());
    let mut buf = [0; 64];
    for expected in [b"READY=1\nWATCHDOG=1".as_slice(), b"WATCHDOG=1"] {
        let n = timeout(Duration::from_secs(1), monitor.recv(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf[..n], expected);
        if expected == b"WATCHDOG=1" {
            break;
        }
        for _ in 0..4 {
            sleep(Duration::from_millis(265)).await;
            assert_eq!(
                call(&mut station, json!({"routes":{}})).await,
                json!({"routes":[]})
            );
        }
    }
    assert_eq!(
        call(&mut station, json!({"stop":{}})).await,
        json!({"ok":true})
    );
    assert!(child.0.wait().unwrap().success());
    fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn configured_bind_and_turn_reference_are_exact_and_bad_policies_fail_closed() {
    use std::{
        os::unix::fs::PermissionsExt,
        path::Path,
        time::{SystemTime, UNIX_EPOCH},
    };
    async fn try_policy(credentials: &Path, rtc: Value) -> Option<Value> {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        let mut child = Gateway(
            Command::new(binary())
                .env_remove("NOTIFY_SOCKET")
                .env("CREDENTIALS_DIRECTORY", credentials)
                .arg(account())
                .stdin(Stdio::from(OwnedFd::from(b)))
                .spawn()
                .unwrap(),
        );
        let mut channel = Station::connect(
            tokio::net::UnixStream::from_std(a).unwrap(),
            service_uid(),
            None,
        )
        .await
        .unwrap();
        channel
            .send(&json!({
                "station":Id::from_u128(11),"active":{"status_ready":false,"active_revision":null,"owners":{}},
                "rtc":rtc
            }))
            .await
            .unwrap();
        let reply = timeout(Duration::from_secs(2), channel.receive())
            .await
            .expect("bounded station reply")
            .ok();
        if reply.is_some() {
            assert_eq!(
                call(&mut channel, json!({"stop":{}})).await,
                json!({"ok":true})
            );
        }
        let status = child.0.wait().unwrap();
        assert_eq!(status.success(), reply.is_some());
        reply
    }
    let tag = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let credentials =
        std::env::temp_dir().join(format!("rptadv-rtc-policy-{}-{tag}", std::process::id()));
    fs::create_dir(&credentials).unwrap();
    fs::set_permissions(&credentials, fs::Permissions::from_mode(0o700)).unwrap();
    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Temp(credentials.clone());
    let expires = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 60;
    for (name, config) in [
        (
            "fixture",
            json!({"transport":"udp","server":"127.0.0.1:1","expires_unix":expires,"username":"test","password":"test"}),
        ),
        (
            "tls",
            json!({"transport":"tls","server":"127.0.0.1:1","expires_unix":expires,"username":"test","password":"test","tls_name":"localhost","tls_issuer":"fixture-ca"}),
        ),
    ] {
        let path = credentials.join(format!("rpt-advanced.turn.{name}"));
        fs::write(&path, config.to_string()).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    }
    // The worker confirms the configured address/reference but opens no peer audio.
    let reply = try_policy(
        &credentials,
        json!({"version":1,"bind":"192.0.2.10","turn":"fixture"}),
    )
    .await
    .unwrap();
    assert_eq!(reply["bind"], "192.0.2.10");
    assert_eq!(reply["turn"], "fixture");
    for policy in [
        json!({"version":2,"bind":"127.0.0.1","turn":null}),
        json!({"version":1,"bind":"0.0.0.0","turn":null}),
        json!({"version":1,"bind":"224.0.0.1","turn":null}),
        json!({"version":1,"bind":"192.0.2.10","turn":"missing"}),
        json!({"version":1,"bind":"192.0.2.10","turn":"tls"}),
    ] {
        assert!(try_policy(&credentials, policy).await.is_none());
    }
    let wrong_ca = credentials.join("rpt-advanced.tls.fixture-ca");
    fs::write(&wrong_ca, b"not a DER certificate").unwrap();
    fs::set_permissions(&wrong_ca, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(
        try_policy(
            &credentials,
            json!({"version":1,"bind":"192.0.2.10","turn":"tls"}),
        )
        .await
        .is_none()
    );
}
