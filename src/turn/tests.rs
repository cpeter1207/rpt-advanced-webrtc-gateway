use super::*;
use serde_json::{Value, json};
use std::{
    fs::{self, DirBuilder, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::Path,
    process::Command,
};
use tokio::net::TcpListener;

const CHILD: &str = "RPTADV_TEST_TURN_CREDENTIAL_CHILD";
const CASE: &str = "turn::tests::protected_turn_credentials_enforce_transport_and_expiry";

fn write_credential(directory: &Path, name: &str, value: &Value) {
    let mut file = OpenOptions::new()
        .mode(0o400)
        .write(true)
        .create_new(true)
        .open(directory.join(format!("rpt-advanced.turn.{name}")))
        .unwrap();
    file.write_all(value.to_string().as_bytes()).unwrap();
}

#[test]
fn protected_turn_credentials_enforce_transport_and_expiry() {
    if std::env::var_os(CHILD).is_none() {
        let directory = std::env::temp_dir().join(format!("rptadv-turn-{}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&directory).unwrap();
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                fs::remove_dir_all(&self.0).unwrap();
            }
        }
        let _cleanup = Cleanup(directory.clone());
        assert!(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--nocapture"])
                .env(CHILD, "1")
                .env("CREDENTIALS_DIRECTORY", directory)
                .status()
                .unwrap()
                .success()
        );
        return;
    }
    let directory = std::path::PathBuf::from(std::env::var_os("CREDENTIALS_DIRECTORY").unwrap());
    let until = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 60;
    let mut udp = json!({
        "server":"127.0.0.1:3478", "expires_unix":until, "transport":"udp",
        "username":"fixture-relay", "password":"fixture-turn-secret"
    });
    write_credential(&directory, "udp", &udp);
    let valid = TurnAccess::load("udp").unwrap();
    assert_eq!(valid.server, "127.0.0.1:3478".parse().unwrap());
    assert!(matches!(valid.transport, RelayTransport::Udp));
    assert!(valid.expires() > Instant::now());
    assert_eq!(valid.username.expose_bytes(), b"fixture-relay");
    assert_eq!(valid.password.expose_bytes(), b"fixture-turn-secret");

    for (name, key, value) in [
        ("expired", "expires_unix", json!(1)),
        ("zero-port", "server", json!("127.0.0.1:0")),
        ("unspecified", "server", json!("[::]:3478")),
        ("multicast", "server", json!("224.0.0.1:3478")),
        ("no-user", "username", json!("")),
        ("no-password", "password", json!("")),
        ("unexpected", "extra", json!(true)),
    ] {
        let mut credential = udp.clone();
        credential[key] = value;
        write_credential(&directory, name, &credential);
        assert!(TurnAccess::load(name).is_err(), "{name}");
    }
    write_credential(&directory, "non-object", &json!([]));
    assert!(TurnAccess::load("non-object").is_err());
    assert!(TurnAccess::load("missing").is_err());
    assert!(TurnAccess::load("bad id").is_err());

    udp["transport"] = json!("tcp");
    write_credential(&directory, "tcp", &udp);
    assert!(matches!(
        TurnAccess::load("tcp").unwrap().transport,
        RelayTransport::Tcp
    ));
    let ca = directory.join("rpt-advanced.tls.local");
    let generated = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-nodes",
            "-newkey",
            "ed25519",
            "-days",
            "1",
            "-subj",
            "/CN=turn.test",
            "-outform",
            "DER",
            "-keyout",
        ])
        .arg(directory.join("test-ca.key"))
        .arg("-out")
        .arg(&ca)
        .output()
        .unwrap();
    assert!(generated.status.success(), "test issuer generation failed");
    fs::set_permissions(&ca, fs::Permissions::from_mode(0o400)).unwrap();
    udp["transport"] = json!("tls");
    udp["tls_issuer"] = json!("local");
    udp["tls_name"] = json!("turn.test");
    write_credential(&directory, "tls", &udp);
    assert!(matches!(
        TurnAccess::load("tls").unwrap().transport,
        RelayTransport::Tls { .. }
    ));
    let mut stale_tls_fields = udp.clone();
    stale_tls_fields["transport"] = json!("tcp");
    write_credential(&directory, "tcp-with-tls-fields", &stale_tls_fields);
    assert!(TurnAccess::load("tcp-with-tls-fields").is_err());

    let mut incomplete_tls = udp.clone();
    assert!(
        incomplete_tls
            .as_object_mut()
            .unwrap()
            .remove("tls_name")
            .is_some()
    );
    write_credential(&directory, "tls-without-name", &incomplete_tls);
    assert!(TurnAccess::load("tls-without-name").is_err());

    udp["tls_issuer"] = json!("missing");
    write_credential(&directory, "tls-untrusted", &udp);
    assert!(TurnAccess::load("tls-untrusted").is_err());
}

#[tokio::test]
async fn a_failed_turn_attempt_retires_the_relay_only() {
    let direct = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    let binding = direct.local_addr().unwrap().ip();
    let mut driver = UdpDriver::new(crate::webrtc::transport(Instant::now()), direct).unwrap();
    let original = driver.candidate().to_owned();
    let relay = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    let mut access = TurnAccess {
        credential: "test".into(),
        server: relay.local_addr().unwrap(),
        transport: RelayTransport::Udp,
        username: SecretBytes::new(b"fixture".to_vec()),
        password: SecretBytes::new(b"fixture".to_vec()),
        expires: Instant::now() + Duration::from_secs(1),
    };
    let (result, observed) = tokio::join!(access.gather(&mut driver, binding), async {
        let mut bytes = [0; 256];
        tokio::time::timeout(Duration::from_secs(1), relay.recv_from(&mut bytes)).await
    });
    assert!(observed.unwrap().unwrap().0 > 0);
    assert!(result.is_err());
    assert!(access.gather(&mut driver, binding).await.is_err());

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    access.server = listener.local_addr().unwrap();
    access.transport = RelayTransport::Tcp;
    access.expires = Instant::now() + Duration::from_secs(1);
    let (result, accepted) = tokio::join!(access.gather(&mut driver, binding), async {
        tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .1
    });
    assert!(accepted.ip().is_loopback());
    assert!(result.is_err());
    assert!(driver.relay_candidate().is_none());
    assert_eq!(driver.candidate(), original);
}
