//! The real worker listener on loopback with a temporary CA: mutual TLS is
//! required, and the certificate CN is the machine's identity.

mod common;

use common::*;
use fleet_proto::*;
use fleet_server::ca;
use fleet_server::config::TlsConfig;
use fleet_server::net::{
    mtls_server_config, read_certs, read_key, serve_workers, WorkerSecurity, WORKER_PATH,
};
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::Message;

#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A worker-side TLS config trusting `ca`, with an optional client identity.
fn client_config(ca: &Path, identity: Option<&ca::Issued>) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for c in read_certs(ca).unwrap() {
        roots.add(c).unwrap();
    }
    let builder = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots);
    Arc::new(match identity {
        Some(id) => builder
            .with_client_auth_cert(read_certs(&id.cert).unwrap(), read_key(&id.key).unwrap())
            .unwrap(),
        None => builder.with_no_client_auth(),
    })
}

/// Dials the listener, says Hello as `hello_id`, and returns the first
/// protocol message, or the error that stopped the attempt. With TLS 1.3 a
/// rejected client certificate surfaces on the first read, not in `connect`.
async fn dial(
    addr: SocketAddr,
    cfg: Arc<ClientConfig>,
    path: &str,
    hello_id: &str,
) -> Result<ServerMsg, String> {
    let tcp = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("tcp: {e}"))?;
    let name = ServerName::try_from("127.0.0.1").unwrap();
    let tls = TlsConnector::from(cfg)
        .connect(name, tcp)
        .await
        .map_err(|e| format!("tls: {e}"))?;
    let url = format!("wss://127.0.0.1:{}{path}", addr.port());
    let (mut ws, _) = tokio_tungstenite::client_async(url, tls)
        .await
        .map_err(|e| format!("websocket: {e}"))?;
    let text = serde_json::to_string(&hello(hello_id, PROTO_VERSION)).unwrap();
    ws.send(Message::Text(text.into()))
        .await
        .map_err(|e| format!("send: {e}"))?;
    loop {
        match tokio::time::timeout(WAIT, ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                return serde_json::from_str(t.as_str()).map_err(|e| format!("json: {e}"))
            }
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(e))) => return Err(format!("read: {e}")),
            Ok(None) => return Err("closed".into()),
            Err(_) => return Err("timeout".into()),
        }
    }
}

#[tokio::test]
async fn the_worker_listener_requires_a_certificate_of_our_ca() {
    let tmp = tempfile::tempdir().unwrap();
    let ca_dir = tmp.path().join("ca");
    let issued = tmp.path().join("issued");
    let ca_files = ca::init(&ca_dir).unwrap();
    let server = ca::issue_server(&ca_dir, &issued, &["127.0.0.1".to_string()], 30, false).unwrap();
    let pi1 = ca::issue_client(&ca_dir, &issued, "pi1", 30, false).unwrap();
    let ghost = ca::issue_client(&ca_dir, &issued, "ghost", 30, false).unwrap();
    // A second CA that the server does not know, with a certificate for the same name.
    let other_ca = tmp.path().join("other-ca");
    ca::init(&other_ca).unwrap();
    let forged = ca::issue_client(
        &other_ca,
        &tmp.path().join("other-issued"),
        "pi1",
        30,
        false,
    )
    .unwrap();

    let (core, _clock) = open(tmp.path(), &three()).await;
    let tls = TlsConfig {
        ca_cert: ca_files.cert.clone(),
        server_cert: server.cert.clone(),
        server_key: server.key.clone(),
    };
    let security = WorkerSecurity::Mtls(mtls_server_config(&tls).unwrap());
    let (addr, listener) = serve_workers(core.clone(), "127.0.0.1:0".parse().unwrap(), security)
        .await
        .unwrap();
    assert!(addr.ip().is_loopback());

    // A good certificate: welcomed, and the machine is online.
    let good = dial(
        addr,
        client_config(&ca_files.cert, Some(&pi1)),
        WORKER_PATH,
        "pi1",
    )
    .await;
    match good {
        Ok(ServerMsg::Welcome { proto, policy, .. }) => {
            assert_eq!(proto, PROTO_VERSION);
            assert_eq!(policy.farm_roots, ["/farm/pi1"]);
        }
        other => panic!("expected Welcome, got {other:?}"),
    }
    assert_eq!(state_of(&core, "pi1").await, MachineState::Online);
    let online = events_of(&core, "machine.online").await;
    assert_eq!(online.len(), 1);

    // No client certificate: the handshake is rejected; no protocol message ever arrives.
    let none = dial(
        addr,
        client_config(&ca_files.cert, None),
        WORKER_PATH,
        "mac",
    )
    .await;
    assert!(
        none.is_err(),
        "no certificate must be rejected, got {none:?}"
    );

    // A certificate signed by another CA: rejected the same way.
    let wrong = dial(
        addr,
        client_config(&ca_files.cert, Some(&forged)),
        WORKER_PATH,
        "pi1",
    )
    .await;
    assert!(
        wrong.is_err(),
        "a foreign CA must be rejected, got {wrong:?}"
    );

    // Neither attempt reached the hub.
    assert!(events_of(&core, "worker.refused").await.is_empty());
    assert_eq!(state_of(&core, "mac").await, MachineState::Offline);
    assert_eq!(events_of(&core, "machine.online").await.len(), 1);

    // A valid certificate is still only good for its own machine ...
    let liar = dial(
        addr,
        client_config(&ca_files.cert, Some(&pi1)),
        WORKER_PATH,
        "mac",
    )
    .await;
    match liar {
        Ok(ServerMsg::Refused { reason }) => assert!(reason.contains("does not match"), "{reason}"),
        other => panic!("expected Refused, got {other:?}"),
    }
    // ... and only for a machine in the config ...
    let stranger = dial(
        addr,
        client_config(&ca_files.cert, Some(&ghost)),
        WORKER_PATH,
        "ghost",
    )
    .await;
    assert!(
        matches!(stranger, Ok(ServerMsg::Refused { .. })),
        "{stranger:?}"
    );
    // ... and only on the worker path.
    let lost = dial(
        addr,
        client_config(&ca_files.cert, Some(&pi1)),
        "/api/v1/machines",
        "pi1",
    )
    .await;
    assert!(lost.unwrap_err().starts_with("websocket:"));

    // The server proves its identity too: a worker trusting another CA will not talk to it.
    let other_ca_cert = other_ca.join(ca::CA_CERT_FILE);
    let distrust = dial(
        addr,
        client_config(&other_ca_cert, Some(&forged)),
        WORKER_PATH,
        "pi1",
    )
    .await;
    assert!(distrust.unwrap_err().starts_with("tls:"));

    listener.abort();
}

#[tokio::test]
async fn insecure_mode_serves_plain_websocket_on_loopback() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let (addr, listener) = serve_workers(
        core.clone(),
        "127.0.0.1:0".parse().unwrap(),
        WorkerSecurity::InsecureLoopback,
    )
    .await
    .unwrap();
    let url = format!("ws://127.0.0.1:{}{WORKER_PATH}", addr.port());
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (mut ws, _) = tokio_tungstenite::client_async(url, tcp).await.unwrap();
    let send = |m: WorkerMsg| Message::Text(serde_json::to_string(&m).unwrap().into());
    ws.send(send(hello("mac", PROTO_VERSION))).await.unwrap();
    let first = ws.next().await.unwrap().unwrap();
    assert!(matches!(
        serde_json::from_str(first.to_text().unwrap()).unwrap(),
        ServerMsg::Welcome { .. }
    ));

    // A full round over the socket: heartbeat, a seq message, its ack, a pushed drain.
    ws.send(send(WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot("mac", 42.0, vec![]),
    }))
    .await
    .unwrap();
    ws.send(send(WorkerMsg::TaskStarted {
        seq: 9,
        task: TaskId::new("j-000001.t1"),
        ts: T0,
    }))
    .await
    .unwrap();
    let ack = ws.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<ServerMsg>(ack.to_text().unwrap()).unwrap(),
        ServerMsg::Ack { seq: 9 }
    );
    assert_eq!(
        core.machine(&"mac".into())
            .await
            .unwrap()
            .snapshot
            .unwrap()
            .cpu_pct,
        42.0
    );
    post(
        &core,
        "/api/v1/machines/mac/drain",
        r#"{"reason":"over the wire"}"#,
    )
    .await;
    let drain = ws.next().await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_str::<ServerMsg>(drain.to_text().unwrap()).unwrap(),
        ServerMsg::Drain {
            on: true,
            reason: "over the wire".into()
        }
    );

    ws.close(None).await.unwrap();
    eventually("disconnect noticed", || async {
        !core.is_connected(&"mac".into()).await
    })
    .await;
    listener.abort();
}
