//! Shared helpers of the integration tests.
#![allow(dead_code)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use fleet_proto::*;
use fleet_server::config::{MachineConfig, TokenConfig};
use fleet_server::{attach_in_process, Core, InProcessWorker, ManualClock, Peer, ServerConfig};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

pub mod fleet;

pub const TOKEN: &str = "test-token-0123456789";
pub const T0: Ts = 1_800_000_000;
pub const WAIT: Duration = Duration::from_secs(5);

pub fn policy(root: &str) -> MachinePolicy {
    MachinePolicy {
        receives_images: false,
        max_guests: 4,
        max_parallel_builds: 1,
        reserved_cpus: 0,
        disk_floor_gb: 20,
        disk_headroom_mb: 0,
        farm_roots: vec![root.to_string()],
        protected_paths: vec!["/protected".to_string()],
        never_reboot: false,
        speed_first: false,
    }
}

pub fn config(dir: &Path, machines: &[(&str, Arch)]) -> ServerConfig {
    let mut cfg = ServerConfig::minimal(dir.join("fleet.db"));
    cfg.api_bind = "127.0.0.1:0".parse().unwrap();
    cfg.worker_bind = "127.0.0.1:0".parse().unwrap();
    cfg.tokens.push(TokenConfig {
        user: "tester".into(),
        token: TOKEN.into(),
    });
    cfg.scrub.drop_line.push("(?i)kernel command line".into());
    for (name, arch) in machines {
        cfg.machines.push(MachineConfig {
            name: (*name).into(),
            arch: *arch,
            tags: vec![MachineTag::TesterA64],
            policy: policy(&format!("/farm/{name}")),
            class: None,
            transfer_s: None,
        });
    }
    cfg
}

pub fn three() -> [(&'static str, Arch); 3] {
    [
        ("desktop", Arch::X86_64),
        ("mac", Arch::Aarch64),
        ("pi1", Arch::Aarch64),
    ]
}

pub async fn open(dir: &Path, machines: &[(&str, Arch)]) -> (Arc<Core>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(T0));
    let core = Core::open(config(dir, machines), clock.clone())
        .await
        .unwrap();
    (core, clock)
}

pub fn info(id: &str) -> MachineInfo {
    MachineInfo {
        image_cache_mb: None,
        id: id.into(),
        arch: Arch::Aarch64,
        guest_caps: vec![GuestCap {
            arch: Arch::Aarch64,
            accel: Accel::Kvm,
        }],
        cpus: 4,
        mem_mb: 8192,
        os: "linux".into(),
        worker_version: "0.1.0-test".into(),
        has_cargo: false,
        capabilities: vec![],
    }
}

pub fn hello(id: &str, proto: u32) -> WorkerMsg {
    WorkerMsg::Hello {
        proto,
        info: info(id),
        running: vec![],
        last_seq: 0,
    }
}

pub fn snapshot(id: &str, cpu: f32, flags: Vec<HealthFlag>) -> Snapshot {
    Snapshot {
        machine: id.into(),
        ts: T0,
        cpu_pct: cpu,
        load1: 1.0,
        load5: 0.5,
        load15: 0.25,
        psi: Psi::default(),
        mem_used_mb: 1000,
        mem_free_mb: 7000,
        swap_used_mb: 0,
        system_disks: vec![],
        disks: vec![DiskFree {
            root: format!("/farm/{id}"),
            free_mb: 50_000,
            total_mb: 100_000,
        }],
        temp_c: None,
        throttled: None,
        on_ac: None,
        running_tasks: vec![],
        guest_count: 0,
        flag_notes: flags
            .iter()
            .map(|f| (fleet_server::hub::flag_name(*f), "test note".to_string()))
            .collect::<BTreeMap<_, _>>(),
        flags,
    }
}

/// Attaches a fake worker whose certificate CN is `id`, says Hello and
/// returns it with the server's first answer.
pub async fn connect(core: &Arc<Core>, id: &str) -> (InProcessWorker, ServerMsg) {
    connect_as(
        core,
        Peer::Cert { cn: id.to_string() },
        hello(id, PROTO_VERSION),
    )
    .await
}

pub async fn connect_as(
    core: &Arc<Core>,
    peer: Peer,
    hello: WorkerMsg,
) -> (InProcessWorker, ServerMsg) {
    let mut w = attach_in_process(core.clone(), peer);
    assert!(w.send(hello));
    let first = w.recv_timeout(WAIT).await.expect("an answer to Hello");
    (w, first)
}

/// Polls `cond` until it holds (the handler runs on another task).
pub async fn eventually<F, Fut>(what: &str, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..1000 {
        if cond().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("never happened: {what}");
}

pub struct Reply {
    pub status: StatusCode,
    pub headers: axum::http::HeaderMap,
    pub text: String,
}

impl Reply {
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.text).unwrap_or_else(|e| panic!("not JSON ({e}): {}", self.text))
    }
    pub fn parse<T: serde::de::DeserializeOwned>(&self) -> T {
        serde_json::from_str(&self.text)
            .unwrap_or_else(|e| panic!("unexpected body ({e}): {}", self.text))
    }
}

/// Calls the HTTP application in-process, exactly as a client would.
pub async fn call(
    core: &Arc<Core>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> Reply {
    let mut req = Request::builder().method(method).uri(path);
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let resp = fleet_server::server::app(core.clone())
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    Reply {
        status,
        headers,
        text: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

pub async fn get(core: &Arc<Core>, path: &str) -> Reply {
    call(core, "GET", path, &[], "").await
}

pub fn bearer() -> String {
    format!("Bearer {TOKEN}")
}

pub async fn post(core: &Arc<Core>, path: &str, body: &str) -> Reply {
    call(core, "POST", path, &[("authorization", &bearer())], body).await
}

pub async fn events_of(core: &Arc<Core>, kind: &str) -> Vec<Event> {
    get(core, &format!("/api/v1/events?since=30d&type={kind}"))
        .await
        .parse()
}

pub async fn state_of(core: &Arc<Core>, id: &str) -> MachineState {
    core.machine(&id.into()).await.unwrap().state
}
