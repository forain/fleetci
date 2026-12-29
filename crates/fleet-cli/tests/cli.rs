//! The CLI end to end: against the real server core over loopback HTTP for
//! the output, and against a mock server for the error-to-exit-code mapping.

use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use fleet_cli::{exit, Cli, CliError, Client, Settings};
use fleet_proto::*;
use fleet_server::config::{MachineConfig, TokenConfig};
use fleet_server::net::WorkerSecurity;
use fleet_server::{attach_in_process, Core, InProcessWorker, ManualClock, Peer, ServerConfig};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TOKEN: &str = "cli-test-token-0123456789";
const T0: Ts = 1_800_000_000;

/// Runs `fleet <args>` in-process. Returns the exit code and stdout.
async fn fleet(url: &str, token: Option<&str>, args: &[&str]) -> (i32, String, Option<CliError>) {
    // Do not wait for a restart here; tests/restart.rs covers the waiting.
    std::env::set_var("FLEET_RETRY_S", "0");
    let cli = match Cli::try_parse_from(std::iter::once("fleet").chain(args.iter().copied())) {
        Ok(c) => c,
        Err(e) => return (e.exit_code(), e.to_string(), None),
    };
    let client = Client::new(Settings::new(url, token.map(str::to_string))).unwrap();
    let mut out = Vec::new();
    match fleet_cli::run(&cli, &client, &mut out).await {
        Ok(code) => (code, String::from_utf8(out).unwrap(), None),
        Err(e) => (e.exit, String::from_utf8(out).unwrap(), Some(e)),
    }
}

fn policy(root: &str) -> MachinePolicy {
    MachinePolicy {
        receives_images: false,
        max_guests: 4,
        max_parallel_builds: 1,
        reserved_cpus: 0,
        disk_floor_gb: 20,
        disk_headroom_mb: 0,
        farm_roots: vec![root.to_string()],
        protected_paths: vec![],
        never_reboot: true,
        speed_first: false,
    }
}

fn snapshot(id: &str, cpu: f32) -> Snapshot {
    Snapshot {
        machine: id.into(),
        ts: T0,
        cpu_pct: cpu,
        load1: 2.5,
        load5: 1.0,
        load15: 0.5,
        psi: Psi::default(),
        mem_used_mb: 2048,
        mem_free_mb: 6144,
        swap_used_mb: 0,
        system_disks: vec![],
        disks: vec![
            DiskFree {
                root: "/farm/a".into(),
                free_mb: 51_200,
                total_mb: 102_400,
            },
            DiskFree {
                root: "/farm/b".into(),
                free_mb: 10_240,
                total_mb: 102_400,
            },
        ],
        temp_c: Some(55.0),
        throttled: None,
        on_ac: None,
        running_tasks: vec![TaskId::new("j-000009.t1")],
        guest_count: 2,
        flags: vec![HealthFlag::Lowdisk],
        flag_notes: BTreeMap::from([("lowdisk".to_string(), "10 GB free".to_string())]),
    }
}

struct Fleet {
    url: String,
    core: Arc<Core>,
    clock: Arc<ManualClock>,
    running: fleet_server::server::Running,
    worker: InProcessWorker,
    _tmp: tempfile::TempDir,
}

/// The real server on an ephemeral loopback port, with `mac` connected and
/// reporting, and `pi1` configured but never seen.
async fn real_fleet() -> Fleet {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = ServerConfig::minimal(tmp.path().join("fleet.db"));
    cfg.api_bind = "127.0.0.1:0".parse().unwrap();
    cfg.worker_bind = "127.0.0.1:0".parse().unwrap();
    cfg.tokens.push(TokenConfig {
        user: "cli-user".into(),
        token: TOKEN.into(),
    });
    for (name, arch) in [("mac", Arch::Aarch64), ("pi1", Arch::Aarch64)] {
        cfg.machines.push(MachineConfig {
            name: name.into(),
            arch,
            tags: vec![MachineTag::TesterA64],
            policy: policy("/farm/a"),
            class: None,
            transfer_s: None,
        });
    }
    let clock = Arc::new(ManualClock::new(T0));
    let core = Core::open(cfg, clock.clone()).await.unwrap();
    let running = fleet_server::server::start(core.clone(), WorkerSecurity::InsecureLoopback)
        .await
        .unwrap();
    let url = format!("http://{}", running.api_addr);

    let mut worker = attach_in_process(core.clone(), Peer::Cert { cn: "mac".into() });
    worker.send(WorkerMsg::Hello {
        proto: PROTO_VERSION,
        info: MachineInfo {
            image_cache_mb: None,
            id: "mac".into(),
            arch: Arch::Aarch64,
            guest_caps: vec![GuestCap {
                arch: Arch::Aarch64,
                accel: Accel::Hvf,
            }],
            cpus: 16,
            mem_mb: 8192,
            os: "macos".into(),
            worker_version: "0.1.0".into(),
            has_cargo: true,
            capabilities: vec![],
        },
        running: vec![],
        last_seq: 0,
    });
    assert!(matches!(
        worker.recv_timeout(Duration::from_secs(5)).await,
        Some(ServerMsg::Welcome { .. })
    ));
    worker.send(WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot("mac", 37.0),
    });
    for _ in 0..1000 {
        if core
            .machine(&"mac".into())
            .await
            .unwrap()
            .snapshot
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    clock.advance(12);
    Fleet {
        url,
        core,
        clock,
        running,
        worker,
        _tmp: tmp,
    }
}

#[tokio::test]
async fn human_tables_against_the_real_server() {
    let f = real_fleet().await;

    let (code, out, _) = fleet(&f.url, None, &["machines"]).await;
    assert_eq!(code, 0);
    assert_eq!(
        out,
        "MACHINE  STATE    ARCH         CPU  LOAD  MEM        DISK   TASKS  FLAGS    SEEN\n\
         mac      online   aarch64/hvf  37%  2.5   2.0G/8.0G  10.0G  1      lowdisk  12s\n\
         pi1      offline  -            -    -     -          -      -      -        never\n"
    );

    let (code, out, _) = fleet(&f.url, None, &["status"]).await;
    assert_eq!(code, 0);
    let mut lines = out.lines();
    assert_eq!(
        lines.next().unwrap(),
        format!(
            "fleet: 1/2 machines online, 1 task running, jobs: 0 running, 0 queued, server {} (proto 1)",
            env!("CARGO_PKG_VERSION")
        )
    );
    assert_eq!(lines.next().unwrap(), "alerts:");
    assert_eq!(lines.next().unwrap(), "  ! mac: lowdisk: 10 GB free");
    assert!(lines.next().unwrap().starts_with("MACHINE  STATE"));
    assert_eq!(out.lines().count(), 6, "one screen:\n{out}");

    let (code, out, _) = fleet(&f.url, None, &["machine", "mac"]).await;
    assert_eq!(code, 0);
    for want in [
        "machine    mac\n",
        "state      online\n",
        "tags       tester-a64\n",
        "host       aarch64 16 cpus 8.0G macos worker 0.1.0\n",
        "guests     aarch64:hvf\n",
        "last seen  12s ago (2027-01-15 08:00:00 UTC)\n",
        "never_reboot=true",
        "cpu        37%  load 2.50 1.00 0.50\n",
        "disk       /farm/b  10.0G free of 100.0G\n",
        "temp       55 C\n",
        "tasks      j-000009.t1 (2 guests)\n",
        "flag       lowdisk  10 GB free\n",
    ] {
        assert!(out.contains(want), "missing {want:?} in:\n{out}");
    }
    assert!(!out.contains("history"), "no history unless asked");

    let (code, out, _) = fleet(&f.url, None, &["machine", "mac", "--history", "1h"]).await;
    assert_eq!(code, 0);
    assert!(
        out.contains("\nhistory (1h, 1 snapshots):\nTIME (UTC)"),
        "{out}"
    );
    assert!(
        out.trim_end()
            .ends_with("37%  2.5   2.0G  10.0G  55    1      2       lowdisk"),
        "{out}"
    );

    let (code, out, _) = fleet(&f.url, None, &["events", "--type", "machine.online"]).await;
    assert_eq!(code, 0);
    let rows: Vec<&str> = out.lines().collect();
    assert_eq!(rows.len(), 2, "{out}");
    assert!(
        rows[0].starts_with("TIME (UTC)           TYPE            MACHINE  ACTOR       DETAIL"),
        "{out}"
    );
    assert!(
        rows[1].starts_with("2027-01-15 08:00:00  machine.online  mac      worker:mac  {"),
        "{out}"
    );
    let (_, out, _) = fleet(&f.url, None, &["events", "--type", "queue."]).await;
    assert_eq!(out.lines().count(), 1, "only the header:\n{out}");

    f.worker.close().await;
    f.running.stop().await;
}

#[tokio::test]
async fn drain_and_undrain_against_the_real_server() {
    let mut f = real_fleet().await;

    // Without a token nothing is sent at all.
    let (code, out, err) = fleet(&f.url, None, &["drain", "mac"]).await;
    assert_eq!((code, out.as_str()), (exit::USAGE, ""));
    assert!(err.unwrap().message.contains("FLEET_TOKEN"));
    // A wrong token is refused by the server.
    let (code, _, err) = fleet(&f.url, Some("wrong-token-0123456789"), &["drain", "mac"]).await;
    assert_eq!(code, exit::USAGE);
    assert_eq!(err.unwrap().code, "unauthorized");
    assert!(f
        .core
        .events(&Default::default())
        .await
        .unwrap()
        .iter()
        .all(|e| e.kind != "machine.drain"));

    let (code, out, _) = fleet(
        &f.url,
        Some(TOKEN),
        &["drain", "mac", "--reason", "swap the disk"],
    )
    .await;
    assert_eq!(
        (code, out.as_str()),
        (0, "mac: draining (drained: swap the disk)\n")
    );
    assert_eq!(
        f.worker.recv_timeout(Duration::from_secs(5)).await,
        Some(ServerMsg::Drain {
            on: true,
            reason: "swap the disk".into()
        })
    );
    let (_, out, _) = fleet(
        &f.url,
        None,
        &["--json", "events", "--type", "machine.drain"],
    )
    .await;
    let events: Vec<Event> = serde_json::from_str(&out).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].actor, "cli-user");

    let (code, out, _) = fleet(&f.url, Some(TOKEN), &["undrain", "mac", "--json"]).await;
    assert_eq!(code, 0);
    let view: MachineView = serde_json::from_str(&out).unwrap();
    assert_eq!(view.state, MachineState::Online);

    let (code, out, err) = fleet(&f.url, Some(TOKEN), &["drain", "ghost"]).await;
    assert_eq!((code, out.as_str()), (exit::NOT_FOUND, ""));
    assert_eq!(err.unwrap().code, "not-found");
    let (code, _, _) = fleet(&f.url, None, &["machine", "ghost"]).await;
    assert_eq!(code, exit::NOT_FOUND);

    f.clock.advance(1);
    f.running.stop().await;
}

#[tokio::test]
async fn json_output_is_the_api_json() {
    let f = real_fleet().await;
    let (code, out, _) = fleet(&f.url, None, &["machines", "--json"]).await;
    assert_eq!(code, 0);
    let machines: Vec<MachineView> = serde_json::from_str(&out).unwrap();
    assert_eq!(machines, f.core.machines().await);

    let (_, out, _) = fleet(&f.url, None, &["--json", "status"]).await;
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["health"]["machines_online"], 1);
    assert_eq!(v["machines"].as_array().unwrap().len(), 2);
    assert_eq!(v["machines"][0]["state"], "online");

    let (_, out, _) = fleet(
        &f.url,
        None,
        &["machine", "mac", "--history", "1h", "--json"],
    )
    .await;
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["machine"]["id"], "mac");
    assert_eq!(v["history"].as_array().unwrap().len(), 1);

    let (_, out, _) = fleet(&f.url, None, &["events", "--json", "--since", "2d"]).await;
    let events: Vec<Event> = serde_json::from_str(&out).unwrap();
    assert_eq!(events[0].kind, "machine.online");
    f.running.stop().await;
}

#[tokio::test]
async fn usage_errors_exit_2_before_any_request() {
    // Port 9 on loopback: nothing listens; a request would be exit 3, not 2.
    let dead = "http://127.0.0.1:9";
    for args in [
        &["events", "--since", "yesterday"][..],
        &["machine", "mac", "--history", "1"],
        &["machine", "../etc"],
        &["drain"],
        &["frobnicate"],
        &["machines", "--bogus"],
        &[],
    ] {
        let (code, _, _) = fleet(dead, Some(TOKEN), args).await;
        assert_eq!(code, exit::USAGE, "{args:?}");
    }
    let (code, _, err) = fleet(dead, None, &["machines"]).await;
    assert_eq!(code, exit::INFRA);
    assert!(err.unwrap().message.contains("unreachable"));
}

/// What the mock saw of the last POST.
#[derive(Default)]
struct Seen {
    authorization: Option<String>,
    idempotency_keys: Vec<String>,
    body: Option<serde_json::Value>,
}

async fn mock() -> (String, Arc<Mutex<Seen>>) {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let fail = |status: StatusCode, code: &'static str| {
        move || async move {
            (
                status,
                Json(ApiError {
                    code: code.into(),
                    message: format!("mock says {code}"),
                }),
            )
        }
    };
    let record = seen.clone();
    let app = Router::new()
        .route(
            "/api/v1/machines/mac/drain",
            post(fail(StatusCode::FORBIDDEN, "refused-by-policy")),
        )
        .route(
            "/api/v1/machines/pi1/drain",
            post(
                move |headers: HeaderMap, Json(body): Json<serde_json::Value>| {
                    let record = record.clone();
                    async move {
                        let mut s = record.lock().unwrap();
                        s.authorization = headers
                            .get("authorization")
                            .map(|v| v.to_str().unwrap().to_string());
                        s.idempotency_keys.extend(
                            headers
                                .get("idempotency-key")
                                .map(|v| v.to_str().unwrap().to_string()),
                        );
                        s.body = Some(body);
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(ApiError {
                                code: "internal".into(),
                                message: "boom".into(),
                            }),
                        )
                    }
                },
            ),
        )
        .route("/api/v1/machines", get(|| async { "this is not json" }))
        .route(
            "/api/v1/events",
            get(|| async { (StatusCode::BAD_GATEWAY, "<html>proxy</html>") }),
        )
        .route(
            "/api/v1/health",
            get(fail(StatusCode::SERVICE_UNAVAILABLE, "internal")),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, seen)
}

#[tokio::test]
async fn api_errors_map_to_the_documented_exit_codes() {
    let (url, seen) = mock().await;

    let (code, out, err) = fleet(&url, Some(TOKEN), &["drain", "mac"]).await;
    assert_eq!((code, out.as_str()), (exit::REFUSED, ""));
    let err = err.unwrap();
    assert_eq!(
        (err.code.as_str(), err.message.as_str()),
        ("refused-by-policy", "mock says refused-by-policy")
    );

    let (code, _, err) = fleet(&url, Some(TOKEN), &["drain", "pi1", "--reason", "r1"]).await;
    assert_eq!(code, exit::INFRA);
    assert_eq!(err.unwrap().code, "internal");
    let (code, _, _) = fleet(&url, Some(TOKEN), &["drain", "pi1"]).await;
    assert_eq!(code, exit::INFRA);
    {
        let s = seen.lock().unwrap();
        assert_eq!(
            s.authorization.as_deref(),
            Some(&*format!("Bearer {TOKEN}"))
        );
        assert_eq!(s.body, Some(serde_json::json!({"reason": ""})));
        assert_eq!(s.idempotency_keys.len(), 2);
        assert_ne!(
            s.idempotency_keys[0], s.idempotency_keys[1],
            "every invocation has its own key"
        );
    }

    // 404 without an API body (an unknown route), a non-JSON 200, a proxy error, a degraded server.
    let (code, _, _) = fleet(&url, Some(TOKEN), &["undrain", "mac"]).await;
    assert_eq!(code, exit::NOT_FOUND);
    let (code, _, err) = fleet(&url, None, &["machines"]).await;
    assert_eq!(code, exit::INFRA);
    assert!(err.unwrap().message.contains("unexpected answer"));
    let (code, _, err) = fleet(&url, None, &["events"]).await;
    assert_eq!(code, exit::INFRA);
    assert_eq!(err.unwrap().code, "http-502");
    let (code, _, _) = fleet(&url, None, &["status"]).await;
    assert_eq!(code, exit::INFRA);
}

#[test]
fn settings_come_from_flag_then_env_then_file() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("leandros-fleet");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("cli.toml"),
        "url = \"http://file.example:7080/\"\ntoken = \"file-token\"\n",
    )
    .unwrap();
    let xdg = tmp.path().to_str().unwrap().to_string();
    let env = |pairs: Vec<(&'static str, String)>| {
        move |k: &str| pairs.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone())
    };

    let only_file = env(vec![("XDG_CONFIG_HOME", xdg.clone())]);
    let s = Settings::resolve(None, None, &only_file).unwrap();
    assert_eq!(
        (s.url.as_str(), s.token.as_deref()),
        ("http://file.example:7080", Some("file-token"))
    );

    let with_env = env(vec![
        ("XDG_CONFIG_HOME", xdg.clone()),
        ("FLEET_URL", "http://env.example:1".into()),
        ("FLEET_TOKEN", "env-token".into()),
    ]);
    let s = Settings::resolve(None, None, &with_env).unwrap();
    assert_eq!(
        (s.url.as_str(), s.token.as_deref()),
        ("http://env.example:1", Some("env-token"))
    );
    let s = Settings::resolve(Some("http://flag.example"), None, &with_env).unwrap();
    assert_eq!(s.url, "http://flag.example");
    assert!(
        !format!("{s:?}").contains("env-token"),
        "tokens stay out of debug output"
    );

    // No file at the default place: defaults, no token. HOME is used without XDG_CONFIG_HOME.
    let empty_home = env(vec![(
        "HOME",
        tmp.path().join("nobody").to_str().unwrap().to_string(),
    )]);
    let s = Settings::resolve(None, None, &empty_home).unwrap();
    assert_eq!((s.url.as_str(), s.token), ("http://127.0.0.1:7080", None));

    // An explicit --config must exist and parse; a URL needs a scheme.
    let none = env(vec![]);
    assert_eq!(
        Settings::resolve(None, Some(&tmp.path().join("missing.toml")), &none)
            .unwrap_err()
            .exit,
        exit::USAGE
    );
    std::fs::write(tmp.path().join("bad.toml"), "url = 7\n").unwrap();
    assert_eq!(
        Settings::resolve(None, Some(&tmp.path().join("bad.toml")), &none)
            .unwrap_err()
            .exit,
        exit::USAGE
    );
    assert_eq!(
        Settings::resolve(Some("localhost:7080"), None, &none)
            .unwrap_err()
            .exit,
        exit::USAGE
    );
}

/// The real binary: process exit codes and stderr, with a clean environment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_binary_exits_with_the_documented_codes() {
    let f = real_fleet().await;
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().to_path_buf();
    let run = |args: Vec<String>, token: Option<&'static str>| {
        let home = home.clone();
        tokio::task::spawn_blocking(move || {
            let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_fleet"));
            cmd.args(&args)
                .env_clear()
                .env("FLEET_RETRY_S", "0")
                .env("HOME", &home)
                .env("XDG_CONFIG_HOME", home.join("cfg"));
            if let Some(t) = token {
                cmd.env("FLEET_TOKEN", t);
            }
            let out = cmd.output().unwrap();
            (
                out.status.code().unwrap(),
                String::from_utf8_lossy(&out.stdout).into_owned(),
                String::from_utf8_lossy(&out.stderr).into_owned(),
            )
        })
    };
    let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();

    let (code, out, err) = run(args(&["--url", &f.url, "machines"]), None)
        .await
        .unwrap();
    assert_eq!(code, 0, "{err}");
    assert!(
        out.starts_with("MACHINE  STATE") && out.contains("\nmac "),
        "{out}"
    );

    let (code, out, err) = run(args(&["--url", &f.url, "machine", "ghost"]), None)
        .await
        .unwrap();
    assert_eq!((code, out.as_str()), (4, ""));
    assert!(
        err.starts_with("fleet: ") && err.contains("[not-found]"),
        "{err}"
    );

    let (code, _, err) = run(args(&["--url", &f.url, "drain", "mac"]), None)
        .await
        .unwrap();
    assert_eq!(code, 2, "{err}");
    let (code, out, _) = run(
        args(&["--url", &f.url, "drain", "mac", "--reason", "x"]),
        Some(TOKEN),
    )
    .await
    .unwrap();
    assert_eq!((code, out.as_str()), (0, "mac: draining (drained: x)\n"));

    let (code, _, err) = run(args(&["--url", &f.url, "no-such-command"]), None)
        .await
        .unwrap();
    assert_eq!(code, 2, "{err}");
    let (code, _, err) = run(args(&["--url", "http://127.0.0.1:9", "status"]), None)
        .await
        .unwrap();
    assert_eq!(code, 3, "{err}");
    assert!(err.contains("[infra-error]"), "{err}");

    f.running.stop().await;
}
