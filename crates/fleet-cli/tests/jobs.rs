//! The job, queue, artifact and flake commands against the real server over
//! loopback HTTP, with one scripted worker that runs whatever it is offered.

use clap::Parser;
use fleet_cli::{exit, Cli, CliError, Client, Settings};
use fleet_proto::*;
use fleet_server::config::{AcceptedSkip, MachineConfig, QueueMode, TokenConfig};
use fleet_server::git::testrepo::Repo;
use fleet_server::net::WorkerSecurity;
use fleet_server::{attach_in_process, Core, ManualClock, Peer, ServerConfig};
use fleet_worker::evidence;
use fleet_worker::scrub::Scrubber;
use fleet_worker::store::{HttpStore, HttpStoreCfg, StoreError};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TOKEN: &str = "cli-test-token-0123456789";
const OTHER: &str = "other-test-token-0123456789";
const T0: Ts = 1_800_000_000;
const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// Runs `fleet <args>` in-process: exit code, stdout, the error if any.
async fn fleet(url: &str, token: Option<&str>, args: &[&str]) -> (i32, String, Option<CliError>) {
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

/// How the scripted worker misbehaves.
#[derive(Default)]
struct Script {
    /// t2 is for the other architecture, t3 skips itself.
    skips: bool,
    /// Commands that fail, at these shas.
    fail: Vec<(String, String)>,
    /// Plans report no commands.
    empty_plan: bool,
    /// Test shards hang until cancelled.
    hang: bool,
}

struct Rig {
    url: String,
    core: Arc<Core>,
    script: Arc<Mutex<Script>>,
    repo: Repo,
    base: Sha,
    running: fleet_server::server::Running,
    _tmp: tempfile::TempDir,
}

fn snapshot(now: Ts) -> Snapshot {
    Snapshot {
        machine: "desktop".into(),
        ts: now,
        cpu_pct: 3.0,
        load1: 0.5,
        load5: 0.5,
        load15: 0.5,
        psi: Psi::default(),
        mem_used_mb: 4_000,
        mem_free_mb: 60_000,
        swap_used_mb: 0,
        system_disks: vec![],
        disks: vec![DiskFree {
            root: "/farm/desktop".into(),
            free_mb: 400_000,
            total_mb: 500_000,
        }],
        temp_c: None,
        throttled: None,
        on_ac: None,
        running_tasks: vec![],
        guest_count: 0,
        flags: vec![],
        flag_notes: BTreeMap::new(),
    }
}

/// One worker, `desktop`: builds and tests x86_64.
async fn worker(core: Arc<Core>, script: Arc<Mutex<Script>>) {
    let mut w = attach_in_process(
        core.clone(),
        Peer::Cert {
            cn: "desktop".into(),
        },
    );
    w.send(WorkerMsg::Hello {
        proto: PROTO_VERSION,
        info: MachineInfo {
            image_cache_mb: None,
            id: "desktop".into(),
            arch: Arch::X86_64,
            guest_caps: vec![GuestCap {
                arch: Arch::X86_64,
                accel: Accel::Kvm,
            }],
            cpus: 16,
            mem_mb: 64_000,
            os: "linux".into(),
            worker_version: "0.1.0-test".into(),
            has_cargo: true,
            capabilities: vec![
                "check:rpi5".into(),
                PERF_CAPABILITY.into(),
                PERF_CMDLINE_CAPABILITY.into(),
            ],
        },
        running: vec![],
        last_seq: 0,
    });
    let mut seq = 0u64;
    let mut next = || {
        seq += 1;
        seq
    };
    w.send(WorkerMsg::Heartbeat {
        held: None,
        snapshot: snapshot(T0),
    });
    let mut held: Vec<TaskSpec> = Vec::new();
    while let Some(msg) = w.rx.recv().await {
        let spec = match msg {
            ServerMsg::Offer { task, .. } => *task,
            ServerMsg::Cancel { task, .. } => {
                if let Some(i) = held.iter().position(|s| s.id == task) {
                    let spec = held.remove(i);
                    w.send(WorkerMsg::TaskDone {
                        seq: next(),
                        result: result(&spec, &Script::default(), TaskOutcome::Cancelled),
                    });
                }
                continue;
            }
            _ => continue,
        };
        w.send(WorkerMsg::TaskAccepted {
            seq: next(),
            task: spec.id.clone(),
        });
        w.send(WorkerMsg::TaskStarted {
            seq: next(),
            task: spec.id.clone(),
            ts: T0,
        });
        w.send(WorkerMsg::Log {
            seq: next(),
            task: spec.id.clone(),
            offset: 0,
            data: format!(
                "boot ok\nrunning {} commands\nall done\n",
                spec.commands.len()
            ),
        });
        let s = script.lock().unwrap();
        if s.hang && spec.kind == TaskKind::TestShard {
            held.push(spec);
            continue;
        }
        let r = result(&spec, &s, TaskOutcome::Completed);
        drop(s);
        for c in r.commands.clone() {
            w.send(WorkerMsg::Command {
                seq: next(),
                result: c,
            });
        }
        w.send(WorkerMsg::TaskDone {
            seq: next(),
            result: r,
        });
    }
}

/// Boots of a commit that is `ratio` times slower than its base.
fn slower(ratio: f64) -> PerfSamples {
    let mut boots = Vec::new();
    for (phase, pairs, r) in [(PerfPhase::Control, 5, 1.0), (PerfPhase::Compare, 8, ratio)] {
        for (pair, second) in (1..=pairs).flat_map(|p| [(p, false), (p, true)]) {
            let v = (1000.0 + f64::from(pair)) * if second { r } else { 1.0 };
            boots.push(PerfBoot {
                phase,
                pair,
                second,
                seconds: 9.0,
                before: Default::default(),
                after: Default::default(),
                dropped: None,
                metrics: BTreeMap::from([("BENCH op_ns".to_string(), v)]),
            });
        }
    }
    PerfSamples {
        built_on: "desktop".into(),
        boots,
        stopped: None,
    }
}

fn result(spec: &TaskSpec, s: &Script, outcome: TaskOutcome) -> TaskResult {
    let done = outcome == TaskOutcome::Completed;
    let key = BuildKey::new(format!("{}8686", &spec.sha.as_str()[..12]));
    let mut r = TaskResult {
        task: spec.id.clone(),
        machine: "desktop".into(),
        rc: done.then_some(0),
        outcome,
        started: T0,
        finished: T0,
        commands: vec![],
        final_lines_seen: false,
        boots_seen: None,
        planned: vec![],
        key: None,
        key_inputs: vec![],
        artifact: None,
        how: None,
        copy_failed: None,
        failed_checks: vec![],
        perf: None,
    };
    if !done {
        return r;
    }
    if spec.kind == TaskKind::PerfRun {
        r.perf = Some(slower(1.05));
        return r;
    }
    match spec.kind {
        TaskKind::Plan => {
            r.key = Some(key);
            if !s.empty_plan {
                r.planned = ["t1", "t2", "t3"]
                    .iter()
                    .map(|n| PlannedCommand {
                        name: n.to_string(),
                        suite: "boot".into(),
                        boot_group: String::new(),
                        self_boots: true,
                        needs_cargo: false,
                        not_applicable: (s.skips && *n == "t2").then(|| "aarch64 only".into()),
                        repeat: 1,
                        no_retry: false,
                        limit_s: None,
                    })
                    .collect();
            }
        }
        TaskKind::Build => {
            r.key = spec.key.clone();
            r.artifact = spec.key.clone().map(|key| ArtifactRecord {
                key,
                arch: spec.requirements.arch,
                board: None,
                kind: ArtifactKind::ImageSet,
                built_on: "desktop".into(),
                files: vec![ArtifactFile {
                    path: "disk.img".into(),
                    size: 4,
                    sha256: "ab".repeat(32),
                    written: None,
                }],
                kernel_tag: None,
            });
        }
        TaskKind::TestShard => {
            r.final_lines_seen = true;
            r.commands = spec
                .commands
                .iter()
                .map(|c| {
                    let bad = s
                        .fail
                        .iter()
                        .any(|(sha, name)| sha == spec.sha.as_str() && name == &c.name);
                    CommandResult {
                        task: spec.id.clone(),
                        name: c.name.clone(),
                        status: if s.skips && c.name == "t3" {
                            CommandStatus::Skip
                        } else if bad {
                            CommandStatus::Fail
                        } else {
                            CommandStatus::Ok
                        },
                        rc: Some(i32::from(bad)),
                        seconds: 2.0,
                        ran_host: "desktop".into(),
                        accel: Some(Accel::Kvm),
                        attempt: spec.attempt,
                        prior_failures: 0,
                        detail: (s.skips && c.name == "t3").then(|| "no GPU".into()),
                        runs: 1,
                    }
                })
                .collect();
        }
        _ => {}
    }
    r
}

async fn rig() -> Rig {
    rig_with(|_| {}).await
}

async fn rig_with(tweak: impl FnOnce(&mut ServerConfig)) -> Rig {
    let tmp = tempfile::tempdir().unwrap();
    let repo = Repo::new(tmp.path());
    let base = repo.commit(None, &[("README", b"base\n")], "base");
    repo.set_ref("refs/heads/main", &base);
    let mut cfg = ServerConfig::minimal(tmp.path().join("fleet.db"));
    cfg.api_bind = "127.0.0.1:0".parse().unwrap();
    cfg.worker_bind = "127.0.0.1:0".parse().unwrap();
    for (user, token) in [("cli-user", TOKEN), ("other-user", OTHER)] {
        cfg.tokens.push(TokenConfig {
            user: user.into(),
            token: token.into(),
        });
    }
    cfg.tasks.default_suites = vec!["boot".into()];
    cfg.queue.mode = QueueMode::Off;
    cfg.queue.git_dir = Some(repo.git.dir().to_path_buf());
    cfg.queue.push_base_ref = Some("refs/heads/main".into());
    cfg.machines.push(MachineConfig {
        name: "desktop".into(),
        arch: Arch::X86_64,
        tags: vec![MachineTag::BuilderX86, MachineTag::TesterX86],
        policy: MachinePolicy {
            receives_images: false,
            max_guests: 8,
            max_parallel_builds: 2,
            reserved_cpus: 0,
            disk_floor_gb: 20,
            disk_headroom_mb: 0,
            farm_roots: vec!["/farm/desktop".into()],
            protected_paths: vec![],
            never_reboot: false,
            speed_first: false,
        },
        class: None,
        transfer_s: None,
    });
    tweak(&mut cfg);
    let clock = Arc::new(ManualClock::new(T0));
    let core = Core::open(cfg, clock).await.unwrap();
    let running = fleet_server::server::start(core.clone(), WorkerSecurity::InsecureLoopback)
        .await
        .unwrap();
    let url = format!("http://{}", running.api_addr);
    let script: Arc<Mutex<Script>> = Arc::default();
    tokio::spawn(worker(core.clone(), script.clone()));
    for _ in 0..1000 {
        if core
            .machine(&"desktop".into())
            .await
            .unwrap()
            .snapshot
            .is_some()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Rig {
        url,
        core,
        script,
        repo,
        base,
        running,
        _tmp: tmp,
    }
}

impl Rig {
    async fn ok(&self, args: &[&str]) -> String {
        let (code, out, err) = fleet(&self.url, Some(TOKEN), args).await;
        assert_eq!(code, 0, "fleet {args:?}: {err:?} {out}");
        out
    }

    /// `fleet run` for x86_64; returns the job id.
    async fn run(&self, sha: &str) -> String {
        let out = self.ok(&["run", sha, "--arch", "x86_64"]).await;
        let id = out.trim().to_string();
        assert!(id.starts_with("j-"), "{out}");
        id
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_wait_result_and_logs_with_their_exit_codes() {
    let r = rig().await;

    // PASS: exit 0 from wait and result.
    let id = r.run(SHA_A).await;
    let (code, out, _) = fleet(&r.url, None, &["wait", &id, "--timeout", "30s"]).await;
    assert_eq!(
        (code, out.as_str()),
        (0, format!("{id} PASS (3 planned: 3 passed)\n").as_str())
    );
    let (code, out, _) = fleet(&r.url, None, &["result", &id]).await;
    assert_eq!(code, 0);
    assert!(
        out.starts_with(&format!(
            "job {id}  aaaaaaaaaa  PASS\n3 planned: 3 passed\n"
        )),
        "{out}"
    );
    assert!(out.contains("x86_64  PASS"), "{out}");

    // `fleet job` shows the owner and the age.
    let out = r.ok(&["job", &id]).await;
    assert!(out.contains("owner: cli-user   age: 0s"), "{out}");
    assert!(
        out.contains(&format!("job {id}  lane-run  {SHA_A}  PASS")),
        "{out}"
    );
    assert!(
        out.contains("test-shard") && out.contains("plan") && out.contains("desktop"),
        "{out}"
    );
    let out = r.ok(&["jobs"]).await;
    assert!(
        out.starts_with("JOB       KIND      SHA         RESULT  OWNER     AGE"),
        "{out}"
    );
    assert!(
        out.contains(&format!("{id}  lane-run  aaaaaaaaaa  PASS    cli-user  0s")),
        "{out}"
    );
    assert_eq!(
        r.ok(&["jobs", "--state", "running"]).await.lines().count(),
        1,
        "header only"
    );
    let jobs: Vec<Job> =
        serde_json::from_str(&r.ok(&["jobs", "--json", "--sha", "aaaa"]).await).unwrap();
    assert_eq!(jobs.len(), 1);
    let detail: JobDetail = serde_json::from_str(&r.ok(&["job", &id, "--json"]).await).unwrap();
    assert_eq!(detail.job.requested_by, "cli-user");

    // Logs: one task, filtered, followed, and all of them.
    let shard = detail
        .tasks
        .iter()
        .find(|t| t.spec.kind == TaskKind::TestShard)
        .unwrap()
        .spec
        .id
        .to_string();
    let out = r.ok(&["logs", &id, "--task", &shard]).await;
    assert_eq!(out, "boot ok\nrunning 3 commands\nall done\n");
    let out = r
        .ok(&["logs", &id, "--task", &shard, "--grep", "^running|done$"])
        .await;
    assert_eq!(out, "running 3 commands\nall done\n");
    let out = r.ok(&["logs", &id, "--task", &shard, "--follow"]).await;
    assert_eq!(out, "boot ok\nrunning 3 commands\nall done\n");
    let out = r.ok(&["logs", &id, "--grep", "boot"]).await;
    assert!(
        out.contains(&format!("== {shard} test-shard on desktop")),
        "{out}"
    );
    assert_eq!(
        out.matches("boot ok\n").count(),
        3,
        "plan, build and shard: {out}"
    );
    let (code, _, err) = fleet(&r.url, None, &["logs", &id, "--grep", "("]).await;
    assert_eq!(code, 2, "{err:?}");
    let (code, _, err) = fleet(&r.url, None, &["logs", &id, "--follow"]).await;
    assert_eq!(code, 2, "nothing is running: {err:?}");
    let (code, _, _) = fleet(&r.url, None, &["logs", &id, "--task", "j-999999.t9"]).await;
    assert_eq!(code, 4);

    // FAIL: exit 1, and the bad commands are named.
    r.script.lock().unwrap().fail = vec![(SHA_A.to_string(), "t2".to_string())];
    let bad = r.run(SHA_A).await;
    let (code, out, _) = fleet(&r.url, None, &["wait", &bad]).await;
    assert_eq!(
        (code, out.as_str()),
        (
            1,
            format!("{bad} FAIL (3 planned: 2 passed, 1 failed)\n").as_str()
        )
    );
    let (code, out, _) = fleet(&r.url, None, &["result", &bad, "--bad-only"]).await;
    assert_eq!(code, 1);
    assert!(
        out.contains("bad commands:\n") && out.contains("x86_64  t2       failed"),
        "{out}"
    );
    assert!(!out.contains("t1"), "{out}");
    let (code, out, _) = fleet(&r.url, None, &["result", &bad, "--bad-only", "--json"]).await;
    assert_eq!(code, 1);
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v["bad"][0]["command"], "t2");
    assert_eq!(v["verdict"], "fail");

    // retry --only-bad and compare are new jobs over the bad command only.
    let out = r.ok(&["retry", &bad, "--only-bad"]).await;
    let retry = out.split_whitespace().next().unwrap().to_string();
    assert_eq!(out, format!("{retry} retries {bad}\n"));
    let (code, _, _) = fleet(&r.url, None, &["wait", &retry]).await;
    assert_eq!(code, 1);
    let out = r.ok(&["compare", &bad, "--against", SHA_B]).await;
    let cmp = out.split_whitespace().next().unwrap().to_string();
    let (code, _, _) = fleet(&r.url, None, &["wait", &cmp]).await;
    assert_eq!(code, 0, "t2 passes at the other commit");
    let out = r.ok(&["job", &cmp]).await;
    assert!(
        out.contains(&format!("compares: {bad}\nonly: t2\n")),
        "{out}"
    );
    let (code, _, err) = fleet(&r.url, Some(TOKEN), &["compare", &cmp, "--against", SHA_A]).await;
    assert_eq!(code, 2, "a passing job has nothing to compare: {err:?}");

    // An empty plan is an infra error: exit 3, never 0.
    r.script.lock().unwrap().empty_plan = true;
    let empty = r.run(SHA_B).await;
    let (code, out, _) = fleet(&r.url, None, &["wait", &empty]).await;
    assert_eq!(code, 3);
    assert!(
        out.starts_with(&format!("{empty} INFRA-ERROR: "))
            && out.contains("empty planned command set"),
        "{out}"
    );
    let (code, _, _) = fleet(&r.url, None, &["result", &empty]).await;
    assert_eq!(code, 3);
    r.script.lock().unwrap().empty_plan = false;

    // A job nobody takes: `fleet job` says why, per machine.
    let auth = Some(TOKEN);
    fleet(&r.url, auth, &["drain", "desktop"]).await;
    let waiting = r.run(SHA_B).await;
    let out = r.ok(&["job", &waiting]).await;
    assert!(
        out.contains("waiting for:") && out.contains("desktop: is draining"),
        "{out}"
    );
    r.ok(&["cancel", &waiting]).await;
    fleet(&r.url, auth, &["undrain", "desktop"]).await;

    // A job that does not end: wait times out with 3; result is not 0.
    r.script.lock().unwrap().hang = true;
    let hung = r.run(SHA_B).await;
    let (code, out, _) = fleet(&r.url, None, &["wait", &hung, "--timeout", "1s"]).await;
    assert_eq!(code, 3);
    assert!(out.contains("still") && out.contains("after 1s"), "{out}");
    let (code, _, _) = fleet(&r.url, None, &["result", &hung]).await;
    assert_eq!(code, 3, "no verdict yet is not a pass");
    let w: WaitResult = serde_json::from_str(
        &fleet(&r.url, None, &["wait", &hung, "--timeout", "0s", "--json"])
            .await
            .1,
    )
    .unwrap();
    assert!(w.timed_out);

    // Someone else's job: refused (5) without --force, done and logged with it.
    let (code, _, err) = fleet(&r.url, Some(OTHER), &["cancel", &hung]).await;
    assert_eq!(code, exit::REFUSED);
    assert!(err.unwrap().message.contains("--force"));
    let (code, _, _) = fleet(&r.url, None, &["cancel", &hung]).await;
    assert_eq!(code, 2, "no token");
    let (code, out, _) = fleet(
        &r.url,
        Some(OTHER),
        &["cancel", &hung, "--force", "--reason", "stuck"],
    )
    .await;
    assert_eq!(
        (code, out.as_str()),
        (0, format!("{hung} cancelled\n").as_str())
    );
    let (code, out, _) = fleet(&r.url, None, &["wait", &hung]).await;
    assert_eq!(code, 3);
    assert!(out.starts_with(&format!("{hung} CANCELLED")), "{out}");
    let events = r.ok(&["events", "--type", "job.cancel"]).await;
    assert!(
        events.contains("other-user") && events.contains("\"forced\":true"),
        "{events}"
    );
    r.script.lock().unwrap().hang = false;

    // Without --timeout a queued job is waited for.
    fleet(&r.url, auth, &["drain", "desktop"]).await;
    let queued = r.run(SHA_B).await;
    let args = ["wait", queued.as_str()];
    let waits = fleet(&r.url, None, &args);
    tokio::pin!(waits);
    let early = tokio::time::timeout(Duration::from_millis(500), &mut waits).await;
    assert!(early.is_err(), "it gave up on a queued job: {early:?}");
    fleet(&r.url, auth, &["undrain", "desktop"]).await;
    let (code, out, _) = waits.await;
    assert_eq!(code, 0, "{out}");

    // Unknown ids and bad arguments.
    for args in [
        &["job", "j-999999"][..],
        &["result", "j-999999"],
        &["wait", "j-999999"],
    ] {
        assert_eq!(fleet(&r.url, None, args).await.0, 4, "{args:?}");
    }
    assert_eq!(fleet(&r.url, Some(TOKEN), &["run", "abc123"]).await.0, 2);
    assert_eq!(
        fleet(&r.url, Some(TOKEN), &["run", SHA_A, "--arch", "sparc"])
            .await
            .0,
        2
    );
    assert_eq!(fleet(&r.url, None, &["job", "../machines"]).await.0, 2);
    assert_eq!(
        fleet(&r.url, None, &["wait", &id, "--timeout", "soon"])
            .await
            .0,
        2
    );
    // Later-phase commands are not there.
    assert_eq!(
        fleet(
            &r.url,
            Some(TOKEN),
            &["perf", SHA_A, SHA_B, "--host", "desktop"]
        )
        .await
        .0,
        2
    );
    assert_eq!(
        fleet(&r.url, Some(TOKEN), &["device", "pi1", SHA_A])
            .await
            .0,
        2
    );

    // Flakes, artifacts and the manifest comparison.
    // Nothing passed on a re-run, but t2 failed, and where is shown.
    let flakes = r.ok(&["flakes"]).await;
    assert!(flakes.starts_with("no flakes recorded\n"), "{flakes}");
    let machines = r.ok(&["flakes", "--machines"]).await;
    assert!(flakes.ends_with(&machines), "{flakes}");
    assert!(machines.contains("only desktop ran it"), "{machines}");
    assert_eq!(r.ok(&["flakes", "--chronic", "--json"]).await.trim(), "[]");
    let arts = r.ok(&["artifacts"]).await;
    assert!(
        arts.starts_with("KEY  ARCH  BOARD  KIND  SIZE  FILES  BUILT ON  GC  AGE\n"),
        "{arts}"
    );
    let key = detail.legs[0].key.clone().unwrap().to_string();
    let out = r.ok(&["manifest-compare", &key, "--host", "desktop"]).await;
    assert_eq!(out, format!("{key}: the same on every host compared\n"));
    assert_eq!(
        fleet(&r.url, None, &["manifest-compare", &key, "--host", "ghost"])
            .await
            .0,
        4
    );
    assert_eq!(
        fleet(
            &r.url,
            None,
            &["manifest-compare", "ffffffffffffffff", "--host", "desktop"]
        )
        .await
        .0,
        4
    );
    assert_eq!(fleet(&r.url, None, &["manifest-compare", &key]).await.0, 2);

    let _ = &r.core;
    r.running.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_queue_commands() {
    let r = rig().await;
    let out = r.ok(&["queue"]).await;
    assert!(
        out.starts_with("queue: off  batch size ") && out.ends_with("the queue is empty\n"),
        "{out}"
    );

    let lane = r.repo.commit(Some(&r.base), &[("x.txt", b"x\n")], "add x");
    r.repo.set_ref("refs/heads/lane/x", &lane);
    let (code, _, _) = fleet(
        &r.url,
        None,
        &["queue", "add", "x", lane.as_str(), "Merge lane x"],
    )
    .await;
    assert_eq!(code, 2, "no token");
    let out = r
        .ok(&[
            "queue",
            "add",
            "x",
            lane.as_str(),
            "Merge lane x",
            "--priority",
            "3",
        ])
        .await;
    let line = format!(
        "x {} is in the queue, priority 3, waiting\n",
        &lane.as_str()[..10]
    );
    assert_eq!(out, line, "one line about what changed");
    let out = r.ok(&["queue"]).await;
    assert!(
        out.contains("LANE  SHA         STATE    PRIO  STRIKES  BY        DESC / REASON\n"),
        "{out}"
    );
    assert!(
        out.contains(&format!(
            "x     {}  waiting  3     0        cli-user  Merge lane x",
            &lane.as_str()[..10]
        )),
        "{out}"
    );
    assert_eq!(
        fleet(
            &r.url,
            Some(TOKEN),
            &["queue", "add", "y", "abc", "short sha"]
        )
        .await
        .0,
        2
    );
    let q: QueueStatus = serde_json::from_str(&r.ok(&["queue", "--json"]).await).unwrap();
    assert_eq!(q.view.entries.len(), 1);
    assert_eq!(q.mode, "off");

    let out = r.ok(&["queue", "pause", "--reason", "release day"]).await;
    assert_eq!(out, "the queue is paused (release day (by cli-user))\n");
    let out = r.ok(&["queue"]).await;
    assert!(out.contains("PAUSED (release day (by cli-user))"), "{out}");
    let out = r.ok(&["queue", "resume", "--list"]).await;
    assert!(
        out.contains("batch size") && !out.contains("PAUSED"),
        "{out}"
    );
    assert!(r
        .ok(&["queue", "batch-size", "5"])
        .await
        .contains("batch size 5"));
    r.ok(&["queue", "batch-size", "auto"]).await;
    assert_eq!(
        fleet(&r.url, Some(TOKEN), &["queue", "batch-size", "0"])
            .await
            .0,
        2
    );
    assert_eq!(
        fleet(&r.url, Some(TOKEN), &["queue", "batch-size", "many"])
            .await
            .0,
        2
    );
    let out = r.ok(&["queue", "rm", "x"]).await;
    assert!(out.contains("removed"), "{out}");
    assert_eq!(
        fleet(&r.url, Some(TOKEN), &["queue", "rm", "nope"]).await.0,
        4
    );
    let hist = r.ok(&["queue", "history", "--since", "1d"]).await;
    assert!(
        hist.contains("queue.pause")
            && hist.contains("queue.resume")
            && hist.contains("queue.batch-size"),
        "{hist}"
    );
    let events: Vec<Event> =
        serde_json::from_str(&r.ok(&["queue", "history", "--json"]).await).unwrap();
    assert!(events.iter().all(|e| e.kind.starts_with("queue.")));

    // The push gate: clean is 0, findings are 1, and push-done needs a clean check.
    let clean = r.repo.commit(Some(&r.base), &[("a.txt", b"a\n")], "add a");
    let out = r.ok(&["queue", "push-check", clean.as_str()]).await;
    assert!(
        out.starts_with(&format!(
            "push-check {}: CLEAN  (1 commit since {})\n",
            &clean.as_str()[..10],
            &r.base.as_str()[..10]
        )),
        "{out}"
    );
    assert!(
        out.contains("  ok   attribution\n") && out.contains("  ok   fast-forward\n"),
        "{out}"
    );
    let marked = format!(
        "add b\n\nCo-Authored-By: {}{} <noreply@example.invalid>\n",
        "Cl", "aude"
    );
    let dirty = r.repo.commit(Some(&clean), &[("b.txt", b"b\n")], &marked);
    let (code, out, _) = fleet(
        &r.url,
        Some(TOKEN),
        &["queue", "push-check", dirty.as_str()],
    )
    .await;
    assert_eq!(code, 1);
    assert!(
        out.contains("REFUSED") && out.contains("  FAIL attribution\n"),
        "{out}"
    );
    let (code, _, err) = fleet(&r.url, Some(TOKEN), &["queue", "push-done", dirty.as_str()]).await;
    assert_eq!(code, exit::REFUSED, "{err:?}");
    r.ok(&["queue", "push-check", clean.as_str()]).await;
    let out = r.ok(&["queue", "push-done", clean.as_str()]).await;
    assert_eq!(
        out,
        format!("recorded: {} is pushed\n", &clean.as_str()[..10])
    );
    assert!(r
        .ok(&["queue"])
        .await
        .contains(&format!("last push: {}\n", &clean.as_str()[..10])));
    assert_eq!(
        fleet(&r.url, Some(TOKEN), &["queue", "push-check", SHA_B])
            .await
            .0,
        4
    );

    r.running.stop().await;
}

/// What was not tested is said in every summary, and only an accepted skip
/// leaves the exit code at 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn skipped_and_not_applicable_commands_are_never_called_passed() {
    let counts = "3 planned: 1 passed, 1 skipped, 1 not applicable";
    let r = rig_with(|c| {
        c.tasks.accepted_skips.push(AcceptedSkip {
            command: "t3".into(),
            arch: Arch::X86_64,
            reason: "no GPU on the farm".into(),
            whole_arch: false,
        })
    })
    .await;
    r.script.lock().unwrap().skips = true;
    let id = r.run(SHA_A).await;
    let (code, out, _) = fleet(&r.url, None, &["wait", &id, "--timeout", "30s"]).await;
    assert_eq!(code, 0, "{out}");
    assert!(
        out.starts_with(&format!("{id} PASS ({counts}): ")) && out.contains("t3 (no GPU)"),
        "{out}"
    );
    for args in [["job", &id], ["result", &id]] {
        let out = r.ok(&args).await;
        assert!(out.contains(counts), "{out}");
    }
    let out = r.ok(&["result", &id]).await;
    assert!(
        out.contains("not applicable, not tested:") && out.contains("aarch64 only"),
        "{out}"
    );
    let res: JobResult = serde_json::from_str(&r.ok(&["result", &id, "--json"]).await).unwrap();
    assert_eq!((res.ledger.ok, res.ledger.planned), (1, 3));
    assert_eq!((res.skipped.len(), res.not_applicable.len()), (1, 1));

    // The same without the config entry: no PASS, exit 3.
    let r = rig().await;
    r.script.lock().unwrap().skips = true;
    let id = r.run(SHA_A).await;
    let (code, out, _) = fleet(&r.url, None, &["wait", &id, "--timeout", "30s"]).await;
    assert_eq!(code, exit::INFRA, "{out}");
    assert!(
        out.contains("INFRA-ERROR") && out.contains("1 skipped (1 unexpected)"),
        "{out}"
    );
    let (code, out, _) = fleet(&r.url, None, &["result", &id, "--bad-only"]).await;
    assert_eq!(code, exit::INFRA);
    assert!(
        out.contains("t3") && out.contains("unexpected-skip"),
        "{out}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_by_hand_runs_nothing_else() {
    let r = rig().await;
    let id = r.ok(&["run", SHA_A, "--check", "rpi5"]).await;
    let id = id.trim();
    let (code, out, _) = fleet(&r.url, None, &["wait", id, "--timeout", "30s"]).await;
    assert_eq!((code, out.as_str()), (0, format!("{id} PASS\n").as_str()));
    let out = r.ok(&["job", id]).await;
    assert!(
        out.contains("cargo-check") && out.contains("rpi5-check  PASS"),
        "{out}"
    );
    assert!(out.contains("compile check"), "{out}");
    let d: JobDetail = serde_json::from_str(&r.ok(&["job", id, "--json"]).await).unwrap();
    assert_eq!(d.tasks.len(), 1);
    // It is a job of its own: the options of a test run do not go with it.
    let (code, _, err) = fleet(
        &r.url,
        None,
        &["run", SHA_A, "--check", "rpi5", "--suite", "boot"],
    )
    .await;
    assert_ne!(code, 0, "{err:?}");
}

// ----- evidence of failed commands

/// Packs what `task` left and sends it as the worker does.
async fn send_evidence(r: &Rig, task: &str, log: &str) -> Result<(), StoreError> {
    let tmp = tempfile::tempdir().unwrap();
    let fail = tmp.path().join("ws/logs/tests-x/fail/01-host_a.py");
    std::fs::create_dir_all(&fail).unwrap();
    let sum = r#"{"suite": "host:a.py --x 'y & z'", "secs": 1.0}"#;
    std::fs::write(fail.join("summary.json"), sum).unwrap();
    std::fs::write(fail.join("serial-full.log"), log).unwrap();
    let task = TaskId::new(task);
    let ended = evidence::Ended {
        task: &task,
        attempt: 1,
        workspace: &tmp.path().join("ws"),
        tmp_dir: None,
        bad: &[],
        outputs: &[],
    };
    let scrub = Scrubber::with_defaults(&ScrubConfig::default()).unwrap();
    assert_eq!(evidence::pack(tmp.path(), &ended, &scrub).unwrap(), 1);
    let dir = tmp.path().join(format!("evidence/{task}.a1"));
    let name = "01-host_a.py_--x__y___z";
    let data = std::fs::read(dir.join(format!("{name}.tar.zst"))).unwrap();
    let meta = std::fs::read(dir.join(format!("{name}.json"))).unwrap();
    let meta: EvidenceMeta = serde_json::from_slice(&meta).unwrap();
    let base = format!("http://{}", r.running.worker_addr);
    tokio::task::spawn_blocking(move || {
        let store = HttpStore::new(&HttpStoreCfg {
            base,
            ca: None,
            cert: None,
            key: None,
        });
        store?.put_evidence(task.as_str(), 1, name, &meta, &data)
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evidence_is_listed_fetched_and_linked() {
    let r = rig().await;
    let job = r.run(SHA_A).await;
    r.ok(&["wait", &job]).await;
    let task = format!("{job}.t1");
    assert!(r.ok(&["evidence", &task]).await.starts_with("none"));
    send_evidence(&r, &task, "boot\nthe last words\n")
        .await
        .unwrap();
    // Again after a reconnect: the same, not a second one.
    send_evidence(&r, &task, "boot\nthe last words\n")
        .await
        .unwrap();
    let list = r.ok(&["evidence", &task]).await;
    assert_eq!(list.lines().count(), 2, "{list}");
    assert!(list.contains("host:a.py --x 'y & z'"), "{list}");
    assert!(r
        .ok(&["evidence", &format!("{job}.t2")])
        .await
        .starts_with("none"));
    let to = tempfile::tempdir().unwrap();
    let dir = to.path().to_str().unwrap();
    let said = r.ok(&["evidence", &job, "--out", dir]).await;
    let got = said.split("  ").next().unwrap();
    let log = std::fs::read_to_string(format!("{got}/serial-full.log")).unwrap();
    assert_eq!(log, "boot\nthe last words\n");
    // On the task's page, with its name escaped.
    let page = reqwest::get(format!("{}/jobs/{job}/logs/{task}", r.url)).await;
    let page = page.unwrap().text().await.unwrap();
    assert!(
        page.contains("/evidence/") && page.contains("&#38; z"),
        "{page}"
    );
    // What nobody asked for, and names that lead elsewhere.
    let e = send_evidence(&r, "j-999999.t1", "x").await.unwrap_err();
    assert!(matches!(e, StoreError::Status(410, _)), "{e}");
    let bad = format!("{}/api/v1/jobs/{job}/evidence/..%2F{task}/x", r.url);
    assert_eq!(reqwest::get(bad).await.unwrap().status(), 400);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evidence_has_a_limit_and_respects_the_disk() {
    // Room for one archive, not for two.
    let r = rig_with(|c| c.disk.evidence_gb = 200.0 / (1u64 << 30) as f64).await;
    let job = r.run(SHA_A).await;
    r.ok(&["wait", &job]).await;
    for n in [1, 2] {
        send_evidence(&r, &format!("{job}.t{n}"), "log\n")
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let all = r.core.evidence(&JobId::new(job.clone())).await.unwrap();
    assert_eq!(all.len(), 1, "{all:?}");
    assert_eq!(all[0].task.as_str(), format!("{job}.t2"));
    // A full disk: later, says the worker, and keeps it.
    let r = rig_with(|c| {
        c.disk.stop_gb = 1e9;
        c.disk.warn_gb = 1e9;
    })
    .await;
    let job = r.run(SHA_A).await;
    r.ok(&["wait", &job]).await;
    r.core.tick().await.unwrap();
    let e = send_evidence(&r, &format!("{job}.t1"), "x")
        .await
        .unwrap_err();
    assert!(matches!(e, StoreError::Status(507, _)), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_speed_test_from_the_request_to_the_queue_entry() {
    let r = rig_with(|c| c.machines[0].tags.push(MachineTag::PerfHost)).await;
    let x = r.repo.commit(Some(&r.base), &[("x", b"x\n")], "x");
    r.repo.set_ref("refs/heads/lane/fast", &x);
    let (base, x) = (r.base.as_str(), x.as_str());
    let args = |pairs| {
        [
            "perf",
            base,
            x,
            "--arch",
            "x86_64",
            "--pairs",
            pairs,
            "--",
            "/bin/bench all",
        ]
    };
    let (code, _, e) = fleet(&r.url, Some(TOKEN), &args("2")).await;
    assert_eq!(
        (code, e.unwrap().message.contains("want 6 to 60")),
        (2, true)
    );
    let job = r.ok(&args("8")).await.trim().to_string();
    let (code, out, _) = fleet(&r.url, None, &["wait", &job]).await;
    assert_eq!(code, 1, "{out}");
    let (code, out, _) = fleet(&r.url, None, &["result", &job]).await;
    assert_eq!(code, 1);
    for want in [
        "/bin/bench all",
        "FAIL     BENCH op_ns  1004  1055    +5.0%   +5.0% to +5.0%  +0.0%      8",
        "limit 2%, 26 boots",
    ] {
        assert!(out.contains(want), "{want}: {out}");
    }
    let (_, out, _) = fleet(&r.url, None, &["result", &job, "--json"]).await;
    let v: JobResult = serde_json::from_str(&out).unwrap();
    assert_eq!(v.perf.unwrap().boots.len(), 26);
    // Its lane was found by the branch, and its queue entry shows it.
    let out = r
        .ok(&["queue", "add", "fast", x, "fast: x", "--list"])
        .await;
    let line = out.lines().find(|l| l.contains(&job)).unwrap();
    assert!(
        line.contains("fast  x86_64") && line.contains("1 slower"),
        "{out}"
    );

    // One commit, two boot options: built once, and said in the result.
    let job = r
        .ok(&[
            "perf",
            x,
            x,
            "--arch",
            "x86_64",
            "--pairs",
            "8",
            "--base-cmdline",
            "opt=off",
            "--cmdline",
            "opt=on",
            "--",
            "/bin/bench all",
        ])
        .await;
    let job = job.trim();
    fleet(&r.url, None, &["wait", job]).await;
    let (_, out, _) = fleet(&r.url, None, &["result", job]).await;
    assert!(
        out.contains("\nboot options: base \"opt=off\", commit \"opt=on\"\n"),
        "{out}"
    );
}
