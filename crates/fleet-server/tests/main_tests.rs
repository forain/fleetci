//! The scheduled run of main's tests that no batch runs, tests that never
//! pass on a machine, suites nobody has, and speed tests nobody needs.

mod common;

use axum::http::StatusCode;
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::config::{QueueMode, ServerConfig, SkipConfig};
use fleet_server::engine::main_tests::{SuiteOptions, ACTOR};
use fleet_server::git::testrepo::Repo;
use fleet_server::hub::Health;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

const MAIN: &str = "refs/heads/main";
const H: i64 = 3600;
/// Suite, command.
const HAS: [(&str, &str); 4] = [
    ("boot", "/bin/true"),
    ("gpu", "host:gpu.py"),
    ("one", "host:one.py"),
    ("wifi", "host:wifi.py"),
];

struct Rig {
    f: Fleet,
    repo: Repo,
    main: Sha,
    /// While set, tests run and do not end.
    hold: Arc<AtomicBool>,
}

/// The harness of the fake plans has the suites of `HAS`; the queue runs
/// `boot`. `fails` names a command and the machines on which it fails.
async fn rig(
    dir: &Path,
    fails: (&'static str, &'static [&'static str]),
    tweak: impl FnOnce(&mut ServerConfig),
) -> Rig {
    let repo = Repo::new(dir);
    let harness = "SUITES = {'boot': [], \"gpu\": []}\n";
    let main = repo.commit(None, &[("harness/run.py", harness.as_bytes())], "base");
    repo.set_ref(MAIN, &main);
    let mut cfg = fleet_config(dir);
    cfg.queue.mode = QueueMode::Live;
    cfg.queue.git_dir = Some(repo.git.dir().to_path_buf());
    cfg.main_tests.every_hours = 24;
    cfg.main_tests.offers = [("gpu".to_string(), vec!["desktop".into()])].into();
    let of = |suite: &str| SuiteOptions {
        suites: vec![suite.into()],
        ..Default::default()
    };
    cfg.main_tests.options = vec![
        SuiteOptions {
            env: [("WITH_GPU".to_string(), "1".to_string())].into(),
            needs: vec!["gpu".into()],
            ..of("gpu")
        },
        SuiteOptions {
            leave_out: Some("needs a radio".into()),
            ..of("wifi")
        },
    ];
    tweak(&mut cfg);
    cfg.validate().unwrap();
    let f = Fleet::start_with(dir, cfg, &["desktop", "mac", "pi1"], T0).await;
    let hold = Arc::new(AtomicBool::new(false));
    let held = hold.clone();
    f.set_hook(move |m, s, res| {
        let work = matches!(s.kind, TaskKind::Build | TaskKind::TestShard);
        if work && held.load(Ordering::SeqCst) {
            return Do::Hold;
        }
        if s.kind == TaskKind::Plan {
            let all = s.env.contains_key(ENV_LIST_SUITES);
            let asked = s.env.get("FLEET_SUITES").cloned().unwrap_or_default();
            let has = |suite: &str| all || asked.split([',', ' ']).any(|a| a == suite);
            res.planned = HAS
                .iter()
                .filter(|(suite, _)| has(suite))
                .map(|(suite, name)| PlannedCommand {
                    suite: suite.to_string(),
                    ..planned(name)
                })
                .collect();
        }
        for c in &mut res.commands {
            if c.name == fails.0 && fails.1.contains(&m) {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        if res.commands.iter().any(|c| c.status == CommandStatus::Fail) {
            res.rc = Some(1);
        }
        Do::Send
    });
    Rig {
        f,
        repo,
        main,
        hold,
    }
}

impl Rig {
    async fn jobs(&self) -> Vec<Job> {
        let all: Vec<Job> = get(&self.f.core, "/api/v1/jobs").await.parse();
        all.into_iter()
            .filter(|j| j.requested_by == ACTOR)
            .collect()
    }

    /// Steps until nothing of the schedule is open any more.
    async fn settle(&self) {
        for _ in 0..20 {
            self.f.core.main_tests_pump().await.unwrap();
            let open: Vec<JobId> = self
                .jobs()
                .await
                .into_iter()
                .filter(|j| j.verdict.is_none())
                .map(|j| j.id)
                .collect();
            if open.is_empty() {
                // What a step starts may have ended by now as well.
                let n = self.jobs().await.len();
                self.f.core.main_tests_pump().await.unwrap();
                if self.jobs().await.len() == n {
                    return;
                }
                continue;
            }
            for id in open {
                self.f.finished(&id).await;
            }
        }
        panic!(
            "the schedule does not come to an end: {:?}",
            self.jobs().await
        );
    }

    async fn test(&self, command: &str, arch: Arch) -> MainTestView {
        let all: Vec<MainTestView> = get(&self.f.core, "/api/v1/main-tests").await.parse();
        let mut of = all
            .into_iter()
            .filter(|t| t.command == command && t.arch == arch);
        of.next().unwrap_or_else(|| panic!("no {command}"))
    }

    async fn alerts(&self) -> Vec<String> {
        let h: Health = get(&self.f.core, "/api/v1/health").await.parse();
        h.alerts.into_iter().map(|a| a.text).collect()
    }
}

#[tokio::test]
async fn idle_machines_run_what_no_batch_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |_| {}).await;
    r.settle().await;
    let jobs = r.jobs().await;
    let mut ran: Vec<(String, &str, String)> = jobs
        .iter()
        .filter(|j| !j.spec.env.contains_key(ENV_LIST_SUITES))
        .inspect(|j| assert_eq!(j.spec.kind, JobKind::Soak, "not overdue yet"))
        .map(|j| {
            let on = j.spec.machine.as_ref().unwrap().to_string();
            (j.spec.suites.join(" "), j.spec.arches[0].as_str(), on)
        })
        .collect();
    ran.sort();
    // Neither the queue's suite nor the one left out, and the GPU only
    // where there is one.
    let names: Vec<(&str, &str)> = ran.iter().map(|(s, a, _)| (s.as_str(), *a)).collect();
    let a64 = Arch::Aarch64.as_str();
    let x64 = Arch::X86_64.as_str();
    assert_eq!(
        names,
        [("gpu", a64), ("gpu", x64), ("one", a64), ("one", x64)]
    );
    assert!(ran
        .iter()
        .filter(|j| j.0 == "gpu")
        .all(|j| j.2 == "desktop"));
    let gpu = jobs.iter().find(|j| j.spec.suites == ["gpu"]).unwrap();
    assert_eq!(gpu.spec.env["WITH_GPU"], "1");
    assert_eq!(gpu.spec.sha, r.main);

    let t = r.test("host:one.py", Arch::X86_64).await;
    assert!(t.last_pass.is_some() && !t.in_queue && t.applies, "{t:?}");
    let t = r.test("host:wifi.py", Arch::X86_64).await;
    assert_eq!(t.note.as_deref(), Some("left out: needs a radio"));
    assert!(!t.applies);
    assert!(r.test("/bin/true", Arch::X86_64).await.in_queue);
    let page = get(&r.f.core, "/tests").await;
    assert_eq!(page.status, StatusCode::OK);
    assert!(page.text.contains("host:one.py"));

    // Nothing more until a day has gone by.
    let n = jobs.len();
    r.f.clock.advance(23 * H);
    r.settle().await;
    assert_eq!(r.jobs().await.len(), n);
    r.f.clock.advance(2 * H);
    r.f.beat().await;
    r.settle().await;
    assert!(r.jobs().await.len() > n);
}

#[tokio::test]
async fn beside_other_work_only_an_overdue_suite_runs_and_one_at_a_time() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |_| {}).await;
    r.settle().await;
    let before: Vec<JobId> = r.jobs().await.into_iter().map(|j| j.id).collect();
    // Work that waits for ever: no machine does this check.
    let body = serde_json::json!({"kind": "cargo-check", "ref": SHA_A, "checks": ["none"]});
    r.f.submit(body).await;
    r.f.clock.advance(25 * H);
    r.f.beat().await;
    r.f.core.main_tests_pump().await.unwrap();
    let new: Vec<Job> = r.jobs().await;
    assert!(
        new.iter()
            .all(|j| j.verdict.is_some() || j.spec.env.contains_key(ENV_LIST_SUITES)),
        "due, but others wait: {new:?}"
    );
    r.f.clock.advance(24 * H);
    r.hold.store(true, Ordering::SeqCst);
    r.f.beat().await;
    for _ in 0..3 {
        r.f.core.main_tests_pump().await.unwrap();
    }
    let late = |l: Vec<Job>| -> Vec<JobId> {
        l.into_iter()
            .filter(|j| !before.contains(&j.id))
            .filter(|j| !j.spec.env.contains_key(ENV_LIST_SUITES))
            .inspect(|j| assert_eq!(j.spec.kind, JobKind::LaneRun))
            .map(|j| j.id)
            .collect()
    };
    let now = late(r.jobs().await);
    assert_eq!(now.len(), 1, "one at a time");
    let id = &now[0];
    let is_it = |_: &str, s: &TaskSpec| s.kind == TaskKind::TestShard && &s.job == id;
    let (on, shard) = r.f.offer_where("the overdue suite", is_it).await;
    r.hold.store(false, Ordering::SeqCst);
    r.f.release(&on, &shard.id);
    r.settle().await;
    assert_eq!(
        late(r.jobs().await).len(),
        4,
        "in the end each had its turn"
    );
}

#[tokio::test]
async fn a_suite_that_never_ran_waits_for_an_idle_machine_first() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |_| {}).await;
    let body = serde_json::json!({"kind": "cargo-check", "ref": SHA_A, "checks": ["none"]});
    r.f.submit(body).await;
    r.settle().await;
    let ran = |l: Vec<Job>| {
        let of = l.into_iter();
        of.filter(|j| !j.spec.env.contains_key(ENV_LIST_SUITES))
            .count()
    };
    assert_eq!(ran(r.jobs().await), 0, "listed only");
    r.f.clock.advance(49 * H);
    r.f.beat().await;
    r.settle().await;
    assert_eq!(ran(r.jobs().await), 4);
}

#[tokio::test]
async fn a_failure_is_mains_only_if_the_machine_cannot_be_the_cause() {
    let tmp = tempfile::tempdir().unwrap();
    // pi1 lacks something; mac is asked next.
    let r = rig(tmp.path(), ("host:one.py", &["pi1", "desktop"]), |c| {
        c.machines[0].tags.retain(|t| *t != MachineTag::TesterA64);
    })
    .await;
    r.settle().await;
    let t = r.test("host:one.py", Arch::Aarch64).await;
    assert!(t.last_pass.is_some(), "{t:?}");
    // For x86_64 there is only one machine, and it never passed there.
    let t = r.test("host:one.py", Arch::X86_64).await;
    assert_eq!((t.result.as_str(), t.last_pass), ("failed", None));
    assert!(t.note.unwrap().contains("never passed on desktop"));
    assert!(events_of(&r.f.core, "alert.main-test").await.is_empty());
    assert!(r.alerts().await.is_empty(), "{:?}", r.alerts().await);

    // Without a pass for a week: told once a day.
    r.f.clock.advance(8 * 24 * H);
    r.f.core.main_tests_pump().await.unwrap();
    r.f.core.main_tests_pump().await.unwrap();
    assert_eq!(
        events_of(&r.f.core, "alert.main-tests-stale").await.len(),
        1
    );
    let alerts = r.alerts().await;
    assert!(
        alerts.iter().any(|a| a.contains("host:one.py")),
        "{alerts:?}"
    );
}

#[tokio::test]
async fn a_suite_that_fails_on_two_machines_is_broken_on_main() {
    let tmp = tempfile::tempdir().unwrap();
    let everywhere: &[&str] = &["pi1", "mac", "desktop"];
    let r = rig(tmp.path(), ("host:one.py", everywhere), |_| {}).await;
    r.settle().await;
    let e = events_of(&r.f.core, "alert.main-test").await;
    assert_eq!(e.len(), 1, "aarch64 only: {e:?}");
    let alerts = r.alerts().await;
    assert!(
        alerts
            .iter()
            .any(|a| a.contains("suite one fails on main (aarch64)")),
        "{alerts:?}"
    );
}

#[tokio::test]
async fn one_suite_can_run_every_night_without_the_others() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |c| {
        c.main_tests.every_hours = 0;
        c.main_tests.options.push(SuiteOptions {
            suites: vec!["one".into()],
            arches: vec![Arch::X86_64],
            every_hours: Some(24),
            limit_s: Some(7200),
            ..Default::default()
        });
    })
    .await;
    r.hold.store(true, Ordering::SeqCst);
    // The first step asks for the suites, a later one starts what is due.
    for _ in 0..3 {
        r.f.core.main_tests_pump().await.unwrap();
        for j in r.jobs().await {
            if j.spec.env.contains_key(ENV_LIST_SUITES) {
                r.f.finished(&j.id).await;
            }
        }
    }
    let ran = |l: Vec<Job>| -> Vec<Job> {
        let of = l.into_iter();
        of.filter(|j| !j.spec.env.contains_key(ENV_LIST_SUITES))
            .collect()
    };
    let new = ran(r.jobs().await);
    assert_eq!(new.len(), 1, "{new:?}");
    assert_eq!(new[0].spec.suites, ["one"]);
    r.hold.store(false, Ordering::SeqCst);
    let build = |_: &str, s: &TaskSpec| s.kind == TaskKind::Build && s.job == new[0].id;
    let (on, b) = r.f.offer_where("its build", build).await;
    r.f.release(&on, &b.id);
    let shard = |_: &str, s: &TaskSpec| s.kind == TaskKind::TestShard && s.job == new[0].id;
    let (_, s) = r.f.offer_where("the suite", shard).await;
    // Nobody knows the command yet: a guess of a minute gives it 1080 s.
    assert_eq!(s.command_timeouts["host:one.py"], 7200);
    assert!(s.timeout_s >= 7200, "{}", s.timeout_s);
    r.settle().await;
    assert_eq!(ran(r.jobs().await).len(), 1);
    r.f.clock.advance(25 * H);
    r.f.beat().await;
    r.settle().await;
    assert_eq!(ran(r.jobs().await).len(), 2);
    // Tests that nobody runs are no reason for an alert.
    r.f.clock.advance(8 * 24 * H);
    let alerts = r.alerts().await;
    assert!(
        !alerts.iter().any(|a| a.contains("host:gpu.py")),
        "{alerts:?}"
    );
}

#[tokio::test]
async fn off_means_that_nothing_happens() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |c| c.main_tests.every_hours = 0).await;
    r.f.core.main_tests_pump().await.unwrap();
    r.f.advance(3 * 24 * H).await;
    assert!(r.jobs().await.is_empty());
}

#[tokio::test]
async fn a_suite_that_does_not_exist_is_refused_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |c| {
        c.main_tests.every_hours = 0;
        c.tasks.guest_test_paths = vec!["harness".into()];
    })
    .await;
    let run = |suites: &[&str], sha: &Sha| {
        serde_json::json!({"kind": "lane-run", "ref": sha, "suites": suites}).to_string()
    };
    let p = post(&r.f.core, "/api/v1/jobs", &run(&["boot", "bot"], &r.main)).await;
    assert_eq!(p.status, StatusCode::BAD_REQUEST);
    assert!(p.text.contains("no suite bot"), "{}", p.text);
    let p = post(&r.f.core, "/api/v1/jobs", &run(&["boot", "gpu"], &r.main)).await;
    assert_eq!(p.status, StatusCode::OK, "{}", p.text);
    // A harness that writes its suites otherwise: the plan step decides.
    let odd = r
        .repo
        .commit(None, &[("harness/run.py", b"boot = []\n")], "odd");
    let p = post(&r.f.core, "/api/v1/jobs", &run(&["bot"], &odd)).await;
    assert_eq!(p.status, StatusCode::OK, "{}", p.text);
}

#[tokio::test]
async fn a_test_that_never_passes_on_a_machine_is_not_flaky() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("/bin/true", &["mac"]), |c| {
        c.main_tests.every_hours = 0;
        // The faster mac gets it first, pi1 second.
        c.machines[0].tags.retain(|t| *t != MachineTag::TesterA64);
    })
    .await;
    let mut n = 0;
    for i in 0..12 {
        let sha = r
            .repo
            .commit(None, &[("x", format!("{i}").as_bytes())], "x");
        let j = r.f.lane_run(sha.as_str(), &["aarch64"]).await;
        assert_eq!(r.f.finished(&j.id).await.verdict, Some(Verdict::Pass));
        n +=
            r.f.offers_of(&j.id, TaskKind::TestShard)
                .iter()
                .filter(|(m, _)| m == "mac")
                .count();
    }
    assert!(n >= 3, "mac was not asked often enough: {n}");
    let e = events_of(&r.f.core, "alert.never-passes").await;
    assert_eq!(e.len(), 1, "told once: {e:?}");
    assert!(r
        .alerts()
        .await
        .iter()
        .any(|a| a.contains("never passes on mac")));
    let list: Vec<MachineFlakes> = get(&r.f.core, "/api/v1/flakes/machines").await.parse();
    assert_eq!(list[0].pattern(), "never passes on mac");

    // Skip-listed there, it is nothing to be told of any more.
    let mut cfg = r.f.core.config().clone();
    cfg.skip.push(SkipConfig {
        command: "/bin/true".into(),
        class: None,
        machine: Some("mac".into()),
        only_on: Vec::new(),
        reason: "cannot pass there".into(),
    });
    drop(r.f);
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac", "pi1"], T0).await;
    let h: Health = get(&f.core, "/api/v1/health").await.parse();
    assert!(
        !h.alerts.iter().any(|a| a.text.contains("never passes")),
        "{:?}",
        h.alerts
    );
}

#[tokio::test]
async fn a_suite_with_a_large_guest_runs_only_where_it_fits() {
    let tmp = tempfile::tempdir().unwrap();
    // Every fake machine has 64000 MB; the mac is made to say it has less.
    let large = |mem_mb| SuiteOptions {
        suites: vec!["one".into()],
        mem_mb: Some(mem_mb),
        ..Default::default()
    };
    let r = rig(tmp.path(), ("", &[]), |c| {
        c.main_tests.options.push(large(20_000));
    })
    .await;
    r.settle().await;
    let of_one: Vec<Job> = r
        .jobs()
        .await
        .into_iter()
        .filter(|j| j.spec.suites == ["one"])
        .collect();
    assert_eq!(of_one.len(), 2);
    for j in &of_one {
        let shards = r.f.offers_of(&j.id, TaskKind::TestShard);
        assert!(!shards.is_empty());
        for (_, s) in shards {
            assert_eq!(s.requirements.mem_mb, 20_000);
        }
    }
    let other = r.jobs().await;
    let gpu = other.iter().find(|j| j.spec.suites == ["gpu"]).unwrap();
    let (_, s) = &r.f.offers_of(&gpu.id, TaskKind::TestShard)[0];
    assert!(s.requirements.mem_mb < 20_000);

    // More than any machine has: not started, and the list says why.
    let dir = tmp.path().join("none");
    std::fs::create_dir(&dir).unwrap();
    let r = rig(&dir, ("", &[]), |c| {
        c.main_tests.options.push(large(100_000));
    })
    .await;
    r.settle().await;
    assert!(r.jobs().await.iter().all(|j| j.spec.suites != ["one"]));
    let t = r.test("host:one.py", Arch::X86_64).await;
    assert_eq!(
        t.note.as_deref(),
        Some("no machine has: 100000 MB of memory")
    );
}

#[tokio::test]
async fn a_waiting_speed_test_goes_when_its_lane_moves_on() {
    let tmp = tempfile::tempdir().unwrap();
    for drop in [false, true] {
        let dir = tmp.path().join(drop.to_string());
        std::fs::create_dir(&dir).unwrap();
        let r = rig(&dir, ("", &[]), |c| {
            c.main_tests.every_hours = 0;
            c.perf.drop_superseded = drop;
            c.machines[0].tags.push(MachineTag::PerfHost);
        })
        .await;
        let first = r.repo.commit(Some(&r.main), &[("a", b"1")], "a");
        r.repo.set_ref("refs/heads/lane/a", &first);
        // Its images are never ready: it waits.
        r.hold.store(true, Ordering::SeqCst);
        let body = serde_json::json!({"kind": "perf", "ref": first, "arches": ["x86_64"], "lane": "a",
                                      "perf": {"base": r.main, "command": "/bin/bench", "pairs": 8}});
        let job = r.f.submit(body).await;
        r.f.core.drop_superseded_perf().await.unwrap();
        let get_job = || async {
            let d: JobDetail = get(&r.f.core, &format!("/api/v1/jobs/{}", job.id))
                .await
                .parse();
            d.job
        };
        assert_eq!(get_job().await.verdict, None);
        let next = r.repo.commit(Some(&first), &[("a", b"2")], "a again");
        r.repo.set_ref("refs/heads/lane/a", &next);
        r.f.core.drop_superseded_perf().await.unwrap();
        let j = get_job().await;
        if drop {
            assert_eq!(j.verdict, Some(Verdict::Cancelled));
            assert!(j.note.unwrap().contains("its lane a is at"));
        } else {
            assert_eq!(j.verdict, None);
        }
    }
}

fn only_on(command: &str, machine: &str) -> SkipConfig {
    SkipConfig {
        command: command.into(),
        class: None,
        machine: None,
        only_on: vec![machine.into()],
        reason: "needs what only that machine has".into(),
    }
}

/// Architecture and machine of every job of a suite.
fn places(jobs: &[Job], suite: &str) -> Vec<(Arch, String)> {
    let of = jobs.iter().filter(|j| j.spec.suites == [suite]);
    of.map(|j| {
        let on = j.spec.machine.as_ref().expect("a machine is chosen");
        (j.spec.arches[0], on.to_string())
    })
    .collect()
}

#[tokio::test]
async fn a_suite_goes_only_to_a_machine_that_may_run_its_commands() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), ("", &[]), |c| {
        c.skip.push(only_on("host:one.py", "mac"));
    })
    .await;
    r.settle().await;
    // The mac has no x86_64 guests, so nothing is started there.
    assert_eq!(
        places(&r.jobs().await, "one"),
        [(Arch::Aarch64, "mac".to_string())]
    );
    let t = r.test("host:one.py", Arch::Aarch64).await;
    assert_eq!(t.note, None);
    let t = r.test("host:one.py", Arch::X86_64).await;
    let note = t.note.unwrap();
    assert!(note.starts_with("no machine may run it: "), "{note}");
}

#[tokio::test]
async fn that_no_machine_is_online_is_said_only_while_it_is_true() {
    let tmp = tempfile::tempdir().unwrap();
    let mut r = rig(tmp.path(), ("", &[]), |c| {
        c.skip.push(only_on("host:one.py", "mac"));
    })
    .await;
    // Something else is open: the suites are listed, and none is started.
    let body = serde_json::json!({"kind": "cargo-check", "ref": SHA_A, "checks": ["none"]});
    r.f.submit(body).await;
    r.settle().await;
    r.f.kill("mac").await;
    r.f.clock.advance(H);
    r.f.beat().await;
    r.f.core.main_tests_pump().await.unwrap();
    let t = r.test("host:one.py", Arch::Aarch64).await;
    assert_eq!(t.note.as_deref(), Some("none of its machines is online"));
    r.f.connect("mac").await;
    r.f.beat().await;
    r.f.core.main_tests_pump().await.unwrap();
    let t = r.test("host:one.py", Arch::Aarch64).await;
    assert_eq!(t.note, None);
}
