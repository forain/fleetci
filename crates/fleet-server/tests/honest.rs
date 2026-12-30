//! A result never claims more than happened (design 8.4, 8.6): commands of
//! the other architecture, commands that skip themselves, passes nothing
//! shows to be one, failures the harness retried away, and commands that
//! run alone on their machine.

mod common;

use axum::http::StatusCode;
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::config::{AcceptedSkip, ServerConfig};
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

const X: &str = "host:x.py";

fn accepted(command: &str, whole_arch: bool) -> AcceptedSkip {
    AcceptedSkip {
        command: command.into(),
        arch: Arch::Aarch64,
        reason: "tested on x86_64".into(),
        whole_arch,
    }
}

async fn fleet(dir: &Path, tweak: impl FnOnce(&mut ServerConfig)) -> Fleet {
    let mut cfg = fleet_config(dir);
    tweak(&mut cfg);
    let f = Fleet::start_with(dir, cfg, &["desktop", "mac", "pi1"], T0).await;
    f.set_plan(&["t1", X]);
    f
}

/// Lets `X` skip itself on the machines named.
fn skip_on(f: &Fleet, machines: &'static [&'static str]) {
    f.set_hook(move |m, _, r| {
        if machines.contains(&m) {
            for c in r.commands.iter_mut().filter(|c| c.name == X) {
                c.status = CommandStatus::Skip;
                c.detail = Some("no GPU".into());
            }
        }
        Do::Send
    });
}

/// The machines that were given `X`, in order.
fn asked(f: &Fleet, job: &Job) -> Vec<String> {
    f.offers_of(&job.id, TaskKind::TestShard)
        .into_iter()
        .filter(|(_, s)| s.commands.iter().any(|c| c.name == X))
        .map(|(m, _)| m)
        .collect()
}

fn row<'a>(r: &'a JobResult, name: &str) -> &'a LedgerRow {
    r.commands.iter().find(|c| c.command == name).unwrap()
}

#[tokio::test]
async fn a_command_of_the_other_architecture_is_never_sent_and_never_passed() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    f.set_hook(|_, s, r| {
        if s.requirements.arch == Arch::Aarch64 {
            for p in r.planned.iter_mut().filter(|p| p.name == X) {
                p.not_applicable = Some("x86_64 only".into());
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &[]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    for (_, s) in f.offers_of(&job.id, TaskKind::TestShard) {
        assert!(
            s.requirements.arch == Arch::X86_64 || s.commands.iter().all(|c| c.name != X),
            "sent to an aarch64 tester"
        );
    }
    let res = f.result(&job.id).await;
    assert_eq!(res.ledger.text(), "4 planned: 3 passed, 1 not applicable");
    assert_eq!((res.ledger.ok, res.ledger.not_applicable), (3, 1));
    assert_eq!(res.not_applicable.len(), 1);
    let r = &res.not_applicable[0];
    assert_eq!((r.command.as_str(), r.arch), (X, Arch::Aarch64));
    assert_eq!(r.verdict, "not-applicable");
    assert_eq!(r.reason.as_deref(), Some("x86_64 only"));
    assert!(r.attempts.is_empty());
    let events = events_of(&f.core, "job.finished").await;
    assert_eq!(
        events[0].detail["summary"],
        "4 planned: 3 passed, 1 not applicable"
    );
    let list = get(&f.core, "/jobs").await.text;
    assert!(
        list.contains("4 planned: 3 passed, 1 not applicable"),
        "the list says it for ended jobs too"
    );
    let wait: WaitResult = get(&f.core, &format!("/api/v1/jobs/{}/wait?timeout=1", job.id))
        .await
        .parse();
    assert_eq!(wait.ledger, Some(res.ledger));

    // A leg of nothing else tested nothing: no PASS, and nothing was sent.
    f.set_plan(&[X]);
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    assert!(done.note.unwrap().contains("nothing was tested"));
    assert!(f.offers_of(&job.id, TaskKind::TestShard).is_empty());
}

#[tokio::test]
async fn a_skip_is_tried_on_the_other_machines_before_it_counts() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    skip_on(&f, &["mac", "desktop"]);
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let asked = asked(&f, &job);
    assert_eq!(asked.last().map(String::as_str), Some("pi1"), "{asked:?}");
    let res = f.result(&job.id).await;
    assert_eq!(res.ledger.text(), "2 planned: 2 passed");
    let r = row(&res, X);
    assert_eq!(r.verdict, "ok");
    assert_eq!(r.attempts[0].detail.as_deref(), Some("no GPU"));
}

/// A machine that skipped a command is not given it again while others are
/// left, however long they stay busy (it was once taken as final after the
/// second skip on the same machine).
#[tokio::test]
async fn a_skip_waits_for_busy_machines_and_never_returns_to_the_one_that_skipped() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    let skipped = Arc::new(AtomicU32::new(0));
    let s = skipped.clone();
    f.set_hook(move |m, spec, r| {
        if spec.commands.iter().all(|c| c.name != X) {
            return Do::Send;
        }
        if m == "pi1" {
            s.fetch_add(1, Ordering::SeqCst);
            for c in r.commands.iter_mut().filter(|c| c.name == X) {
                c.status = CommandStatus::Skip;
                c.detail = Some("no GICv3".into());
            }
            return Do::Send;
        }
        // The others take it only after the Pi was asked, and then are busy.
        Do::Refuse("no-room: busy".into())
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    f.offer_where("the Pi skips it", |m, s| {
        m == "pi1" && s.commands.iter().any(|c| c.name == X)
    })
    .await;
    for _ in 0..30 {
        f.advance(60).await;
    }
    assert_eq!(
        asked(&f, &job).iter().filter(|m| *m == "pi1").count(),
        1,
        "{:?}",
        f.offer_log()
    );
    assert_eq!(skipped.load(Ordering::SeqCst), 1);
    let (now, timed_out) = f.core.wait_job(&job.id, Duration::ZERO).await.unwrap();
    assert!(timed_out, "not given up: {:?} {:?}", now.verdict, now.note);
    // A machine that is free runs it.
    f.set_hook(|_, _, _| Do::Send);
    f.advance(60).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
}

#[tokio::test]
async fn a_skip_on_every_machine_passes_only_when_the_config_accepts_it() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    skip_on(&f, &["mac", "desktop", "pi1"]);
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "no silent PASS");
    let note = done.note.unwrap();
    assert!(
        note.contains("unexpected") && note.contains(X) && note.contains("no GPU"),
        "{note}"
    );
    let mut all = asked(&f, &job);
    all.sort();
    assert_eq!(all, ["desktop", "mac", "pi1"], "each machine once");
    let res = f.result(&job.id).await;
    assert_eq!(
        res.ledger.text(),
        "2 planned: 1 passed, 1 skipped (1 unexpected)"
    );
    assert_eq!(res.bad.len(), 1);
    assert_eq!(res.bad[0].verdict, "unexpected-skip");
    // It can be run again like any other bad command.
    let r = post(
        &f.core,
        &format!("/api/v1/jobs/{}/retry", job.id),
        r#"{"only_bad": true}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);

    // Accepted for the architecture: a PASS that says what it lacks. No
    // other machine is asked when the config says that would be no use.
    for whole_arch in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let f = fleet(tmp.path(), |c| {
            c.tasks.accepted_skips.push(accepted(X, whole_arch));
        })
        .await;
        skip_on(&f, &["mac", "desktop", "pi1"]);
        let job = f.lane_run(SHA_A, &["aarch64"]).await;
        let done = f.finished(&job.id).await;
        assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
        assert!(done.note.unwrap().contains("skipped: host:x.py (no GPU)"));
        assert_eq!(asked(&f, &job).len(), if whole_arch { 1 } else { 3 });
        let res = f.result(&job.id).await;
        assert_eq!(res.ledger.text(), "2 planned: 1 passed, 1 skipped");
        assert!(res.bad.is_empty());
        assert_eq!(res.skipped[0].verdict, "skipped");
        // The entry is for aarch64 only.
        f.set_hook(|_, _, r| {
            for c in r.commands.iter_mut().filter(|c| c.name == X) {
                c.status = CommandStatus::Skip;
            }
            Do::Send
        });
        let job = f.lane_run(SHA_B, &["x86_64"]).await;
        assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::InfraError));
    }
}

#[tokio::test]
async fn a_machine_that_is_away_is_named_not_waited_for() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = fleet_config(tmp.path());
    let f = Fleet::start_with(tmp.path(), cfg, &["mac"], T0).await;
    f.set_plan(&["t1", X]);
    skip_on(&f, &["mac"]);
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let note = done.note.unwrap();
    assert!(
        note.contains("not tried on") && note.contains("pi1") && note.contains("desktop"),
        "{note}"
    );
}

/// A worker from before the logs were read reports a script that did
/// nothing as ok after 0.0 s.
#[tokio::test]
async fn a_pass_in_no_time_from_an_old_worker_is_not_believed() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    f.set_hook(|_, _, r| {
        for c in r.commands.iter_mut() {
            c.seconds = 0.0;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    let res = f.result(&job.id).await;
    assert_eq!(row(&res, X).verdict, "unexpected-skip");
    assert_eq!(row(&res, "t1").verdict, "ok", "a guest command has no log");
    // A worker that read the log says so, and is believed.
    f.set_hook(|_, _, r| {
        for c in r.commands.iter_mut() {
            c.seconds = 0.0;
            c.detail = Some(RAN_BY_ITS_LOG.into());
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
}

#[tokio::test]
async fn every_try_is_counted_and_shown() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    // Fails twice, passes on the third run.
    let runs = Arc::new(AtomicU32::new(0));
    let n = runs.clone();
    f.set_hook(move |_, _, r| {
        for c in r.commands.iter_mut().filter(|c| c.name == X) {
            if n.fetch_add(1, Ordering::SeqCst) < 2 {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    let res = f.result(&job.id).await;
    assert_eq!(res.flaky_ok[0].story(), "passed on try 3 of 3");
    assert_eq!(
        res.ledger.text(),
        "2 planned: 2 passed (1 only on a re-run)"
    );
    let flakes: Vec<FlakeView> = get(&f.core, "/api/v1/flakes").await.parse();
    assert_eq!((flakes[0].last_failures, flakes[0].last_tries), (2, 3));

    // A failure the harness retried away by itself (flake=1/2) is no plain ok.
    f.set_hook(|_, _, r| {
        for c in r.commands.iter_mut().filter(|c| c.name == X) {
            c.prior_failures = 1;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    let res = f.result(&job.id).await;
    assert_eq!((res.ledger.ok, res.ledger.flaky_ok), (1, 1));
    assert_eq!(res.flaky_ok[0].story(), "passed on try 2 of 2");
    let flakes: Vec<FlakeView> = get(&f.core, "/api/v1/flakes").await.parse();
    assert_eq!(
        (
            flakes[0].total,
            flakes[0].last_failures,
            flakes[0].last_tries
        ),
        (2, 1, 2)
    );
}

/// The disk of a machine hung: the next try is on another one at once, and
/// the failure stays in the result with its cause.
#[tokio::test]
async fn a_failure_on_a_host_that_stood_still_is_repeated_elsewhere() {
    const WHY: &str = "rc 1; host stall: the disk completed nothing for 20 s";
    for stalled in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let f = fleet(tmp.path(), |_| {}).await;
        let runs = AtomicU32::new(0);
        f.set_hook(move |_, _, r| {
            for c in r.commands.iter_mut().filter(|c| c.name == X) {
                if runs.fetch_add(1, Ordering::SeqCst) == 0 {
                    c.status = CommandStatus::Fail;
                    c.rc = Some(1);
                    c.detail = stalled.then(|| WHY.into());
                }
            }
            Do::Send
        });
        let job = f.lane_run(SHA_A, &["aarch64"]).await;
        assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
        let asked = asked(&f, &job);
        assert_eq!(asked.len(), 2);
        assert_eq!(asked[0] != asked[1], stalled, "{asked:?}");
        let res = f.result(&job.id).await;
        assert_eq!((res.ledger.ok, res.ledger.flaky_ok), (1, 1));
        let first = &res.flaky_ok[0].attempts[0];
        assert_eq!(first.detail.as_deref(), stalled.then_some(WHY));
        let events = events_of(&f.core, "job.flaky-rerun").await;
        let days: Vec<FlakeDay> = get(&f.core, "/api/v1/flakes/days").await.parse();
        let on = days.iter().find(|d| d.machine.as_str() == asked[0]);
        let on = on.unwrap();
        assert_eq!((on.flaky, on.host_stall), (1, u32::from(stalled)));
        assert_eq!(days.iter().map(|d| d.flaky).sum::<u32>(), 1);
        assert_eq!(days.iter().map(|d| d.tries).sum::<u32>(), 3);
        let named = if stalled { vec![X] } else { vec![] };
        assert_eq!(events[0].detail["host_stalled"], serde_json::json!(named));
    }
}

/// A job stored before there were skips: the records lack every new field.
#[tokio::test]
async fn jobs_from_before_still_load() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    f.finished(&job.id).await;
    let file = f.core.config().db_path.clone();
    let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", file.display()))
        .await
        .unwrap();
    for path in [
        "$.skipped",
        "$.summary.not_applicable",
        "$.summary.skipped",
        "$.summary.unexpected_skips",
    ] {
        sqlx::query("UPDATE job_legs SET data = json_remove(data, ?1)")
            .bind(path)
            .execute(&pool)
            .await
            .unwrap();
    }
    // As the old server stored a script that did nothing: ok after 0.0 s.
    sqlx::query("UPDATE commands SET seconds = 0.0")
        .execute(&pool)
        .await
        .unwrap();
    let res = f.result(&job.id).await;
    assert_eq!(res.verdict, Some(Verdict::Pass));
    assert_eq!(res.ledger.text(), "2 planned: 2 passed");
    assert_eq!(
        row(&res, X).verdict,
        "ok",
        "a closed ledger is not rewritten"
    );
    let page = get(&f.core, &format!("/jobs/{}", job.id)).await;
    assert_eq!(page.status, StatusCode::OK);
}

/// The shards offered so far that hold `name`, with their machine.
fn shards_with(f: &Fleet, name: &str) -> Vec<(String, TaskSpec)> {
    f.offers()
        .into_iter()
        .filter(|(_, s)| s.kind == TaskKind::TestShard && s.commands.iter().any(|c| c.name == name))
        .collect()
}

#[tokio::test]
async fn an_exclusive_command_runs_alone_and_the_other_machines_go_on() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |c| {
        c.tasks.exclusive_commands = vec!["lat".into()];
    })
    .await;
    f.set_plan(&["t1", "lat", "t2"]);
    f.set_hook(|_, s, _| {
        if s.commands.iter().any(|c| c.name == "lat") {
            Do::Hold
        } else {
            Do::Send
        }
    });
    let first = f.lane_run(SHA_A, &["aarch64"]).await;
    let (host, lat) = f
        .offer_where("the exclusive shard", |_, s| {
            s.commands.iter().any(|c| c.name == "lat")
        })
        .await;
    assert_eq!(lat.commands.len(), 1, "a shard of its own");
    assert_eq!(lat.requirements.exclusive, Exclusive::Quiet);
    let before = f.offers().iter().filter(|(m, _)| m == &host).count();

    // Another job comes meanwhile. It ends, on the other machines.
    f.set_plan(&["t1", "t2"]);
    let second = f.lane_run(SHA_B, &["aarch64"]).await;
    let done = f.finished(&second.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let used: Vec<String> = f
        .offers_of(&second.id, TaskKind::TestShard)
        .into_iter()
        .map(|(m, _)| m)
        .collect();
    assert!(!used.contains(&host), "{used:?} beside {host}");
    let after = f.offers().iter().filter(|(m, _)| m == &host).count();
    assert_eq!(before, after, "nothing was sent to {host} meanwhile");

    f.release(&host, &lat.id);
    let done = f.finished(&first.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    // The machine is open again, and no lease is left behind.
    f.core.schedule().await.unwrap();
    assert!(f.core.db().leases().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_busy_machine_drains_for_an_exclusive_shard() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |c| {
        c.tasks.exclusive_commands = vec!["lat".into()];
    })
    .await;
    // Only the desktop tests x86_64. One shard runs there already.
    f.set_hook(|_, s, _| {
        if s.kind == TaskKind::TestShard {
            Do::Hold
        } else {
            Do::Send
        }
    });
    f.set_plan(&["t1"]);
    let busy = f.lane_run(SHA_A, &["x86_64"]).await;
    let (_, running) = f
        .offer_where("the first shard", |_, s| s.kind == TaskKind::TestShard)
        .await;
    f.set_plan(&["lat"]);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    for _ in 0..400 {
        if !f.core.db().leases().await.unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let leases = f.core.db().leases().await.unwrap();
    assert_eq!(leases.len(), 1, "the desktop is kept for it");
    assert!(
        shards_with(&f, "lat").is_empty(),
        "not beside another shard"
    );
    f.release("desktop", &running.id);
    f.finished(&busy.id).await;
    let (_, lat) = f
        .offer_where("the exclusive shard", |_, s| {
            s.commands.iter().any(|c| c.name == "lat")
        })
        .await;
    f.release("desktop", &lat.id);
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
}

#[tokio::test]
async fn a_flaky_rerun_of_an_exclusive_command_is_exclusive_too() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |c| {
        // By suite: the fake plan puts every command into "boot".
        c.tasks.exclusive_commands = vec!["boot".into()];
    })
    .await;
    let failed = Arc::new(AtomicU32::new(0));
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard && failed.fetch_add(1, Ordering::SeqCst) == 0 {
            r.commands[0].status = CommandStatus::Fail;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    let shards = f.offers_of(&job.id, TaskKind::TestShard);
    assert_eq!(shards.len(), 2);
    assert!(shards
        .iter()
        .all(|(_, s)| s.requirements.exclusive == Exclusive::Quiet));
}

/// Runs the scheduler until `done` holds.
async fn until<F: std::future::Future<Output = bool>>(what: &str, f: &Fleet, done: impl Fn() -> F) {
    for _ in 0..400 {
        if done().await {
            return;
        }
        f.core.schedule().await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("{what}: {:?}", f.offer_log());
}

fn is_lat(s: &TaskSpec) -> bool {
    s.commands.iter().any(|c| c.name == "lat")
}

#[tokio::test]
async fn exclusive_shards_of_all_jobs_share_one_drain_and_the_next_one_waits() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |c| {
        c.tasks.exclusive_commands = vec!["lat".into()];
    })
    .await;
    // Recorded runs, so that there are estimates.
    f.set_plan(&["t1", "lat"]);
    let warm = f.lane_run(SHA_A, &["x86_64"]).await;
    f.finished(&warm.id).await;
    let hold = |f: &Fleet| {
        f.set_hook(|_, s, _| match s.kind {
            TaskKind::TestShard => Do::Hold,
            _ => Do::Send,
        })
    };
    hold(&f);
    f.set_plan(&["t1"]);
    let busy = f.lane_run(SHA_A, &["x86_64"]).await;
    let (_, running) = f
        .offer_where("the busy shard", |_, s| {
            s.job == busy.id && s.kind == TaskKind::TestShard
        })
        .await;
    let held = || async { events_of(&f.core, "lease.held").await.len() };
    let before = held().await;

    // Three jobs with one exclusive shard each wait for the desktop.
    f.set_plan(&["lat"]);
    let mut jobs = Vec::new();
    for _ in 0..3 {
        jobs.push(f.lane_run(SHA_A, &["x86_64"]).await);
    }
    until("one hold", &f, || async { held().await == before + 1 }).await;
    f.release("desktop", &running.id);
    f.finished(&busy.id).await;
    for n in 0..3 {
        let mine = || {
            let seen: Vec<TaskSpec> = f
                .offers()
                .into_iter()
                .map(|(_, s)| s)
                .filter(|s| is_lat(s) && jobs.iter().any(|j| j.id == s.job))
                .collect();
            seen
        };
        until("the next exclusive shard", &f, || async {
            mine().len() == n + 1
        })
        .await;
        // One at a time.
        f.core.schedule().await.unwrap();
        assert_eq!(mine().len(), n + 1);
        f.release("desktop", &mine()[n].id);
    }
    for j in &jobs {
        assert_eq!(f.finished(&j.id).await.verdict, Some(Verdict::Pass));
    }
    f.core.schedule().await.unwrap();
    // A job that was planned late found the desktop empty: no new drain.
    let drains = || async {
        let ev = events_of(&f.core, "lease.released").await;
        ev.iter().filter(|e| e.detail["drained"] == true).count()
    };
    assert_eq!(drains().await, 1, "one drain for all three");
    let before = held().await;
    assert!(f.core.db().leases().await.unwrap().is_empty());

    // Soon after, the busy desktop is not emptied again ...
    f.set_plan(&["t1"]);
    let busy = f.lane_run(SHA_A, &["x86_64"]).await;
    let (_, running) = f
        .offer_where("the second busy shard", |_, s| {
            s.job == busy.id && s.kind == TaskKind::TestShard
        })
        .await;
    f.set_plan(&["lat"]);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    until("it is planned", &f, || async {
        let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", job.id))
            .await
            .parse();
        // ... and the time left says so: the pause is half an hour.
        d.remaining_s.is_some_and(|s| s > 1700)
    })
    .await;
    assert_eq!(held().await, before);
    // ... but once it is empty by itself it takes the shard at once.
    f.release("desktop", &running.id);
    let (_, lat) = f
        .offer_where("the shard on the empty desktop", |_, s| {
            s.job == job.id && is_lat(s)
        })
        .await;
    f.release("desktop", &lat.id);
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
}

/// `memtest` and the like list one command several times.
#[tokio::test]
async fn a_repeated_command_passes_with_all_its_runs_and_shows_them() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    let set = |runs: u32, last_ok: bool| {
        f.set_hook(move |_, _, r| {
            for p in r.planned.iter_mut().filter(|p| p.name == X) {
                p.repeat = 5;
            }
            for c in r.commands.iter_mut().filter(|c| c.name == X) {
                c.runs = runs;
                if !last_ok {
                    c.status = CommandStatus::Fail;
                    c.detail = Some("in 1 of 5 runs".into());
                }
            }
            Do::Send
        });
    };
    set(5, true);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    let res = f.result(&job.id).await;
    assert_eq!(res.ledger.text(), "2 planned: 2 passed");
    assert_eq!(row(&res, X).story(), "all 5 runs passed");
    // Four of five is not a pass.
    set(4, true);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::InfraError));
    set(5, false);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Fail));
    let res = f.result(&job.id).await;
    assert_eq!(
        row(&res, X).story(),
        "failed 3 of 3 tries, the last in 1 of 5 runs"
    );
    // A test worker that does not count yet sends one row per run.
    f.set_hook(|_, _, r| {
        for p in r.planned.iter_mut().filter(|p| p.name == X) {
            p.repeat = 3;
        }
        let more: Vec<_> = r.commands.iter().filter(|c| c.name == X).cloned().collect();
        r.commands
            .extend(more.iter().cloned().cycle().take(more.len() * 2));
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
}

// ---- nothing waits for ever beside an idle machine

fn detail_of(f: &Fleet, job: &Job) -> impl std::future::Future<Output = JobDetail> {
    let core = f.core.clone();
    let path = format!("/api/v1/jobs/{}", job.id);
    async move { get(&core, &path).await.parse() }
}

/// pi1 has room for a shard, but not for the images it would have to be
/// sent. It got shards that waited for that transfer for ever.
#[tokio::test]
async fn a_shard_never_waits_for_a_transfer_that_has_no_room() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |c| {
        c.tasks.shard_disk_mb = 5_120;
        c.tasks.fetch_disk_mb = 7_168;
    })
    .await;
    f.disks
        .lock()
        .unwrap()
        .insert("pi1".into(), 20 * 1024 + 7_000);
    f.beat().await;
    // The others are full of work, so pi1 looks like the best machine.
    for m in ["desktop", "mac"] {
        post(&f.core, &format!("/api/v1/machines/{m}/drain"), "").await;
    }
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    post(&f.core, "/api/v1/machines/mac/undrain", "").await;
    // The tick notices it; nothing else does here.
    f.advance(5).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(f.offers_of(&job.id, TaskKind::FetchArtifact).is_empty());
}

#[tokio::test]
async fn a_shard_leaves_a_machine_whose_transfer_can_not_start_any_more() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    // The build that pi1 waits for hangs.
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::Build => Do::Hold,
        _ => Do::Send,
    });
    f.set_plan(&["t1"]);
    let job = f
        .submit(serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["aarch64"], "machine": "pi1"}))
        .await;
    let (on, build) = f
        .offer_where("the build", |_, s| s.kind == TaskKind::Build)
        .await;
    // Its disk fills up while the build runs.
    f.disks.lock().unwrap().insert("pi1".into(), 21 * 1024);
    f.advance(1).await;
    f.release(&on, &build.id);
    // The job is for pi1 only, so it waits, and everybody can see why.
    let d = {
        let mut d = detail_of(&f, &job).await;
        for _ in 0..200 {
            let fetch = d
                .tasks
                .iter()
                .find(|t| t.spec.kind == TaskKind::FetchArtifact);
            if fetch.is_some_and(|t| t.state == TaskState::Queued && t.waits.len() > 1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            d = detail_of(&f, &job).await;
        }
        d
    };
    let waits: Vec<String> = d.tasks.iter().flat_map(|t| t.waits.clone()).collect();
    let has = |a: &str, b: &str| waits.iter().any(|w| w.contains(a) && w.contains(b));
    assert!(has("its images on pi1", "(j-"), "{waits:?}");
    assert!(has("pi1", "lacks disk: 21.0 GB free"), "{waits:?}");
    assert!(has("desktop, mac", "only for pi1"), "{waits:?}");
    let idle = events_of(&f.core, "sched.idle-while-work-waits").await;
    let told = idle.last().expect("the event fires");
    assert_eq!(told.detail["machines"][0], "pi1");
    let why = told.detail["tasks"][0]["why"].as_str().unwrap();
    assert!(why.contains("lacks disk"), "{why}");
    f.advance(61).await;
    assert_eq!(events_of(&f.core, "alert.leg-waits").await.len(), 1);

    // The same with a job that may go elsewhere: it does.
    f.disks.lock().unwrap().clear();
    f.beat().await;
    post(&f.core, "/api/v1/machines/mac/drain", "").await;
    post(&f.core, "/api/v1/machines/desktop/drain", "").await;
    post(&f.core, "/api/v1/machines/desktop/undrain", "").await;
    let free = f.lane_run(SHA_B, &["aarch64"]).await;
    let (on, build) = f
        .offer_where("the second build", |_, s| {
            s.job == free.id && s.kind == TaskKind::Build
        })
        .await;
    f.disks.lock().unwrap().insert("pi1".into(), 21 * 1024);
    f.set_hook(|_, _, _| Do::Send);
    f.advance(1).await;
    f.release(&on, &build.id);
    for _ in 0..10 {
        f.advance(20).await;
    }
    let done = f.finished(&free.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
}

#[tokio::test]
async fn a_job_for_a_machine_that_may_not_run_it_ends_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |c| {
        c.skip.push(fleet_server::config::SkipConfig {
            command: X.into(),
            class: None,
            machine: Some("pi1".into()),
            only_on: Vec::new(),
            reason: "no GPU".into(),
        });
    })
    .await;
    let job = f
        .submit(serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["aarch64"], "machine": "pi1"}))
        .await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let note = done.note.unwrap();
    assert!(
        note.contains("pi1 may not run 1 of the tests: host:x.py (no GPU)"),
        "{note}"
    );
    // Without the pin it runs where it may.
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    assert!(!asked(&f, &job).contains(&"pi1".to_string()));
}

/// A machine drops image sets to make room. That is no failed attempt.
#[tokio::test]
async fn images_dropped_from_a_cache_are_made_again() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    let n = Arc::new(AtomicU32::new(0));
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard && n.fetch_add(1, Ordering::SeqCst) < 4 {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::ImageMismatch,
                detail: format!("no artifact x on this host: {IMAGES_GONE}"),
            };
            r.rc = None;
            r.commands.clear();
            r.final_lines_seen = false;
        }
        Do::Send
    });
    f.set_plan(&["t1"]);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
}

/// The workers say what is in their caches: a shard is not sent for images
/// that were dropped since.
#[tokio::test]
async fn no_shard_is_sent_for_images_a_machine_dropped() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    let first = f.lane_run(SHA_A, &["x86_64"]).await;
    f.finished(&first.id).await;
    let builds = |f: &Fleet| {
        let is = |s: &TaskSpec| s.kind == TaskKind::Build;
        f.offers().iter().filter(|(_, s)| is(s)).count()
    };
    assert_eq!(builds(&f), 1);
    let key = fake_key(&Sha::new(SHA_A), Arch::X86_64);
    let here = HeldImages {
        mb: None,
        key: key.clone(),
        arch: Arch::X86_64,
        board: None,
    };
    let say = |held: Vec<HeldImages>| {
        f.held.lock().unwrap().insert("desktop".into(), held);
    };
    let known = || async {
        let all = f.core.db().host_artifacts(None).await.unwrap();
        all.iter()
            .any(|(m, k, ..)| m.as_str() == "desktop" && k == &key)
    };
    // Still there, and one heartbeat that misses it: nothing is built again.
    say(vec![here.clone()]);
    f.advance(10).await;
    f.advance(10).await;
    say(vec![]);
    f.beat().await;
    say(vec![here]);
    f.advance(10).await;
    assert!(known().await);
    // Gone for good.
    say(vec![]);
    f.advance(10).await;
    f.advance(10).await;
    assert!(!known().await);
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard && s.attempt > 1 {
            r.commands.clear();
        }
        Do::Send
    });
    let again = f.lane_run(SHA_A, &["x86_64"]).await;
    f.held.lock().unwrap().clear();
    assert_eq!(f.finished(&again.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(builds(&f), 2, "built again before the shard was sent");
}

// ---- the server's own disk

/// The database cannot write for a while. Everything waits, nothing is
/// lost, no worker is dropped, and the server still answers.
#[tokio::test]
async fn a_full_disk_under_the_database_is_survived() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => Do::Send,
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let (m, shard) = f
        .offer_where("a shard", |_, s| s.kind == TaskKind::TestShard)
        .await;
    let room = f.core.db().room.clone();
    room.pretend_full.store(true, Ordering::SeqCst);
    // The result arrives and cannot be stored.
    f.release(&m, &shard.id);
    let mut waited = false;
    for _ in 0..200 {
        waited |= room.waiting();
        if waited {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(waited, "a write waits for room");
    // Two minutes later everybody seems to have been silent.
    f.clock.advance(120);
    let core = f.core.clone();
    let tick = tokio::spawn(async move { core.tick().await });
    let h = tokio::time::timeout(Duration::from_secs(5), get(&f.core, "/api/v1/health")).await;
    let h = h.expect("it answers meanwhile");
    assert_eq!(h.status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(h.text.contains("disk is full"), "{}", h.text);
    // A client that gives up waiting has not half changed anything.
    let body = serde_json::json!({"kind": "lane-run", "ref": SHA_B, "arches": ["x86_64"]});
    let body = body.to_string();
    let call = post(&f.core, "/api/v1/jobs", &body);
    let gone = tokio::time::timeout(Duration::from_millis(300), call).await;
    assert!(gone.is_err());
    room.pretend_full.store(false, Ordering::SeqCst);
    tick.await.unwrap().unwrap();
    f.set_hook(|_, _, _| Do::Send);
    for (m, s) in f.offers_of(&job.id, TaskKind::TestShard) {
        f.release(&m, &s.id);
    }
    f.beat().await;
    f.core.tick().await.unwrap();
    let jobs: Vec<Job> = get(&f.core, "/api/v1/jobs").await.parse();
    assert_eq!(jobs.len(), 2);
    for j in &jobs {
        let done = f.finished(&j.id).await;
        assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    }
    for gone in ["machine.disconnected", "machine.offline", "task.lost"] {
        assert!(events_of(&f.core, gone).await.is_empty(), "{gone}");
    }
    // What is stored is whole: a new server reads the same.
    let res = f.result(&job.id).await;
    let cfg = f.core.config().clone();
    let again = Fleet::start_with(tmp.path(), cfg, &[], T0 + 500).await;
    assert_eq!(again.result(&job.id).await.ledger, res.ledger);
}

#[tokio::test]
async fn a_nearly_full_disk_is_told_early_and_stops_uploads() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path(), |_| {}).await;
    f.set_plan(&["t1"]);
    let free = Arc::new(AtomicU32::new(20 * 1024));
    let n = free.clone();
    f.core
        .disks
        .set_probe(move |_| Some(n.load(Ordering::SeqCst).into()));
    let alerts = || async {
        f.core
            .alerts()
            .await
            .iter()
            .map(|a| a.text.clone())
            .collect::<Vec<_>>()
    };
    f.advance(5).await;
    assert!(alerts().await.is_empty());
    free.store(8 * 1024, Ordering::SeqCst);
    for _ in 0..3 {
        f.advance(5).await;
    }
    let told = alerts().await;
    assert!(told[0].contains("8.0 GB free"), "{told:?}");
    let events = events_of(&f.core, "alert.server-disk").await.len();
    assert_eq!(events, 3, "once for each of the three places");
    let start = get(&f.core, "/").await.text;
    assert!(start.contains("8.0 GB free"), "on the start page");

    // pi1 needs its images from the store: that build waits, and says so.
    free.store(4 * 1024, Ordering::SeqCst);
    f.advance(5).await;
    let job = f
        .submit(serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["aarch64"], "machine": "pi1"}))
        .await;
    let mut waits = Vec::new();
    for _ in 0..200 {
        let d = detail_of(&f, &job).await;
        waits = d.tasks.iter().flat_map(|t| t.waits.clone()).collect();
        if waits
            .iter()
            .any(|w| w.contains("room on the server's disk"))
        {
            break;
        }
        f.core.schedule().await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        waits
            .iter()
            .any(|w| w.contains("room on the server's disk")),
        "{waits:?}"
    );
    assert!(f.offers_of(&job.id, TaskKind::Build).is_empty());
    free.store(20 * 1024, Ordering::SeqCst);
    f.advance(5).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    assert!(alerts().await.is_empty());
}

/// What a browser needs to offer the UI as an app: every file the pages, the
/// manifest and the service worker name is there, and the policy allows them.
#[tokio::test]
async fn the_ui_can_be_installed_as_an_app() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let html = get(&f.core, "/").await.text;
    assert!(html.contains(
        r#"<link rel="manifest" href="/app.webmanifest" crossorigin="use-credentials">"#
    ));
    assert!(html.contains(r#"register("/sw.js")"#));
    let m = get(&f.core, "/app.webmanifest").await;
    assert_eq!(m.status, StatusCode::OK);
    let m: serde_json::Value = m.parse();
    assert_eq!(m["display"], "standalone");
    let icons = m["icons"].as_array().unwrap().iter().map(|i| &i["src"]);
    let links = m["shortcuts"].as_array().unwrap().iter().map(|i| &i["url"]);
    for path in icons.chain(links).chain([&m["start_url"]]) {
        let r = get(&f.core, path.as_str().unwrap()).await;
        assert_eq!(r.status, StatusCode::OK, "{path}");
    }
    let sw = get(&f.core, "/sw.js").await.text;
    assert!(sw.contains(r#"new Request("/offline""#));
    assert!(get(&f.core, "/offline")
        .await
        .text
        .contains("No connection"));
    for need in ["manifest-src 'self'", "worker-src 'self'", "img-src 'self'"] {
        assert!(fleet_web::CONTENT_SECURITY_POLICY.contains(need), "{need}");
    }
}
