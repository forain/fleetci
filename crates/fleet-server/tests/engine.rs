//! The job engine end to end (design section 16): the real server core and
//! scripted fake workers over the in-process transport.

mod common;

use axum::http::StatusCode;
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::git::testrepo::Repo;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn has(names: &[String], n: &str) -> bool {
    names.iter().any(|x| x == n)
}

#[tokio::test]
async fn a_lane_run_on_both_arches_passes() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let job = f.lane_run(SHA_A, &[]).await;
    assert_eq!(job.requested_by, "tester");
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert_eq!(done.state, JobState::Finished);

    // One plan per architecture, each on a builder of that architecture.
    let plans = f.offers_of(&job.id, TaskKind::Plan);
    assert_eq!(plans.len(), 2);
    for (m, s) in &plans {
        assert_ne!(m, "pi1", "a plan never runs on a host without cargo");
        assert_eq!(s.env.get("FLEET_SUITES").map(String::as_str), Some("boot"));
        assert!(s.argv.is_empty(), "the worker derives the command");
        if s.requirements.arch == Arch::X86_64 {
            assert_eq!(m, "desktop");
        }
    }
    // Policy 4.3: a shard runs where its image was built, except on a host
    // that receives images, which fetches and never builds.
    let offers = f.offers();
    for (i, (m, s)) in offers.iter().enumerate() {
        match s.kind {
            TaskKind::Build => assert_ne!(m, "pi1", "the Pi never builds"),
            TaskKind::FetchArtifact => assert_eq!(m, "pi1", "only the Pi receives images"),
            TaskKind::TestShard => {
                let prepared = offers[..i].iter().any(|(pm, p)| {
                    pm == m
                        && p.key == s.key
                        && matches!(p.kind, TaskKind::Build | TaskKind::FetchArtifact)
                });
                assert!(prepared, "{} ran on {m} without its image there", s.id);
                assert!(!s.commands.is_empty());
                assert!(s.key.is_some());
                for c in &s.commands {
                    assert!(s.command_timeouts.contains_key(&c.name), "{}", c.name);
                }
            }
            _ => {}
        }
    }
    if offers
        .iter()
        .any(|(_, s)| s.kind == TaskKind::FetchArtifact)
    {
        assert!(
            offers
                .iter()
                .any(|(_, s)| s.kind == TaskKind::Build && s.upload),
            "a fetch needs an uploading build"
        );
    }

    // The verdict comes from the ledger: every planned command, per leg.
    let res = f.result(&job.id).await;
    assert_eq!(res.verdict, Some(Verdict::Pass));
    assert_eq!(res.ledger.planned, 8);
    assert_eq!(res.ledger.ok, 8);
    assert_eq!(res.ledger.pending + res.ledger.failed, 0);
    assert!(res.bad.is_empty());
    assert_eq!(res.legs.len(), 2);
    for leg in &res.legs {
        assert_eq!(leg.verdict, Some(Verdict::Pass));
        assert!(leg.key.is_some());
    }
    let rows: Vec<LedgerRow> = get(&f.core, &format!("/api/v1/jobs/{}/ledger", job.id))
        .await
        .parse();
    assert_eq!(rows.len(), 8);
    assert!(rows
        .iter()
        .all(|r| r.verdict == "ok" && !r.attempts.is_empty()));

    // Detail, list and logs.
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", job.id))
        .await
        .parse();
    assert_eq!(d.job.requested_by, "tester");
    assert!(d
        .tasks
        .iter()
        .all(|t| !matches!(t.state, TaskState::Running | TaskState::Leased)));
    let list: Vec<Job> = get(&f.core, "/api/v1/jobs?state=finished&kind=lane-run")
        .await
        .parse();
    assert_eq!(list.len(), 1);
    let none: Vec<Job> = get(&f.core, "/api/v1/jobs?state=running").await.parse();
    assert!(none.is_empty());
    let logs: Vec<LogInfo> = get(&f.core, &format!("/api/v1/jobs/{}/logs", job.id))
        .await
        .parse();
    let shard = f.offers_of(&job.id, TaskKind::TestShard)[0].1.id.clone();
    assert!(logs
        .iter()
        .any(|l| l.task == shard && l.bytes > 0 && l.closed));
    let text = get(&f.core, &format!("/api/v1/jobs/{}/logs/{shard}", job.id)).await;
    assert_eq!(text.status, StatusCode::OK);
    assert!(text.text.contains("runs shard on"), "{}", text.text);
    let sse = get(
        &f.core,
        &format!("/api/v1/jobs/{}/logs/{shard}?follow=1", job.id),
    )
    .await;
    assert!(
        sse.text.contains("runs shard on") && sse.text.contains("event: end"),
        "{}",
        sse.text
    );
    let missing = get(
        &f.core,
        &format!("/api/v1/jobs/{}/logs/j-999999.t1", job.id),
    )
    .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    // Durations were learned.
    let (_, history) = f.core.estimates().await;
    assert!(!history.all_hosts("t1", 7).is_empty());
}

#[tokio::test]
async fn an_empty_plan_is_an_error_never_a_pass() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_plan(&[]);
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let note = done.note.unwrap_or_default();
    assert!(note.contains("empty planned command set"), "{note}");
    assert!(f.offers_of(&job.id, TaskKind::TestShard).is_empty());

    // A planner that exits non-zero (unknown suite) is the same kind of
    // error, and the end of its log is in the note.
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::Plan {
            r.rc = Some(2);
            r.planned.clear();
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let note = done.note.unwrap_or_default();
    assert!(
        note.contains("the plan step failed") && note.contains("runs plan on"),
        "{note}"
    );
}

#[tokio::test]
async fn a_dropped_command_is_replanned_elsewhere_and_never_passes_silently() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    // The first shard that holds t2 loses its result.
    let dropped_on: Arc<Mutex<Option<String>>> = Arc::default();
    let d = dropped_on.clone();
    f.set_hook(move |m, s, r| {
        if s.kind == TaskKind::TestShard && d.lock().unwrap().is_none() {
            if let Some(i) = r.commands.iter().position(|c| c.name == "t2") {
                r.commands.remove(i);
                *d.lock().unwrap() = Some(m.to_string());
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let first = dropped_on
        .lock()
        .unwrap()
        .clone()
        .expect("t2 was dropped once");
    let with_t2: Vec<String> = f
        .offers_of(&job.id, TaskKind::TestShard)
        .into_iter()
        .filter(|(_, s)| s.commands.iter().any(|c| c.name == "t2"))
        .map(|(m, _)| m)
        .collect();
    assert_eq!(with_t2.len(), 2, "t2 was planned again: {with_t2:?}");
    assert_eq!(with_t2[0], first);
    assert_ne!(
        with_t2[1], first,
        "the re-plan avoids the host that dropped it"
    );
    assert_eq!(events_of(&f.core, "job.replan").await.len(), 1);

    // A command that never reports anywhere: not a PASS, an infra error.
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            r.commands.retain(|c| c.name != "t2");
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    assert!(done.note.unwrap_or_default().contains("t2"));
    let res = f.result(&job.id).await;
    assert!(res.ledger.ok < res.ledger.planned);
}

#[tokio::test]
async fn a_test_failure_fails_the_job_with_its_bad_commands() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard && s.requirements.arch == Arch::Aarch64 {
            for c in r.commands.iter_mut().filter(|c| c.name == "t3") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
            r.rc = Some(1);
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &[]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    let res = f.result(&job.id).await;
    assert_eq!(res.bad.len(), 1);
    assert_eq!(res.bad[0].command, "t3");
    assert_eq!(res.bad[0].arch, Arch::Aarch64);
    assert_eq!(res.bad[0].verdict, "failed");
    // The first run and the two re-runs of design 8.6, all failed.
    assert_eq!(res.bad[0].attempts.len(), 3, "{:?}", res.bad[0].attempts);
    assert!(res.bad[0]
        .attempts
        .iter()
        .all(|a| a.status == CommandStatus::Fail));
    assert!(res.flaky_ok.is_empty());
    let x86 = res.legs.iter().find(|l| l.arch == Arch::X86_64).unwrap();
    assert_eq!(x86.verdict, Some(Verdict::Pass));
    let a64 = res.legs.iter().find(|l| l.arch == Arch::Aarch64).unwrap();
    assert_eq!(a64.verdict, Some(Verdict::Fail));
    assert!(get(&f.core, "/api/v1/flakes")
        .await
        .parse::<Vec<FlakeView>>()
        .is_empty());

    // A timeout is reported as "completed, no exit code": not a pass.
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            for c in r.commands.iter_mut().filter(|c| c.name == "t1") {
                c.status = CommandStatus::Timeout;
                c.rc = None;
            }
            r.rc = None;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_ne!(done.verdict, Some(Verdict::Pass));
}

#[tokio::test]
async fn unplanned_rows_never_pass_silently_and_never_break_the_ledger() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    // Harness guard rows that are fine are ignored.
    f.set_hook(|m, s, r| {
        if s.kind == TaskKind::TestShard {
            r.commands
                .push(command(s, m, "kernel-log", CommandStatus::Ok));
            r.commands
                .push(command(s, m, "sig_kick guard", CommandStatus::Ok));
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    // A failed one fails the job under its own name.
    f.set_hook(|m, s, r| {
        if s.kind == TaskKind::TestShard {
            r.commands
                .push(command(s, m, "fleet:overall[boot]", CommandStatus::Fail));
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", job.id))
        .await
        .parse();
    assert!(d.legs[0]
        .note
        .clone()
        .unwrap_or_default()
        .contains("fleet:overall[boot]"));
}

#[tokio::test]
async fn a_flaky_command_is_flaky_ok_and_chronic_after_six() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let fails = Arc::new(AtomicU32::new(0));
    let n = fails.clone();
    // t3 fails the first time each job runs it and passes on the re-run.
    let seen_jobs: Arc<Mutex<BTreeSet<JobId>>> = Arc::default();
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard && r.commands.iter().any(|c| c.name == "t3") {
            if seen_jobs.lock().unwrap().insert(s.job.clone()) {
                for c in r.commands.iter_mut().filter(|c| c.name == "t3") {
                    c.status = CommandStatus::Fail;
                    c.rc = Some(1);
                }
                n.fetch_add(1, Ordering::SeqCst);
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let res = f.result(&job.id).await;
    assert_eq!(res.flaky_ok.len(), 1);
    assert_eq!(res.flaky_ok[0].command, "t3");
    assert_eq!(res.flaky_ok[0].verdict, "flaky-ok");
    assert_eq!(res.ledger.flaky_ok, 1);
    assert_eq!(res.ledger.ok, 3);
    assert_eq!(events_of(&f.core, "job.flaky-rerun").await.len(), 1);
    let flakes: Vec<FlakeView> = get(&f.core, "/api/v1/flakes").await.parse();
    assert_eq!(flakes.len(), 1);
    assert_eq!(
        (
            flakes[0].command.as_str(),
            flakes[0].count_7d,
            flakes[0].chronic
        ),
        ("t3", 1, false)
    );
    assert!(get(&f.core, "/api/v1/flakes?chronic=1")
        .await
        .parse::<Vec<FlakeView>>()
        .is_empty());

    for _ in 0..5 {
        let job = f.lane_run(SHA_A, &["x86_64"]).await;
        assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    }
    assert_eq!(fails.load(Ordering::SeqCst), 6);
    let chronic: Vec<FlakeView> = get(&f.core, "/api/v1/flakes?chronic=1").await.parse();
    assert_eq!(chronic.len(), 1);
    assert_eq!(chronic[0].count_7d, 6);
    assert!(chronic[0].chronic);
    // Chronic is shown, never skipped: the next job still plans t3.
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    f.finished(&job.id).await;
    assert!(f
        .offers_of(&job.id, TaskKind::TestShard)
        .iter()
        .any(|(_, s)| s.commands.iter().any(|c| c.name == "t3")));
}

#[tokio::test]
async fn infra_failures_are_replaced_and_end_as_infra_error_after_three() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::GuestNeverBooted,
                detail: "no boot banner".into(),
            };
            r.rc = None;
            r.commands.clear();
            r.final_lines_seen = false;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    let shards = f.offers_of(&job.id, TaskKind::TestShard);
    assert_eq!(shards.len(), 3, "three tries in total: {:?}", f.offer_log());
    let hosts: BTreeSet<&str> = shards.iter().map(|(m, _)| m.as_str()).collect();
    assert!(hosts.len() >= 2, "re-placed on another host: {hosts:?}");
    for h in &hosts {
        assert!(
            shards.iter().filter(|(m, _)| m == h).count() <= 2,
            "at most two per host"
        );
    }
    // Each try is a new task id of the same lineage.
    let ids: BTreeSet<&TaskId> = shards.iter().map(|(_, s)| &s.id).collect();
    assert_eq!(ids.len(), 3);
    assert_eq!(f.result(&job.id).await.verdict, Some(Verdict::InfraError));

    // One infra failure, then fine: the job passes.
    let once = Arc::new(AtomicU32::new(0));
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard && once.fetch_add(1, Ordering::SeqCst) == 0 {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::LostSsh,
                detail: "gone".into(),
            };
            r.rc = None;
            r.commands.clear();
            r.final_lines_seen = false;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
}

#[tokio::test]
async fn a_killed_worker_loses_its_lease_and_the_task_is_replaced() {
    let tmp = tempfile::tempdir().unwrap();
    let mut f = Fleet::start(tmp.path()).await;
    f.set_plan(&["t1"]);
    // Whoever gets the shard first sits on it.
    let holder: Arc<Mutex<Option<String>>> = Arc::default();
    let h = holder.clone();
    f.set_hook(move |m, s, _| {
        if s.kind == TaskKind::TestShard {
            let mut h = h.lock().unwrap();
            if h.is_none() {
                *h = Some(m.to_string());
                return Do::Hold;
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let (victim, first) = f
        .offer_where("the shard", |_, s| s.kind == TaskKind::TestShard)
        .await;
    f.kill(&victim).await;
    // Silent for 90 s: offline. The lease still holds.
    f.advance(100).await;
    assert_eq!(state_of(&f.core, &victim).await, MachineState::Offline);
    assert_eq!(f.offers_of(&job.id, TaskKind::TestShard).len(), 1);
    // Offline for the lease grace: the task goes elsewhere.
    f.advance(LEASE_GRACE_S as i64 + 15).await;
    let (other, second) = f
        .offer_where("the re-placed shard", |_, s| {
            s.kind == TaskKind::TestShard && s.id != first.id
        })
        .await;
    assert_ne!(other, victim);
    assert_eq!(second.commands, first.commands);
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(!events_of(&f.core, "task.reclaimed").await.is_empty());
}

#[tokio::test]
async fn a_server_restart_mid_job_still_ends_with_the_right_verdict() {
    let tmp = tempfile::tempdir().unwrap();
    let job_id;
    {
        let mut f = Fleet::start(tmp.path()).await;
        // t2 fails for good on aarch64; shards hang until the restart.
        f.set_hook(|_, s, _| {
            if s.kind == TaskKind::TestShard {
                Do::Hold
            } else {
                Do::Send
            }
        });
        let job = f.lane_run(SHA_A, &["aarch64"]).await;
        job_id = job.id.clone();
        f.offer_where("a shard", |_, s| s.kind == TaskKind::TestShard)
            .await;
        // Let every message so far be stored, then the server dies.
        tokio::time::sleep(Duration::from_millis(100)).await;
        for n in ["desktop", "mac", "pi1"] {
            f.kill(n).await;
        }
        let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{job_id}"))
            .await
            .parse();
        assert_eq!(d.job.state, JobState::Running);
    }
    // A new process on the same state: the job is still open.
    let f = Fleet::start_with(
        tmp.path(),
        fleet_config(tmp.path()),
        &["desktop", "mac", "pi1"],
        T0 + 20,
    )
    .await;
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{job_id}"))
        .await
        .parse();
    assert_eq!(d.job.state, JobState::Running);
    assert!(d.legs[0].key.is_some(), "the plan survived");
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            for c in r.commands.iter_mut().filter(|c| c.name == "t2") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        Do::Send
    });
    // The workers came back without the tasks they held: two heartbeats
    // that do not list a task the server believes is running, and it is
    // placed again.
    f.advance(10).await;
    f.advance(10).await;
    let done = f.finished(&job_id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    let res = f.result(&job_id).await;
    assert_eq!(res.bad.len(), 1);
    assert_eq!(res.bad[0].command, "t2");
    assert_eq!(res.ledger.planned, 4);
    assert_eq!(res.ledger.ok, 3);
    // No second plan was needed.
    assert!(f.offers_of(&job_id, TaskKind::Plan).is_empty());
}

#[tokio::test]
async fn a_queued_shard_moves_from_a_busy_host_to_an_idle_one() {
    let tmp = tempfile::tempdir().unwrap();
    let mut f = Fleet::start_with(
        tmp.path(),
        fleet_config(tmp.path()),
        &["desktop", "pi1"],
        T0,
    )
    .await;
    f.set_plan(&["t1"]);
    // First the desktop builds the key and the Pi fetches and tests it: the
    // image is local on both. A build takes minutes.
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::Build {
            r.started -= 400;
        }
        Do::Send
    });
    let warm = f.lane_run(SHA_A, &["aarch64"]).await;
    assert_eq!(f.finished(&warm.id).await.verdict, Some(Verdict::Pass));

    // Now only the Mac can take work, and its build never ends.
    f.connect("mac").await;
    for m in ["desktop", "pi1"] {
        let r = post(&f.core, &format!("/api/v1/machines/{m}/drain"), "").await;
        assert_eq!(r.status, StatusCode::OK);
    }
    f.set_hook(|m, s, _| {
        if m == "mac" && s.kind == TaskKind::Build {
            Do::Hold
        } else {
            Do::Send
        }
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    f.offer_where("the build on the mac", |m, s| {
        m == "mac" && s.kind == TaskKind::Build && s.job == job.id
    })
    .await;
    assert!(
        f.offers_of(&job.id, TaskKind::TestShard).is_empty(),
        "the shard waits for its build"
    );

    // The Pi becomes available and already has the image: the queued shard
    // moves there instead of waiting for the Mac's build.
    let r = post(&f.core, "/api/v1/machines/pi1/undrain", "").await;
    assert_eq!(r.status, StatusCode::OK);
    f.beat().await;
    f.core.schedule().await.unwrap();
    let (m, _) = f
        .offer_where("the moved shard", |_, s| {
            s.kind == TaskKind::TestShard && s.job == job.id
        })
        .await;
    assert_eq!(m, "pi1");
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let moved = events_of(&f.core, "task.moved").await;
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].detail["from"], "mac");
    assert_eq!(moved[0].machine, Some("pi1".into()));
    // The Mac's build, which nothing waits for any more, cannot be taken
    // back (it runs), and is not needed for the verdict.
    assert!(
        f.offers_of(&job.id, TaskKind::FetchArtifact).is_empty(),
        "the image was already there"
    );
}

#[tokio::test]
async fn time_left_comes_from_recorded_runs_only() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let hold = |_: &str, s: &TaskSpec, _: &mut TaskResult| {
        if s.kind == TaskKind::TestShard {
            Do::Hold
        } else {
            Do::Send
        }
    };
    let held_shard = |sha: &'static str| {
        let f = &f;
        async move {
            let job = f.lane_run(sha, &["x86_64"]).await;
            f.offer_where("a shard", |_, s| {
                s.kind == TaskKind::TestShard && s.job == job.id
            })
            .await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", job.id))
                .await
                .parse();
            let t = d
                .tasks
                .iter()
                .find(|t| t.spec.kind == TaskKind::TestShard && t.machine.is_some())
                .expect("a placed shard")
                .clone();
            (d, t)
        }
    };
    f.set_hook(hold);
    let (d, t) = held_shard(SHA_A).await;
    assert_eq!((t.estimate_s, t.remaining_s, t.late), (None, None, false));
    assert_eq!(d.remaining_s, None, "nothing backs a number yet");

    // The same commands run once to the end, then again.
    f.set_hook(|_, _, _| Do::Send);
    let done = f.lane_run(SHA_B, &["x86_64"]).await;
    f.finished(&done.id).await;
    f.set_hook(hold);
    let (d, t) = held_shard("cccccccccccccccccccccccccccccccccccccccc").await;
    let whole = t.estimate_s.expect("an estimate from the finished run");
    assert!(t.remaining_s.unwrap() <= whole && !t.late);
    assert!(d.remaining_s.unwrap() >= t.remaining_s.unwrap());

    // Far beyond the estimate it says so instead of inventing a time.
    f.advance(whole + 60).await;
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", d.job.id))
        .await
        .parse();
    let t = d.tasks.iter().find(|x| x.spec.id == t.spec.id).unwrap();
    assert!(t.late && d.late, "{t:?}");
    assert_eq!((t.remaining_s, d.remaining_s), (None, None));

    let ended: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", done.id))
        .await
        .parse();
    assert_eq!((ended.remaining_s, ended.late), (None, false));
}

#[tokio::test]
async fn a_job_for_one_machine_never_leaves_it() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let body = |arches: &[&str], machine: &str| serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": arches, "machine": machine});
    // The Mac is idle and faster, but the Pi was asked for.
    let job = f.submit(body(&["aarch64"], "pi1")).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let shards = f.offers_of(&job.id, TaskKind::TestShard);
    assert!(!shards.is_empty() && shards.iter().all(|(m, _)| m == "pi1"));
    assert!(f
        .offers_of(&job.id, TaskKind::Build)
        .iter()
        .all(|(m, _)| m != "pi1"));

    // The machine fails: that is the answer, not a reason to go elsewhere.
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::GuestNeverBooted,
                detail: "no boot".into(),
            };
            r.commands.clear();
        }
        Do::Send
    });
    let job = f.submit(body(&["aarch64"], "pi1")).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    let shards = f.offers_of(&job.id, TaskKind::TestShard);
    assert!(shards.iter().all(|(m, _)| m == "pi1"), "{shards:?}");

    for bad in [
        body(&["x86_64"], "pi1"),
        body(&[], "pi1"),
        body(&["aarch64"], "nobody"),
    ] {
        let r = post(&f.core, "/api/v1/jobs", &bad.to_string()).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text);
    }
}

#[tokio::test]
async fn the_job_pages_follow_a_run() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    f.finished(&job.id).await;
    let page = |path: String| {
        let core = f.core.clone();
        async move {
            let r = get(&core, &path).await;
            (r.status, r.text)
        }
    };
    let id = job.id.as_str();
    let (st, list) = page("/jobs".into()).await;
    assert_eq!(st, StatusCode::OK);
    assert!(list.contains(&format!("href=\"/jobs/{id}\"")) && list.contains(">pass<"));
    let (_, none) = page("/jobs?state=running".into()).await;
    assert!(none.contains("No jobs match."));
    let (st, _) = page("/jobs?sha=xyz".into()).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, one) = page(format!("/jobs/{id}")).await;
    assert_eq!(st, StatusCode::OK);
    let task = f.offers_of(&job.id, TaskKind::TestShard)[0].1.id.clone();
    let log = format!("/jobs/{id}/logs/{task}");
    assert!(one.contains(&log), "{one}");
    let (st, body) = page(log).await;
    assert_eq!(st, StatusCode::OK);
    assert!(body.contains("follow=1"));
    for missing in [
        "/jobs/j-999999".to_string(),
        format!("/jobs/{id}/logs/nope"),
    ] {
        assert_eq!(page(missing).await.0, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn a_quiet_lease_excludes_a_host() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    // A task that needs quiet hosts (a timing benchmark of a later phase)
    // holds the Mac. Its stand-in here is a hanging x86 shard.
    f.set_hook(|_, s, _| {
        if s.kind == TaskKind::TestShard && s.requirements.arch == Arch::X86_64 {
            Do::Hold
        } else {
            Do::Send
        }
    });
    let holder_job = f.lane_run(SHA_B, &["x86_64"]).await;
    let (_, holder) = f
        .offer_where("the holder", |_, s| s.kind == TaskKind::TestShard)
        .await;
    f.core
        .hold_lease(&"mac".into(), Exclusive::Quiet, &holder.id, T0 + 3600)
        .await
        .unwrap();
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(
        f.offers().iter().all(|(m, _)| m != "mac"),
        "nothing goes to a host held quiet: {:?}",
        f.offer_log()
    );
    // The lease ends with its holder, and the Mac takes work again.
    f.release("desktop", &holder.id);
    f.finished(&holder_job.id).await;
    f.core.schedule().await.unwrap();
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    f.finished(&job.id).await;
    assert!(f.offers_of(&job.id, TaskKind::Plan).len() == 1);
    assert_eq!(events_of(&f.core, "lease.released").await.len(), 1);
}

#[tokio::test]
async fn a_key_mismatch_between_plan_and_build_is_a_job_error_with_the_diff() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::Build {
            r.key = Some(BuildKey::new("ffffffffffffffff"));
            r.key_inputs = vec![KeyInput {
                name: "tree".into(),
                digest: "something-else".into(),
            }];
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let note = done.note.unwrap_or_default();
    assert!(
        note.contains("build key mismatch") && note.contains("tree"),
        "{note}"
    );
    assert!(f.offers_of(&job.id, TaskKind::TestShard).is_empty());
}

#[tokio::test]
async fn post_jobs_is_idempotent_and_validated() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let body =
        serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["x86_64"]}).to_string();
    let headers = [
        ("authorization", bearer()),
        ("idempotency-key", "k-1".to_string()),
    ];
    let hs: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let a = call(&f.core, "POST", "/api/v1/jobs", &hs, &body).await;
    assert_eq!(a.status, StatusCode::OK, "{}", a.text);
    let b = call(&f.core, "POST", "/api/v1/jobs", &hs, &body).await;
    assert_eq!(b.status, StatusCode::OK);
    assert_eq!(b.headers.get("idempotency-replayed").unwrap(), "true");
    assert_eq!(a.parse::<Job>().id, b.parse::<Job>().id);
    let jobs: Vec<Job> = get(&f.core, "/api/v1/jobs").await.parse();
    assert_eq!(jobs.len(), 1, "one job for one key");
    // The same key on another call is a conflict.
    let c = call(
        &f.core,
        "POST",
        &format!("/api/v1/jobs/{}/cancel", jobs[0].id),
        &hs,
        "",
    )
    .await;
    assert_eq!(c.status, StatusCode::CONFLICT);

    // No token, a short sha, an unknown kind.
    let r = call(&f.core, "POST", "/api/v1/jobs", &[], &body).await;
    assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    let r = post(
        &f.core,
        "/api/v1/jobs",
        r#"{"kind":"lane-run","ref":"abc123"}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST, "{}", r.text);
    let r = post(
        &f.core,
        "/api/v1/jobs",
        r#"{"kind":"nonsense","ref":"abc"}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    let r = get(&f.core, "/api/v1/jobs/j-424242").await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    f.finished(&jobs[0].id).await;
}

#[tokio::test]
async fn cancelling_someone_elses_job_needs_force_and_is_logged() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_hook(|_, s, _| {
        if s.kind == TaskKind::TestShard {
            Do::Hold
        } else {
            Do::Send
        }
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    f.offer_where("a shard", |_, s| s.kind == TaskKind::TestShard)
        .await;
    let other = format!("Bearer {OTHER_TOKEN}");
    let path = format!("/api/v1/jobs/{}/cancel", job.id);
    let r = call(&f.core, "POST", &path, &[("authorization", &other)], "").await;
    assert_eq!(r.status, StatusCode::FORBIDDEN, "{}", r.text);
    assert_eq!(r.parse::<ApiError>().code, "refused-by-policy");
    eventually("it runs", || async {
        f.core.job_detail(&job.id).await.unwrap().job.state == JobState::Running
    })
    .await;
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", job.id))
        .await
        .parse();
    assert_eq!(d.job.state, JobState::Running);
    assert_eq!(events_of(&f.core, "job.cancel-refused").await.len(), 1);

    let r = call(
        &f.core,
        "POST",
        &path,
        &[("authorization", &other)],
        r#"{"force":true,"reason":"stuck"}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);
    let done = f.finished(&job.id).await;
    assert_eq!(done.state, JobState::Cancelled);
    assert_eq!(done.verdict, Some(Verdict::Cancelled));
    let ev = events_of(&f.core, "job.cancel").await;
    let last = ev
        .iter()
        .find(|e| e.kind == "job.cancel")
        .expect("a cancel event");
    assert_eq!(last.actor, "other");
    assert_eq!(last.detail["owner"], "tester");
    assert_eq!(last.detail["forced"], true);
    // The running shard was told to stop.
    let seen = f.seen.clone();
    eventually("the worker was told to stop", || {
        let seen = seen.clone();
        async move { !seen.lock().unwrap().cancels.is_empty() }
    })
    .await;

    // The owner cancels their own job without force; retry records the actor.
    let job = f.lane_run(SHA_B, &["x86_64"]).await;
    let r = post(&f.core, &format!("/api/v1/jobs/{}/cancel", job.id), "").await;
    assert_eq!(r.status, StatusCode::OK);
    f.finished(&job.id).await;
    f.set_hook(|_, _, _| Do::Send);
    let r = call(
        &f.core,
        "POST",
        &format!("/api/v1/jobs/{}/retry", job.id),
        &[("authorization", &other)],
        "",
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);
    let again: Job = r.parse();
    assert_eq!(again.requested_by, "other");
    assert_eq!(f.finished(&again.id).await.verdict, Some(Verdict::Pass));
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", again.id))
        .await
        .parse();
    assert_eq!(d.retry_of, Some(job.id.clone()));
}

#[tokio::test]
async fn retry_only_bad_and_compare_run_just_the_bad_commands() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard && s.sha.as_str() == SHA_A {
            for c in r.commands.iter_mut().filter(|c| c.name == "t4") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Fail));

    let r = post(
        &f.core,
        &format!("/api/v1/jobs/{}/retry", job.id),
        r#"{"only_bad":true}"#,
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);
    let retry: Job = r.parse();
    assert_eq!(f.finished(&retry.id).await.verdict, Some(Verdict::Fail));
    let res = f.result(&retry.id).await;
    assert_eq!(res.ledger.planned, 1, "only the bad command");
    assert_eq!(res.bad[0].command, "t4");

    // The same command on another commit passes: the lane broke it.
    let r = post(
        &f.core,
        &format!("/api/v1/jobs/{}/compare", job.id),
        &format!(r#"{{"against":"{SHA_B}"}}"#),
    )
    .await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text);
    let cmp: Job = r.parse();
    assert_eq!(cmp.spec.sha.as_str(), SHA_B);
    assert_eq!(f.finished(&cmp.id).await.verdict, Some(Verdict::Pass));
    let res = f.result(&cmp.id).await;
    assert_eq!(res.ledger.planned, 1);
    assert_eq!(res.commands[0].command, "t4");
    let d: JobDetail = get(&f.core, &format!("/api/v1/jobs/{}", cmp.id))
        .await
        .parse();
    assert_eq!(d.compare_of, Some(job.id.clone()));
    assert_eq!(d.only_commands, ["t4"]);

    // A passing job has nothing to compare.
    let r = post(
        &f.core,
        &format!("/api/v1/jobs/{}/compare", cmp.id),
        r#"{"against":"main"}"#,
    )
    .await;
    assert_ne!(r.status, StatusCode::OK);

    // The long poll of `fleet wait` answers at once for a finished job.
    let w: WaitResult = get(&f.core, &format!("/api/v1/jobs/{}/wait?timeout=1", cmp.id))
        .await
        .parse();
    assert!(!w.timed_out);
    assert_eq!(w.job.verdict, Some(Verdict::Pass));
}

#[tokio::test]
async fn a_refused_offer_goes_elsewhere_and_skip_lists_are_honoured() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.skip.push(fleet_server::config::SkipConfig {
        command: "t2".into(),
        class: Some("pi".into()),
        machine: None,
        only_on: Vec::new(),
        reason: "needs more memory than a Pi has".into(),
    });
    cfg.skip.push(fleet_server::config::SkipConfig {
        command: "t2".into(),
        class: None,
        machine: Some("desktop".into()),
        only_on: Vec::new(),
        reason: "too slow under TCG".into(),
    });
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac", "pi1"], T0).await;
    let refused = Arc::new(AtomicU32::new(0));
    let n = refused.clone();
    f.set_hook(move |m, s, _| {
        if m == "mac" && s.kind == TaskKind::Plan && n.fetch_add(1, Ordering::SeqCst) == 0 {
            return Do::Refuse("no-room: disk below the floor".into());
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    for (m, s) in f.offers_of(&job.id, TaskKind::TestShard) {
        if s.commands.iter().any(|c| c.name == "t2") {
            assert_eq!(m, "mac", "t2 is skipped on the Pi class and on the desktop");
        }
    }
    if refused.load(Ordering::SeqCst) > 0 {
        let plans = f.offers_of(&job.id, TaskKind::Plan);
        assert_eq!(plans.len(), 2, "the refused plan was offered again");
        assert_eq!(plans[1].0, "desktop");
    }
    let _ = has;
}

// A command failed on one machine and skipped itself on another. Its re-run
// waits for the first, which is not free (it emulates the architecture): the
// machine that skipped it must not take it in the meantime, again and again.
#[tokio::test]
async fn a_re_run_never_goes_to_a_machine_that_skipped_the_command() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(
        tmp.path(),
        fleet_config(tmp.path()),
        &["desktop", "mac"],
        T0,
    )
    .await;
    f.set_plan(&["t1"]);
    let (on_mac, on_desktop) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let (mac, desktop) = (on_mac.clone(), on_desktop.clone());
    f.set_hook(move |m, s, r| {
        if s.kind == TaskKind::TestShard {
            for c in &mut r.commands {
                if m == "mac" {
                    mac.fetch_add(1, Ordering::SeqCst);
                    c.status = CommandStatus::Skip;
                } else if desktop.fetch_add(1, Ordering::SeqCst) == 0 {
                    c.status = CommandStatus::Fail;
                    c.rc = Some(1);
                    r.rc = Some(1);
                }
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert!(
        on_mac.load(Ordering::SeqCst) <= 1,
        "the skip was asked for again"
    );
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert_eq!(on_desktop.load(Ordering::SeqCst), 2);
}

fn only_on(command: &str, machines: &[&str]) -> fleet_server::config::SkipConfig {
    fleet_server::config::SkipConfig {
        command: command.into(),
        class: None,
        machine: None,
        only_on: machines.iter().map(|m| MachineId::new(*m)).collect(),
        reason: "needs what only these have".into(),
    }
}

fn infra(r: &mut TaskResult) {
    r.outcome = TaskOutcome::Infra {
        cause: InfraCause::GuestNeverBooted,
        detail: "no boot banner".into(),
    };
    r.rc = None;
    r.commands.clear();
    r.final_lines_seen = false;
}

fn failing(r: &mut TaskResult) {
    for c in &mut r.commands {
        c.status = CommandStatus::Fail;
        c.rc = Some(1);
    }
    r.rc = Some(1);
}

fn skipping(r: &mut TaskResult) {
    for c in &mut r.commands {
        c.status = CommandStatus::Skip;
    }
}

/// Which machine got the shards of a job, in order.
fn shard_hosts(f: &Fleet, job: &JobId) -> Vec<String> {
    f.offers_of(job, TaskKind::TestShard)
        .iter()
        .map(|(m, _)| m.to_string())
        .collect()
}

// It failed, and on its re-run the same machine skips it. Nobody is left to
// run it: the failure stands, and the job ends.
#[tokio::test]
async fn a_failure_stands_when_every_machine_left_skipped_the_re_run() {
    for tied in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let mut cfg = fleet_config(tmp.path());
        if !tied {
            cfg.skip.push(only_on("t1", &["mac"]));
        }
        let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac"], T0).await;
        f.set_plan(&["t1", "t2"]);
        let n = Arc::new(AtomicU32::new(0));
        f.set_hook(move |_, s, r| {
            if s.kind == TaskKind::TestShard {
                for c in r.commands.iter_mut().filter(|c| c.name == "t1") {
                    if n.fetch_add(1, Ordering::SeqCst) == 0 {
                        c.status = CommandStatus::Fail;
                        c.rc = Some(1);
                        r.rc = Some(1);
                    } else {
                        c.status = CommandStatus::Skip;
                    }
                }
            }
            Do::Send
        });
        let job = if tied {
            f.submit(
                serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["aarch64"], "machine": "mac"}),
            )
            .await
        } else {
            f.lane_run(SHA_A, &["aarch64"]).await
        };
        let done = f.finished(&job.id).await;
        assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
        let note = done.note.unwrap_or_default();
        assert!(note.contains("t1") && note.contains("mac"), "{note}");
        let tries = f
            .offers_of(&job.id, TaskKind::TestShard)
            .iter()
            .filter(|(_, s)| s.commands.iter().any(|c| c.name == "t1"))
            .count();
        assert_eq!(tries, 2, "{:?}", f.offer_log());
    }
}

// The same with two machines: one failed and then skipped, one skipped.
#[tokio::test]
async fn a_failure_stands_when_the_other_machine_skipped_it_too() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(
        tmp.path(),
        fleet_config(tmp.path()),
        &["desktop", "mac"],
        T0,
    )
    .await;
    f.set_plan(&["t1"]);
    let n = Arc::new(AtomicU32::new(0));
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard {
            match n.fetch_add(1, Ordering::SeqCst) {
                0 => failing(r),
                _ => skipping(r),
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    let mut hosts = shard_hosts(&f, &job.id);
    assert!(hosts.len() <= 3, "{hosts:?}");
    hosts.sort();
    hosts.dedup();
    assert_eq!(hosts, ["desktop", "mac"]);
}

// A report that is not whole says nothing, a skip in it neither: the machine
// may still get the re-run.
#[tokio::test]
async fn a_skip_in_a_broken_report_does_not_bar_the_machine() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(
        tmp.path(),
        fleet_config(tmp.path()),
        &["desktop", "mac"],
        T0,
    )
    .await;
    f.set_plan(&["t1"]);
    let n = Arc::new(AtomicU32::new(0));
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard {
            match n.fetch_add(1, Ordering::SeqCst) {
                0 => failing(r),
                1 => {
                    skipping(r);
                    r.final_lines_seen = false;
                }
                _ => {}
            }
        }
        Do::Send
    });
    let job = f
        .submit(serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["aarch64"], "machine": "mac"}))
        .await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert_eq!(shard_hosts(&f, &job.id), ["mac", "mac", "mac"]);
}

// Two infrastructure failures on the only machine that may run the command:
// the others are no way out, whatever forbids it to them.
#[tokio::test]
async fn infra_failures_on_the_only_allowed_machine_end_the_job() {
    // By the settings.
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.skip.push(only_on("t1", &["mac"]));
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac", "pi1"], T0).await;
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            infra(r);
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    assert_eq!(shard_hosts(&f, &job.id), ["mac", "mac"]);

    // Because the other one skipped it.
    let first = Arc::new(Mutex::new(None::<String>));
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.machines.retain(|m| m.name.as_str() != "pi1");
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac"], T0).await;
    f.set_plan(&["t1"]);
    f.set_hook(move |m, s, r| {
        if s.kind == TaskKind::TestShard {
            let mut first = first.lock().unwrap();
            if first.get_or_insert_with(|| m.to_string()) == m {
                skipping(r);
            } else {
                infra(r);
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    assert_eq!(shard_hosts(&f, &job.id).len(), 3);
}

// The images never get there, and there is no other machine to go to.
#[tokio::test]
async fn failed_builds_for_the_only_allowed_machine_end_the_job() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.skip.push(only_on("t1", &["pi1"]));
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "pi1"], T0).await;
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::FetchArtifact {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::LostSsh,
                detail: "gone".into(),
            };
            r.rc = None;
            r.artifact = None;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError), "{:?}", done.note);
    assert!(f.offers_of(&job.id, TaskKind::TestShard).is_empty());
}

// The only machine left for a re-run goes away: that wait is told.
#[tokio::test]
async fn a_wait_for_the_only_machine_left_is_an_alert_that_names_it() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.skip.push(only_on("t1", &["desktop", "mac"]));
    let mut f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac"], T0).await;
    f.set_plan(&["t1"]);
    let hosts = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = hosts.clone();
    f.set_hook(move |m, s, r| {
        if s.kind == TaskKind::TestShard {
            let mut seen = seen.lock().unwrap();
            seen.push(m.to_string());
            match seen.len() {
                1 | 2 => failing(r),
                _ => {
                    skipping(r);
                    return Do::Hold;
                }
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    // The other one has the last re-run; the first goes away before it skips.
    let (second, spec) = loop {
        let o = f.offers_of(&job.id, TaskKind::TestShard);
        if o.len() == 3 {
            break o[2].clone();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let first = hosts.lock().unwrap()[0].clone();
    assert_ne!(first, second.to_string());
    f.kill(&first).await;
    f.release(&second, &spec.id);
    let mut tries = 0;
    let told = loop {
        tries += 1;
        assert!(tries < 100, "no alert: {:?}", f.offer_log());
        f.advance(30).await;
        let e = events_of(&f.core, "alert.leg-waits").await;
        if let Some(e) = e.first() {
            break e.detail["why"].as_str().unwrap_or_default().to_string();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(told.contains(&first), "{told}");
    assert!(
        told.contains(&format!("{second} (skipped itself there)")),
        "{told}"
    );
}

// A command with `only_on` goes to that machine alone, its re-run too, also
// with a machine in the settings that came later.
#[tokio::test]
async fn an_only_on_command_and_its_re_run_go_to_the_named_machine_alone() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.skip.push(only_on("t1", &["mac"]));
    let mut later = cfg.machines[1].clone();
    assert_eq!(later.name.as_str(), "mac");
    later.name = MachineId::new("mac2");
    cfg.machines.push(later);
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop", "mac", "pi1", "mac2"], T0).await;
    f.set_plan(&["t1", "t2"]);
    let n = Arc::new(AtomicU32::new(0));
    f.set_hook(move |_, s, r| {
        let has = s.commands.iter().any(|c| c.name == "t1");
        if s.kind == TaskKind::TestShard && has && n.fetch_add(1, Ordering::SeqCst) == 0 {
            for c in r.commands.iter_mut().filter(|c| c.name == "t1") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
            r.rc = Some(1);
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let on: Vec<String> = f
        .offers_of(&job.id, TaskKind::TestShard)
        .iter()
        .filter(|(_, s)| s.commands.iter().any(|c| c.name == "t1"))
        .map(|(m, _)| m.to_string())
        .collect();
    assert_eq!(on, ["mac", "mac"]);
}

#[tokio::test]
async fn a_policy_refusal_of_an_image_is_an_error_event_and_that_host_is_left_alone() {
    let tmp = tempfile::tempdir().unwrap();
    // Without the Mac the Pi is the first choice for the shard.
    let f = Fleet::start_with(
        tmp.path(),
        fleet_config(tmp.path()),
        &["desktop", "pi1"],
        T0,
    )
    .await;
    f.set_plan(&["t1"]);
    f.set_hook(|m, s, r| {
        if s.kind == TaskKind::FetchArtifact {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::PathRefused,
                detail: "image-policy: this host does not receive images".into(),
            };
            r.rc = None;
            r.artifact = None;
        }
        let _ = m;
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    let fetches = f.offers_of(&job.id, TaskKind::FetchArtifact);
    assert_eq!(fetches.len(), 1, "not tried again on the same host");
    assert_eq!(events_of(&f.core, "scheduler.error").await.len(), 1);
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(f
        .offers_of(&job.id, TaskKind::TestShard)
        .iter()
        .all(|(m, _)| m != "pi1"));
}

/// The Mac is the regular aarch64 builder and it is busy; pi1 has the
/// overflow role and a seed for the kind of build this is.
#[tokio::test]
async fn a_busy_mac_lets_an_overflow_pi_build_and_a_failed_one_goes_back() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    for m in cfg.machines.iter_mut().filter(|m| m.name.as_str() == "pi1") {
        m.tags.push(fleet_proto::MachineTag::OverflowBuilderA64);
        m.policy.max_parallel_builds = 1;
    }
    // No kept tree yet: every build on pi1 is cold. 100 s is far sooner
    // than waiting for the Mac's build slot and then its build.
    cfg.admission.build_seeds = vec![fleet_sched::BuildSeed {
        machine: "pi1".into(),
        kind: fleet_sched::BuildKind::Cold,
        seconds: 100.0,
    }];
    let f = Fleet::start_with(tmp.path(), cfg, &["mac", "pi1"], T0).await;
    f.set_plan(&["t1"]);
    // The Mac builds a commit and does not finish; pi1's first build of
    // the next commit breaks.
    let n = AtomicU32::new(0);
    f.set_hook(move |m, s, r| {
        if s.kind != TaskKind::Build {
            return Do::Send;
        }
        if m == "mac" {
            return Do::Hold;
        }
        if n.fetch_add(1, Ordering::SeqCst) == 0 {
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::Other,
                detail: "the build tree is broken".into(),
            };
            r.rc = None;
        } else {
            r.started -= 300;
        }
        Do::Send
    });
    let hold = f.lane_run(SHA_B, &["aarch64"]).await;
    let (_, held) = f
        .offer_where("the mac's build", |m, s| {
            m == "mac" && s.kind == TaskKind::Build && s.job == hold.id
        })
        .await;
    assert!(
        f.offers()
            .iter()
            .all(|(m, s)| !(m == "pi1" && s.kind == TaskKind::Build)),
        "the Mac was free: the Pi was not asked: {:?}",
        f.offer_log()
    );

    // The next commit: the Mac cannot start its build, pi1 would be done sooner.
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let (m, b) = f
        .offer_where("the overflow build", |_, s| {
            s.kind == TaskKind::Build && s.job == job.id
        })
        .await;
    assert_eq!(m, "pi1", "{:?}", f.offer_log());
    assert!(
        b.upload,
        "what a Pi builds goes to the store for the receivers"
    );
    assert!(b.board.is_none());
    assert!(
        b.timeout_s <= 300,
        "limited to three times its estimate: {}",
        b.timeout_s
    );
    // The filter takes a part of the name: `build.overflow-failed` may be
    // there already.
    let mut ev = events_of(&f.core, "build.overflow").await;
    ev.retain(|e| e.kind == "build.overflow");
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].machine, Some("pi1".into()));
    assert_eq!(ev[0].detail["regular"], "mac");
    assert_eq!(ev[0].detail["kind"], "cold");
    assert_eq!(ev[0].detail["est_build_s"], 100.0);
    assert!(ev[0].detail["regular_finish_s"].as_u64().unwrap() > 100);

    // It failed for infrastructure reasons: pi1 gets no build of this key
    // again, and nothing is held against it as a tester.
    eventually("the failed overflow build is noted", || async {
        events_of(&f.core, "build.overflow-failed").await.len() == 1
    })
    .await;
    f.beat().await;
    f.core.schedule().await.unwrap();
    f.advance(30).await;
    f.core.schedule().await.unwrap();
    assert_eq!(
        f.offers_of(&job.id, TaskKind::Build)
            .iter()
            .filter(|(m, _)| m == "pi1")
            .count(),
        1,
        "{:?}",
        f.offer_log()
    );
    // (The first job may build its key there meanwhile: the Mac's build
    // takes long. That is another key.)

    // The Mac's build ends: the Mac builds the key, the job passes, and no
    // image ever went to the Mac.
    f.set_hook(|_, _, _| Do::Send);
    f.release("mac", &held.id);
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(
        f.offers()
            .iter()
            .all(|(m, s)| !(m == "mac" && s.kind == TaskKind::FetchArtifact)),
        "{:?}",
        f.offer_log()
    );
    assert!(f
        .offers_of(&job.id, TaskKind::Build)
        .iter()
        .any(|(m, _)| m == "mac"));
}

// ----- queued or running, lane limits, the merge queue first

async fn shown(f: &Fleet, id: &JobId) -> (JobState, Vec<String>, Option<String>) {
    let d = f.core.job_detail(id).await.unwrap();
    let legs = d.legs.iter().map(|l| l.state.clone()).collect();
    (d.job.state, legs, d.waits)
}

async fn listed(f: &Fleet, state: &str) -> Vec<String> {
    let jobs: Vec<Job> = get(&f.core, &format!("/api/v1/jobs?state={state}"))
        .await
        .parse();
    jobs.iter().map(|j| j.id.to_string()).collect()
}

#[tokio::test]
async fn a_job_is_running_only_while_one_of_its_tasks_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.machines[0].policy.max_guests = 1;
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0).await;
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => Do::Send,
    });
    let first = f.lane_run(SHA_A, &["x86_64"]).await;
    let is_shard = |job: &JobId| {
        let job = job.clone();
        move |_: &str, s: &TaskSpec| s.kind == TaskKind::TestShard && s.job == job
    };
    let (_, one) = f.offer_where("the first shard", is_shard(&first.id)).await;
    let second = f.lane_run(SHA_A, &["x86_64"]).await;
    // Its plan has run; its shard waits for the only slot.
    eventually("the second is planned", || async {
        let d = f.core.job_detail(&second.id).await.unwrap();
        d.tasks.len() == 2 && d.tasks[1].state == TaskState::Queued
    })
    .await;
    assert_eq!(shown(&f, &first.id).await.0, JobState::Running);
    assert_eq!(shown(&f, &first.id).await.1, ["testing"]);
    let (state, legs, waits) = shown(&f, &second.id).await;
    assert_eq!((state, legs[0].as_str()), (JobState::Queued, "queued"));
    let waits = waits.unwrap();
    assert!(waits.starts_with("waits for desktop, about"), "{waits}");
    // The same everywhere.
    assert_eq!(listed(&f, "running").await, [first.id.to_string()]);
    assert_eq!(listed(&f, "queued").await, [second.id.to_string()]);
    assert_eq!(listed(&f, "open").await.len(), 2);
    let bad = get(&f.core, "/api/v1/jobs?state=nonsense").await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);
    let page = |id: &JobId| format!("/jobs/{id}");
    let html = get(&f.core, &page(&second.id)).await.text;
    assert!(html.contains("pill queued\">queued"), "{html}");
    assert!(html.contains("queued: waits for desktop"));
    assert!(html.contains("started") && !html.contains("running for"));
    let start = get(&f.core, "/").await.text;
    assert!(start.contains("jobs: 1 running, 1 queued"), "{start}");
    // It still counts as not finished.
    let (job, timed_out) = f
        .core
        .wait_job(&second.id, Duration::from_millis(50))
        .await
        .unwrap();
    assert!(timed_out && job.state == JobState::Queued);

    // The page hears of it, both ways.
    let req = axum::http::Request::get(format!("/ui/jobs/{}/stream", second.id))
        .body(axum::body::Body::empty())
        .unwrap();
    let app = fleet_server::server::app(f.core.clone());
    let resp = tower::ServiceExt::oneshot(app, req).await.unwrap();
    let mut body = resp.into_body().into_data_stream();
    let mut sees = async |what: &str| {
        for _ in 0..20 {
            let next = futures_util::StreamExt::next(&mut body);
            let chunk = tokio::time::timeout(Duration::from_secs(20), next).await;
            let chunk = chunk.expect(what).unwrap().unwrap();
            if String::from_utf8_lossy(&chunk).contains(what) {
                return;
            }
        }
        panic!("never seen: {what}");
    };
    sees("pill queued\">queued").await;
    f.release("desktop", &one.id);
    let (_, two) = f
        .offer_where("the second shard", is_shard(&second.id))
        .await;
    sees("pill info\">running").await;
    assert_eq!(shown(&f, &second.id).await.0, JobState::Running);
    assert_eq!(shown(&f, &second.id).await.2, None);
    // And back: the machine drops it, and it waits again.
    let mut f = f;
    f.kill("desktop").await;
    for _ in 0..6 {
        f.clock.advance(60);
        f.core.tick().await.unwrap();
    }
    assert_eq!(shown(&f, &second.id).await.0, JobState::Queued);
    sees("pill queued\">queued").await;
    let _ = two;
    // Ended states stay what they are.
    assert_eq!(shown(&f, &first.id).await.0, JobState::Finished);
    assert_eq!(listed(&f, "finished").await, [first.id.to_string()]);
}

#[tokio::test]
async fn a_lane_has_two_jobs_at_work_and_the_others_say_why_they_wait() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.lanes = fleet_server::config::LaneLimits {
        share_results: false,
        ..Default::default()
    };
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0).await;
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => Do::Send,
    });
    // Every suite only on purpose.
    let body = serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["x86_64"]});
    let r = post(&f.core, "/api/v1/jobs", &body.to_string()).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    assert!(r.text.contains("--full") && r.text.contains("merge queue"));
    let run = |lane: &'static str, full: bool| {
        let mut b = body.clone();
        b["lane"] = lane.into();
        if full {
            b["full"] = true.into();
        } else {
            b["suites"] = serde_json::json!(["boot"]);
        }
        f.submit(b)
    };
    let jobs = [
        run("a", true).await,
        run("a", false).await,
        run("a", false).await,
        run("b", false).await,
    ];
    let shards = |i: usize| f.offers_of(&jobs[i].id, TaskKind::TestShard);
    for i in [0, 1, 3] {
        let job = jobs[i].id.clone();
        f.offer_where("a shard", move |_, s| {
            s.kind == TaskKind::TestShard && s.job == job
        })
        .await;
    }
    f.core.schedule().await.unwrap();
    assert!(f.offers_of(&jobs[2].id, TaskKind::Plan).is_empty());
    let (state, _, waits) = shown(&f, &jobs[2].id).await;
    assert_eq!(state, JobState::Queued);
    let why = format!("lane limit: {}, {} of a go first", jobs[0].id, jobs[1].id);
    assert_eq!(waits.as_deref(), Some(why.as_str()));
    let d = f.core.job_detail(&jobs[2].id).await.unwrap();
    assert_eq!(d.tasks[0].waits, [why]);
    // One ends: the next begins.
    f.release("desktop", &shards(0)[0].1.id);
    f.finished(&jobs[0].id).await;
    let third = jobs[2].id.clone();
    f.offer_where("the third job's shard", move |_, s| {
        s.kind == TaskKind::TestShard && s.job == third
    })
    .await;
}

#[tokio::test]
async fn a_free_machine_takes_shards_over_the_limit_and_they_go_first() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.machines[0].policy.max_guests = 2;
    cfg.lanes = fleet_server::config::LaneLimits {
        max_running_shards: 1,
        share_results: false,
        refuse_full_runs: false,
        ..Default::default()
    };
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0).await;
    // Two shards of about ten minutes.
    let names: Vec<String> = (0..20).map(|i| format!("c{i}")).collect();
    f.set_plan(&names.iter().map(String::as_str).collect::<Vec<_>>());
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => Do::Send,
    });
    let lane = f.lane_run(SHA_A, &["x86_64"]).await;
    eventually("both shards run", || async {
        f.offers_of(&lane.id, TaskKind::TestShard).len() == 2
    })
    .await;
    // The first shard of the queue takes the place of the one over the limit.
    let spec: JobSpec = serde_json::from_value(
        serde_json::json!({"kind": "queue-batch", "ref": SHA_B, "arches": ["x86_64"]}),
    )
    .unwrap();
    f.core
        .create_job(spec, "queue", Default::default())
        .await
        .unwrap();
    f.offer_where("the images of the batch", |_, s| {
        s.kind == TaskKind::Build && s.sha.as_str() == SHA_B
    })
    .await;
    let shards = f.offers_of(&lane.id, TaskKind::TestShard);
    let mut stopped = Vec::new();
    for _ in 0..10 {
        f.advance(40).await;
        stopped = f.seen.lock().unwrap().cancels.clone();
        if !stopped.is_empty() {
            break;
        }
    }
    assert_eq!(
        stopped.first(),
        Some(&("desktop".to_string(), shards[1].1.id.clone())),
        "the one over the limit goes first"
    );
    f.offer_where("a shard of the batch", |_, s| {
        s.kind == TaskKind::TestShard && s.sha.as_str() == SHA_B
    })
    .await;
}

#[tokio::test]
async fn a_shard_that_runs_again_on_the_same_machine_is_noted() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(tmp.path(), fleet_config(tmp.path()), &["desktop"], T0).await;
    f.set_plan(&["t1"]);
    let tries = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let n = tries.clone();
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard && n.fetch_add(1, Ordering::SeqCst) == 0 {
            r.rc = None;
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::Other,
                detail: "it went away".into(),
            };
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass));
    let note = done.note.unwrap();
    assert!(
        note.contains("ran on desktop again, where it gave no result before"),
        "{note}"
    );
}

/// The report of a shard the worker stopped at `name`: what came before it,
/// its timeout row, nothing of the rest and no final lines.
fn stop_at(r: &mut TaskResult, name: &str) {
    let Some(i) = r.commands.iter().position(|c| c.name == name) else {
        return;
    };
    r.commands.truncate(i + 1);
    r.commands[i].status = CommandStatus::Timeout;
    r.commands[i].rc = None;
    r.commands[i].detail = Some("ran into its time limit of 1200 s".into());
    r.rc = None;
    r.final_lines_seen = false;
    r.boots_seen = None;
}

#[tokio::test]
async fn a_command_that_runs_out_of_time_twice_has_failed_and_the_limit_is_named() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(tmp.path(), fleet_config(tmp.path()), &["desktop"], T0).await;
    f.set_plan(&["t1", "t2", "t3"]);
    let shards: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
    let seen = shards.clone();
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard {
            let names = s.commands.iter().map(|c| c.name.clone()).collect();
            seen.lock().unwrap().push(names);
            stop_at(r, "t2");
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    let note = done.note.unwrap();
    for want in [
        "t2 ran into its time limit of 1200 s on desktop",
        "ran on desktop again, where it ran into its time limit before",
    ] {
        assert!(note.contains(want), "{want}: {note}");
    }
    assert!(!note.contains("no final status"), "{note}");
    let res = f.result(&job.id).await;
    assert_eq!(res.bad.len(), 1);
    assert_eq!(
        res.bad[0].story(),
        "failed 2 of 2 tries, the last ran into its time limit of 1200 s"
    );
    assert_eq!((res.ledger.ok, res.ledger.failed), (2, 1));
    let of_x: Vec<Vec<String>> = shards.lock().unwrap().clone();
    let with_t2: Vec<_> = of_x.iter().filter(|s| s.contains(&"t2".into())).collect();
    assert_eq!(with_t2.len(), 2, "{of_x:?}");
    assert_eq!(with_t2[1], &["t2"], "by itself the second time: {of_x:?}");
}

#[tokio::test]
async fn a_pass_after_a_time_out_elsewhere_is_listed_as_flaky() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    f.set_plan(&["t1", "t2"]);
    let first: Arc<Mutex<Option<String>>> = Arc::default();
    let on = first.clone();
    f.set_hook(move |m, s, r| {
        if s.kind == TaskKind::TestShard && s.commands.iter().any(|c| c.name == "t2") {
            let mut on = on.lock().unwrap();
            if on.is_none() {
                *on = Some(m.to_string());
                stop_at(r, "t2");
            }
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let res = f.result(&job.id).await;
    let flaky: Vec<&str> = res.flaky_ok.iter().map(|r| r.command.as_str()).collect();
    assert_eq!(flaky, ["t2"]);
    let row = &res.flaky_ok[0];
    assert_eq!(
        row.story(),
        "passed on try 2 of 2, ran into its time limit of 1200 s before"
    );
    let hosts: Vec<String> = row
        .attempts
        .iter()
        .map(|a| a.host.as_ref().unwrap().to_string())
        .collect();
    assert_eq!(Some(&hosts[0]), first.lock().unwrap().as_ref());
    assert_ne!(hosts[0], hosts[1], "the second try went elsewhere");
    assert_eq!((res.ledger.ok, res.ledger.flaky_ok), (1, 1));
}

#[tokio::test]
async fn a_lane_shard_makes_room_for_the_queue_and_loses_no_try() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.machines[0].policy.max_guests = 1;
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0).await;
    // Ten minutes: what ends within a minute is left to end.
    let names: Vec<String> = (0..10).map(|i| format!("c{i}")).collect();
    f.set_plan(&names.iter().map(String::as_str).collect::<Vec<_>>());
    let hold = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let h = hold.clone();
    f.set_hook(move |_, s, _| {
        if s.kind == TaskKind::TestShard && s.sha.as_str() == SHA_A && h.load(Ordering::SeqCst) {
            Do::Hold
        } else {
            Do::Send
        }
    });
    let lane = f.lane_run(SHA_A, &["x86_64"]).await;
    let (_, shard) = f
        .offer_where("the lane's shard", |_, s| s.kind == TaskKind::TestShard)
        .await;
    let spec: JobSpec = serde_json::from_value(
        serde_json::json!({"kind": "queue-batch", "ref": SHA_B, "arches": ["x86_64"]}),
    )
    .unwrap();
    let batch = f
        .core
        .create_job(spec, "queue", Default::default())
        .await
        .unwrap();
    eventually("the batch waits for the slot", || async {
        let d = f.core.job_detail(&batch.id).await.unwrap();
        f.core.schedule().await.unwrap();
        d.tasks.iter().any(|t| {
            t.spec.kind == TaskKind::TestShard && t.waits.iter().any(|w| w.contains("busy"))
        })
    })
    .await;
    assert!(f.seen.lock().unwrap().cancels.is_empty(), "not at once");
    hold.store(false, Ordering::SeqCst);
    f.advance(70).await;
    assert_eq!(f.finished(&batch.id).await.verdict, Some(Verdict::Pass));
    let stopped = f.seen.lock().unwrap().cancels.clone();
    assert_eq!(stopped, [("desktop".to_string(), shard.id.clone())]);
    // Queued again, passed, and no failure anywhere.
    assert_eq!(f.finished(&lane.id).await.verdict, Some(Verdict::Pass));
    let res = f.result(&lane.id).await;
    assert_eq!((res.ledger.ok, res.ledger.flaky_ok), (10, 0));
    assert!(events_of(&f.core, "task.retry").await.is_empty());
    assert_eq!(events_of(&f.core, "task.preempted").await.len(), 1);
}

/// The harness knows how long its tests may take. An estimate or a cap below
/// that would stop a run that is still in order.
#[tokio::test]
async fn a_limit_that_the_harness_declares_is_never_cut() {
    for (declared, command, task) in [
        // Nothing declared: an estimate of a minute, as before.
        (None, 1080, 2 * 1080 + 900),
        (Some(300), 1080, 2 * 1080 + 900 + 900),
        (Some(6000), 6000, 6000 + 1080 + 900 + 900),
        // Above both caps.
        (Some(20_000), 20_000, 20_000 + 1080 + 900 + 900),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let f = Fleet::start_with(tmp.path(), fleet_config(tmp.path()), &["desktop"], T0).await;
        f.set_plan(&["host:long.py --rounds 21", "t1"]);
        f.set_hook(move |_, s, r| {
            if s.kind == TaskKind::Plan {
                r.planned[0].limit_s = declared;
            }
            Do::Send
        });
        let job = f.lane_run(SHA_A, &["x86_64"]).await;
        f.finished(&job.id).await;
        let shards = f.offers_of(&job.id, TaskKind::TestShard);
        assert_eq!(shards.len(), 1, "{:?}", f.offer_log());
        let s = &shards[0].1;
        assert_eq!(s.command_timeouts["host:long.py --rounds 21"], command);
        assert_eq!(s.command_timeouts["t1"], 1080);
        assert_eq!(s.timeout_s, task, "{declared:?}");
    }
}

// ----- is it the commit or the machine

/// Builds of aarch64 fail on the machines `on` with this in the result.
fn fail_builds(f: &Fleet, on: impl Fn(&str) -> bool + Send + Sync + 'static, how: &'static str) {
    f.set_hook(move |m, s, r| {
        if s.kind == TaskKind::Build && on(m) {
            r.rc = Some(1);
            r.artifact = None;
            r.how = Some(how.into());
        }
        Do::Send
    });
}

fn builds(f: &Fleet, job: &JobId) -> Vec<String> {
    let all = f.offers_of(job, TaskKind::Build);
    all.into_iter().map(|(m, _)| m).collect()
}

#[tokio::test]
async fn a_machine_that_cannot_build_what_another_can_is_to_blame() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let first: Arc<std::sync::OnceLock<String>> = Arc::default();
    let b = first.clone();
    fail_builds(&f, move |m| b.get_or_init(|| m.into()) == m, "cold");
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let bad = first.get().unwrap().clone();
    let on = builds(&f, &job.id);
    assert_eq!((on.len(), &on[0]), (2, &bad), "{on:?}");
    assert_eq!(events_of(&f.core, "alert.builder").await.len(), 1);
    let alerts = || async {
        let all = f.core.alerts().await;
        all.iter()
            .filter(|a| a.text.contains("cannot build"))
            .count()
    };
    assert_eq!(alerts().await, 1);
    // It builds nothing for an hour; then one build is its trial.
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    f.finished(&job.id).await;
    assert!(
        !builds(&f, &job.id).contains(&bad),
        "{:?}",
        builds(&f, &job.id)
    );
    f.set_hook(|_, _, _| Do::Send);
    for _ in 0..61 {
        f.advance(60).await;
    }
    let body = serde_json::json!({"kind": "lane-run", "ref": "c".repeat(40),
        "arches": ["aarch64"], "machine": bad});
    let job = f.submit(body).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(builds(&f, &job.id), [bad]);
    assert_eq!(alerts().await, 0);
}

#[tokio::test]
async fn a_commit_that_builds_nowhere_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    // Two machines say so.
    fail_builds(&f, |_| true, "cold");
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    let note = done.note.unwrap();
    assert!(note.contains("desktop") && note.contains("mac"), "{note}");
    assert_eq!(builds(&f, &job.id).len(), 2);
    // The compiler says so: one is enough.
    fail_builds(&f, |_| true, "cold, 3 crates compiled, compile error");
    let job = f.lane_run(SHA_B, &["aarch64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Fail));
    assert_eq!(builds(&f, &job.id).len(), 1);
    assert!(events_of(&f.core, "alert.builder").await.is_empty());
}

// ----- same images, same tests

/// A fleet that shares results, its repository, and its first commit.
async fn sharing(dir: &std::path::Path) -> (Fleet, Repo, Sha) {
    let repo = Repo::new(dir);
    let files: [(&str, &[u8]); 3] = [
        ("harness/run.py", b"1\n"),
        ("crates/a.rs", b"1\n"),
        ("notes", b"1\n"),
    ];
    let first = repo.commit(None, &files, "first");
    let mut cfg = fleet_config(dir);
    cfg.lanes.share_results = true;
    cfg.queue.git_dir = Some(repo.git.dir().to_path_buf());
    cfg.tasks.guest_test_paths = vec!["harness".into()];
    let f = Fleet::start_with(dir, cfg, &["desktop"], T0).await;
    (f, repo, first)
}

/// All commits get the images of `sha`: what differs is no build input.
fn same_images(f: &Fleet, sha: &Sha) {
    let sha = sha.clone();
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::Plan {
            r.key = Some(fake_key(&sha, s.requirements.arch));
            for c in r.planned.iter_mut().filter(|c| c.name.starts_with('/')) {
                c.self_boots = false;
            }
        }
        if s.commands.iter().any(|c| !c.self_boots) {
            r.boots_seen = Some(1);
        }
        Do::Send
    });
}

/// The commands a job really ran.
fn ran(f: &Fleet, job: &JobId) -> Vec<String> {
    let shards = f.offers_of(job, TaskKind::TestShard);
    let names = shards.iter().flat_map(|(_, s)| &s.commands);
    let mut out: Vec<String> = names.map(|c| c.name.clone()).collect();
    out.sort();
    out
}

#[tokio::test]
async fn a_test_that_passed_for_the_same_images_is_not_run_again() {
    let tmp = tempfile::tempdir().unwrap();
    let (f, repo, a) = sharing(tmp.path()).await;
    let b = repo.commit(Some(&a), &[("crates/a.rs", b"2\n")], "second");
    f.set_plan(&["t1", "t2"]);
    let failing = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let bad = failing.clone();
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::TestShard && bad.load(Ordering::SeqCst) {
            for c in r.commands.iter_mut().filter(|c| c.name == "t2") {
                c.status = CommandStatus::Fail;
            }
        }
        Do::Send
    });
    let first = f.lane_run(a.as_str(), &["x86_64"]).await;
    assert_eq!(f.finished(&first.id).await.verdict, Some(Verdict::Fail));
    // t1 passed, t2 did not, t3 is new.
    failing.store(false, Ordering::SeqCst);
    f.set_plan(&["t1", "t2", "t3"]);
    let second = f.lane_run(a.as_str(), &["x86_64"]).await;
    assert_eq!(f.finished(&second.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(ran(&f, &second.id), ["t2", "t3"]);
    let res = f.result(&second.id).await;
    assert_eq!((res.ledger.planned, res.ledger.ok), (3, 3));
    let t1 = res.commands.iter().find(|c| c.command == "t1").unwrap();
    // It leads to the log of the run that showed it.
    assert!(t1.attempts[0].log.contains(first.id.as_str()));
    // Asked for, everything runs; so does a retry, and another commit.
    let body = serde_json::json!({"kind": "lane-run", "ref": a.as_str(), "arches": ["x86_64"], "fresh": true});
    let fresh = f.submit(body).await;
    f.finished(&fresh.id).await;
    assert_eq!(ran(&f, &fresh.id), ["t1", "t2", "t3"]);
    // Its output is wanted, and another job's is not kept.
    let body = serde_json::json!({"kind": "lane-run", "ref": a.as_str(), "arches": ["x86_64"], "keep_output": true});
    let output = f.submit(body).await;
    f.finished(&output.id).await;
    assert_eq!(ran(&f, &output.id), ["t1", "t2", "t3"]);
    let keeps = |job: &JobId| {
        let shards = f.offers_of(job, TaskKind::TestShard);
        shards.iter().all(|(_, s)| s.keep_output)
    };
    assert!(keeps(&output.id) && !keeps(&fresh.id));
    let other = f.lane_run(b.as_str(), &["x86_64"]).await;
    f.finished(&other.id).await;
    assert_eq!(ran(&f, &other.id).len(), 3);
}

#[tokio::test]
async fn a_second_job_waits_for_a_test_that_runs_and_runs_it_if_that_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let (f, repo, a) = sharing(tmp.path()).await;
    let b = repo.commit(Some(&a), &[("crates/a.rs", b"2\n")], "second");
    f.set_plan(&["t1"]);
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => Do::Send,
    });
    let shard_of = |job: &JobId| {
        let job = job.clone();
        move |_: &str, s: &TaskSpec| s.kind == TaskKind::TestShard && s.job == job
    };
    for passes in [true, false] {
        let sha = if passes { a.as_str() } else { b.as_str() };
        let first = f.lane_run(sha, &["x86_64"]).await;
        let (_, one) = f.offer_where("the shard", shard_of(&first.id)).await;
        let second = f.lane_run(sha, &["x86_64"]).await;
        let why = format!("waits for the result of t1 in {}", first.id);
        eventually("it waits", || async {
            let d = f.core.job_detail(&second.id).await.unwrap();
            d.job.state == JobState::Queued && d.waits.as_ref() == Some(&why)
        })
        .await;
        f.core.schedule().await.unwrap();
        assert!(ran(&f, &second.id).is_empty());
        if passes {
            f.release("desktop", &one.id);
        } else {
            let body = r#"{"reason":"enough"}"#;
            post(&f.core, &format!("/api/v1/jobs/{}/cancel", first.id), body).await;
            f.core.schedule().await.unwrap();
            let (_, own) = f.offer_where("its own", shard_of(&second.id)).await;
            f.release("desktop", &own.id);
        }
        assert_eq!(f.finished(&second.id).await.verdict, Some(Verdict::Pass));
        assert_eq!(ran(&f, &second.id).len(), usize::from(!passes));
    }
}

#[tokio::test]
async fn the_queue_takes_over_only_a_whole_leg_by_the_same_rules() {
    let tmp = tempfile::tempdir().unwrap();
    let (f, repo, a) = sharing(tmp.path()).await;
    let b = repo.commit(Some(&a), &[("crates/a.rs", b"2\n")], "second");
    let _ = b;
    let batch = |sha: &str| {
        let spec: JobSpec = serde_json::from_value(
            serde_json::json!({"kind": "queue-batch", "ref": sha, "arches": ["x86_64"]}),
        )
        .unwrap();
        f.core.create_job(spec, "queue", Default::default())
    };
    // Half a leg is not enough.
    f.set_plan(&["t1"]);
    let part = f.lane_run(a.as_str(), &["x86_64"]).await;
    f.finished(&part.id).await;
    f.set_plan(&["t1", "t2"]);
    let first = batch(a.as_str()).await.unwrap();
    assert_eq!(f.finished(&first.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(ran(&f, &first.id), ["t1", "t2"]);
    // The whole one is.
    let second = batch(a.as_str()).await.unwrap();
    let done = f.finished(&second.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass));
    assert!(done.note.unwrap().contains(first.id.as_str()));
    assert!(ran(&f, &second.id).is_empty());
    let res = f.result(&second.id).await;
    assert_eq!((res.ledger.planned, res.ledger.ok), (2, 2));
    assert_eq!(res.commands.len(), 2);
    assert!(res.commands.iter().all(|c| c.verdict == "ok"));
    // Not under other rules.
    let mut cfg = f.core.config().clone();
    cfg.tasks.exclusive_commands = vec!["t2".into()];
    let mut f = f;
    f.kill("desktop").await;
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0 + 60).await;
    f.set_plan(&["t1", "t2"]);
    let spec = second.spec.clone();
    let third = f.core.create_job(spec, "queue", Default::default()).await;
    let third = third.unwrap();
    assert_eq!(f.finished(&third.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(ran(&f, &third.id).len(), 2);
}

#[tokio::test]
async fn a_batch_tested_again_after_no_result_runs_only_what_has_none() {
    let tmp = tempfile::tempdir().unwrap();
    let (f, _repo, a) = sharing(tmp.path()).await;
    let batch = || {
        let spec: JobSpec = serde_json::from_value(
            serde_json::json!({"kind": "queue-batch", "ref": a.as_str(), "arches": ["x86_64"]}),
        )
        .unwrap();
        f.core.create_job(spec, "queue", Default::default())
    };
    f.set_plan(&["t1", "t2"]);
    // t2 skips itself on every machine: no verdict, nothing failed.
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::TestShard {
            for c in r.commands.iter_mut().filter(|c| c.name == "t2") {
                c.status = CommandStatus::Skip;
            }
        }
        Do::Send
    });
    let first = batch().await.unwrap();
    assert_eq!(
        f.finished(&first.id).await.verdict,
        Some(Verdict::InfraError)
    );
    assert!(ran(&f, &first.id).contains(&"t1".to_string()));
    // The same tip again: t1 has its result and is not run again.
    f.set_hook(|_, _, _| Do::Send);
    let second = batch().await.unwrap();
    assert_eq!(f.finished(&second.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(ran(&f, &second.id), ["t2"]);
    let res = f.result(&second.id).await;
    assert_eq!((res.ledger.planned, res.ledger.ok), (2, 2));
    let t1 = res.commands.iter().find(|c| c.command == "t1").unwrap();
    assert!(t1.attempts[0].log.contains(first.id.as_str()));
}

#[tokio::test]
async fn a_result_stands_only_for_the_very_same_test() {
    let tmp = tempfile::tempdir().unwrap();
    let (f, repo, a) = sharing(tmp.path()).await;
    let harness = repo.commit(Some(&a), &[("harness/run.py", b"2\n")], "harness");
    let krate = repo.commit(Some(&a), &[("crates/a.rs", b"2\n")], "crate");
    let same = repo.commit(Some(&a), &[], "another commit, no change");
    let gone = "d".repeat(40);
    same_images(&f, &a);
    f.set_plan(&["/bin/t1", "host:t2.py", "odd"]);
    let run = |sha: &str| {
        let sha = sha.to_string();
        let f = &f;
        async move {
            let job = f.lane_run(&sha, &["x86_64"]).await;
            assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
            job.id
        }
    };
    let first = run(a.as_str()).await;
    assert_eq!(ran(&f, &first).len(), 3);
    // Nothing changed: nothing runs, and that is told, with the job.
    let again = run(same.as_str()).await;
    assert!(ran(&f, &again).is_empty());
    let r = f.result(&again).await;
    assert_eq!((r.ledger.ok, r.ledger.taken_over), (3, 3));
    assert!(r.ledger.text().contains("3 taken over, not run here"));
    assert!(r
        .commands
        .iter()
        .all(|c| c.taken_from.as_ref() == Some(&first)));
    assert_eq!(r.legs[0].taken_over.len(), 1);
    assert_eq!(r.legs[0].taken_over[0].from, first);
    let note = f.finished(&again).await.note.unwrap();
    let says = format!("3 of 3 results taken over, not run here: 3 from {first}");
    assert!(note.contains(&says), "{note}");
    let page = get(&f.core, &format!("/jobs/{again}")).await.text;
    assert!(
        page.contains(&format!("not run here, passed in {first}")),
        "{page}"
    );
    // A test script changed: everything runs.
    let job = run(harness.as_str()).await;
    assert_eq!(ran(&f, &job), ["/bin/t1", "host:t2.py", "odd"]);
    // A file only host tests can read: those run, and what is no program of
    // the guest by its name.
    let job = run(krate.as_str()).await;
    assert_eq!(ran(&f, &job), ["host:t2.py", "odd"]);
    let r = f.result(&job).await;
    assert_eq!((r.ledger.ok, r.ledger.taken_over), (3, 1));
    // A commit the server does not have.
    let job = run(&gone).await;
    assert_eq!(ran(&f, &job).len(), 3);
}

#[tokio::test]
async fn without_the_setting_or_its_directory_the_whole_tree_counts() {
    for paths in [vec![], vec!["harness".to_string(), "typo".to_string()]] {
        let tmp = tempfile::tempdir().unwrap();
        let (mut f, repo, a) = sharing(tmp.path()).await;
        let mut cfg = f.core.config().clone();
        cfg.tasks.guest_test_paths = paths;
        f.kill("desktop").await;
        let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0 + 60).await;
        same_images(&f, &a);
        f.set_plan(&["/bin/t1"]);
        let other = repo.commit(Some(&a), &[("notes", b"2\n")], "notes");
        let same = repo.commit(Some(&other), &[], "same");
        for (sha, runs) in [(&a, 1), (&other, 1), (&same, 0)] {
            let job = f.lane_run(sha.as_str(), &["x86_64"]).await;
            f.finished(&job.id).await;
            assert_eq!(ran(&f, &job.id).len(), runs);
        }
    }
}

#[tokio::test]
async fn the_queue_runs_a_test_that_changed() {
    let tmp = tempfile::tempdir().unwrap();
    let (f, repo, a) = sharing(tmp.path()).await;
    let harness = repo.commit(Some(&a), &[("harness/run.py", b"2\n")], "harness");
    let krate = repo.commit(Some(&a), &[("crates/a.rs", b"2\n")], "crate");
    let same = repo.commit(Some(&a), &[], "same");
    same_images(&f, &a);
    let batch = |sha: &Sha| {
        let spec: JobSpec = serde_json::from_value(
            serde_json::json!({"kind": "queue-batch", "ref": sha, "arches": ["x86_64"]}),
        )
        .unwrap();
        let f = &f;
        async move {
            let job = f.core.create_job(spec, "queue", Default::default()).await;
            let job = job.unwrap();
            assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
            (ran(f, &job.id).len(), job.id)
        }
    };
    f.set_plan(&["/bin/t1", "host:t2.py"]);
    let (n, first) = batch(&a).await;
    assert_eq!(n, 2);
    assert_eq!(batch(&harness).await.0, 2);
    // A leg as a whole: one test that may differ is enough to run it.
    assert_eq!(batch(&krate).await.0, 2);
    let (n, job) = batch(&same).await;
    assert_eq!(n, 0);
    let r = f.result(&job).await;
    assert_eq!((r.ledger.ok, r.ledger.taken_over), (2, 2));
    assert!(r
        .commands
        .iter()
        .all(|c| c.taken_from.as_ref() == Some(&first)));
    assert_eq!(r.legs[0].taken_over[0].commands.len(), 2);
}

#[tokio::test]
async fn a_host_that_cannot_copy_its_last_tree_is_told_until_it_can() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(tmp.path(), fleet_config(tmp.path()), &["desktop"], T0).await;
    let says = |how: &'static str, failed: Option<&'static str>| {
        f.set_hook(move |_, s, r| {
            if s.kind == TaskKind::Build {
                r.how = Some(how.into());
                r.copy_failed = failed.map(Into::into);
            }
            Do::Send
        });
    };
    let alerts = || async {
        let all = f.core.alerts().await;
        let ours = all.into_iter().filter(|a| a.text.contains("from nothing"));
        ours.map(|a| (a.machine.unwrap(), a.text))
            .collect::<Vec<_>>()
    };
    let build = |sha: &'static str| async {
        let job = f.lane_run(sha, &["x86_64"]).await;
        assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
        job.id
    };
    let no = "cp: invalid option -- 'c'";
    says("cold: cp: invalid option, 600 crates compiled", Some(no));
    let job = build(SHA_A).await;
    // The job's page says how its build went.
    let page = get(&f.core, &format!("/jobs/{job}")).await.text;
    assert!(page.contains("600 crates compiled"), "{page}");
    build(SHA_B).await;
    let now = alerts().await;
    assert_eq!(now.len(), 1, "{now:?}");
    assert!(now[0].0 == "desktop" && now[0].1.contains(no), "{now:?}");
    // One event, not one a build.
    assert_eq!(events_of(&f.core, "alert.warm-copy").await.len(), 1);
    says("warm: copied abc in 1.2 s, 5 crates compiled", None);
    build("cccccccccccccccccccccccccccccccccccccccc").await;
    assert!(alerts().await.is_empty());
}

#[tokio::test]
async fn new_and_changed_guest_commands_run_alone_in_a_lane_run() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut f, repo, _) = sharing(tmp.path()).await;
    let files: [(&str, &[u8]); 2] = [
        (
            "harness/run.py",
            b"X = ['/bin/old', '/bin/prog -x', 'host:h.py']\n",
        ),
        ("userland/prog/src/main.rs", b"1\n"),
    ];
    let main = repo.commit(None, &files, "main");
    repo.set_ref("refs/heads/main", &main);
    let changed: [(&str, &[u8]); 2] = [
        (
            "harness/run.py",
            b"X = ['/bin/old', '/bin/prog -x', '/bin/new /tmp/dir', 'host:h.py', 'host:n.py']\n",
        ),
        ("userland/prog/src/main.rs", b"2\n"),
    ];
    let lane = repo.commit(Some(&main), &changed, "lane");
    f.set_plan(&[
        "/bin/old",
        "/bin/prog -x",
        "/bin/new /tmp/dir",
        "/bin/put-together",
        "host:h.py",
        "host:n.py",
    ]);
    let hook = |_: &str, s: &TaskSpec, r: &mut TaskResult| {
        if s.kind == TaskKind::Plan {
            for c in r.planned.iter_mut().filter(|c| c.name.starts_with('/')) {
                c.self_boots = false;
                c.boot_group = "suite".into();
            }
        }
        let mut groups: Vec<&str> = s
            .commands
            .iter()
            .filter(|c| !c.self_boots)
            .map(|c| c.boot_group.as_str())
            .collect();
        groups.sort();
        groups.dedup();
        r.boots_seen = (!groups.is_empty()).then_some(groups.len() as u32);
        // It needs what /bin/old leaves behind.
        for c in &mut r.commands {
            let with = s.commands.iter().find(|x| x.name == c.name).unwrap();
            let old = |x: &&PlannedCommand| x.name == "/bin/old" && x.boot_group == with.boot_group;
            if c.name.starts_with("/bin/new") && !s.commands.iter().any(|x| old(&x)) {
                c.status = CommandStatus::Fail;
            }
        }
        Do::Send
    };
    f.set_hook(hook);
    let groups = |f: &Fleet, job: &JobId| -> std::collections::BTreeMap<String, String> {
        let shards = f.offers_of(job, TaskKind::TestShard);
        let all = shards.iter().flat_map(|(_, s)| s.commands.clone());
        all.map(|c| (c.name, c.boot_group)).collect()
    };
    // The queue has passed one that no file of main shows.
    let spec: JobSpec = serde_json::from_value(
        serde_json::json!({"kind": "queue-batch", "ref": main, "arches": ["x86_64"]}),
    )
    .unwrap();
    f.set_plan(&["/bin/put-together"]);
    let batch = f
        .core
        .create_job(spec, "queue", Default::default())
        .await
        .unwrap();
    assert_eq!(f.finished(&batch.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(groups(&f, &batch.id)["/bin/put-together"], "suite");
    f.set_plan(&[
        "/bin/old",
        "/bin/prog -x",
        "/bin/new /tmp/dir",
        "/bin/put-together",
        "host:h.py",
        "host:n.py",
    ]);

    let job = f.lane_run(lane.as_str(), &["x86_64"]).await;
    let done = f.finished(&job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    let note = done.note.unwrap();
    assert!(note.contains("ran alone in a fresh guest"), "{note}");
    assert!(
        note.contains("/bin/new /tmp/dir") && !note.contains("/bin/prog"),
        "{note}"
    );
    let g = groups(&f, &job.id);
    assert_eq!(
        (g["/bin/old"].as_str(), g["/bin/put-together"].as_str()),
        ("suite", "suite")
    );
    let (new, prog) = (&g["/bin/new /tmp/dir"], &g["/bin/prog -x"]);
    assert!(new.starts_with("alone-") && prog.starts_with("alone-") && new != prog);
    assert_eq!(g["host:n.py"], "", "it has a VM of its own");

    // The commit main has: nothing is new. And without the setting.
    let job = f.lane_run(main.as_str(), &["x86_64"]).await;
    f.finished(&job.id).await;
    assert_eq!(groups(&f, &job.id)["/bin/prog -x"], "suite");
    let mut cfg = f.core.config().clone();
    cfg.tasks.new_commands_alone = 1;
    cfg.lanes.share_results = false;
    f.kill("desktop").await;
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0 + 60).await;
    f.set_plan(&["/bin/old", "/bin/prog -x", "/bin/new /tmp/dir"]);
    f.set_hook(hook);
    let job = f.lane_run(lane.as_str(), &["x86_64"]).await;
    assert_eq!(f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    let g = groups(&f, &job.id);
    assert!(g["/bin/prog -x"].starts_with("alone-"), "the first one");
    assert_eq!(g["/bin/new /tmp/dir"], "suite", "no more than that");
}

/// A command that is told to run for an hour gets more than an hour, also the
/// first time, and also above the suite's cap.
#[tokio::test]
async fn a_command_gets_the_time_it_is_told_to_run() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start_with(tmp.path(), fleet_config(tmp.path()), &["desktop"], T0).await;
    f.set_plan(&["host:long.py --minutes 600", "t1"]);
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    f.finished(&job.id).await;
    let shards = f.offers_of(&job.id, TaskKind::TestShard);
    let limits: Vec<_> = shards
        .iter()
        .flat_map(|s| s.1.command_timeouts.clone())
        .collect();
    let of = |name: &str| limits.iter().find(|l| l.0 == name).map(|l| l.1);
    assert_eq!(of("host:long.py --minutes 600"), Some(36_000 + 900));
    assert_eq!(of("t1"), Some(1080));
    assert!(shards.iter().any(|s| s.1.timeout_s > 36_900));
}
