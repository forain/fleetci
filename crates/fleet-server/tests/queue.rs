//! The merge queue and the push gate against a throwaway bare repository
//! (design 12). Nothing here touches a worktree, and nothing pushes.

mod common;

use axum::http::StatusCode;
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::config::{QueueMode, ServerConfig};
use fleet_server::git::testrepo::{ident, Repo};
use fleet_server::git::Ident;
use std::path::Path;

const MAIN: &str = "refs/heads/main";

struct Rig {
    f: Fleet,
    repo: Repo,
    base: Sha,
}

async fn rig(dir: &Path, mode: QueueMode) -> Rig {
    rig_with(dir, mode, |_| {}).await
}

async fn rig_with(dir: &Path, mode: QueueMode, tweak: impl FnOnce(&mut ServerConfig)) -> Rig {
    let repo = Repo::new(dir);
    let base = repo.commit(None, &[("README", b"base\n")], "base");
    repo.set_ref(MAIN, &base);
    repo.set_ref("refs/remotes/origin/main", &base);
    let mut cfg = fleet_config(dir);
    cfg.queue.mode = mode;
    cfg.queue.git_dir = Some(repo.git.dir().to_path_buf());
    cfg.queue.committer_name = "Queue Bot".into();
    cfg.queue.committer_email = "queue@example.invalid".into();
    cfg.queue.push_base_ref = Some("refs/remotes/origin/main".into());
    tweak(&mut cfg);
    let f = Fleet::start_with(dir, cfg, &["desktop", "mac", "pi1"], T0).await;
    Rig { f, repo, base }
}

impl Rig {
    fn main(&self) -> Sha {
        self.repo.git.rev_parse(MAIN).unwrap().unwrap()
    }

    /// A lane branch with one commit on top of the base.
    fn lane(&self, name: &str, files: &[(&str, &[u8])], msg: &str) -> Sha {
        let sha = self.repo.commit(Some(&self.base), files, msg);
        self.repo.set_ref(&format!("refs/heads/lane/{name}"), &sha);
        sha
    }

    async fn add(&self, lane: &str, sha: &Sha, desc: &str) -> Reply {
        let body = serde_json::json!({"lane": lane, "sha": sha, "desc": desc});
        post(&self.f.core, "/api/v1/queue", &body.to_string()).await
    }

    async fn status(&self) -> QueueStatus {
        get(&self.f.core, "/api/v1/queue").await.parse()
    }

    async fn entry(&self, lane: &str) -> QueueEntry {
        self.status()
            .await
            .view
            .entries
            .into_iter()
            .rev()
            .find(|e| e.lane == lane)
            .unwrap_or_else(|| panic!("no entry for {lane}"))
    }

    /// Turns the queue until nothing is waiting, testing or running.
    async fn settle(&self) {
        for _ in 0..60 {
            self.f.core.mq_pump().await.unwrap();
            let jobs: Vec<Job> = get(&self.f.core, "/api/v1/jobs?kind=queue-batch")
                .await
                .parse();
            let mut ran = false;
            for j in jobs {
                if !matches!(j.state, JobState::Finished | JobState::Cancelled) {
                    self.f.finished(&j.id).await;
                    ran = true;
                }
            }
            let st = self.status().await;
            let busy = st
                .view
                .entries
                .iter()
                .any(|e| matches!(e.state, EntryState::Waiting | EntryState::Testing));
            if !ran && !busy && st.view.train.is_none() {
                return;
            }
        }
        panic!("the queue never settled: {:?}", self.status().await);
    }

    fn log(&self, rev: &Sha, format: &str) -> String {
        self.repo
            .git
            .run(&["log", "-1", &format!("--format={format}"), rev.as_str()])
            .unwrap()
    }
}

#[tokio::test]
async fn a_passing_batch_fast_forwards_local_main() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "add x");
    let y = r.lane("y", &[("y.txt", b"y\n")], "add y");
    assert_eq!(
        r.add("x", &x, "Merge lane x: adds x").await.status,
        StatusCode::OK
    );
    assert_eq!(
        r.add("y", &y, "Merge lane y: adds y").await.status,
        StatusCode::OK
    );
    let st = r.status().await;
    assert_eq!(st.mode, "live");
    assert_eq!(st.view.entries.len(), 2);
    r.settle().await;

    let main = r.main();
    assert_ne!(main, r.base, "main moved");
    assert!(r.repo.git.is_ancestor(&x, &main).unwrap());
    assert!(r.repo.git.is_ancestor(&y, &main).unwrap());
    assert!(r.repo.git.is_ancestor(&r.base, &main).unwrap());
    assert_eq!(r.entry("x").await.state, EntryState::Merged);
    assert_eq!(r.entry("y").await.state, EntryState::Merged);

    // One batch job tested the merged tip on both architectures.
    let jobs: Vec<Job> = get(&r.f.core, "/api/v1/jobs?kind=queue-batch")
        .await
        .parse();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].spec.sha, main);
    assert_eq!(jobs[0].verdict, Some(Verdict::Pass));
    assert_eq!(jobs[0].requested_by, "queue");
    let d: JobDetail = get(&r.f.core, &format!("/api/v1/jobs/{}", jobs[0].id))
        .await
        .parse();
    assert_eq!(d.lanes, ["x", "y"]);
    assert_eq!(d.legs.len(), 2);

    // The merge commits: the configured identity, the given text, no trailers.
    assert_eq!(
        r.log(&main, "%cn <%ce>").trim(),
        "Queue Bot <queue@example.invalid>"
    );
    assert_eq!(r.log(&main, "%B").trim(), "Merge lane y: adds y");
    assert_eq!(r.log(&main, "%(trailers)").trim(), "");
    assert_eq!(
        r.log(&main, "%P").split_whitespace().count(),
        2,
        "a merge commit"
    );

    // No worktree, no index, and the lane branches were not touched.
    assert!(!r.repo.git.dir().join("index").exists());
    assert_eq!(r.repo.git.rev_parse("refs/heads/lane/x").unwrap(), Some(x));
    assert_eq!(events_of(&r.f.core, "queue.fast-forward").await.len(), 1);
    let hist: Vec<Event> = get(&r.f.core, "/api/v1/queue/history").await.parse();
    assert!(hist.iter().any(|e| e.kind == "queue.fast-forward"));
    assert!(hist.windows(2).all(|w| w[0].id < w[1].id));
    // Main's keys are remembered for the artifact GC.
    assert!(!r.f.core.db().main_keys(5).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_failing_batch_is_bisected_and_the_culprit_gets_a_strike() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let good = r.lane("good", &[("good.txt", b"g\n")], "good work");
    let bad = r.lane("bad", &[("bad.txt", b"b\n")], "breaks t2");
    // Every tree that holds the bad lane fails t2.
    let git = r.repo.git.clone();
    let culprit = bad.clone();
    r.f.set_hook(move |_, s, res| {
        if s.kind == TaskKind::TestShard && git.is_ancestor(&culprit, &s.sha).unwrap_or(false) {
            for c in res.commands.iter_mut().filter(|c| c.name == "t2") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        Do::Send
    });
    r.add("good", &good, "Merge lane good").await;
    r.add("bad", &bad, "Merge lane bad").await;
    r.settle().await;

    let main = r.main();
    assert!(
        r.repo.git.is_ancestor(&good, &main).unwrap(),
        "the good lane merged"
    );
    assert!(
        !r.repo.git.is_ancestor(&bad, &main).unwrap(),
        "the bad lane never reached main"
    );
    assert_eq!(r.entry("good").await.state, EntryState::Merged);
    let e = r.entry("bad").await;
    assert_eq!(e.state, EntryState::Removed, "{e:?}");
    assert!(e.strikes >= 1, "{e:?}");
    assert!(e.reason.is_some());
    // The batch of two failed, then the halves were tested alone.
    let jobs: Vec<Job> = get(&r.f.core, "/api/v1/jobs?kind=queue-batch")
        .await
        .parse();
    assert!(jobs.len() >= 3, "batch + bisect: {}", jobs.len());
    assert!(jobs.iter().any(|j| j.verdict == Some(Verdict::Fail)));
    let hist: Vec<Event> = get(&r.f.core, "/api/v1/queue/history").await.parse();
    assert!(hist
        .iter()
        .any(|e| e.kind.contains("strike") || e.detail.to_string().contains("strike")));
}

/// The queue asks for the same stage and tip again after an infrastructure
/// error, and must get a new job: it has had the old one's answer.
#[tokio::test]
async fn a_batch_is_tested_again_after_an_infrastructure_error() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let left = std::sync::atomic::AtomicU32::new(2);
    r.f.set_hook(move |_, s, res| {
        use std::sync::atomic::Ordering::SeqCst;
        let one_less = |n: u32| n.checked_sub(1);
        let arch = s.requirements.arch;
        if s.kind == TaskKind::Plan
            && arch == Arch::X86_64
            && left.fetch_update(SeqCst, SeqCst, one_less).is_ok()
        {
            res.rc = Some(3);
        }
        Do::Send
    });
    let x = r.lane("x", &[("x.txt", b"x\n")], "add x");
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Merged, 0));
    let mut jobs: Vec<Job> = get(&r.f.core, "/api/v1/jobs?kind=queue-batch")
        .await
        .parse();
    jobs.sort_by(|a, b| a.id.cmp(&b.id));
    let verdicts: Vec<_> = jobs.iter().map(|j| j.verdict.unwrap()).collect();
    use Verdict::*;
    assert_eq!(verdicts, [InfraError, InfraError, Pass]);
    assert!(jobs.iter().all(|j| j.spec.sha == r.main()));
}

/// `search_culprit`: the lane that fails is found with the failed command
/// only, and the others merge after a run of everything.
#[tokio::test]
async fn a_culprit_is_searched_with_the_failed_command_only() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig_with(tmp.path(), QueueMode::Live, |c| {
        c.queue.tuning.search_culprit = true;
        c.queue.tuning.k_min = 3;
    })
    .await;
    let mut lanes = Vec::new();
    // Nothing starts before all are there.
    post(&r.f.core, "/api/v1/queue/pause", r#"{"reason": "test"}"#).await;
    for n in ["a", "bad", "c"] {
        let sha = r.lane(n, &[(n, b"x\n")], n);
        r.add(n, &sha, &format!("Merge lane {n}")).await;
        lanes.push(sha);
    }
    let bad = lanes[1].clone();
    let git = r.repo.git.clone();
    fail_t2(&r, ALL, move |sha| {
        git.is_ancestor(&bad, sha).unwrap_or(false)
    });
    post(&r.f.core, "/api/v1/queue/resume", "{}").await;
    r.settle().await;

    for n in ["a", "c"] {
        let e = r.entry(n).await;
        assert_eq!((e.state, e.strikes), (EntryState::Merged, 0), "{n}");
    }
    assert_eq!(r.entry("bad").await.state, EntryState::Removed);
    let main = r.main();
    assert!(!r.repo.git.is_ancestor(&lanes[1], &main).unwrap());

    let mut tries = 0;
    for j in r.jobs(false).await {
        let ran: Vec<(Arch, String)> =
            r.f.offers_of(&j.id, TaskKind::TestShard)
                .into_iter()
                .flat_map(|(_, s)| {
                    let arch = s.requirements.arch;
                    s.commands.into_iter().map(move |c| (arch, c.name))
                })
                .collect();
        let only_t2 = ran.iter().all(|(a, c)| *a == Arch::Aarch64 && c == "t2");
        if only_t2 {
            tries += 1;
            assert_ne!(j.spec.sha, main, "a try is no reason to merge");
        }
    }
    assert_eq!(tries, 2, "[a] passes, [a bad] fails");
    let whole = r.jobs(false).await.into_iter().find(|j| j.spec.sha == main);
    let res =
        r.f.result(&whole.expect("the merged tip was tested").id)
            .await;
    assert_eq!(res.legs.len(), 2);
    // The base was asked for whole batches only.
    let ledger = r.ledger().await;
    assert!(ledger.contains("found: bad fails aarch64: t2"), "{ledger}");
}

/// The plan step finds a check failing wherever `bad` is in.
fn fail_quick_check(r: &Rig, bad: Sha, on_base: bool) {
    let git = r.repo.git.clone();
    r.f.set_hook(move |_, s, res| {
        if s.kind == TaskKind::Plan && git.is_ancestor(&bad, &s.sha).unwrap_or(false) {
            assert_eq!(s.env[fleet_proto::ENV_QUICK_CHECKS], "scripts/seam.sh");
            let lanes = &s.env[fleet_proto::ENV_LANES];
            let guilty = lanes
                .split_whitespace()
                .filter(|l| on_base || *l == bad.as_str());
            res.rc = Some(4);
            res.planned.clear();
            res.failed_checks = vec![fleet_proto::FailedCheck {
                check: "scripts/seam.sh".into(),
                lines: vec!["seam: 20 (expect 22)".into()],
                on_base,
                lanes: guilty.map(Sha::new).collect(),
            }];
        }
        Do::Send
    });
}

#[tokio::test]
async fn a_failed_quick_check_strikes_its_lane_and_builds_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig_with(tmp.path(), QueueMode::Live, |c| {
        c.queue.tuning.k_min = 3;
        c.tasks.quick_checks = vec!["scripts/seam.sh".into()];
    })
    .await;
    post(&r.f.core, "/api/v1/queue/pause", r#"{"reason": "test"}"#).await;
    let mut shas = Vec::new();
    for n in ["a", "bad", "c"] {
        let sha = r.lane(n, &[(n, b"x\n")], n);
        r.add(n, &sha, &format!("Merge lane {n}")).await;
        shas.push(sha);
    }
    fail_quick_check(&r, shas[1].clone(), false);
    post(&r.f.core, "/api/v1/queue/resume", "{}").await;
    r.settle().await;
    for n in ["a", "c"] {
        let e = r.entry(n).await;
        assert_eq!((e.state, e.strikes), (EntryState::Merged, 0), "{n}");
    }
    let e = r.entry("bad").await;
    assert_eq!((e.state, e.strikes), (EntryState::Removed, 2));
    let jobs = r.jobs(false).await;
    let failed = |j: &&Job| j.verdict == Some(Verdict::Fail);
    assert_eq!(
        jobs.iter().filter(failed).count(),
        2,
        "the batch gives it a strike, and it alone the second one"
    );
    assert_eq!(jobs.len(), 3);
    for j in jobs.iter().filter(failed) {
        assert!(r.f.offers_of(&j.id, TaskKind::TestShard).is_empty());
        let res = r.f.result(&j.id).await;
        let notes: Vec<String> = res.legs.iter().filter_map(|l| l.note.clone()).collect();
        let why = "scripts/seam.sh failed: seam: 20 (expect 22); it fails with bad alone";
        assert!(notes.iter().any(|n| n.contains(why)), "{notes:?}");
    }
}

#[tokio::test]
async fn a_quick_check_that_main_fails_too_strikes_nobody() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig_with(tmp.path(), QueueMode::Live, |c| {
        c.tasks.quick_checks = vec!["scripts/seam.sh".into()];
    })
    .await;
    fail_quick_check(&r, r.base.clone(), true);
    let sha = r.lane("a", &[("a", b"x\n")], "a");
    r.add("a", &sha, "Merge lane a").await;
    r.rest().await;
    let e = r.entry("a").await;
    assert_eq!((e.state, e.strikes), (EntryState::Waiting, 0));
    assert!(e.reason.unwrap().contains("fail(s) on main"));
}

#[tokio::test]
async fn shadow_mode_records_the_verdict_and_moves_no_ref() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Shadow).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "add x");
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    assert_eq!(r.main(), r.base, "shadow mode never moves main");
    let ev = events_of(&r.f.core, "queue.shadow-verdict").await;
    assert_eq!(ev.len(), 1);
    assert_eq!(ev[0].detail["from"], r.base.as_str());
    assert_eq!(ev[0].detail["lanes"][0], "x");
    assert!(events_of(&r.f.core, "queue.fast-forward").await.is_empty());
    assert_eq!(r.entry("x").await.state, EntryState::Merged);
    let st = r.status().await;
    assert_eq!(st.mode, "shadow");
    let shadow_main = st.main.clone().expect("the queue's own main");
    assert_ne!(shadow_main, r.base);

    // The next lane is tested on top of what would have merged.
    let y = r.lane("y", &[("y.txt", b"y\n")], "add y");
    r.add("y", &y, "Merge lane y").await;
    r.settle().await;
    assert_eq!(r.main(), r.base);
    let ev = events_of(&r.f.core, "queue.shadow-verdict").await;
    assert_eq!(ev.len(), 2);
    assert_eq!(ev[1].detail["from"], shadow_main.as_str());
    // A merge that was only a trial is no merge of the flow report.
    let flow: FlowReport = get(&r.f.core, "/api/v1/flow?hours=24").await.parse();
    assert_eq!((flow.merges, flow.commits), (0, 0));
    assert_eq!(flow.per_day.iter().map(|d| d.merges).sum::<u32>(), 0);
}

#[tokio::test]
async fn off_mode_keeps_entries_and_runs_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Off).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "add x");
    assert_eq!(r.add("x", &x, "Merge lane x").await.status, StatusCode::OK);
    r.f.core.tick().await.unwrap();
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(r.entry("x").await.state, EntryState::Waiting);
    assert!(get(&r.f.core, "/api/v1/jobs")
        .await
        .parse::<Vec<Job>>()
        .is_empty());
    assert_eq!(r.main(), r.base);

    // List edits work in every mode, and need a token.
    let p = post(&r.f.core, "/api/v1/queue/pause", r#"{"reason":"lunch"}"#).await;
    assert_eq!(p.status, StatusCode::OK, "{}", p.text);
    let st: QueueStatus = p.parse();
    assert!(st.view.paused);
    assert!(st.pause_reason.unwrap_or_default().contains("lunch"));
    assert!(
        !post(&r.f.core, "/api/v1/queue/resume", "")
            .await
            .parse::<QueueStatus>()
            .view
            .paused
    );
    let b: QueueStatus = post(&r.f.core, "/api/v1/queue/batch-size", r#"{"k":7}"#)
        .await
        .parse();
    assert_eq!(b.view.batch_size, 7);
    assert_eq!(
        post(&r.f.core, "/api/v1/queue/batch-size", r#"{"k":0}"#)
            .await
            .status,
        StatusCode::BAD_REQUEST
    );
    let d = call(&r.f.core, "DELETE", "/api/v1/queue/x", &[], "").await;
    assert_eq!(d.status, StatusCode::UNAUTHORIZED);
    let d = call(
        &r.f.core,
        "DELETE",
        "/api/v1/queue/x",
        &[("authorization", &bearer())],
        "",
    )
    .await;
    assert_eq!(d.status, StatusCode::OK, "{}", d.text);
    assert_eq!(r.entry("x").await.state, EntryState::Removed);
    let d = call(
        &r.f.core,
        "DELETE",
        "/api/v1/queue/nope",
        &[("authorization", &bearer())],
        "",
    )
    .await;
    assert_eq!(d.status, StatusCode::NOT_FOUND);
    assert_eq!(
        r.add("x", &Sha::new("abc"), "short sha").await.status,
        StatusCode::BAD_REQUEST
    );
}

/// Text the gate must catch, put together here so that this file itself
/// holds neither the name nor an address.
fn trailer() -> String {
    format!(
        "Co-Authored-By: {}{} <noreply@example.invalid>",
        "Cl", "aude"
    )
}

fn private_ip() -> String {
    ["192", "168", "1", "20"].join(".")
}

#[tokio::test]
async fn hygiene_removes_a_lane_with_forbidden_paths_or_attribution() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let out = r.lane(
        "ports",
        &[("ports/zlib/out/lib.a", b"x\n")],
        "build output by mistake",
    );
    let attributed = r.lane(
        "attr",
        &[("a.txt", b"a\n")],
        &format!("change a\n\n{}\n", trailer()),
    );
    let fine = r.lane("fine", &[("f.txt", b"f\n")], "fine");
    r.add("ports", &out, "Merge lane ports").await;
    r.add("attr", &attributed, "Merge lane attr").await;
    r.add("fine", &fine, "Merge lane fine").await;
    // A description that would become an attributed merge message is refused.
    let bad_desc = r.add("fine2", &fine, &trailer()).await;
    assert_eq!(bad_desc.status, StatusCode::FORBIDDEN, "{}", bad_desc.text);
    r.settle().await;

    for lane in ["ports", "attr"] {
        let e = r.entry(lane).await;
        assert_eq!(e.state, EntryState::Removed, "{e:?}");
    }
    let reason = r.entry("ports").await.reason.unwrap_or_default();
    let hist: Vec<Event> = get(&r.f.core, "/api/v1/queue/history").await.parse();
    let all = format!(
        "{reason} {}",
        hist.iter()
            .map(|e| e.detail.to_string())
            .collect::<String>()
    );
    assert!(all.contains("ports/zlib/out/lib.a"), "{all}");
    assert!(all.contains("forbidden attribution"), "{all}");
    let main = r.main();
    assert!(r.repo.git.is_ancestor(&fine, &main).unwrap());
    assert!(!r.repo.git.is_ancestor(&out, &main).unwrap());
    assert!(!r.repo.git.is_ancestor(&attributed, &main).unwrap());
}

#[tokio::test]
async fn the_push_gate_catches_attribution_addresses_paths_and_rewinds() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Off).await;
    let check = |sha: &Sha| {
        let core = r.f.core.clone();
        let body = serde_json::json!({ "sha": sha }).to_string();
        async move { post(&core, "/api/v1/queue/push-check", &body).await }
    };
    let failed = |rep: &PushCheckReport| -> Vec<String> {
        rep.checks
            .iter()
            .filter(|c| !c.ok)
            .map(|c| c.name.clone())
            .collect()
    };

    // A clean commit passes every check.
    let clean = r
        .repo
        .commit(Some(&r.base), &[("src/a.rs", b"fn a() {}\n")], "add a");
    let rep: PushCheckReport = check(&clean).await.parse();
    assert!(rep.ok, "{rep:?}");
    assert_eq!(rep.base, Some(r.base.clone()));
    assert_eq!(rep.commits, 1);
    let names: Vec<&str> = rep.checks.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        [
            "attribution",
            "paths",
            "secrets",
            "binaries",
            "fsck",
            "fast-forward"
        ]
    );

    // A trailer.
    let c1 = r.repo.commit(
        Some(&clean),
        &[("b.txt", b"b\n")],
        &format!("add b\n\n{}\n", trailer()),
    );
    let rep: PushCheckReport = check(&c1).await.parse();
    assert!(!rep.ok);
    assert_eq!(failed(&rep), ["attribution"]);
    assert!(
        rep.checks[0].detail[0].contains("message"),
        "{:?}",
        rep.checks[0].detail
    );
    // It stays caught when a later commit sits on top of it.
    let c1b = r.repo.commit(Some(&c1), &[("c.txt", b"c\n")], "add c");
    assert_eq!(failed(&check(&c1b).await.parse()), ["attribution"]);
    // An author.
    let who = Ident {
        name: format!("{}{} Code", "Cl", "aude"),
        ..ident()
    };
    let c2 = r
        .repo
        .commit_as(Some(&clean), &[("d.txt", b"d\n")], "add d", &who);
    let rep: PushCheckReport = check(&c2).await.parse();
    assert_eq!(failed(&rep), ["attribution"]);
    assert!(rep.checks[0].detail.iter().any(|d| d.contains("author")));

    // A private address in an added line; the report names the pattern only.
    let text = format!("server = \"{}\"\n", private_ip());
    let c3 = r.repo.commit(
        Some(&clean),
        &[("conf/net.toml", text.as_bytes())],
        "add net config",
    );
    let resp = check(&c3).await;
    let rep: PushCheckReport = resp.parse();
    assert_eq!(failed(&rep), ["secrets"]);
    assert!(
        rep.checks[2].detail[0].contains("private-ip")
            && rep.checks[2].detail[0].contains("conf/net.toml")
    );
    assert!(
        !resp.text.contains(&private_ip()),
        "the finding itself is not echoed"
    );
    // Removing the line later does not take it out of the history.
    let c3b = r.repo.commit(
        Some(&c3),
        &[("conf/net.toml", b"server = \"\"\n")],
        "drop the address",
    );
    assert_eq!(failed(&check(&c3b).await.parse()), ["secrets"]);
    // Key material.
    let pem = format!("-----BEGIN {} KEY-----\nAAAA\n", "PRIVATE");
    let c4 = r
        .repo
        .commit(Some(&clean), &[("id.pem", pem.as_bytes())], "add key");
    assert_eq!(failed(&check(&c4).await.parse()), ["secrets"]);

    // Forbidden paths and binary files.
    let c5 = r.repo.commit(
        Some(&clean),
        &[
            ("graphify-out/graph.json", b"{}\n"),
            (".graphifyignore", b"x\n"),
        ],
        "tool output",
    );
    assert_eq!(failed(&check(&c5).await.parse()), ["paths"]);
    let c6 = r.repo.commit(
        Some(&clean),
        &[("blob.bin", &[0u8, 159, 146, 150, 0, 1, 2][..])],
        "a binary",
    );
    assert_eq!(failed(&check(&c6).await.parse()), ["binaries"]);

    // push-done needs a passing check of that very sha.
    let done = |sha: &Sha| {
        let core = r.f.core.clone();
        let body = serde_json::json!({ "sha": sha }).to_string();
        async move { post(&core, "/api/v1/queue/push-done", &body).await }
    };
    assert_eq!(done(&c1).await.status, StatusCode::FORBIDDEN);
    assert!(check(&clean).await.parse::<PushCheckReport>().ok);
    let d = done(&clean).await;
    assert_eq!(d.status, StatusCode::OK, "{}", d.text);
    assert_eq!(d.parse::<PushDone>().previous, None);
    assert_eq!(r.status().await.last_push, Some(clean.clone()));

    // From now on the range starts at the recorded push, and only a
    // fast-forward of it passes.
    let next = r.repo.commit(Some(&clean), &[("e.txt", b"e\n")], "add e");
    let rep: PushCheckReport = check(&next).await.parse();
    assert!(rep.ok, "{rep:?}");
    assert_eq!(rep.base, Some(clean.clone()));
    let sideways = r.repo.commit(
        Some(&r.base),
        &[("s.txt", b"s\n")],
        "not on top of the push",
    );
    assert_eq!(failed(&check(&sideways).await.parse()), ["fast-forward"]);

    // Unknown and short shas.
    assert_eq!(
        check(&Sha::new("abc")).await.status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(check(&Sha::new(SHA_B)).await.status, StatusCode::NOT_FOUND);
    // The gate looked; it moved nothing.
    assert_eq!(r.main(), r.base);
    assert_eq!(events_of(&r.f.core, "queue.push-done").await.len(), 1);
}

#[tokio::test]
async fn compare_against_main_runs_the_bad_commands_at_local_main() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Off).await;
    r.f.set_hook(|_, s, res| {
        if s.kind == TaskKind::TestShard && s.sha.as_str() == SHA_A {
            for c in res.commands.iter_mut().filter(|c| c.name == "t1") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        Do::Send
    });
    let job = r.f.lane_run(SHA_A, &["x86_64"]).await;
    assert_eq!(r.f.finished(&job.id).await.verdict, Some(Verdict::Fail));
    let resp = post(
        &r.f.core,
        &format!("/api/v1/jobs/{}/compare", job.id),
        r#"{"against":"main"}"#,
    )
    .await;
    assert_eq!(resp.status, StatusCode::OK, "{}", resp.text);
    let cmp: Job = resp.parse();
    assert_eq!(cmp.spec.sha, r.base, "main was resolved in the git dir");
    assert_eq!(r.f.finished(&cmp.id).await.verdict, Some(Verdict::Pass));
    let res = r.f.result(&cmp.id).await;
    assert_eq!(res.ledger.planned, 1);
    assert_eq!(res.commands[0].command, "t1");
}

/// A worktree of the rig's repository, with `branch` checked out.
fn worktree(r: &Rig, path: &Path, branch: &str) {
    let p = path.to_str().unwrap();
    r.repo
        .git
        .run(&["worktree", "add", "--quiet", p, branch])
        .unwrap();
}

fn status_of(path: &Path) -> String {
    let out = std::process::Command::new("git")
        .arg("-C")
        .arg(path)
        .args(["status", "--porcelain"])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn read(path: &Path, file: &str) -> String {
    std::fs::read_to_string(path.join(file)).unwrap_or_else(|_| "(none)".into())
}

#[tokio::test]
async fn a_fast_forward_brings_the_checkout_along() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let w = work.clone();
    let r = rig_with(tmp.path(), QueueMode::Live, |c| c.queue.checkout = Some(w)).await;
    worktree(&r, &work, "main");
    // Clean: the files follow, and nothing looks changed.
    let x = r.lane("x", &[("dir/x.txt", b"x\n"), ("README", b"new\n")], "x");
    r.add("x", &x, "Merge lane x: x").await;
    r.settle().await;
    assert_ne!(r.main(), r.base);
    assert_eq!(read(&work, "dir/x.txt"), "x\n");
    assert_eq!(read(&work, "README"), "new\n");
    assert_eq!(status_of(&work), "");
    assert_eq!(events_of(&r.f.core, "queue.checkout-synced").await.len(), 1);

    // A local change of a file the merge changes: main moves all the same,
    // the file stays, and one alert names it and the command.
    std::fs::write(work.join("README"), "mine\n").unwrap();
    let before = r.main();
    let lane = |name: &str, files: &[(&str, &[u8])]| {
        let sha = r.repo.commit(Some(&r.main()), files, name);
        r.repo.set_ref(&format!("refs/heads/lane/{name}"), &sha);
        sha
    };
    let y = lane("y", &[("README", b"theirs\n"), ("y.txt", b"y\n")]);
    r.add("y", &y, "Merge lane y: y").await;
    r.settle().await;
    assert_ne!(r.main(), before);
    assert_eq!(read(&work, "README"), "mine\n");
    assert_eq!(read(&work, "y.txt"), "(none)", "all or nothing");
    for _ in 0..3 {
        r.f.advance(61).await;
        r.f.core.mq_pump().await.unwrap();
    }
    let alerts = events_of(&r.f.core, "alert.queue-checkout").await;
    assert_eq!(alerts.len(), 1, "told once");
    let text = alerts[0].detail["message"].as_str().unwrap();
    assert!(text.contains("README"), "{text}");
    let fix = format!("read-tree -m -u {before} {}", r.main());
    assert!(text.contains(&fix), "{text}");

    // The next merge pays the debt of both once nothing is in the way.
    let z = lane("z", &[("z.txt", b"z\n")]);
    r.add("z", &z, "Merge lane z: z").await;
    std::fs::write(work.join("README"), "new\n").unwrap();
    r.settle().await;
    assert_eq!(read(&work, "README"), "theirs\n");
    assert_eq!(
        (read(&work, "y.txt"), read(&work, "z.txt")),
        ("y\n".into(), "z\n".into())
    );
    assert_eq!(status_of(&work), "");
}

/// The server stopped after it moved main and before the files followed.
#[tokio::test]
async fn a_checkout_left_behind_by_a_crash_follows_at_the_next_start() {
    let tmp = tempfile::tempdir().unwrap();
    let work = tmp.path().join("work");
    let w = work.clone();
    let mut r = rig_with(tmp.path(), QueueMode::Live, |c| c.queue.checkout = Some(w)).await;
    worktree(&r, &work, "main");
    let new = r.repo.commit(Some(&r.base), &[("x.txt", b"x\n")], "x");
    let owed = serde_json::json!({"from": r.base, "to": new}).to_string();
    r.f.core.db().kv_set("queue_checkout", &owed).await.unwrap();
    // Before the ref moved there is nothing to follow, and it stays owed.
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(status_of(&work), "");
    r.repo.set_ref(MAIN, &new);
    assert_eq!(
        status_of(&work),
        "D  x.txt\n",
        "as if it reverted the merge"
    );
    let cfg = r.f.core.config().clone();
    for m in ["desktop", "mac", "pi1"] {
        r.f.kill(m).await;
    }
    let f = Fleet::start_with(tmp.path(), cfg, &[], T0).await;
    assert_eq!(read(&work, "x.txt"), "x\n");
    assert_eq!(status_of(&work), "");
    assert_eq!(f.core.db().kv_get("queue_checkout").await.unwrap(), None);
}

// ----- failures main has too (design 12.7)

/// `t2` fails on aarch64 on the machines `on`, for commits `bad` says so of.
fn fail_t2(
    r: &Rig,
    on: &'static [&'static str],
    bad: impl Fn(&Sha) -> bool + Send + Sync + 'static,
) {
    r.f.set_hook(move |m, s, res| {
        if s.requirements.arch == Arch::Aarch64 && on.contains(&m) && bad(&s.sha) {
            for c in res.commands.iter_mut().filter(|c| c.name == "t2") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
        }
        Do::Send
    });
}

impl Rig {
    async fn jobs(&self, base: bool) -> Vec<Job> {
        let all: Vec<Job> = get(&self.f.core, "/api/v1/jobs").await.parse();
        let mut out: Vec<Job> = all
            .into_iter()
            .filter(|j| (j.spec.kind == JobKind::QueueBatch) != base && j.requested_by == "queue")
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    /// Turns the queue until it has nothing to do any more; lanes may wait.
    async fn rest(&self) {
        for _ in 0..60 {
            self.f.core.mq_pump().await.unwrap();
            let open = |j: &&Job| !matches!(j.state, JobState::Finished | JobState::Cancelled);
            let jobs = self.jobs(false).await;
            match jobs.iter().find(open) {
                Some(j) => {
                    self.f.finished(&j.id).await;
                }
                None if self.status().await.view.train.is_none() => return,
                None => {}
            }
        }
        panic!("the queue never rests: {:?}", self.status().await);
    }

    async fn ledger(&self) -> String {
        let ev = events_of(&self.f.core, "queue.ledger").await;
        let line = |e: &Event| e.detail["line"].as_str().unwrap_or("").to_string();
        ev.iter().map(line).collect::<Vec<_>>().join("\n")
    }

    /// Where t2 ran for a job on aarch64, in order.
    fn t2_on(&self, job: &JobId) -> Vec<String> {
        self.f
            .offers_of(job, TaskKind::TestShard)
            .into_iter()
            .filter(|(_, s)| s.requirements.arch == Arch::Aarch64)
            .filter(|(_, s)| s.commands.iter().any(|c| c.name == "t2"))
            .map(|(m, _)| m)
            .collect()
    }
}

const ALL: &[&str] = &["desktop", "mac", "pi1"];

#[tokio::test]
async fn a_flake_of_one_machine_passes_on_another_at_the_third_try() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    // Whichever machine gets it first is the one with the problem.
    let first: std::sync::Arc<std::sync::OnceLock<String>> = Default::default();
    r.f.set_hook(move |m, s, res| {
        let has = res.commands.iter().any(|c| c.name == "t2");
        if s.requirements.arch == Arch::Aarch64 && has {
            let bad = first.get_or_init(|| m.to_string()) == m;
            for c in res.commands.iter_mut().filter(|c| bad && c.name == "t2") {
                c.status = CommandStatus::Fail;
            }
        }
        Do::Send
    });
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Merged, 0));
    let on = r.t2_on(&r.jobs(false).await[0].id);
    assert_eq!(on.len(), 3, "{on:?}");
    assert_eq!(on[0], on[1], "the second try stays");
    assert_ne!(on[0], on[2], "the third goes elsewhere");
    assert!(r.jobs(true).await.is_empty(), "nothing to ask main");
    // Per machine: two of two there, none of one elsewhere.
    let list: Vec<MachineFlakes> = get(&r.f.core, "/api/v1/flakes/machines").await.parse();
    assert_eq!(list.len(), 1, "{list:?}");
    assert_eq!(list[0].pattern(), format!("fails on {} only", on[0]));
    let bad = list[0].hosts.iter().find(|h| h.failures > 0).unwrap();
    assert_eq!((bad.failures, bad.tries), (2, 2));
}

#[tokio::test]
async fn what_main_fails_of_too_does_not_stop_a_lane_it_passed_for_elsewhere() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    fail_t2(&r, &["desktop", "mac"], |_| true);
    let body =
        serde_json::json!({"kind": "lane-run", "ref": x, "arches": ["aarch64"], "machine": "pi1"});
    let own = r.f.submit(body).await;
    assert_eq!(r.f.finished(&own.id).await.verdict, Some(Verdict::Pass));
    // The third try has only the machines it fails on.
    let r1 = post(&r.f.core, "/api/v1/machines/pi1/drain", "{}").await;
    assert_eq!(r1.status, StatusCode::OK, "{}", r1.text);
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Merged, 0));
    // Only the failed command ran on main, on the machines it failed on,
    // three times each.
    let job = r.jobs(false).await[0].clone();
    let asked = r.jobs(true).await;
    assert_eq!(asked.len(), 2);
    for j in &asked {
        assert_eq!(j.spec.sha, r.base);
        let shards = r.f.offers_of(&j.id, TaskKind::TestShard);
        assert_eq!(shards.len(), 3);
        for (m, s) in shards {
            assert_eq!(
                Some(m.as_str()),
                j.spec.machine.as_ref().map(|m| m.as_str())
            );
            assert_eq!(s.commands.len(), 1);
            assert_eq!(s.commands[0].name, "t2");
        }
    }
    // Nothing of it is hidden.
    let res = r.f.result(&job.id).await;
    assert_eq!(res.verdict, Some(Verdict::Pass));
    assert_eq!((res.ledger.failed, res.bad.len()), (1, 1));
    let leg = res.legs.iter().find(|l| l.leg == "aarch64").unwrap();
    let f = &leg.on_base[0];
    assert!(f.tolerated && f.outcome == BaseOutcome::FailsToo);
    assert_eq!(f.passed_on, [format!("pi1 in {}", own.id)]);
    let note = leg.note.clone().unwrap();
    let line = r.ledger().await;
    for text in [&note, &line] {
        for part in [
            "t2 ALSO FAILS ON MAIN",
            "desktop 3 of 3",
            "mac 3 of 3",
            "passed on pi1",
        ] {
            assert!(text.contains(part), "{part}: {text}");
        }
    }
    assert!(line.contains("MERGED [x ]"), "{line}");
    assert_eq!(events_of(&r.f.core, "queue.base-broken").await.len(), 1);
}

#[tokio::test]
async fn a_pass_of_an_older_test_is_no_pass() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    fail_t2(&r, &["desktop", "mac"], |_| true);
    let body =
        serde_json::json!({"kind": "lane-run", "ref": x, "arches": ["aarch64"], "machine": "pi1"});
    let own = r.f.submit(body).await;
    assert_eq!(r.f.finished(&own.id).await.verdict, Some(Verdict::Pass));
    // Then main changes what the test may read.
    let main = r.repo.commit(Some(&r.base), &[("t2.py", b"new\n")], "t2");
    r.repo.set_ref(MAIN, &main);
    let r1 = post(&r.f.core, "/api/v1/machines/pi1/drain", "{}").await;
    assert_eq!(r1.status, StatusCode::OK, "{}", r1.text);
    r.add("x", &x, "Merge lane x").await;
    r.rest().await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Waiting, 0));
    assert_eq!(r.main(), main);
}

#[tokio::test]
async fn a_broken_main_strikes_no_lane_and_holds_them_until_it_moves() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let good = r.lane("good", &[("g.txt", b"g\n")], "good");
    let bad = r.lane("bad", &[("b.txt", b"b\n")], "bad");
    let fix = r.repo.commit(Some(&r.base), &[("fix", b"f\n")], "fix");
    let (git, culprit, fixed) = (r.repo.git.clone(), bad.clone(), fix.clone());
    r.f.set_hook(move |_, s, res| {
        let has = |c: &Sha| git.is_ancestor(c, &s.sha).unwrap_or(false);
        for c in res.commands.iter_mut() {
            let main = c.name == "t2" && !has(&fixed);
            let own = c.name == "t3" && has(&culprit);
            if s.requirements.arch == Arch::Aarch64 && (main || own) {
                c.status = CommandStatus::Fail;
            }
        }
        Do::Send
    });
    r.add("good", &good, "Merge lane good").await;
    r.add("bad", &bad, "Merge lane bad").await;
    r.rest().await;
    // Both together, each alone, and bad once more for its second strike.
    let g = r.entry("good").await;
    assert_eq!((g.state, g.strikes), (EntryState::Waiting, 0));
    assert!(g
        .reason
        .unwrap()
        .contains("waits for a new main: aarch64: t2"));
    let b = r.entry("bad").await;
    assert_eq!((b.state, b.strikes), (EntryState::Removed, 2));
    assert_eq!(r.main(), r.base);
    for e in events_of(&r.f.core, "queue.strike").await {
        assert_eq!(e.detail["lane"], "bad");
        assert_eq!(e.detail["commands"], serde_json::json!(["aarch64: t3"]));
    }
    // Told once, shown for as long as main is this.
    let told = events_of(&r.f.core, "queue.base-broken").await;
    assert_eq!(told.len(), 1, "{told:?}");
    let alerts = || async {
        let all = r.f.core.alerts().await;
        all.iter()
            .filter(|a| a.text.contains("main is broken"))
            .count()
    };
    assert_eq!(alerts().await, 1);
    // What main fails of was run on it once per machine, not per batch.
    let t2_jobs = {
        let mut n = Vec::new();
        for j in r.jobs(true).await {
            let ran = r.f.offers_of(&j.id, TaskKind::TestShard);
            if ran
                .iter()
                .any(|(_, s)| s.commands.iter().any(|c| c.name == "t2"))
            {
                n.push(j.spec.machine.unwrap().to_string());
            }
        }
        n
    };
    let mut once = t2_jobs.clone();
    once.sort();
    once.dedup();
    assert_eq!(once.len(), t2_jobs.len(), "{t2_jobs:?}");

    // Nothing is tested over and over meanwhile.
    let before = r.jobs(false).await.len();
    r.rest().await;
    assert_eq!(r.jobs(false).await.len(), before);
    // Main is repaired: the lane is tested again and merges.
    r.repo.set_ref(MAIN, &fix);
    r.settle().await;
    assert_eq!(r.entry("good").await.state, EntryState::Merged);
    assert_eq!(alerts().await, 0);
}

#[tokio::test]
async fn with_merge_base_broken_the_pass_elsewhere_is_not_needed() {
    let tmp = tempfile::tempdir().unwrap();
    let on = |c: &mut ServerConfig| c.queue.merge_base_broken = true;
    let r = rig_with(tmp.path(), QueueMode::Live, on).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    fail_t2(&r, ALL, |_| true);
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    assert_eq!(r.entry("x").await.state, EntryState::Merged);
    let line = r.ledger().await;
    assert!(line.contains("t2 ALSO FAILS ON MAIN"), "{line}");
}

#[tokio::test]
async fn a_real_regression_that_looks_like_a_flake_still_gets_its_strikes() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    // It passes on one machine, and main itself fails one try of three.
    let (base, tries) = (r.base.clone(), std::sync::atomic::AtomicU32::new(0));
    fail_t2(&r, &["desktop", "mac"], move |sha| {
        sha != &base || tries.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
    });
    let body =
        serde_json::json!({"kind": "lane-run", "ref": x, "arches": ["aarch64"], "machine": "pi1"});
    let own = r.f.submit(body).await;
    r.f.finished(&own.id).await;
    // The third try has only the machines it fails on.
    let r1 = post(&r.f.core, "/api/v1/machines/pi1/drain", "{}").await;
    assert_eq!(r1.status, StatusCode::OK, "{}", r1.text);
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Removed, 2));
    assert_eq!(r.main(), r.base);
    assert!(events_of(&r.f.core, "queue.base-broken").await.is_empty());
    let res = r.f.result(&r.jobs(false).await[0].id).await;
    let leg = res.legs.iter().find(|l| l.leg == "aarch64").unwrap();
    assert_eq!(leg.on_base[0].outcome, BaseOutcome::Passes);
    assert!(leg.note.clone().unwrap().contains("t2 passes on main"));
}

/// Lane x, whose t2 the plan calls never retried if `marked`. In each batch
/// the first shard with t2 ends as `first` says. On main t2 passes.
async fn race(
    dir: &Path,
    marked: bool,
    first: impl Fn(&mut fleet_proto::TaskResult) + Send + Sync + 'static,
) -> Rig {
    let r = rig(dir, QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    let seen: std::sync::Mutex<std::collections::BTreeSet<JobId>> = Default::default();
    let base = r.base.clone();
    r.f.set_hook(move |_, s, res| {
        for p in res.planned.iter_mut().filter(|p| p.name == "t2") {
            p.no_retry = marked;
        }
        let has = res.commands.iter().any(|c| c.name == "t2");
        let here = s.requirements.arch == Arch::Aarch64 && s.sha != base;
        if has && here && seen.lock().unwrap().insert(s.job.clone()) {
            for c in res.commands.iter_mut().filter(|c| c.name == "t2") {
                c.status = CommandStatus::Fail;
                c.rc = Some(1);
            }
            first(res);
        }
        Do::Send
    });
    r.add("x", &x, "Merge lane x").await;
    r.settle().await;
    r
}

#[tokio::test]
async fn one_failed_attempt_of_a_command_that_is_never_retried_strikes_the_lane() {
    let tmp = tempfile::tempdir().unwrap();
    let r = race(tmp.path(), true, |_| {}).await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Removed, 2));
    assert_eq!(r.main(), r.base);
    for e in events_of(&r.f.core, "queue.strike").await {
        assert_eq!(e.detail["commands"], serde_json::json!(["aarch64: t2"]));
    }
    for j in r.jobs(false).await {
        assert_eq!(j.verdict, Some(Verdict::Fail));
        assert_eq!(r.t2_on(&j.id).len(), 1, "it ran once");
        assert!(r.f.result(&j.id).await.flaky_ok.is_empty());
    }
    // Main was asked as about any other failure, and it is no flake.
    assert_eq!(r.jobs(true).await.len(), 2);
    let flakes: Vec<fleet_proto::FlakeView> = get(&r.f.core, "/api/v1/flakes").await.parse();
    assert!(flakes.is_empty(), "{flakes:?}");

    // A commit whose harness has no such list.
    let tmp = tempfile::tempdir().unwrap();
    let r = race(tmp.path(), false, |_| {}).await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Merged, 0));
}

#[tokio::test]
async fn an_infrastructure_error_of_a_command_that_is_never_retried_is_repeated() {
    let tmp = tempfile::tempdir().unwrap();
    let lost = |res: &mut fleet_proto::TaskResult| {
        res.outcome = fleet_proto::TaskOutcome::Infra {
            cause: fleet_proto::InfraCause::GuestNeverBooted,
            detail: "the guest never booted".into(),
        };
    };
    let r = race(tmp.path(), true, lost).await;
    let e = r.entry("x").await;
    assert_eq!((e.state, e.strikes), (EntryState::Merged, 0));
    let jobs = r.jobs(false).await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(r.t2_on(&jobs[0].id).len(), 2);
}

/// Main hangs: after the bounded time the failure counts, also over a
/// restart of the server.
#[tokio::test]
async fn without_an_answer_of_main_in_time_the_failure_counts() {
    let tmp = tempfile::tempdir().unwrap();
    let mut r = rig(tmp.path(), QueueMode::Live).await;
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    let base = r.base.clone();
    let hook = move |_: &str, s: &TaskSpec, res: &mut TaskResult| {
        if s.kind != TaskKind::TestShard {
            return Do::Send;
        }
        if s.sha == base {
            return Do::Hold;
        }
        for c in res.commands.iter_mut().filter(|c| c.name == "t2") {
            c.status = CommandStatus::Fail;
        }
        Do::Send
    };
    r.f.set_hook(hook.clone());
    r.add("x", &x, "Merge lane x").await;
    r.f.core.mq_pump().await.unwrap();
    let sha = r.base.clone();
    let on_main = |_: &str, s: &TaskSpec| s.kind == TaskKind::TestShard && s.sha == sha;
    r.f.offer_where("t2 on main", on_main).await;
    let job = r.jobs(false).await[0].id.clone();
    // Both architectures fail, one a little after the other.
    eventually("both legs wait for the answer", || async {
        let open = r.f.core.job_detail(&job).await.unwrap();
        assert_eq!(open.job.verdict, None);
        // No task of the batch itself runs meanwhile, and it says what for.
        let waits = open.waits.unwrap_or_default();
        open.legs.iter().all(|l| l.state == "queued")
            && open.job.state == JobState::Queued
            && waits.contains("its failed commands on main (j-")
    })
    .await;

    let cfg = r.f.core.config().clone();
    for m in ALL {
        r.f.kill(m).await;
    }
    r.f = Fleet::start_with(tmp.path(), cfg, ALL, T0 + 60).await;
    r.f.set_hook(hook);
    for _ in 0..60 {
        r.f.advance(60).await;
        if r.f.core.job_rec(&job).await.unwrap().job.verdict.is_some() {
            break;
        }
    }
    let rec = r.f.core.job_rec(&job).await.unwrap();
    assert_eq!(rec.job.verdict, Some(Verdict::Fail));
    assert!(rec.job.finished.unwrap() - T0 <= 2700 + 120);
    let note = rec.job.note.unwrap();
    assert!(note.contains("t2 has no result on main"), "{note}");
    for _ in 0..3 {
        r.f.core.mq_pump().await.unwrap();
    }
    assert_eq!(r.entry("x").await.strikes, 1);
    // Nothing is left running of the first question.
    let asked = r.jobs(true).await;
    assert!(asked.iter().any(|j| j.verdict == Some(Verdict::Cancelled)));
}

#[tokio::test]
async fn a_queue_that_stands_for_half_an_hour_alerts_once_and_the_flow_report_counts() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Live).await;
    let flow = || async {
        get(&r.f.core, "/api/v1/flow?hours=24")
            .await
            .parse::<FlowReport>()
    };
    let alerts = || async {
        let all = r.f.core.alerts().await;
        all.iter()
            .filter(|a| a.text.contains("has not moved"))
            .count()
    };
    // Empty for hours is not standing.
    for _ in 0..120 {
        r.f.advance(60).await;
    }
    r.f.set_hook(|_, s, _| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => Do::Send,
    });
    let x = r.lane("x", &[("x.txt", b"x\n")], "x");
    assert_eq!(r.add("x", &x, "x").await.status, StatusCode::OK);
    let (m, shard) =
        r.f.offer_where("a shard", |_, s: &TaskSpec| s.kind == TaskKind::TestShard)
            .await;
    for _ in 0..25 {
        r.f.advance(60).await;
    }
    assert_eq!((alerts().await, flow().await.stands), (0, None));
    for _ in 0..10 {
        r.f.advance(60).await;
    }
    assert_eq!(alerts().await, 1);
    let told = events_of(&r.f.core, "alert.queue-stands").await;
    assert_eq!(told.len(), 1, "{told:?}");
    let now = flow().await;
    assert!(now.stands.unwrap().contains("[x]"));
    assert_eq!(now.merges, 0);
    let queue = now
        .lanes
        .iter()
        .find(|l| l.lane == "(merge queue)")
        .unwrap();
    assert_eq!(queue.running, 1);

    // It goes on: the lane merges and the alert is gone.
    r.f.set_hook(|_, _, _| Do::Send);
    r.f.release(&m, &shard.id);
    for t in r.f.offers() {
        r.f.release(&t.0, &t.1.id);
    }
    r.settle().await;
    r.f.advance(5).await;
    assert_eq!(alerts().await, 0);
    let now = flow().await;
    assert_eq!((now.merges, now.stands), (1, None));
    assert_eq!(now.commits, 1);
    assert_eq!(now.per_day.iter().map(|d| d.commits).sum::<u32>(), 1);
    assert!(now.median_wait_s.unwrap() >= 35 * 60);
    assert_eq!(now.per_day.iter().map(|d| d.merges).sum::<u32>(), 1);
    // The days before the queue first moved main are not zeros of FleetCI.
    let last = now.per_day.last().unwrap();
    assert!(!last.before_fleetci && last.merges == 1);
    assert!(
        now.per_day[..6].iter().all(|d| d.before_fleetci),
        "{:?}",
        now.per_day
    );
    assert_eq!(now.time[0].what, "queue: passed");
    assert!(now.time[0].hours > 0.5, "{:?}", now.time);
    assert!(get(&r.f.core, "/flow").await.text.contains("queue: passed"));
}

#[tokio::test]
async fn an_old_commit_graph_is_told_from_a_broken_repository() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), QueueMode::Off).await;
    let git = |args: &[&str]| r.repo.git.run(args).unwrap();
    let clean = r.repo.commit(Some(&r.base), &[("a.txt", b"a\n")], "add a");
    r.repo.set_ref("refs/heads/keep", &clean);
    // The graph names a commit that is gone.
    let gone = r.repo.commit(Some(&clean), &[("b.txt", b"b\n")], "add b");
    r.repo.set_ref("refs/heads/gone", &gone);
    git(&["commit-graph", "write", "--reachable"]);
    git(&["update-ref", "-d", "refs/heads/gone"]);
    git(&["prune", "--expire=now"]);
    let check = || async {
        let body = serde_json::json!({ "sha": clean }).to_string();
        let rep: PushCheckReport = post(&r.f.core, "/api/v1/queue/push-check", &body)
            .await
            .parse();
        let c = rep.checks.into_iter().find(|c| c.name == "fsck").unwrap();
        (c.ok, c.detail.join("\n"))
    };
    let (ok, detail) = check().await;
    assert!(!ok);
    assert!(
        detail.contains("commit-graph write --reachable"),
        "{detail}"
    );
    git(&["commit-graph", "write", "--reachable"]);
    assert_eq!(check().await, (true, String::new()));
}
