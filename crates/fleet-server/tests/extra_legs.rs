//! The legs a batch needs besides both architectures: the Pi 5 compile
//! check, the full Pi 5 image build by path rule, and the nightly one.

mod common;

use axum::http::StatusCode;
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::config::{QueueMode, ServerConfig};
use fleet_server::git::testrepo::Repo;
use fleet_server::hub::Health;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

const MAIN: &str = "refs/heads/main";
const H: i64 = 3600;

struct Rig {
    f: Fleet,
    repo: Repo,
    base: Sha,
    /// Batch jobs `batch` has returned.
    seen: std::sync::Mutex<Vec<JobId>>,
}

async fn rig(dir: &Path, names: &[&str], tweak: impl FnOnce(&mut ServerConfig)) -> Rig {
    let repo = Repo::new(dir);
    let base = repo.commit(None, &[("README", b"base\n")], "base");
    repo.set_ref(MAIN, &base);
    let mut cfg = fleet_config(dir);
    cfg.queue.mode = QueueMode::Live;
    cfg.queue.git_dir = Some(repo.git.dir().to_path_buf());
    cfg.queue.committer_name = "Queue Bot".into();
    cfg.queue.committer_email = "queue@example.invalid".into();
    cfg.queue.tuning.always_legs = vec!["rpi5-check".into()];
    tweak(&mut cfg);
    let f = Fleet::start_with(dir, cfg, names, T0).await;
    Rig {
        f,
        repo,
        base,
        seen: Default::default(),
    }
}

impl Rig {
    fn main(&self) -> Sha {
        self.repo.git.rev_parse(MAIN).unwrap().unwrap()
    }

    async fn add(&self, lane: &str, file: &str) -> Sha {
        let sha = self
            .repo
            .commit(Some(&self.base), &[(file, b"x\n")], "work");
        self.repo.set_ref(&format!("refs/heads/lane/{lane}"), &sha);
        let body = serde_json::json!({"lane": lane, "sha": sha, "desc": format!("Merge {lane}")});
        let r = post(&self.f.core, "/api/v1/queue", &body.to_string()).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.text);
        sha
    }

    async fn entry(&self, lane: &str) -> QueueEntry {
        let st: QueueStatus = get(&self.f.core, "/api/v1/queue").await.parse();
        let mut e = st.view.entries.into_iter().rev();
        e.find(|e| e.lane == lane).unwrap()
    }

    async fn jobs(&self, kind: &str) -> Vec<Job> {
        get(&self.f.core, &format!("/api/v1/jobs?kind={kind}"))
            .await
            .parse()
    }

    /// The next batch job (adding a lane may have started it already). It
    /// may have ended by the time this returns.
    async fn batch(&self) -> JobId {
        for _ in 0..4 {
            self.f.core.mq_pump().await.unwrap();
            let jobs = self.jobs("queue-batch").await;
            let mut seen = self.seen.lock().unwrap();
            if let Some(j) = jobs.iter().rev().find(|j| !seen.contains(&j.id)) {
                seen.push(j.id.clone());
                return j.id.clone();
            }
        }
        panic!("no batch job was started");
    }

    async fn detail(&self, id: &JobId) -> JobDetail {
        get(&self.f.core, &format!("/api/v1/jobs/{id}"))
            .await
            .parse()
    }

    async fn alerts(&self) -> Vec<String> {
        let h: Health = get(&self.f.core, "/api/v1/health").await.parse();
        h.alerts.into_iter().map(|a| a.text).collect()
    }

    async fn ledger(&self) -> Vec<String> {
        events_of(&self.f.core, "queue.ledger")
            .await
            .iter()
            .map(|e| e.detail["line"].as_str().unwrap().to_string())
            .collect()
    }
}

fn verdict_of(d: &JobDetail, leg: &str) -> Option<Verdict> {
    d.legs
        .iter()
        .find(|l| l.leg == leg)
        .unwrap_or_else(|| panic!("no leg {leg}: {:?}", d.legs))
        .verdict
}

#[tokio::test]
async fn every_batch_is_checked_and_the_records_name_the_check() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |_| {}).await;
    r.add("x", "x.txt").await;
    let id = r.batch().await;
    let st: QueueStatus = get(&r.f.core, "/api/v1/queue").await.parse();
    if let Some(t) = &st.view.train {
        assert_eq!(t.stages[0].extra_legs, ["rpi5-check"]);
    }
    let job = r.f.finished(&id).await;
    assert_eq!(job.verdict, Some(Verdict::Pass));
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(r.entry("x").await.state, EntryState::Merged);

    let checks = r.f.offers_of(&id, TaskKind::Check);
    assert_eq!(checks.len(), 1, "{:?}", r.f.offer_log());
    let (host, spec) = &checks[0];
    assert_eq!(host, "desktop", "the only host that reports the check");
    assert_eq!(spec.env[ENV_CHECK], "rpi5");
    assert_eq!(spec.env[ENV_BASE], r.base.as_str());
    assert_eq!(spec.sha, r.main());
    let d = r.detail(&id).await;
    assert_eq!(d.legs.len(), 3);
    assert_eq!(verdict_of(&d, "rpi5-check"), Some(Verdict::Pass));
    let log = r.ledger().await;
    assert!(
        log.iter()
            .any(|l| l.starts_with("MERGED [x ]")
                && l.contains("(tested x86_64+aarch64+rpi5-check;")),
        "{log:?}"
    );
    // This batch touches nothing of the Pi: no image build.
    assert!(r
        .f
        .offers_of(&id, TaskKind::Build)
        .iter()
        .all(|(_, s)| s.board.is_none()));
}

#[tokio::test]
async fn a_failed_check_fails_the_batch_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |_| {}).await;
    r.f.set_hook(|_, s, res| match s.kind {
        // Everything else would run for a long time.
        TaskKind::Build | TaskKind::TestShard => Do::Hold,
        TaskKind::Check => {
            res.rc = Some(1);
            Do::Hold
        }
        _ => Do::Send,
    });
    r.add("bad", "bad.txt").await;
    let id = r.batch().await;
    r.f.offer_where("a build", |_, s| s.kind == TaskKind::Build)
        .await;
    let (m, check) =
        r.f.offer_where("the check", |_, s| s.kind == TaskKind::Check)
            .await;
    r.f.release(&m, &check.id);
    let job = r.f.finished(&id).await;
    assert_eq!(job.verdict, Some(Verdict::Fail));
    assert!(job.note.unwrap().contains("rpi5-check: failed on desktop"));
    let d = r.detail(&id).await;
    assert_eq!(verdict_of(&d, "rpi5-check"), Some(Verdict::Fail));
    assert_eq!(verdict_of(&d, "x86_64"), Some(Verdict::Cancelled));
    assert!(d
        .tasks
        .iter()
        .all(|t| matches!(t.state, TaskState::Done | TaskState::Cancelled)));
    eventually("the workers were told to stop", || {
        let n = r.f.seen.lock().unwrap().cancels.len();
        async move { n > 0 }
    })
    .await;
    let res: JobResult = get(&r.f.core, &format!("/api/v1/jobs/{id}/result"))
        .await
        .parse();
    assert_eq!(res.bad.len(), 1);
    assert_eq!(res.bad[0].command, "check:rpi5");
    assert_eq!(res.bad[0].attempts.len(), 1);

    // One lane, so it is the culprit: a strike, main stays.
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(r.entry("bad").await.strikes, 1);
    assert_eq!(r.main(), r.base);
    let log = r.ledger().await;
    assert!(
        log.iter().any(|l| l.contains("FAILED alone (rpi5-check)")),
        "{log:?}"
    );
}

#[tokio::test]
async fn a_check_without_its_host_waits_and_says_so() {
    let tmp = tempfile::tempdir().unwrap();
    let mut r = rig(tmp.path(), &["desktop", "mac", "pi1"], |_| {}).await;
    r.f.kill("desktop").await;
    r.add("x", "x.txt").await;
    let id = r.batch().await;
    assert!(r.alerts().await.is_empty(), "not worth an alert yet");
    r.f.advance(70).await;
    r.f.advance(40).await;
    let alerts = r.alerts().await;
    assert!(
        alerts
            .iter()
            .any(|a| a.contains("rpi5-check") && a.contains("desktop (offline)")),
        "{alerts:?}"
    );
    assert_eq!(events_of(&r.f.core, "alert.leg-waits").await.len(), 1);
    let d = r.detail(&id).await;
    assert_eq!(d.job.verdict, None);
    let leg = d.legs.iter().find(|l| l.leg == "rpi5-check").unwrap();
    assert!(leg.note.as_ref().unwrap().contains("check:rpi5"));
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(r.entry("x").await.strikes, 0);
    assert_eq!(r.main(), r.base, "it never passes without the check");

    r.f.connect("desktop").await;
    r.f.advance(5).await;
    assert_eq!(r.f.finished(&id).await.verdict, Some(Verdict::Pass));
    assert!(r.alerts().await.iter().all(|a| !a.contains("rpi5-check")));
}

#[tokio::test]
async fn a_worker_that_does_not_report_the_check_is_never_offered_it() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["mac", "pi1"], |c| {
        c.machines.retain(|m| m.name.as_str() != "desktop");
    })
    .await;
    let body = serde_json::json!({"kind": "cargo-check", "ref": SHA_A, "checks": ["rpi5"]});
    let job = r.f.submit(body).await;
    r.f.advance(61).await;
    assert!(r.f.offers_of(&job.id, TaskKind::Check).is_empty());
    let alerts = r.alerts().await;
    assert!(
        alerts
            .iter()
            .any(|a| a.contains("no machine is configured for check:rpi5")),
        "{alerts:?}"
    );
}

#[tokio::test]
async fn a_check_by_hand_is_the_whole_job_and_a_broken_host_is_no_verdict() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |_| {}).await;
    let body = serde_json::json!({"kind": "cargo-check", "ref": SHA_A, "checks": ["rpi5"]});
    let job = r.f.submit(body.clone()).await;
    assert_eq!(r.f.finished(&job.id).await.verdict, Some(Verdict::Pass));
    let mine = |id: &JobId| -> Vec<TaskKind> {
        let all = r.f.offers();
        let of = all.iter().filter(|(_, s)| &s.job == id);
        of.map(|(_, s)| s.kind).collect()
    };
    assert_eq!(mine(&job.id), [TaskKind::Check]);

    r.f.set_hook(|_, s, res| {
        if s.kind == TaskKind::Check {
            res.outcome = TaskOutcome::Infra {
                cause: InfraCause::Other,
                detail: "the check fails on the base too".into(),
            };
            res.rc = None;
        }
        Do::Send
    });
    let job = r.f.submit(body).await;
    let job = r.f.finished(&job.id).await;
    assert_eq!(job.verdict, Some(Verdict::InfraError));
    assert!(mine(&job.id).len() > 1, "it was tried again first");

    for bad in [
        r#"{"kind":"cargo-check","ref":"SHA"}"#,
        r#"{"kind":"cargo-check","ref":"SHA","checks":["../x"]}"#,
        r#"{"kind":"build","ref":"SHA"}"#,
    ] {
        let p = post(&r.f.core, "/api/v1/jobs", &bad.replace("SHA", SHA_A)).await;
        assert_eq!(p.status, StatusCode::BAD_REQUEST, "{bad}");
    }
}

#[tokio::test]
async fn pi_files_require_the_full_image_which_no_guest_boots() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |_| {}).await;
    r.add("pi", "drivers/src/rpi/gpio.rs").await;
    let id = r.batch().await;
    assert_eq!(r.f.finished(&id).await.verdict, Some(Verdict::Pass));
    let d = r.detail(&id).await;
    assert_eq!(verdict_of(&d, "rpi5-build"), Some(Verdict::Pass));
    let all = r.f.offers();
    let boards: Vec<_> = all.iter().filter(|(_, s)| s.board.is_some()).collect();
    assert!(boards
        .iter()
        .all(|(_, s)| matches!(s.kind, TaskKind::Plan | TaskKind::Build)));
    let board = boards.iter().find(|(_, s)| s.kind == TaskKind::Build);
    let (host, spec) = board.expect("the board image is built");
    assert_eq!(host, "desktop", "the host set up for the board");
    assert_eq!(spec.env[ENV_BASE], r.base.as_str());
    // The fake key of both aarch64 legs is the same one: a host that tests
    // still builds or receives the plain image set itself.
    for (i, (m, s)) in all.iter().enumerate() {
        if s.kind == TaskKind::TestShard {
            assert!(
                all[..i].iter().any(|(pm, p)| pm == m
                    && p.key == s.key
                    && p.board.is_none()
                    && matches!(p.kind, TaskKind::Build | TaskKind::FetchArtifact)),
                "{m} tests an image it only has for the board: {:?}",
                r.f.offer_log()
            );
        }
    }
    r.f.core.mq_pump().await.unwrap();
    let log = r.ledger().await;
    assert!(
        log.iter()
            .any(|l| l.contains("x86_64+aarch64+rpi5-check+rpi5-build")),
        "{log:?}"
    );

    // An image that fails its check fails the batch.
    r.f.set_hook(|_, s, res| {
        if s.kind == TaskKind::Build && s.board.is_some() {
            res.rc = Some(96);
        }
        Do::Send
    });
    r.add("pi2", "configs/rpi5_defconfig").await;
    let id = r.batch().await;
    assert_eq!(r.f.finished(&id).await.verdict, Some(Verdict::Fail));
    let d = r.detail(&id).await;
    assert_eq!(verdict_of(&d, "rpi5-build"), Some(Verdict::Fail));
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(r.entry("pi2").await.strikes, 1);
}

#[tokio::test]
async fn the_nightly_build_runs_once_per_main_and_only_alerts() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |c| {
        c.queue.rpi5_nightly_hours = 24;
    })
    .await;
    // Other work waits: not now.
    r.f.set_hook(|_, _, _| Do::Hold);
    let hold = r.f.lane_run(SHA_A, &["x86_64"]).await;
    let (m, plan) =
        r.f.offer_where("a plan", |_, s| s.kind == TaskKind::Plan)
            .await;
    r.f.release(&m, &plan.id);
    let (m, build) =
        r.f.offer_where("a build", |_, s| s.kind == TaskKind::Build)
            .await;
    r.f.core.tick().await.unwrap();
    assert!(r.jobs("build").await.is_empty(), "a shard still waits");
    r.f.set_hook(|_, _, _| Do::Send);
    r.f.release(&m, &build.id);
    r.f.finished(&hold.id).await;

    r.f.core.tick().await.unwrap();
    let jobs = r.jobs("build").await;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].requested_by, "nightly");
    assert_eq!(jobs[0].spec.sha, r.base);
    assert!(jobs[0].spec.priority < 0);
    assert_eq!(r.f.finished(&jobs[0].id).await.verdict, Some(Verdict::Pass));
    let d = r.detail(&jobs[0].id).await;
    assert_eq!(verdict_of(&d, "rpi5-build"), Some(Verdict::Pass));
    // The same main is never built twice, however old the build is.
    r.f.advance(60).await;
    r.f.advance(30 * H).await;
    r.f.advance(5).await;
    assert_eq!(r.jobs("build").await.len(), 1);
    assert!(r.alerts().await.is_empty());

    // The next main fails: an alert, and the queue goes on.
    let failing = std::sync::Arc::new(AtomicBool::new(true));
    let fail = failing.clone();
    r.f.set_hook(move |_, s, res| {
        if s.board.is_some() && s.kind == TaskKind::Build && fail.load(Ordering::SeqCst) {
            res.rc = Some(1);
        }
        Do::Send
    });
    let next = r.repo.commit(Some(&r.base), &[("n", b"n\n")], "next");
    r.repo.set_ref(MAIN, &next);
    r.f.advance(5).await;
    let jobs = r.jobs("build").await;
    assert_eq!(jobs.len(), 2);
    r.f.finished(&jobs[0].id).await;
    r.f.advance(5).await;
    r.f.advance(30 * H).await;
    r.f.advance(5).await;
    assert_eq!(r.jobs("build").await.len(), 2, "not again for this main");
    assert_eq!(events_of(&r.f.core, "alert.rpi5-nightly").await.len(), 1);
    let alerts = r.alerts().await;
    assert!(
        alerts
            .iter()
            .any(|a| a.contains("nightly Pi 5 image build") && a.contains(next.short())),
        "{alerts:?}"
    );
    r.add("x", "x.txt").await;
    let id = r.batch().await;
    assert_eq!(r.f.finished(&id).await.verdict, Some(Verdict::Pass));
    r.f.core.mq_pump().await.unwrap();
    assert_eq!(r.entry("x").await.state, EntryState::Merged);

    // A later full build that passes, by hand too, ends the alert.
    failing.store(false, Ordering::SeqCst);
    let body = serde_json::json!({"kind": "build", "ref": r.main(), "board": "rpi5"});
    let job = r.f.submit(body).await;
    r.f.finished(&job.id).await;
    assert!(r.alerts().await.is_empty(), "{:?}", r.alerts().await);
}

#[tokio::test]
async fn a_due_nightly_build_without_a_host_is_shown() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["mac", "pi1"], |c| {
        c.queue.rpi5_nightly_hours = 24;
    })
    .await;
    r.f.core.tick().await.unwrap();
    assert!(r.jobs("build").await.is_empty());
    let alerts = r.alerts().await;
    assert!(
        alerts
            .iter()
            .any(|a| a.contains("is due") && a.contains("no machine is configured for board:rpi5")),
        "{alerts:?}"
    );
}

#[test]
fn a_required_leg_nobody_knows_is_refused_in_the_config() {
    let toml =
        |leg: &str| format!("db_path = \"/x/f.db\"\n[queue.tuning]\nalways_legs = [\"{leg}\"]\n");
    let cfg = ServerConfig::from_toml(&toml("rpi5-check")).unwrap();
    assert_eq!(cfg.queue.tuning.always_legs, ["rpi5-check"]);
    assert_eq!(cfg.queue.tuning.leg_rules.len(), 2, "the path rules stay");
    let e = ServerConfig::from_toml(&toml("rpi5check")).unwrap_err();
    assert!(e.to_string().contains("unknown leg"), "{e:#}");
}

#[tokio::test]
async fn a_failed_check_splits_the_batch_and_the_good_lane_merges() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |_| {}).await;
    r.add("good", "good.txt").await;
    let bad = r.add("bad", "bad.txt").await;
    let git = r.repo.git.clone();
    r.f.set_hook(move |_, s, res| {
        if s.kind == TaskKind::Check && git.is_ancestor(&bad, &s.sha).unwrap_or(false) {
            res.rc = Some(1);
        }
        Do::Send
    });
    for _ in 0..40 {
        r.f.core.mq_pump().await.unwrap();
        for j in r.jobs("queue-batch").await {
            r.f.finished(&j.id).await;
        }
    }
    assert_eq!(r.entry("good").await.state, EntryState::Merged);
    let e = r.entry("bad").await;
    assert_eq!((e.state, e.strikes), (EntryState::Removed, 2));
    let log = r.ledger().await;
    assert!(
        log.iter()
            .any(|l| l == "batch of 2 failed (rpi5-check), splitting"),
        "{log:?}"
    );
}

#[tokio::test]
async fn warm_builds_are_compared_with_cold_ones_once_a_day() {
    let tmp = tempfile::tempdir().unwrap();
    let r = rig(tmp.path(), &["desktop", "mac", "pi1"], |c| {
        c.queue.warm_check_hours = 24;
    })
    .await;
    let bad = std::sync::Arc::new(AtomicBool::new(false));
    let hold = std::sync::Arc::new(AtomicBool::new(false));
    let (b, h) = (bad.clone(), hold.clone());
    r.f.set_hook(move |_, s, res| {
        if s.env.contains_key(ENV_COMPARE) && s.kind == TaskKind::Build {
            assert_eq!(s.key, None, "nobody may wait for its images");
            res.artifact = None;
            if b.load(Ordering::SeqCst) && s.requirements.arch == Arch::X86_64 {
                res.rc = Some(98);
                res.how = Some("warm and cold differ in 1 files: /bin/x".into());
            }
            if h.load(Ordering::SeqCst) {
                return Do::Hold;
            }
        }
        Do::Send
    });
    // One after the other: both architectures of the one builder that has
    // warm builds.
    let day = async || {
        for _ in 0..4 {
            r.f.advance(5).await;
            for j in r.jobs("build").await {
                r.f.finished(&j.id).await;
            }
        }
    };
    day().await;
    let jobs = r.jobs("build").await;
    assert_eq!(jobs.len(), 2);
    for j in &jobs {
        assert_eq!(j.spec.machine, Some("desktop".into()));
        assert_eq!((&j.spec.sha, j.verdict), (&r.base, Some(Verdict::Pass)));
    }
    assert_ne!(jobs[0].spec.arches, jobs[1].spec.arches);
    assert!(r.alerts().await.is_empty());
    // The next day one differs: told once, shown until one agrees again.
    bad.store(true, Ordering::SeqCst);
    r.f.advance(24 * H).await;
    day().await;
    assert_eq!(r.jobs("build").await.len(), 4);
    assert_eq!(events_of(&r.f.core, "alert.warm-build").await.len(), 1);
    let shown = r.alerts().await;
    assert!(
        shown[0].contains("desktop x86_64") && shown[0].contains("/bin/x"),
        "{shown:?}"
    );
    // While the next one runs, and may be of a newer commit, the message
    // still names the job it comes from.
    let told = events_of(&r.f.core, "alert.warm-build").await;
    let from = told[0].job.clone().unwrap();
    assert!(shown[0].contains(&format!("({from})")), "{shown:?}");
    bad.store(false, Ordering::SeqCst);
    hold.store(true, Ordering::SeqCst);
    r.f.advance(24 * H).await;
    let mut held = Vec::new();
    for _ in 0..2 {
        r.f.advance(5).await;
        let seen: Vec<TaskId> = held
            .iter()
            .map(|(_, s): &(String, TaskSpec)| s.id.clone())
            .collect();
        let next = |_: &str, s: &TaskSpec| {
            s.kind == TaskKind::Build && s.job > from && !seen.contains(&s.id)
        };
        held.push(r.f.offer_where("the next check", next).await);
        let shown = r.alerts().await;
        let it = shown.iter().find(|a| a.contains("/bin/x"));
        assert!(
            it.is_none_or(|a| a.contains(&format!("({from})"))),
            "{shown:?}"
        );
        let (m, s) = held.last().unwrap();
        if s.requirements.arch == Arch::X86_64 {
            assert!(
                it.unwrap().contains(&format!("({}) runs", s.job)),
                "{shown:?}"
            );
        }
        let (m, id) = (m.clone(), s.id.clone());
        r.f.release(&m, &id);
        r.f.finished(&s.job).await;
    }
    hold.store(false, Ordering::SeqCst);
    day().await;
    assert!(r.alerts().await.is_empty());
}
