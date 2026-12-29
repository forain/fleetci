//! Speed tests from the request to the verdict, against the scripted fleet.

mod common;

use axum::http::StatusCode;
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::config::ServerConfig;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn config_with(dir: &Path, tweak: impl FnOnce(&mut ServerConfig)) -> ServerConfig {
    let mut cfg = fleet_config(dir);
    for m in &mut cfg.machines {
        if m.name.as_str() != "mac" {
            m.tags.push(MachineTag::PerfHost);
        }
    }
    tweak(&mut cfg);
    cfg
}

async fn fleet(dir: &Path) -> Fleet {
    let names = ["desktop", "mac", "pi1"];
    Fleet::start_with(dir, config_with(dir, |_| {}), &names, T0).await
}

fn request(arch: &str) -> serde_json::Value {
    serde_json::json!({"kind": "perf", "ref": SHA_B, "arches": [arch], "lane": "fast",
        "perf": {"base": SHA_A, "command": "/bin/bench all", "pairs": 8}})
}

/// Boots of a commit that is `ratio` times slower.
fn samples(ratio: f64, control: f64) -> PerfSamples {
    let mut boots = Vec::new();
    for (phase, pairs, r) in [
        (PerfPhase::Control, 5, control),
        (PerfPhase::Compare, 8, ratio),
    ] {
        for pair in 1..=pairs {
            for second in [false, true] {
                let v = (1000.0 + f64::from(pair)) * if second { r } else { 1.0 };
                boots.push(PerfBoot {
                    phase,
                    pair,
                    second,
                    seconds: 10.0,
                    before: Default::default(),
                    after: Default::default(),
                    dropped: None,
                    metrics: BTreeMap::from([("BENCH op_ns".to_string(), v)]),
                });
            }
        }
    }
    PerfSamples {
        built_on: "x".into(),
        boots,
        stopped: None,
    }
}

fn measured(ratio: f64) -> impl Fn(&str, &TaskSpec, &mut TaskResult) -> Do + Send + Sync {
    move |_, s, r| {
        if s.kind == TaskKind::PerfRun {
            r.perf = Some(samples(ratio, 1.0));
        }
        // It ends when the upload has arrived.
        match s.upload {
            true => Do::Hold,
            false => Do::Send,
        }
    }
}

/// Does what an upload does, until the job has ended.
async fn finished(f: &Fleet, id: &JobId) -> Job {
    for _ in 0..200 {
        store_uploads(f).await;
        f.core.schedule().await.unwrap();
        let job = f.core.job_detail(id).await.unwrap().job;
        if job.verdict.is_some() {
            return job;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("no end: {:?}", f.offers().len());
}

async fn store_uploads(f: &Fleet) {
    for (m, s) in f.offers() {
        if s.kind == TaskKind::Build && s.upload {
            put(f, s.requirements.arch, s.key.as_ref().unwrap(), &m).await;
            f.release(&m, &s.id);
        }
    }
}

async fn put(f: &Fleet, arch: Arch, key: &BuildKey, built_on: &str) {
    let rec = ArtifactRecord {
        key: key.clone(),
        arch,
        board: None,
        kind: ArtifactKind::ImageSet,
        built_on: built_on.into(),
        files: vec![],
        kernel_tag: None,
    };
    f.core.db().save_artifact(&rec, T0).await.unwrap();
}

fn of(f: &Fleet, id: &JobId, kind: TaskKind) -> Vec<(String, TaskSpec)> {
    f.offers_of(id, kind)
}

#[tokio::test]
async fn a_machine_that_receives_no_images_builds_both_and_then_measures() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    f.set_hook(measured(1.05));
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    let note = done.note.clone().unwrap();
    assert!(note.contains("1 slower: BENCH op_ns (+5.0 %)"), "{note}");
    let builds = of(&f, &job.id, TaskKind::Build);
    assert_eq!(builds.len(), 2);
    for (m, s) in &builds {
        assert!(m == "desktop" && !s.upload);
        assert!(!s.env.contains_key(ENV_KEY_SALT), "its images are its own");
    }
    let shas: Vec<&str> = builds.iter().map(|b| b.1.sha.as_str()).collect();
    assert!(shas.contains(&SHA_A) && shas.contains(&SHA_B));
    let run = of(&f, &job.id, TaskKind::PerfRun);
    assert_eq!(run.len(), 1);
    let (on, t) = &run[0];
    assert_eq!(on, "desktop");
    assert_eq!(t.requirements.exclusive, Exclusive::Quiet);
    let p = t.perf.as_ref().unwrap();
    assert_eq!((p.a.sha.as_str(), p.b.sha.as_str()), (SHA_A, SHA_B));
    // It was the last to start.
    assert_eq!(f.offers().last().unwrap().1.id, t.id);

    let res = f.result(&job.id).await;
    let p = res.perf.expect("the result has every metric");
    assert_eq!(p.verdict, PerfVerdict::Fail);
    assert_eq!((p.rows.len(), p.boots.len()), (1, 26));
    let page = get(&f.core, &format!("/jobs/{}", job.id)).await.text;
    assert!(
        page.contains("<h3>Speed</h3>") && page.contains("+5.0 %"),
        "{page}"
    );
    // The next one finds the images there.
    f.set_hook(measured(1.0));
    let again = f.submit(request("x86_64")).await;
    let done = finished(&f, &again.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(of(&f, &again.id, TaskKind::Build).is_empty());
}

#[tokio::test]
async fn one_commit_with_two_command_lines_is_built_once_and_booted_both_ways() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    // Even when it is slower, the images are the same: nothing was moved.
    f.set_hook(measured(1.05));
    let mut body = request("x86_64");
    body["perf"]["base"] = SHA_B.into();
    body["perf"]["base_cmdline"] = "opt=off".into();
    body["perf"]["commit_cmdline"] = "opt=on".into();
    let job = f.submit(body).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    assert_eq!(of(&f, &job.id, TaskKind::Build).len(), 1);
    let run = of(&f, &job.id, TaskKind::PerfRun);
    assert_eq!(run.len(), 1, "no placement control for the same images");
    let p = run[0].1.perf.as_ref().unwrap();
    assert_eq!((&p.a.key, p.a.sha.as_str()), (&p.b.key, SHA_B));
    assert_eq!(p.spec.base_cmdline.as_deref(), Some("opt=off"));
    assert_eq!(p.spec.commit_cmdline.as_deref(), Some("opt=on"));

    // The result says what each side booted with.
    let options = r#"boot options: base "opt=off", commit "opt=on""#;
    assert!(done.note.as_ref().unwrap().contains(options), "{done:?}");
    let report = f.result(&job.id).await.perf.unwrap();
    assert_eq!(report.options().as_deref(), Some(options));
    let page = get(&f.core, &format!("/jobs/{}", job.id)).await.text;
    assert!(page.contains("boot options: base"), "{page}");
    // A report kept from before there were options.
    let mut old = serde_json::to_value(&report).unwrap();
    let old = old.as_object_mut().unwrap();
    old.remove("base_cmdline");
    old.remove("commit_cmdline");
    let old: PerfReport = serde_json::from_value(old.clone().into()).unwrap();
    assert_eq!(old.options(), None);
}

#[tokio::test]
async fn a_worker_that_does_not_know_boot_options_measures_none() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config_with(tmp.path(), |_| {});
    let mut f = Fleet::start_with(tmp.path(), cfg, &[], T0).await;
    f.older.lock().unwrap().insert("desktop".into());
    for name in ["desktop", "mac", "pi1"] {
        f.connect(name).await;
    }
    f.set_hook(measured(1.0));
    let mut body = request("x86_64");
    body["perf"]["commit_cmdline"] = "opt=on".into();
    let job = f.submit(body).await;
    for _ in 0..20 {
        store_uploads(&f).await;
        f.core.schedule().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(of(&f, &job.id, TaskKind::PerfRun).is_empty());
    let waits = f.core.job_detail(&job.id).await.unwrap().waits.unwrap();
    assert!(waits.contains("new enough for boot options"), "{waits}");
    // Without options it is as able as before.
    let plain = f.submit(request("x86_64")).await;
    assert_eq!(finished(&f, &plain.id).await.verdict, Some(Verdict::Pass));
}

#[tokio::test]
async fn images_of_two_builders_are_never_compared() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    f.set_hook(measured(1.0));
    let key = |s: &str| fake_key(&Sha::new(s), Arch::Aarch64);
    put(&f, Arch::Aarch64, &key(SHA_A), "mac").await;
    put(&f, Arch::Aarch64, &key(SHA_B), "desktop").await;
    let job = f.submit(request("aarch64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let builds = of(&f, &job.id, TaskKind::Build);
    assert_eq!(builds.len(), 2, "{:?}", f.offers());
    assert_eq!(builds[0].0, builds[1].0, "one builder for both");
    for (m, s) in &builds {
        assert_eq!(s.env.get(ENV_KEY_SALT), Some(m));
        assert!(s.upload && ![key(SHA_A), key(SHA_B)].contains(s.key.as_ref().unwrap()));
    }
    let fetched = of(&f, &job.id, TaskKind::FetchArtifact);
    assert!(fetched.len() == 2 && fetched.iter().all(|x| x.0 == "pi1"));
    assert_eq!(of(&f, &job.id, TaskKind::PerfRun)[0].0, "pi1");
}

#[tokio::test]
async fn images_of_one_builder_are_used_as_they_are() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    f.set_hook(measured(1.0));
    for s in [SHA_A, SHA_B] {
        put(
            &f,
            Arch::Aarch64,
            &fake_key(&Sha::new(s), Arch::Aarch64),
            "mac",
        )
        .await;
    }
    let job = f.submit(request("aarch64")).await;
    assert_eq!(finished(&f, &job.id).await.verdict, Some(Verdict::Pass));
    assert!(of(&f, &job.id, TaskKind::Build).is_empty());
    assert_eq!(of(&f, &job.id, TaskKind::FetchArtifact).len(), 2);
}

#[tokio::test]
async fn the_machine_is_held_only_with_both_images_there_and_not_for_ever() {
    let tmp = tempfile::tempdir().unwrap();
    let cfg = config_with(tmp.path(), |c| c.perf.drain_max_s = 600);
    let f = Fleet::start_with(tmp.path(), cfg, &["desktop"], T0).await;
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::PerfRun {
            r.perf = Some(samples(1.0, 1.0));
        }
        let slow =
            s.kind == TaskKind::TestShard || s.sha.as_str() == SHA_A && s.kind == TaskKind::Build;
        if slow {
            Do::Hold
        } else {
            Do::Send
        }
    });
    let other = f.lane_run(&"c".repeat(40), &["x86_64"]).await;
    let (_, shard) = f
        .offer_where("a shard", |_, s| s.kind == TaskKind::TestShard)
        .await;
    let job = f.submit(request("x86_64")).await;
    let base = |_: &str, s: &TaskSpec| s.kind == TaskKind::Build && s.sha.as_str() == SHA_A;
    let (_, build) = f.offer_where("the base's build", base).await;
    let held = || async { f.core.db().leases().await.unwrap().len() };
    f.advance(30).await;
    assert_eq!(held().await, 0, "it still builds");
    f.release("desktop", &build.id);
    // Both are there now, and the shard takes for ever.
    eventually("the machine is held", || async {
        f.advance(10).await;
        held().await == 1
    })
    .await;
    for _ in 0..70 {
        f.advance(10).await;
    }
    assert_eq!(events_of(&f.core, "perf.let-go").await.len(), 1);
    eventually("it is open again", || async {
        f.advance(30).await;
        held().await == 0
    })
    .await;
    assert!(of(&f, &job.id, TaskKind::PerfRun).is_empty());
    // Empty at last: it measures after all.
    f.release("desktop", &shard.id);
    f.finished(&other.id).await;
    for _ in 0..70 {
        f.advance(30).await;
    }
    assert_eq!(finished(&f, &job.id).await.verdict, Some(Verdict::Pass));
}

#[tokio::test]
async fn trouble_with_the_machine_is_tried_again_and_a_broken_commit_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    let n = Arc::new(AtomicUsize::new(0));
    let tries = n.clone();
    f.set_hook(move |_, s, r| {
        if s.kind == TaskKind::PerfRun {
            if tries.fetch_add(1, Ordering::SeqCst) == 0 {
                r.outcome = TaskOutcome::Infra {
                    cause: InfraCause::ImageMismatch,
                    detail: format!("no artifact: {IMAGES_GONE}"),
                };
                r.rc = Some(70);
            } else {
                // The machine cannot even repeat the base.
                r.perf = Some(samples(1.0, 1.1));
            }
        }
        Do::Send
    });
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Inconclusive), "{:?}", done.note);
    assert_eq!(n.load(Ordering::SeqCst), 2);
    // The images were made again in between.
    assert_eq!(of(&f, &job.id, TaskKind::Build).len(), 4);

    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::Build && s.sha.as_str().starts_with('d') {
            r.rc = Some(1);
            r.artifact = None;
        }
        Do::Send
    });
    let mut body = request("x86_64");
    body["ref"] = "d".repeat(40).into();
    let job = f.submit(body.clone()).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    assert!(done.note.unwrap().contains("the commit does not build"));
    // A base that does not says nothing about the commit.
    body["ref"] = "e".repeat(40).into();
    body["perf"]["base"] = "d".repeat(40).into();
    let job = f.submit(body).await;
    assert_eq!(
        finished(&f, &job.id).await.verdict,
        Some(Verdict::InfraError)
    );
}

#[tokio::test]
async fn requests_that_cannot_give_an_answer_are_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    type Change = fn(&mut serde_json::Value);
    let cases: [(&str, Change); 10] = [
        ("full 40-hex", |b| b["perf"]["base"] = "abc".into()),
        ("are the same", |b| b["perf"]["base"] = SHA_B.into()),
        ("are the same", |b| {
            b["perf"]["base"] = SHA_B.into();
            b["perf"]["base_cmdline"] = "x=1".into();
            b["perf"]["commit_cmdline"] = "x=1".into();
        }),
        ("kernel command line", |b| {
            b["perf"]["commit_cmdline"] = "x=1\ny".into()
        }),
        ("one architecture", |b| b["arches"] = serde_json::json!([])),
        ("pairs: want 6 to 60", |b| b["perf"]["pairs"] = 5.into()),
        ("guest command", |b| b["perf"]["command"] = "--list".into()),
        ("--lines", |b| b["perf"]["lines"] = "(".into()),
        ("perf-host: desktop, pi1", |b| b["machine"] = "mac".into()),
        ("needs its base", |b| b["perf"] = serde_json::Value::Null),
    ];
    for (want, change) in cases {
        let mut body = request("aarch64");
        change(&mut body);
        let r = post(&f.core, "/api/v1/jobs", &body.to_string()).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST, "{want}: {}", r.text);
        assert!(r.text.contains(want), "{want}: {}", r.text);
    }
}

/// The desktop builds and tests x86_64, and so does the laptop, which also
/// measures speed.
async fn with_laptop(dir: &Path, names: &[&str]) -> Fleet {
    let cfg = config_with(dir, |c| {
        let mut l = c.machines[0].clone();
        l.name = "laptop".into();
        l.tags = vec![
            MachineTag::BuilderX86,
            MachineTag::TesterX86,
            MachineTag::PerfHost,
        ];
        l.policy.max_guests = 2;
        l.policy.max_parallel_builds = 1;
        for m in &mut c.machines {
            m.tags.retain(|t| *t != MachineTag::PerfHost);
        }
        c.machines.push(l);
    });
    Fleet::start_with(dir, cfg, names, T0).await
}

/// Measurements run until they are released.
fn holds_measurements(_: &str, s: &TaskSpec, r: &mut TaskResult) -> Do {
    if s.kind == TaskKind::PerfRun {
        r.perf = Some(samples(1.0, 1.0));
        return Do::Hold;
    }
    Do::Send
}

fn measures(m: &str, s: &TaskSpec) -> bool {
    m == "laptop" && s.kind == TaskKind::PerfRun
}

#[tokio::test]
async fn a_shard_does_not_wait_for_the_machine_that_measures() {
    let tmp = tempfile::tempdir().unwrap();
    let f = with_laptop(tmp.path(), &["desktop", "laptop"]).await;
    f.set_hook(holds_measurements);
    f.submit(request("x86_64")).await;
    f.offer_where("the measurement", measures).await;
    f.advance(10).await;
    // The desktop's disk is busy for a moment, just as it should build.
    f.pressure.lock().unwrap().insert("desktop".into(), 0.0);
    f.advance(10).await;
    f.set_hook(|m, s, r| match s.kind {
        TaskKind::Plan => Do::Hold,
        _ => holds_measurements(m, s, r),
    });
    // The commit whose images the laptop has.
    let run = f.lane_run(SHA_B, &["x86_64"]).await;
    let plan = |_: &str, s: &TaskSpec| s.kind == TaskKind::Plan && s.job == run.id;
    let (on, plan) = f.offer_where("the plan", plan).await;
    f.pressure.lock().unwrap().insert("desktop".into(), 18.0);
    f.advance(10).await;
    f.release(&on, &plan.id);
    for _ in 0..6 {
        f.advance(10).await;
    }
    assert!(of(&f, &run.id, TaskKind::TestShard).is_empty());
    f.pressure.lock().unwrap().insert("desktop".into(), 0.0);
    f.advance(10).await;
    let done = f.finished(&run.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    for kind in [TaskKind::Build, TaskKind::TestShard] {
        assert!(of(&f, &run.id, kind).iter().all(|(m, _)| m == "desktop"));
    }
}

#[tokio::test]
async fn a_build_that_waits_for_a_busy_disk_is_not_kept_from_the_machine() {
    let tmp = tempfile::tempdir().unwrap();
    let f = with_laptop(tmp.path(), &["desktop"]).await;
    // One build runs and holds both slots of the desktop with another.
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::Build if !s.sha.as_str().starts_with('c') => Do::Hold,
        _ => Do::Send,
    });
    f.lane_run(SHA_A, &["x86_64"]).await;
    f.lane_run(SHA_B, &["x86_64"]).await;
    let build = |c: char| {
        move |_: &str, s: &TaskSpec| s.kind == TaskKind::Build && s.sha.as_str().starts_with(c)
    };
    let (_, first) = f.offer_where("a build", build('a')).await;
    f.offer_where("a build", build('b')).await;
    let run = f.lane_run(&"c".repeat(40), &["x86_64"]).await;
    eventually("it waits for its build", || async {
        !events_of(&f.core, "task.bound")
            .await
            .iter()
            .all(|e| e.job.as_ref() != Some(&run.id))
    })
    .await;
    f.pressure.lock().unwrap().insert("desktop".into(), 18.0);
    f.advance(10).await;
    f.release("desktop", &first.id);
    for _ in 0..6 {
        f.advance(10).await;
    }
    let unbound = events_of(&f.core, "task.unbound").await;
    assert!(unbound.iter().any(|e| e.job.as_ref() == Some(&run.id)));
    // As soon as the disk is quiet, not ten minutes later.
    f.pressure.lock().unwrap().insert("desktop".into(), 0.0);
    f.advance(10).await;
    let done = f.finished(&run.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
}

#[tokio::test]
async fn speed_tests_in_a_row_let_other_work_in_between() {
    let tmp = tempfile::tempdir().unwrap();
    let f = with_laptop(tmp.path(), &["laptop"]).await;
    f.set_hook(holds_measurements);
    let first = f.submit(request("x86_64")).await;
    let (_, m1) = f.offer_where("the measurement", measures).await;
    let mut others = Vec::new();
    for c in ["c", "d"] {
        let mut body = request("x86_64");
        body["ref"] = c.repeat(40).into();
        others.push(f.submit(body).await);
    }
    // No other machine is there for it.
    let run = f.lane_run(&"e".repeat(40), &["x86_64"]).await;
    f.advance(10).await;
    f.release("laptop", &m1.id);
    f.finished(&first.id).await;
    let done = f.finished(&run.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let second = |m: &str, s: &TaskSpec| measures(m, s) && s.id != m1.id;
    let (_, m2) = f.offer_where("the next one", second).await;
    let log = f.offers();
    let at = |id: &TaskId| log.iter().position(|(_, s)| &s.id == id).unwrap();
    for (_, s) in of(&f, &run.id, TaskKind::TestShard) {
        assert!(at(&s.id) < at(&m2.id), "{:?}", f.offer_log());
    }
    // One after the other: the last one's images are not even made.
    assert_eq!(m2.job, others[0].id);
    assert!(of(&f, &others[1].id, TaskKind::Build).is_empty());
    f.release("laptop", &m2.id);
    let third = |m: &str, s: &TaskSpec| measures(m, s) && s.job == others[1].id;
    f.offer_where("the last one", third).await;
}

#[tokio::test]
async fn a_machine_without_cargo_can_be_set_up_for_speed_tests() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    f.set_hook(|m, s, r| match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => holds_measurements(m, s, r),
    });
    for s in [SHA_A, SHA_B] {
        put(
            &f,
            Arch::Aarch64,
            &fake_key(&Sha::new(s), Arch::Aarch64),
            "mac",
        )
        .await;
    }
    // The Pi is busy, and is emptied.
    let mut body = serde_json::json!({"kind": "lane-run", "ref": SHA_A, "arches": ["aarch64"]});
    body["machine"] = "pi1".into();
    f.submit(body).await;
    f.offer_where("a shard", |m, s| {
        m == "pi1" && s.kind == TaskKind::TestShard
    })
    .await;
    let job = f.submit(request("aarch64")).await;
    for _ in 0..12 {
        f.advance(10).await;
    }
    assert_eq!(f.core.db().leases().await.unwrap().len(), 1);
    assert!(of(&f, &job.id, TaskKind::PerfRun).is_empty());
    let told = events_of(&f.core, "alert.leg-waits").await;
    assert!(told.is_empty(), "{told:?}");
}

#[tokio::test]
async fn a_machine_whose_cache_is_too_small_is_refused_at_once() {
    let tmp = tempfile::tempdir().unwrap();
    let mut f = fleet(tmp.path()).await;
    f.set_hook(measured(1.0));
    let held = |mb| {
        vec![HeldImages {
            key: BuildKey::new("e".repeat(64)),
            arch: Arch::Aarch64,
            board: None,
            mb: Some(mb),
        }]
    };
    f.cache_mb.lock().unwrap().insert("pi1".into(), 3 * 1024);
    f.kill("pi1").await;
    f.connect("pi1").await;
    f.held.lock().unwrap().insert("mac".into(), held(2048));
    f.advance(10).await;
    f.advance(10).await;
    let mut body = request("aarch64");
    body["machine"] = "pi1".into();
    let job = f.submit(body.clone()).await;
    let done = f.finished(&job.id).await;
    let note = done.note.unwrap();
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let want =
        "pi1: the image cache may hold 3.0 GB, and the two images of a speed test need 4.0 GB";
    assert!(note.contains(want), "{note}");
    assert!(
        of(&f, &job.id, TaskKind::Plan).is_empty(),
        "nothing is done"
    );
    // Its own are smaller: it has room.
    f.held.lock().unwrap().insert("pi1".into(), held(1500));
    f.advance(10).await;
    f.advance(10).await;
    body["pairs"] = 9.into();
    let job = f.submit(body).await;
    assert_eq!(finished(&f, &job.id).await.verdict, Some(Verdict::Pass));
    // What the machine is sent for it comes with the images to keep.
    let kept = f.kept.lock().unwrap().clone();
    let run = &of(&f, &job.id, TaskKind::PerfRun)[0].1;
    let p = run.perf.as_ref().unwrap();
    assert_eq!(kept[&run.id], [p.a.key.clone(), p.b.key.clone()]);
    for (_, t) in of(&f, &job.id, TaskKind::FetchArtifact) {
        assert_eq!(kept[&t.id], kept[&run.id]);
    }
    let build = &of(&f, &job.id, TaskKind::Build)[0].1;
    assert!(kept[&build.id].is_empty(), "not on the builder");
}

#[tokio::test]
async fn a_machine_that_is_set_up_wrong_is_told_once() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::PerfRun {
            r.rc = Some(70);
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::Other,
                detail: format!("the start command failed: no rights; {BAD_SETUP}"),
            };
        }
        Do::Send
    });
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::InfraError));
    let note = done.note.unwrap();
    assert!(
        note.contains("on desktop: ") && note.contains("no rights"),
        "{note}"
    );
    assert_eq!(of(&f, &job.id, TaskKind::PerfRun).len(), 1);
}

/// Shards and speed tests run until they are released, and need a guest.
fn holds_tests(m: &str, s: &TaskSpec, r: &mut TaskResult) -> Do {
    match s.kind {
        TaskKind::TestShard => Do::Hold,
        _ => holds_measurements(m, s, r),
    }
}

#[tokio::test]
async fn a_speed_test_that_waited_behind_another_does_not_lose_its_machine() {
    let tmp = tempfile::tempdir().unwrap();
    // The desktop plans meanwhile; the lane runs are for the laptop.
    let f = with_laptop(tmp.path(), &["desktop", "laptop"]).await;
    let lane = |c: &str| {
        serde_json::json!({"kind": "lane-run", "ref": c.repeat(40), "arches": ["x86_64"],
            "machine": "laptop"})
    };
    f.set_hook(holds_tests);
    f.submit(request("x86_64")).await;
    let (_, m1) = f.offer_where("the first", measures).await;
    // The same images: it is ready and waits for the machine from now on.
    let mut body = request("x86_64");
    body["perf"]["pairs"] = 9.into();
    let next = f.submit(body).await;
    // Came while the first one ran: goes once, before the next.
    let old = f.submit(lane("c")).await;
    for _ in 0..100 {
        f.advance(30).await;
    }
    f.release("laptop", &m1.id);
    let shard =
        |id: JobId| move |_: &str, s: &TaskSpec| s.kind == TaskKind::TestShard && s.job == id;
    let (_, waited) = f.offer_where("what waited", shard(old.id.clone())).await;
    // Comes while the machine is emptied for the speed test.
    let new = f.submit(lane("d")).await;
    // Longer than any patience for the one, but not for the other.
    for _ in 0..70 {
        f.advance(15).await;
    }
    assert!(events_of(&f.core, "perf.let-go").await.is_empty());
    assert!(of(&f, &new.id, TaskKind::TestShard).is_empty());
    let line = f.core.job_detail(&next.id).await.unwrap().waits;
    let line = line.expect("it says why it waits");
    assert!(
        line.contains("waits for laptop since ") && line.contains(waited.id.as_str()),
        "{line}"
    );
    f.release("laptop", &waited.id);
    for (_, s) in of(&f, &old.id, TaskKind::TestShard) {
        f.release("laptop", &s.id);
    }
    let second = |m: &str, s: &TaskSpec| measures(m, s) && s.job == next.id;
    let (_, m2) = f.offer_where("the second", second).await;
    assert!(of(&f, &new.id, TaskKind::TestShard).is_empty());
    f.release("laptop", &m2.id);
    f.offer_where("the new one has its turn", shard(new.id))
        .await;
}

/// Every minute a job of `kind` arrives, its shards take ten; speed tests take
/// ten as well, and there are four. Minutes at which each of them started, and
/// the longest that a shard waited.
async fn steady_work(f: &Fleet, kind: &str) -> (Vec<i64>, i64) {
    f.set_hook(holds_tests);
    let mut ids = Vec::new();
    for pairs in 8..12 {
        let mut body = request("x86_64");
        body["perf"]["pairs"] = pairs.into();
        ids.push(f.submit(body).await.id);
    }
    let mut begun: BTreeMap<TaskId, (i64, String, TaskSpec)> = BTreeMap::new();
    let mut born: BTreeMap<JobId, i64> = BTreeMap::new();
    let (mut starts, mut longest) = (Vec::new(), 0);
    for minute in 0..240 {
        if minute % 6 == 0 {
            let sha = format!("{:040x}", 0xabc0000 + minute);
            let spec: JobSpec = serde_json::from_value(
                serde_json::json!({"kind": kind, "ref": sha, "arches": ["x86_64"]}),
            )
            .unwrap();
            let j = f.core.create_job(spec, "x", Default::default()).await;
            born.insert(j.unwrap().id, minute);
        }
        for _ in 0..4 {
            f.advance(15).await;
        }
        for (m, s) in f.offers() {
            if !matches!(s.kind, TaskKind::TestShard | TaskKind::PerfRun)
                || begun.contains_key(&s.id)
            {
                continue;
            }
            if s.kind == TaskKind::PerfRun {
                starts.push(minute);
            } else if let Some(b) = born.get(&s.job) {
                longest = longest.max(minute - b);
            }
            begun.insert(s.id.clone(), (minute, m, s));
        }
        for (at, m, s) in begun.values() {
            if minute - at == 10 {
                f.release(m, &s.id);
            }
        }
    }
    let late = born
        .iter()
        .filter(|(j, _)| of(f, j, TaskKind::TestShard).is_empty());
    let late = late.map(|(_, b)| 240 - b).max().unwrap_or(0);
    (starts, longest.max(late))
}

#[tokio::test]
async fn speed_tests_and_a_stream_of_lane_runs_both_get_the_machine() {
    let tmp = tempfile::tempdir().unwrap();
    let f = with_laptop(tmp.path(), &["laptop"]).await;
    let (starts, longest) = steady_work(&f, "lane-run").await;
    println!("speed tests at {starts:?}, a shard waited {longest} min");
    assert_eq!(starts.len(), 4);
    for w in starts.windows(2) {
        assert!(w[1] - w[0] <= 10 + 15 + 12, "{starts:?}");
    }
    assert!(longest <= 60, "{longest}");
}

#[tokio::test]
async fn a_stream_of_queue_runs_holds_a_speed_test_up_for_a_limited_time() {
    let tmp = tempfile::tempdir().unwrap();
    let f = with_laptop(tmp.path(), &["laptop"]).await;
    let (starts, longest) = steady_work(&f, "queue-batch").await;
    println!("speed tests at {starts:?}, a shard waited {longest} min");
    assert_eq!(starts.len(), 4);
    for w in starts.windows(2) {
        assert!(w[1] - w[0] <= 10 + 30 + 12, "{starts:?}");
    }
    assert!(longest <= 60, "{longest}");
}

#[tokio::test]
async fn lane_work_goes_to_another_machine_while_a_speed_test_waits() {
    let tmp = tempfile::tempdir().unwrap();
    let f = with_laptop(tmp.path(), &["desktop", "laptop"]).await;
    f.set_hook(holds_tests);
    f.submit(request("x86_64")).await;
    let (_, m1) = f.offer_where("the first", measures).await;
    let mut body = request("x86_64");
    body["perf"]["pairs"] = 9.into();
    let next = f.submit(body).await;
    let mut runs = Vec::new();
    for c in ["c", "d", "e"] {
        runs.push(f.lane_run(&c.repeat(40), &["x86_64"]).await.id);
        f.advance(10).await;
    }
    f.release("laptop", &m1.id);
    let second = |m: &str, s: &TaskSpec| measures(m, s) && s.job == next.id;
    f.offer_where("the second", second).await;
    for r in &runs {
        for kind in [TaskKind::Build, TaskKind::TestShard] {
            assert!(of(&f, r, kind).iter().all(|(m, _)| m == "desktop"));
        }
    }
}

/// The commit is `ratio` slower than the base, and `rest` slower than the
/// base's code at its own addresses.
fn slower(ratio: f64, rest: f64) -> impl Fn(&str, &TaskSpec, &mut TaskResult) -> Do + Send + Sync {
    let builder = std::sync::Mutex::new(String::new());
    move |m, s, r| {
        if s.kind == TaskKind::Build {
            *builder.lock().unwrap() = m.into();
        }
        let control = s.env.get(ENV_PERF_SIDE).is_some_and(|x| x == "control");
        let end = measured(if control { rest } else { ratio })(m, s, r);
        if let Some(p) = &mut r.perf {
            p.built_on = builder.lock().unwrap().as_str().into();
        }
        end
    }
}

fn controls(f: &Fleet, id: &JobId, kind: TaskKind) -> Vec<(String, TaskSpec)> {
    let mut all = of(f, id, kind);
    all.retain(|(_, s)| s.env.get(ENV_PERF_SIDE).is_some_and(|x| x == "control"));
    all
}

/// A fleet whose builders can make placement controls.
async fn placing(dir: &Path) -> Fleet {
    let mut f = fleet(dir).await;
    for m in ["desktop", "mac"] {
        f.places.lock().unwrap().insert(m.into());
        f.kill(m).await;
        f.connect(m).await;
    }
    f
}

#[tokio::test]
async fn code_that_only_moved_is_no_slower_code() {
    let tmp = tempfile::tempdir().unwrap();
    let f = placing(tmp.path()).await;
    f.set_hook(slower(1.05, 1.0));
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    let note = done.note.clone().unwrap();
    assert_eq!(done.verdict, Some(Verdict::Pass), "{note}");
    let says = "1 of 1 slower only because the code lies elsewhere";
    assert!(note.contains(says), "{note}");
    let p = f.result(&job.id).await.perf.unwrap();
    assert_eq!(p.rows[0].placed, Some(1.0));
    assert!((p.rows[0].ratio - 1.05).abs() < 1e-3, "both are shown");
    // The control is the base, built like the commit, where both were built.
    let built = controls(&f, &job.id, TaskKind::Build);
    assert_eq!(built.len(), 1);
    let (on, b) = &built[0];
    assert_eq!((on.as_str(), b.sha.as_str()), ("desktop", SHA_A));
    let key = |s| fake_key(&Sha::new(s), Arch::X86_64);
    let like = format!("{SHA_B} {} {}", key(SHA_B), key(SHA_A));
    assert_eq!(b.env[ENV_PLACE_LIKE], like);
    let runs = of(&f, &job.id, TaskKind::PerfRun);
    assert_eq!(runs.len(), 2);
    let t = runs[1].1.perf.as_ref().unwrap();
    assert_eq!(Some(&t.a.key), b.key.as_ref());
    assert_eq!(t.b.key, key(SHA_B));
    // Nothing slower: no control.
    f.set_hook(slower(1.0, 1.0));
    let mut body = request("x86_64");
    body["perf"]["pairs"] = 9.into();
    let job = f.submit(body).await;
    assert_eq!(finished(&f, &job.id).await.verdict, Some(Verdict::Pass));
    assert_eq!(of(&f, &job.id, TaskKind::PerfRun).len(), 1);
}

#[tokio::test]
async fn slower_code_stays_slower_with_its_control() {
    let tmp = tempfile::tempdir().unwrap();
    let f = placing(tmp.path()).await;
    f.set_hook(slower(1.08, 1.05));
    // The Pi gets the control from the builder of the other two.
    let job = f.submit(request("aarch64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    let p = f.result(&job.id).await.perf.unwrap();
    assert_eq!(p.rows[0].verdict, PerfVerdict::Fail);
    let why = p.rows[0].why.clone().unwrap();
    assert!(why.contains("the code is slower: +5.0 %"), "{why}");
    let built = controls(&f, &job.id, TaskKind::Build);
    assert_eq!(built.len(), 1);
    assert!(built[0].1.upload && built[0].0 == p.built_on.as_str());
    let sent = controls(&f, &job.id, TaskKind::FetchArtifact);
    assert!(sent.len() == 1 && sent[0].0 == "pi1", "{sent:?}");
    assert_eq!(sent[0].1.key, built[0].1.key);
}

/// Lets everything end but what is made for the control, until a task of
/// `kind` for it is offered.
async fn until_control(f: &Fleet, id: &JobId, kind: TaskKind) -> (String, TaskSpec) {
    let ours = |s: &TaskSpec| s.env.get(ENV_PERF_SIDE).is_some_and(|x| x == "control");
    for _ in 0..500 {
        for (m, s) in f.offers() {
            if s.kind == TaskKind::Build && s.upload && !ours(&s) {
                put(f, s.requirements.arch, s.key.as_ref().unwrap(), &m).await;
                f.release(&m, &s.id);
            }
        }
        f.core.schedule().await.unwrap();
        if let Some(c) = controls(f, id, kind).pop() {
            return c;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("no control: {:?}", f.offer_log());
}

/// Minutes until the job ends.
async fn minutes(f: &Fleet, id: &JobId, max: i64) -> Option<i64> {
    for m in 1..=max {
        f.advance(30).await;
        f.advance(30).await;
        let job = f.core.job_detail(id).await.unwrap().job;
        if job.verdict.is_some() {
            return Some(m);
        }
    }
    None
}

#[tokio::test]
async fn a_control_does_not_wait_for_ever_for_a_machine_that_is_away() {
    let holds = |what: TaskKind| {
        let rest = slower(1.05, 1.0);
        move |m: &str, s: &TaskSpec, r: &mut TaskResult| {
            let control = s.env.get(ENV_PERF_SIDE).is_some_and(|x| x == "control");
            match rest(m, s, r) {
                Do::Send if control && s.kind == what => Do::Hold,
                end => end,
            }
        }
    };
    // While the control is built or measured, on the only machine; and
    // before it is sent to the one that measures.
    for (arch, kind, gone) in [
        ("x86_64", TaskKind::Build, "desktop"),
        ("x86_64", TaskKind::PerfRun, "desktop"),
        ("aarch64", TaskKind::Build, "pi1"),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let mut f = placing(tmp.path()).await;
        f.set_hook(holds(kind));
        let job = f.submit(request(arch)).await;
        let (on, t) = until_control(&f, &job.id, kind).await;
        f.kill(gone).await;
        if on != gone {
            put(&f, Arch::Aarch64, t.key.as_ref().unwrap(), &on).await;
            f.release(&on, &t.id);
        }
        let after = minutes(&f, &job.id, 40).await;
        assert!(after.is_some_and(|m| m >= 15), "{kind:?}: {after:?}");
        let done = f.core.job_detail(&job.id).await.unwrap().job;
        assert_eq!(done.verdict, Some(Verdict::Fail), "the first one stands");
        let note = done.note.unwrap();
        let says = format!("no placement control: {gone} was away for 15 min");
        assert!(note.contains(&says), "{note}");
        let p = f.result(&job.id).await.perf.unwrap();
        assert!((p.rows[0].ratio - 1.05).abs() < 1e-3);
    }
}

#[tokio::test]
async fn a_control_goes_on_when_its_machine_comes_back() {
    let tmp = tempfile::tempdir().unwrap();
    let mut f = placing(tmp.path()).await;
    let rest = slower(1.05, 1.0);
    f.set_hook(move |m, s, r| match rest(m, s, r) {
        Do::Send if s.env.contains_key(ENV_PLACE_LIKE) => Do::Hold,
        end => end,
    });
    let job = f.submit(request("x86_64")).await;
    until_control(&f, &job.id, TaskKind::Build).await;
    f.kill("desktop").await;
    assert_eq!(minutes(&f, &job.id, 8).await, None);
    f.set_hook(slower(1.05, 1.0));
    f.connect("desktop").await;
    f.advance(10).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
}

#[tokio::test]
async fn images_that_are_gone_come_again_for_the_control() {
    let gone = |r: &mut TaskResult| {
        r.perf = None;
        r.artifact = None;
        r.rc = Some(70);
        r.outcome = TaskOutcome::Infra {
            cause: InfraCause::ImageMismatch,
            detail: format!("no artifact: {IMAGES_GONE}"),
        };
        Do::Send
    };
    // Those it measures with, and those it is made from.
    for kind in [TaskKind::PerfRun, TaskKind::Build] {
        let tmp = tempfile::tempdir().unwrap();
        let f = placing(tmp.path()).await;
        let (rest, n) = (slower(1.05, 1.0), AtomicUsize::new(0));
        f.set_hook(move |m, s, r| {
            let control = s.env.get(ENV_PERF_SIDE).is_some_and(|x| x == "control");
            let end = rest(m, s, r);
            match control && s.kind == kind && n.fetch_add(1, Ordering::SeqCst) == 0 {
                true => gone(r),
                false => end,
            }
        });
        let job = f.submit(request("x86_64")).await;
        let done = finished(&f, &job.id).await;
        assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
        assert_eq!(controls(&f, &job.id, kind).len(), 2);
        assert_eq!(controls(&f, &job.id, TaskKind::Build).len(), 2);
        let again = of(&f, &job.id, TaskKind::Build);
        let commit = again.iter().filter(|(_, s)| s.sha.as_str() == SHA_B);
        assert_eq!(commit.count(), 2, "{kind:?}");
    }
}

#[tokio::test]
async fn without_a_control_the_first_verdict_stands() {
    let tmp = tempfile::tempdir().unwrap();
    // No builder can make one.
    let f = fleet(tmp.path()).await;
    f.set_hook(slower(1.05, 1.0));
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    let note = done.note.unwrap();
    assert!(
        note.contains("no placement control: desktop, which"),
        "{note}"
    );
    assert_eq!(of(&f, &job.id, TaskKind::PerfRun).len(), 1);
    // This commit has no script for it: that is not tried again.
    let tmp = tempfile::tempdir().unwrap();
    let f = placing(tmp.path()).await;
    let rest = slower(1.05, 1.0);
    f.set_hook(move |m, s, r| {
        if s.env.contains_key(ENV_PLACE_LIKE) {
            r.artifact = None;
            r.rc = None;
            r.outcome = TaskOutcome::Infra {
                cause: InfraCause::Other,
                detail: format!("{NO_CONTROL}: neither commit has x.py"),
            };
            return Do::Send;
        }
        rest(m, s, r)
    });
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    assert!(done.note.unwrap().contains("neither commit has x.py"));
    assert_eq!(controls(&f, &job.id, TaskKind::Build).len(), 1);
}

/// The laptop of [`with_laptop`], and with `receives` as it is set up to be
/// sent the images that the desktop builds.
fn laptop_config(dir: &Path, receives: bool) -> ServerConfig {
    config_with(dir, |c| {
        let mut l = c.machines[0].clone();
        l.name = "laptop".into();
        l.tags = vec![MachineTag::TesterX86, MachineTag::PerfHost];
        l.policy.max_guests = 2;
        l.policy.speed_first = true;
        l.policy.max_parallel_builds = 1;
        if receives {
            l.policy.receives_images = true;
            l.policy.max_parallel_builds = 0;
            l.transfer_s = Some(60.0);
        } else {
            l.tags.push(MachineTag::BuilderX86);
        }
        for m in &mut c.machines {
            m.tags.retain(|t| *t != MachineTag::PerfHost);
        }
        c.machines.push(l);
    })
}

const BOTH: [&str; 2] = ["desktop", "laptop"];

/// Both can place code for a control, and say so.
async fn both(dir: &Path, receives: bool) -> Fleet {
    let mut f = Fleet::start_with(dir, laptop_config(dir, receives), &[], T0).await;
    f.places.lock().unwrap().extend(BOTH.map(String::from));
    for m in BOTH {
        f.connect(m).await;
    }
    f
}

/// The server stops, the laptop's settings change, and it starts again.
async fn becomes_a_receiver(mut f: Fleet, dir: &Path) -> Fleet {
    // Every message so far is stored first.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for m in BOTH {
        f.kill(m).await;
    }
    drop(f);
    both(dir, true).await
}

#[tokio::test]
async fn a_laptop_that_receives_images_measures_what_the_desktop_built() {
    let tmp = tempfile::tempdir().unwrap();
    let f = both(tmp.path(), true).await;
    f.set_hook(slower(1.08, 1.05));
    let job = f.submit(request("x86_64")).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Fail), "{:?}", done.note);
    let builds = of(&f, &job.id, TaskKind::Build);
    // Base, commit and the placement control.
    assert_eq!(builds.len(), 3);
    assert!(builds.iter().all(|(m, s)| m == "desktop" && s.upload));
    let sent = of(&f, &job.id, TaskKind::FetchArtifact);
    assert_eq!(sent.len(), 3);
    assert!(sent.iter().all(|(m, _)| m == "laptop"));
    let runs = of(&f, &job.id, TaskKind::PerfRun);
    assert!(runs.len() == 2 && runs.iter().all(|(m, _)| m == "laptop"));
    assert_eq!(controls(&f, &job.id, TaskKind::PerfRun).len(), 1);
}

#[tokio::test]
async fn builds_planned_on_a_laptop_that_becomes_a_receiver_are_made_elsewhere() {
    let tmp = tempfile::tempdir().unwrap();
    let f = both(tmp.path(), false).await;
    // One build runs, the other waits for it: one at a time.
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::Build => Do::Hold,
        _ => Do::Send,
    });
    let job = f.submit(request("x86_64")).await;
    let build = |m: &str, s: &TaskSpec| m == "laptop" && s.kind == TaskKind::Build;
    f.offer_where("a build", build).await;
    let f = becomes_a_receiver(f, tmp.path()).await;
    f.set_hook(measured(1.0));
    // The one that ran is lost with its worker here, as after a reboot.
    f.advance(LEASE_GRACE_S as i64 + 15).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let builds = of(&f, &job.id, TaskKind::Build);
    assert_eq!(builds.len(), 2);
    for (m, s) in &builds {
        assert!(m == "desktop" && s.upload, "{m}");
        assert_eq!(s.env[ENV_KEY_SALT], "desktop");
    }
    assert_eq!(of(&f, &job.id, TaskKind::FetchArtifact).len(), 2);
}

#[tokio::test]
async fn a_measurement_goes_on_with_what_the_laptop_built_before() {
    let tmp = tempfile::tempdir().unwrap();
    let f = both(tmp.path(), false).await;
    f.set_hook(holds_measurements);
    let job = f.submit(request("x86_64")).await;
    let (_, before) = f.offer_where("the measurement", measures).await;
    let f = becomes_a_receiver(f, tmp.path()).await;
    f.set_hook(measured(1.0));
    f.advance(LEASE_GRACE_S as i64 + 15).await;
    let done = finished(&f, &job.id).await;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    let all = [TaskKind::Build, TaskKind::FetchArtifact];
    assert!(all.iter().all(|k| of(&f, &job.id, *k).is_empty()));
    for (m, s) in of(&f, &job.id, TaskKind::PerfRun) {
        assert!(m == "laptop" && s.perf == before.perf);
    }
}

#[tokio::test]
async fn a_control_that_the_laptop_was_to_build_is_left_out() {
    let tmp = tempfile::tempdir().unwrap();
    let f = both(tmp.path(), false).await;
    let end = slower(1.08, 1.05);
    f.set_hook(move |m, s, r| {
        let control = s.env.get(ENV_PERF_SIDE).is_some_and(|x| x == "control");
        match end(m, s, r) {
            Do::Send if control => Do::Hold,
            other => other,
        }
    });
    let job = f.submit(request("x86_64")).await;
    let (on, _) = until_control(&f, &job.id, TaskKind::Build).await;
    assert_eq!(on, "laptop");
    let f = becomes_a_receiver(f, tmp.path()).await;
    f.set_hook(measured(1.0));
    let took = minutes(&f, &job.id, 30).await;
    assert!(took.is_some(), "it waits for ever");
    let done = f.core.job_detail(&job.id).await.unwrap().job;
    assert_eq!(done.verdict, Some(Verdict::Fail));
    let p = f.result(&job.id).await.perf.unwrap().placement.unwrap();
    assert!(
        p.contains("laptop, which built both, builds no more"),
        "{p}"
    );
}

#[tokio::test]
async fn a_lane_run_does_not_wait_for_a_build_on_a_former_builder() {
    let tmp = tempfile::tempdir().unwrap();
    let mut f = both(tmp.path(), false).await;
    f.set_hook(|_, s, _| match s.kind {
        TaskKind::Build => Do::Hold,
        _ => Do::Send,
    });
    // The desktop is away: the laptop is to build and test.
    f.kill("desktop").await;
    f.advance(100).await;
    let job = f.lane_run(SHA_A, &["x86_64"]).await;
    let build = |m: &str, s: &TaskSpec| m == "laptop" && s.kind == TaskKind::Build;
    f.offer_where("a build", build).await;
    let f = becomes_a_receiver(f, tmp.path()).await;
    f.advance(LEASE_GRACE_S as i64 + 15).await;
    for _ in 0..60 {
        store_uploads(&f).await;
        f.advance(10).await;
        if f.core
            .job_detail(&job.id)
            .await
            .unwrap()
            .job
            .verdict
            .is_some()
        {
            break;
        }
    }
    let done = f.core.job_detail(&job.id).await.unwrap().job;
    assert_eq!(done.verdict, Some(Verdict::Pass), "{:?}", done.note);
    assert!(f
        .offers()
        .iter()
        .all(|(m, s)| m == "desktop" || s.kind != TaskKind::Build));
}
