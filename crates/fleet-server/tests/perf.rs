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
            put(f, s.key.as_ref().unwrap(), &m).await;
            f.release(&m, &s.id);
        }
    }
}

async fn put(f: &Fleet, key: &BuildKey, built_on: &str) {
    let rec = ArtifactRecord {
        key: key.clone(),
        arch: Arch::Aarch64,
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
async fn images_of_two_builders_are_never_compared() {
    let tmp = tempfile::tempdir().unwrap();
    let f = fleet(tmp.path()).await;
    f.set_hook(measured(1.0));
    let key = |s: &str| fake_key(&Sha::new(s), Arch::Aarch64);
    put(&f, &key(SHA_A), "mac").await;
    put(&f, &key(SHA_B), "desktop").await;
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
        put(&f, &fake_key(&Sha::new(s), Arch::Aarch64), "mac").await;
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
    let cases: [(&str, Change); 8] = [
        ("full 40-hex", |b| b["perf"]["base"] = "abc".into()),
        ("are the same", |b| b["perf"]["base"] = SHA_B.into()),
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
