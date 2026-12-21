//! The server's artifact store over the real worker listener (mutual TLS on
//! loopback), driven by the worker's own store client.

mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::fleet::*;
use common::*;
use fleet_proto::*;
use fleet_server::artifacts::{sha256_file, worker_router};
use fleet_server::ca;
use fleet_server::config::TlsConfig;
use fleet_server::net::{mtls_server_config, serve_workers, WorkerSecurity};
use fleet_server::{Core, ManualClock, Peer};
use fleet_worker::cache::ArtifactId;
use fleet_worker::store::{download, upload, ArtifactStore, HttpStore, HttpStoreCfg, StoreError};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tower::ServiceExt;

const KEY: &str = "0123456789abcdef";
const KEY2: &str = "fedcba9876543210";

struct Rig {
    core: Arc<Core>,
    tmp: tempfile::TempDir,
    addr: std::net::SocketAddr,
    ca_cert: PathBuf,
    ca_dir: PathBuf,
    _listener: tokio::task::JoinHandle<()>,
}

async fn rig() -> Rig {
    let tmp = tempfile::tempdir().unwrap();
    let ca_dir = tmp.path().join("ca");
    let ca_files = ca::init(&ca_dir).unwrap();
    let server = ca::issue_server(
        &ca_dir,
        &tmp.path().join("issued"),
        &["127.0.0.1".to_string()],
        30,
        false,
    )
    .unwrap();
    let clock = Arc::new(ManualClock::new(T0));
    let core = Core::open(fleet_config(tmp.path()), clock).await.unwrap();
    let tls = TlsConfig {
        ca_cert: ca_files.cert.clone(),
        server_cert: server.cert.clone(),
        server_key: server.key.clone(),
    };
    let security = WorkerSecurity::Mtls(mtls_server_config(&tls).unwrap());
    let (addr, listener) = serve_workers(core.clone(), "127.0.0.1:0".parse().unwrap(), security)
        .await
        .unwrap();
    assert!(addr.ip().is_loopback());
    Rig {
        core,
        addr,
        ca_cert: ca_files.cert,
        ca_dir,
        tmp,
        _listener: listener,
    }
}

impl Rig {
    /// The worker's store client with the certificate of `machine`.
    fn store(&self, machine: &str) -> Arc<HttpStore> {
        let issued = ca::issue_client(
            &self.ca_dir,
            &self.tmp.path().join("issued"),
            machine,
            30,
            true,
        )
        .unwrap();
        Arc::new(
            HttpStore::new(&HttpStoreCfg {
                base: format!("https://{}", self.addr),
                ca: Some(self.ca_cert.clone()),
                cert: Some(issued.cert),
                key: Some(issued.key),
            })
            .unwrap(),
        )
    }
}

fn id(key: &str) -> ArtifactId {
    ArtifactId::new(&BuildKey::new(key), Arch::Aarch64, None).unwrap()
}

/// Writes an image set under `dir` and returns its record.
fn image_set(dir: &Path, key: &str, built_on: &str) -> ArtifactRecord {
    std::fs::create_dir_all(dir.join("boot")).unwrap();
    let big: Vec<u8> = (0..700_000u32)
        .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
        .collect();
    std::fs::write(dir.join("disk.img"), &big).unwrap();
    std::fs::write(dir.join("boot/kernel"), b"kernel bytes\n").unwrap();
    let file = |path: &str| ArtifactFile {
        path: path.into(),
        size: std::fs::metadata(dir.join(path)).unwrap().len(),
        sha256: sha256_file(&dir.join(path)).unwrap(),
    };
    ArtifactRecord {
        key: BuildKey::new(key),
        arch: Arch::Aarch64,
        board: None,
        kind: ArtifactKind::ImageSet,
        built_on: built_on.into(),
        files: vec![file("disk.img"), file("boot/kernel")],
        kernel_tag: None,
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(f).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_worker_uploads_resumes_and_only_a_receiving_host_downloads() {
    let r = rig().await;
    let src = r.tmp.path().join("src");
    let rec = image_set(&src, KEY, "mac");
    let mac = r.store("mac");
    let pi = r.store("pi1");

    // Half a file first, as after a broken transfer.
    let half = rec.files[0].size / 2;
    {
        let (mac, src) = (mac.clone(), src.clone());
        let total = rec.files[0].size;
        blocking(move || {
            let data = std::fs::read(src.join("disk.img")).unwrap();
            mac.put_range(&id(KEY), "disk.img", 0, total, &mut &data[..half as usize])
        })
        .await
        .ok();
    }
    let have = {
        let mac = mac.clone();
        blocking(move || mac.stored_len(&id(KEY), "disk.img"))
            .await
            .unwrap()
            .unwrap_or(0)
    };
    assert!(
        have > 0 && have <= half,
        "the store kept what arrived: {have}"
    );
    // Nothing is served, listed or complete before the record is verified.
    {
        let pi = pi.clone();
        assert!(blocking(move || pi.get_record(&id(KEY)))
            .await
            .unwrap()
            .is_none());
    }
    assert!(get(&r.core, &format!("/api/v1/artifacts?key={KEY}"))
        .await
        .parse::<Vec<ArtifactView>>()
        .is_empty());

    // The upload resumes at the stored length and ends with the record.
    let mut lines = Vec::new();
    {
        let (mac, src, rec) = (mac.clone(), src.clone(), rec.clone());
        lines = blocking(move || {
            upload(mac.as_ref(), &id(KEY), &src, &rec, &mut |l| lines.push(l)).map(|_| lines)
        })
        .await
        .unwrap();
    }
    assert!(
        // The server may still have been flushing the interrupted body when
        // `have` was read, so the resume point is at least that, never more
        // than what was sent.
        lines.iter().any(|l| {
            l.split("resuming at byte ")
                .nth(1)
                .and_then(|r| r.split(' ').next())
                .and_then(|n| n.parse::<u64>().ok())
                .is_some_and(|n| n >= have as u64 && n <= half as u64)
        }),
        "{lines:?}"
    );
    let stored = r
        .core
        .config()
        .artifact_dir()
        .join(KEY)
        .join("aarch64")
        .join("-");
    assert_eq!(
        sha256_file(&stored.join("files/disk.img")).unwrap(),
        rec.files[0].sha256
    );
    assert!(stored.join("record.json").exists());

    let list: Vec<ArtifactView> = get(
        &r.core,
        &format!("/api/v1/artifacts?key={KEY}&arch=aarch64"),
    )
    .await
    .parse();
    assert_eq!(list.len(), 1);
    assert_eq!(
        (
            list[0].files,
            list[0].built_on.clone(),
            list[0].gc_state.as_str()
        ),
        (2, Some("mac".into()), "live")
    );
    assert_eq!(list[0].size, rec.files.iter().map(|f| f.size).sum::<u64>());
    assert!(get(&r.core, "/api/v1/artifacts?arch=x86_64")
        .await
        .parse::<Vec<ArtifactView>>()
        .is_empty());
    assert_eq!(events_of(&r.core, "artifact.stored").await.len(), 1);

    // The Pi receives images: it downloads and verifies every file.
    let dest = r.tmp.path().join("pi-cache");
    {
        let (pi, dest) = (pi.clone(), dest.clone());
        let got = blocking(move || download(pi.as_ref(), &id(KEY), &dest, &mut |_| {}))
            .await
            .unwrap();
        assert_eq!(got, rec);
    }
    assert_eq!(
        std::fs::read(dest.join("files/disk.img")).unwrap(),
        std::fs::read(src.join("disk.img")).unwrap()
    );
    assert_eq!(
        std::fs::read(dest.join("files/boot/kernel")).unwrap(),
        b"kernel bytes\n"
    );
    // A download resumes with Range.
    {
        let pi = pi.clone();
        let size = rec.files[0].size;
        let tail = blocking(move || {
            let mut v = Vec::new();
            pi.get_range(&id(KEY), "disk.img", size - 1000, &mut v)
                .map(|n| (n, v))
        })
        .await
        .unwrap();
        assert_eq!(tail.0, 1000);
        let all = std::fs::read(src.join("disk.img")).unwrap();
        assert_eq!(tail.1, all[all.len() - 1000..]);
    }

    // The Mac builds what it tests: the store sends it no image (policy 4.3).
    {
        let (mac, dest) = (mac.clone(), r.tmp.path().join("mac-cache"));
        let err = blocking(move || download(mac.as_ref(), &id(KEY), &dest, &mut |_| {}))
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Status(403, _)), "{err}");
    }
    assert_eq!(
        events_of(&r.core, "artifact.transfer-refused").await.len(),
        1
    );

    // A complete artifact does not change under a later upload.
    {
        let mac = mac.clone();
        blocking(move || mac.put_range(&id(KEY), "disk.img", 0, 4, &mut &b"oops"[..]))
            .await
            .unwrap();
    }
    assert_eq!(
        sha256_file(&stored.join("files/disk.img")).unwrap(),
        rec.files[0].sha256
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_that_does_not_match_the_files_is_refused() {
    let r = rig().await;
    let src = r.tmp.path().join("src");
    let rec = image_set(&src, KEY2, "mac");
    let mac = r.store("mac");

    // A wrong digest: not complete, not listed.
    let mut wrong = rec.clone();
    wrong.files[1].sha256 = "0".repeat(64);
    {
        let (mac, src) = (mac.clone(), src.clone());
        let err = blocking(move || upload(mac.as_ref(), &id(KEY2), &src, &wrong, &mut |_| {}))
            .await
            .unwrap_err();
        match err {
            StoreError::Status(422, text) => assert!(text.contains("sha256 differs"), "{text}"),
            other => panic!("{other}"),
        }
    }
    // A wrong size.
    let mut short = rec.clone();
    short.files[1].size += 1;
    {
        let mac = mac.clone();
        let err = blocking(move || mac.put_record(&id(KEY2), &short))
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Status(422, _)), "{err}");
    }
    // Someone else's name in built_on: the certificate decides who speaks.
    let mut forged = rec.clone();
    forged.built_on = "desktop".into();
    {
        let mac = mac.clone();
        let err = blocking(move || mac.put_record(&id(KEY2), &forged))
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Status(403, _)), "{err}");
    }
    // A certificate of our CA for a name that is no machine.
    {
        let ghost = r.store("ghost");
        let err = blocking(move || ghost.stored_len(&id(KEY2), "disk.img"))
            .await
            .unwrap_err();
        assert!(matches!(err, StoreError::Status(403, _)), "{err}");
    }
    assert!(get(&r.core, &format!("/api/v1/artifacts?key={KEY2}"))
        .await
        .parse::<Vec<ArtifactView>>()
        .is_empty());
    // The true record completes it.
    {
        let (mac, rec) = (mac.clone(), rec.clone());
        blocking(move || mac.put_record(&id(KEY2), &rec))
            .await
            .unwrap();
    }
    assert_eq!(
        get(&r.core, &format!("/api/v1/artifacts?key={KEY2}"))
            .await
            .parse::<Vec<ArtifactView>>()
            .len(),
        1
    );
    let m: ArtifactManifest = get(&r.core, &format!("/api/v1/artifacts/{KEY2}/manifest"))
        .await
        .parse();
    assert_eq!(m.store, vec![rec]);
    assert_eq!(
        get(&r.core, "/api/v1/artifacts/ffffffffffffffff/manifest")
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        get(&r.core, "/api/v1/artifacts/..%2F..%2Fetc/manifest")
            .await
            .status,
        StatusCode::BAD_REQUEST
    );
}

async fn raw(core: &Arc<Core>, method: &str, uri: &str, body: &[u8]) -> StatusCode {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header(
            "content-type",
            if uri.ends_with("/record") {
                "application/json"
            } else {
                "application/octet-stream"
            },
        )
        .body(Body::from(body.to_vec()))
        .unwrap();
    req.extensions_mut().insert(Peer::Insecure);
    worker_router(core.clone())
        .oneshot(req)
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn path_components_are_validated_before_the_filesystem_is_touched() {
    let tmp = tempfile::tempdir().unwrap();
    let (core, _clock) = open(tmp.path(), &three()).await;
    let base = format!("/worker/v1/artifacts/{KEY}/aarch64/-");
    for bad in [
        format!("{base}/files/..%2F..%2F..%2Fescape"),
        format!("{base}/files/a/..%2Fb"),
        format!("{base}/files/a/../../../../escape"),
        format!("{base}/files/.hidden"),
        format!("{base}/files/a%00b"),
        format!("{base}/files/a%5Cb"),
        format!("{base}/files/%2Fabs"),
        "/worker/v1/artifacts/..%2F..%2Fx/aarch64/-/files/a".to_string(),
        "/worker/v1/artifacts/UPPERCASE0000000/aarch64/-/files/a".to_string(),
        format!("/worker/v1/artifacts/{KEY}/sparc/-/files/a"),
        format!("/worker/v1/artifacts/{KEY}/aarch64/..%2Fx/files/a"),
    ] {
        let s = raw(&core, "PUT", &bad, b"data").await;
        assert!(
            s == StatusCode::BAD_REQUEST || s == StatusCode::NOT_FOUND,
            "{bad}: {s}"
        );
        let s = raw(&core, "GET", &bad, b"").await;
        assert!(
            s == StatusCode::BAD_REQUEST || s == StatusCode::NOT_FOUND,
            "{bad}: {s}"
        );
    }
    assert!(!tmp.path().join("escape").exists());
    assert!(!tmp.path().parent().unwrap().join("escape").exists());
    // Nothing was created at all.
    assert!(
        !core.config().artifact_dir().exists()
            || std::fs::read_dir(core.config().artifact_dir())
                .unwrap()
                .next()
                .is_none()
    );
    // A good path works, and a hole in an upload is refused.
    assert_eq!(
        raw(&core, "PUT", &format!("{base}/files/boot/kernel"), b"abc").await,
        StatusCode::OK
    );
    assert_eq!(
        raw(&core, "HEAD", &format!("{base}/files/boot/kernel"), b"").await,
        StatusCode::OK
    );
    assert_eq!(
        raw(&core, "HEAD", &format!("{base}/files/boot/nope"), b"").await,
        StatusCode::NOT_FOUND
    );
    let mut req = Request::builder()
        .method("PUT")
        .uri(format!("{base}/files/boot/kernel"))
        .header("content-range", "bytes 100-102/103")
        .body(Body::from("xyz"))
        .unwrap();
    req.extensions_mut().insert(Peer::Insecure);
    let resp = worker_router(core.clone()).oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(resp.headers().get("x-fleet-size").unwrap(), "3");
    // Incomplete: not served.
    assert_eq!(
        raw(&core, "GET", &format!("{base}/files/boot/kernel"), b"").await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        raw(&core, "GET", &format!("{base}/record"), b"").await,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        raw(&core, "GET", "/worker/v1/other", b"").await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn the_store_gc_keeps_main_pinned_and_referenced_keys() {
    let tmp = tempfile::tempdir().unwrap();
    let f = Fleet::start(tmp.path()).await;
    let core = f.core.clone();
    // Four artifacts in the store.
    let keys = [
        "1111111111111111",
        "2222222222222222",
        "3333333333333333",
        "4444444444444444",
    ];
    for key in keys {
        let base = format!("/worker/v1/artifacts/{key}/aarch64/-");
        assert_eq!(
            raw(
                &core,
                "PUT",
                &format!("{base}/files/disk.img"),
                key.as_bytes()
            )
            .await,
            StatusCode::OK
        );
        let dir = core
            .config()
            .artifact_dir()
            .join(key)
            .join("aarch64")
            .join("-")
            .join("files");
        let rec = ArtifactRecord {
            key: BuildKey::new(key),
            arch: Arch::Aarch64,
            board: None,
            kind: ArtifactKind::ImageSet,
            built_on: "mac".into(),
            files: vec![ArtifactFile {
                path: "disk.img".into(),
                size: 16,
                sha256: sha256_file(&dir.join("disk.img")).unwrap(),
            }],
            kernel_tag: None,
        };
        let s = raw(
            &core,
            "PUT",
            &format!("{base}/record"),
            &serde_json::to_vec(&rec).unwrap(),
        )
        .await;
        assert_eq!(s, StatusCode::OK);
    }
    // 1 is a key of main, 2 is pinned, 3 is the key of a job that still runs.
    core.db()
        .add_main_key(&BuildKey::new(keys[0]), Arch::Aarch64, SHA_A, T0)
        .await
        .unwrap();
    let pin = post(&core, &format!("/api/v1/artifacts/{}/pin", keys[1]), "").await;
    assert_eq!(pin.status, StatusCode::OK, "{}", pin.text);
    assert_eq!(pin.parse::<Vec<ArtifactView>>()[0].gc_state, "pinned");
    f.set_hook(|_, s, r| {
        if s.kind == TaskKind::Plan {
            r.key = Some(BuildKey::new("3333333333333333"));
        }
        if s.kind == TaskKind::TestShard {
            return Do::Hold;
        }
        Do::Send
    });
    let job = f.lane_run(SHA_A, &["aarch64"]).await;
    f.offer_where("a shard", |_, s| s.kind == TaskKind::TestShard)
        .await;

    let evicted = core.gc_artifacts().await.unwrap();
    assert_eq!(evicted.len(), 1, "{evicted:?}");
    assert_eq!(evicted[0].0.as_str(), keys[3]);
    let dir = |k: &str| core.config().artifact_dir().join(k);
    assert!(dir(keys[0]).join("aarch64/-/record.json").exists());
    assert!(dir(keys[1]).join("aarch64/-/record.json").exists());
    assert!(dir(keys[2]).join("aarch64/-/record.json").exists());
    assert!(!dir(keys[3]).join("aarch64").join("-").exists());
    let list: Vec<ArtifactView> = get(&core, "/api/v1/artifacts").await.parse();
    let state = |k: &str| {
        list.iter()
            .find(|a| a.key.as_str() == k)
            .unwrap()
            .gc_state
            .clone()
    };
    assert_eq!(
        (
            state(keys[0]),
            state(keys[1]),
            state(keys[2]),
            state(keys[3])
        ),
        (
            "live".into(),
            "pinned".into(),
            "live".into(),
            "evicted".into()
        )
    );
    assert_eq!(events_of(&core, "artifact.evicted").await.len(), 1);
    // An evicted artifact is not served.
    assert_eq!(
        raw(
            &core,
            "GET",
            &format!("/worker/v1/artifacts/{}/aarch64/-/record", keys[3]),
            b""
        )
        .await,
        StatusCode::NOT_FOUND
    );

    // The job ends and the pin goes: both keys go with the next sweep.
    let r = post(&core, &format!("/api/v1/jobs/{}/cancel", job.id), "").await;
    assert_eq!(r.status, StatusCode::OK);
    f.finished(&job.id).await;
    post(&core, &format!("/api/v1/artifacts/{}/unpin", keys[1]), "").await;
    let evicted = core.gc_artifacts().await.unwrap();
    assert_eq!(evicted.len(), 2, "{evicted:?}");
    assert!(
        dir(keys[0]).join("aarch64/-/record.json").exists(),
        "main's key stays"
    );
}
