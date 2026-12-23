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
use fleet_worker::cache::{ArtifactId, Cache};
use fleet_worker::guard::FsGuard;
use fleet_worker::store::{
    download, download_with, upload, ArtifactStore, HttpStore, HttpStoreCfg, StoreError,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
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

/// On a filesystem that shares extents when FLEET_REFLINK_DIR names a
/// directory on one.
fn scratch() -> tempfile::TempDir {
    match std::env::var_os("FLEET_REFLINK_DIR") {
        Some(d) => tempfile::tempdir_in(d).unwrap(),
        None => tempfile::tempdir().unwrap(),
    }
}

async fn rig() -> Rig {
    let tmp = scratch();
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
        written: None,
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
    // The server may still be writing what arrived before the connection broke.
    let stored = || {
        let mac = mac.clone();
        async move {
            blocking(move || mac.stored_len(&id(KEY), "disk.img"))
                .await
                .unwrap()
                .unwrap_or(0)
        }
    };
    eventually("some of the broken upload is stored", || {
        let len = stored();
        async move { len.await > 0 }
    })
    .await;
    let have = stored().await;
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

async fn store_image(core: &Arc<Core>, key: &str) {
    let base = format!("/worker/v1/artifacts/{key}/aarch64/-");
    assert_eq!(
        raw(
            core,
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
            written: None,
        }],
        kernel_tag: None,
    };
    let s = raw(
        core,
        "PUT",
        &format!("{base}/record"),
        &serde_json::to_vec(&rec).unwrap(),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn the_newest_image_sets_stay_as_a_base_for_transfers() {
    let tmp = tempfile::tempdir().unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.artifacts.keep_recent = 2;
    let f = Fleet::start_with(tmp.path(), cfg, &["mac", "pi1"], T0).await;
    let keys = ["1111111111111111", "2222222222222222", "3333333333333333"];
    for key in keys {
        store_image(&f.core, key).await;
        f.advance(5).await;
    }
    // Nothing else holds any of them: the oldest goes, the two newest stay.
    f.core.gc_artifacts().await.unwrap();
    let left: Vec<String> = get(&f.core, "/api/v1/artifacts")
        .await
        .parse::<Vec<ArtifactView>>()
        .iter()
        .filter(|a| a.gc_state == "live")
        .map(|a| a.key.to_string())
        .collect();
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(!left.contains(&keys[0].to_string()), "{left:?}");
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
        store_image(&core, key).await;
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

// ---- delta transfers

const B: usize = fleet_delta::BLOCK as usize;

/// `n` blocks of reproducible noise.
fn noise(seed: u64, n: usize) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut v = Vec::with_capacity(n * B);
    while v.len() < n * B {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v
}

/// Data, a hole, data: 600 blocks used of 800.
fn image_v1() -> Vec<u8> {
    let mut v = noise(1, 300);
    v.resize(500 * B, 0);
    v.extend(noise(2, 300));
    v
}

/// New blocks near the start move everything else; the end is no block.
fn image_v2() -> Vec<u8> {
    let old = image_v1();
    let mut v = old[..10 * B].to_vec();
    v.extend(noise(3, 20));
    v.extend_from_slice(&old[10 * B..]);
    v.extend_from_slice(&noise(4, 1)[..1000]);
    v
}
/// What of v2 is not in v1.
const NEW: u64 = 20 * B as u64 + 1000;
const KNOWN: u64 = 600 * B as u64;

fn one_file(dir: &Path, key: &str, data: &[u8]) -> ArtifactRecord {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("disk.img"), data).unwrap();
    ArtifactRecord {
        key: BuildKey::new(key),
        arch: Arch::Aarch64,
        board: None,
        kind: ArtifactKind::ImageSet,
        built_on: "mac".into(),
        files: vec![ArtifactFile {
            path: "disk.img".into(),
            size: data.len() as u64,
            sha256: sha256_file(&dir.join("disk.img")).unwrap(),
            written: None,
        }],
        kernel_tag: None,
    }
}

type Hook = Box<dyn FnOnce() + Send>;

/// The real client with a meter, a wire cutter and an index forger.
struct Probe {
    inner: Arc<HttpStore>,
    /// No delta endpoints, as an old server.
    old: bool,
    forge: Option<fn(Vec<u8>) -> Vec<u8>>,
    /// Break the next block transfer after so many bytes, then run this.
    cut: Mutex<Option<(u64, Hook)>>,
    whole: AtomicU64,
    blocks: AtomicU64,
    sent_whole: AtomicU64,
    sent_delta: AtomicU64,
}

impl Probe {
    fn new(inner: Arc<HttpStore>) -> Self {
        Probe {
            inner,
            old: false,
            forge: None,
            cut: Mutex::new(None),
            whole: AtomicU64::new(0),
            blocks: AtomicU64::new(0),
            sent_whole: AtomicU64::new(0),
            sent_delta: AtomicU64::new(0),
        }
    }
    fn got(&self) -> (u64, u64) {
        let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
        (n(&self.whole), n(&self.blocks))
    }
    fn sent(&self) -> (u64, u64) {
        let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
        (n(&self.sent_whole), n(&self.sent_delta))
    }
}

struct Meter<'a, T: ?Sized> {
    io: &'a mut T,
    n: &'a AtomicU64,
    left: u64,
}
impl<T: std::io::Write + ?Sized> std::io::Write for Meter<'_, T> {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        if self.left == 0 {
            return Err(std::io::Error::other("cut"));
        }
        let n = self.io.write(&b[..b.len().min(self.left as usize)])?;
        self.left -= n as u64;
        self.n.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.io.flush()
    }
}
impl<T: std::io::Read + ?Sized> std::io::Read for Meter<'_, T> {
    fn read(&mut self, b: &mut [u8]) -> std::io::Result<usize> {
        let want = b.len().min(self.left as usize);
        let n = self.io.read(&mut b[..want])?;
        self.left -= n as u64;
        self.n.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

impl ArtifactStore for Probe {
    fn stored_len(&self, id: &ArtifactId, path: &str) -> Result<Option<u64>, StoreError> {
        self.inner.stored_len(id, path)
    }
    fn put_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        total: u64,
        body: &mut dyn std::io::Read,
    ) -> Result<(), StoreError> {
        let mut m = Meter {
            io: body,
            n: &self.sent_whole,
            left: u64::MAX,
        };
        self.inner.put_range(id, path, offset, total, &mut m)
    }
    fn get_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        out: &mut dyn std::io::Write,
    ) -> Result<u64, StoreError> {
        let mut m = Meter {
            io: out,
            n: &self.whole,
            left: u64::MAX,
        };
        self.inner.get_range(id, path, offset, &mut m)
    }
    fn put_record(&self, id: &ArtifactId, rec: &ArtifactRecord) -> Result<(), StoreError> {
        self.inner.put_record(id, rec)
    }
    fn get_record(&self, id: &ArtifactId) -> Result<Option<ArtifactRecord>, StoreError> {
        self.inner.get_record(id)
    }
    fn get_index(&self, id: &ArtifactId, path: &str) -> Result<Vec<u8>, StoreError> {
        if self.old {
            return Err(StoreError::Status(404, "no such worker endpoint".into()));
        }
        let i = self.inner.get_index(id, path)?;
        Ok(match self.forge {
            Some(f) => f(i),
            None => i,
        })
    }
    fn get_blocks(
        &self,
        id: &ArtifactId,
        path: &str,
        ranges: &[fleet_delta::Range],
        size: u64,
        out: &mut dyn std::io::Write,
    ) -> Result<u64, StoreError> {
        let cut = self.cut.lock().unwrap().take();
        let mut m = Meter {
            io: out,
            n: &self.blocks,
            left: cut.as_ref().map_or(u64::MAX, |c| c.0),
        };
        let r = self.inner.get_blocks(id, path, ranges, size, &mut m);
        if let Some((_, then)) = cut {
            assert!(r.is_err());
            then();
            return Err(StoreError::Transport("cut".into()));
        }
        r
    }
    fn offer(
        &self,
        id: &ArtifactId,
        path: &str,
        index: &[u8],
    ) -> Result<fleet_delta::Offer, StoreError> {
        if self.old {
            return Err(StoreError::Status(404, "no such worker endpoint".into()));
        }
        self.inner.offer(id, path, index)
    }
    fn put_delta(
        &self,
        id: &ArtifactId,
        path: &str,
        body: &mut dyn std::io::Read,
        len: u64,
    ) -> Result<fleet_delta::Stats, StoreError> {
        let cut = self.cut.lock().unwrap().take();
        let mut m = Meter {
            io: body,
            n: &self.sent_delta,
            left: cut.as_ref().map_or(u64::MAX, |c| c.0),
        };
        let r = self.inner.put_delta(id, path, &mut m, len);
        if let Some((_, then)) = cut {
            assert!(r.is_err());
            then();
            return Err(StoreError::Transport("cut".into()));
        }
        r
    }
}

/// A Pi's cache in a farm root of its own.
struct PiCache {
    guard: FsGuard,
    cache: Cache,
}

impl PiCache {
    fn new(r: &Rig, name: &str) -> Self {
        let farm = r.tmp.path().canonicalize().unwrap().join(name);
        std::fs::create_dir_all(&farm).unwrap();
        PiCache {
            guard: FsGuard::new(&[farm.to_str().unwrap()], &[]),
            cache: Cache::new(farm.join("cache"), 1 << 40),
        }
    }

    /// What the fetch task does; returns its log.
    fn fetch(&self, store: &dyn ArtifactStore, key: &str) -> Result<Vec<String>, StoreError> {
        let id = id(key);
        let mut log = Vec::new();
        let partial = self.cache.partial(&self.guard, &id).unwrap();
        let bases = self.cache.bases(&self.guard, &id).unwrap();
        let rec = download_with(store, &id, &partial, Some(&bases), &mut |l| log.push(l))?;
        self.cache.commit(&self.guard, &id, &partial, &rec).unwrap();
        self.cache.verify(&id, &rec).unwrap();
        Ok(log)
    }

    fn file(&self, key: &str) -> PathBuf {
        self.cache.files_dir(&id(key)).join("disk.img")
    }
    fn index(&self, key: &str) -> PathBuf {
        self.cache.index_dir(&id(key)).join("disk.img")
    }
}

impl Rig {
    async fn publish(&self, key: &str, data: &[u8]) -> (Probe, Vec<String>) {
        let p = Probe::new(self.store("mac"));
        self.publish_with(p, key, data).await
    }

    async fn publish_with(&self, p: Probe, key: &str, data: &[u8]) -> (Probe, Vec<String>) {
        let dir = self.tmp.path().join(format!("src-{key}"));
        let rec = one_file(&dir, key, data);
        let id = id(key);
        blocking(move || {
            let mut log = Vec::new();
            upload(&p, &id, &dir, &rec, &mut |l| log.push(l)).unwrap();
            (p, log)
        })
        .await
    }

    async fn fetch(&self, c: &Arc<PiCache>, p: Probe, key: &'static str) -> (Probe, Vec<String>) {
        let c = c.clone();
        blocking(move || {
            let log = c.fetch(&p, key).unwrap();
            (p, log)
        })
        .await
    }

    fn stored(&self, key: &str) -> PathBuf {
        self.core
            .config()
            .artifact_dir()
            .join(key)
            .join("aarch64/-")
    }
}

fn used(p: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(p).unwrap().blocks() * 512
}

fn flip(p: &Path, at: usize) {
    let mut d = std::fs::read(p).unwrap();
    d[at] ^= 1;
    std::fs::write(p, d).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_new_blocks_travel_in_both_directions() {
    let r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    let (v1, v2) = (image_v1(), image_v2());

    // Nothing to build on: whole files, and the index comes for free.
    let (p, _) = r.publish(KEY, &v1).await;
    assert_eq!(p.sent(), (v1.len() as u64, 0));
    assert!(r.stored(KEY).join("index/disk.img").exists());
    let (p, _) = r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;
    assert_eq!(p.got(), (v1.len() as u64, 0));
    assert!(pi.index(KEY).exists());

    // The successor: up.
    let (p, log) = r.publish(KEY2, &v2).await;
    assert_eq!(p.sent(), (0, NEW + 2 * 8), "{log:?}");
    let stored = r.stored(KEY2);
    assert_eq!(std::fs::read(stored.join("files/disk.img")).unwrap(), v2);
    assert!(stored.join("index/disk.img").exists() && !stored.join("offer").exists());
    let e = &events_of(&r.core, "artifact.delta").await[0].detail;
    let n = |k: &str| e[k].as_u64().unwrap();
    assert_eq!(n("received"), NEW);
    assert_eq!(n("shared") + n("copied"), KNOWN);

    // And down.
    let (p, log) = r.fetch(&pi, Probe::new(r.store("pi1")), KEY2).await;
    assert_eq!(p.got(), (0, NEW), "{log:?}");
    assert_eq!(std::fs::read(pi.file(KEY2)).unwrap(), v2);
    assert_eq!(
        std::fs::read(pi.file(KEY)).unwrap(),
        v1,
        "the base is as it was"
    );
    let line = log.iter().find(|l| l.contains(" MB image")).unwrap();
    println!("{line}");
    let tail = if n("shared") > 0 {
        "received 1 MB, shared 3 MB, copied 0 MB"
    } else {
        eprintln!("sharing skipped: this filesystem does not share extents");
        "received 1 MB, shared 0 MB, copied 3 MB"
    };
    assert!(line.contains(tail), "{line}");
    // The hole of 200 blocks is one on both sides.
    for f in [stored.join("files/disk.img"), pi.file(KEY2)] {
        assert!(used(&f) <= 660 * B as u64, "{}: {}", f.display(), used(&f));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn artifacts_from_before_the_indexes_serve_as_bases() {
    let r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    r.publish(KEY, &image_v1()).await;
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;
    std::fs::remove_dir_all(r.stored(KEY).join("index")).unwrap();
    std::fs::remove_file(pi.index(KEY)).unwrap();
    let (p, _) = r.publish(KEY2, &image_v2()).await;
    assert_eq!(p.sent(), (0, NEW + 2 * 8));
    std::fs::remove_dir_all(r.stored(KEY2).join("index")).unwrap();
    let (p, _) = r.fetch(&pi, Probe::new(r.store("pi1")), KEY2).await;
    assert_eq!(p.got(), (0, NEW));
    assert!(pi.index(KEY).exists() && r.stored(KEY2).join("index/disk.img").exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_server_gets_and_sends_whole_files() {
    let r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    let old = || {
        let mut p = Probe::new(r.store("pi1"));
        p.old = true;
        p
    };
    r.publish(KEY, &image_v1()).await;
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;
    let v2 = image_v2();
    let mut p = Probe::new(r.store("mac"));
    p.old = true;
    let (p, _) = r.publish_with(p, KEY2, &v2).await;
    assert_eq!(p.sent(), (v2.len() as u64, 0));
    let (p, log) = r.fetch(&pi, old(), KEY2).await;
    assert_eq!(p.got(), (v2.len() as u64, 0), "{log:?}");
    assert_eq!(std::fs::read(pi.file(KEY2)).unwrap(), v2);

    // A server that refuses without reading a long body: its answer
    // arrives all the same, at once.
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move {
        let app = axum::Router::new().fallback(|| async { StatusCode::NOT_FOUND });
        axum::serve(l, app).await.unwrap();
    });
    let e = blocking(move || {
        let s = HttpStore::new(&HttpStoreCfg {
            base,
            ca: None,
            cert: None,
            key: None,
        })
        .unwrap();
        s.offer(&id(KEY), "disk.img", &vec![1u8; 20 << 20])
    });
    let e = tokio::time::timeout(std::time::Duration::from_secs(20), e)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(e, StoreError::Status(404, _)), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_base_costs_a_whole_transfer_and_nothing_else() {
    let r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    let v2 = image_v2();
    r.publish(KEY, &image_v1()).await;
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;

    // In the store: found when the file is built, then sent whole.
    let base = r.stored(KEY).join("files/disk.img");
    flip(&base, 600 * B);
    let (p, log) = r.publish(KEY2, &v2).await;
    assert_eq!(p.sent(), (v2.len() as u64, NEW + 2 * 8), "{log:?}");
    let stored = r.stored(KEY2).join("files/disk.img");
    assert_eq!(std::fs::read(&stored).unwrap(), v2);
    assert!(
        !r.stored(KEY).join("index/disk.img").exists(),
        "the base is checked before it serves again"
    );

    // In the cache of a Pi: the same.
    flip(&pi.file(KEY), 5);
    let (p, log) = r.fetch(&pi, Probe::new(r.store("pi1")), KEY2).await;
    assert_eq!(p.got(), (v2.len() as u64, NEW), "{log:?}");
    assert_eq!(std::fs::read(pi.file(KEY2)).unwrap(), v2);
    assert!(!pi.index(KEY).exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tampered_index_never_yields_a_wrong_file() {
    let r = rig().await;
    let v2 = image_v2();
    r.publish(KEY, &image_v1()).await;
    r.publish(KEY2, &v2).await;
    // Damaged on the way: not used.
    let damaged = |mut i: Vec<u8>| {
        i[200] ^= 1;
        i
    };
    // Well-formed, but two blocks have changed places.
    let lying = |mut i: Vec<u8>| {
        use sha2::Digest;
        let end = i.len() - 16;
        let (a, b) = (end - 16 * 100, end - 16 * 50);
        for k in 0..16 {
            i.swap(a + k, b + k);
        }
        let sum = sha2::Sha256::digest(&i[..end]);
        i[end..].copy_from_slice(&sum[..16]);
        i
    };
    for (n, forge, blocks) in [
        ("a", damaged as fn(Vec<u8>) -> Vec<u8>, 0),
        ("b", lying, NEW),
    ] {
        let pi = Arc::new(PiCache::new(&r, n));
        r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;
        let mut p = Probe::new(r.store("pi1"));
        p.forge = Some(forge);
        let (p, log) = r.fetch(&pi, p, KEY2).await;
        assert_eq!(p.got(), (v2.len() as u64, blocks), "{log:?}");
        assert_eq!(std::fs::read(pi.file(KEY2)).unwrap(), v2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delta_that_saves_too_little_is_not_made() {
    let r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    r.publish(KEY, &noise(1, 500)).await;
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;
    // 50 of 500 blocks are known.
    let mut next = noise(7, 450);
    next.extend_from_slice(&noise(1, 500)[..50 * B]);
    let (p, _) = r.publish(KEY2, &next).await;
    assert_eq!(p.sent(), (next.len() as u64, 0));
    let (p, log) = r.fetch(&pi, Probe::new(r.store("pi1")), KEY2).await;
    assert_eq!(p.got(), (next.len() as u64, 0));
    assert!(log.iter().any(|l| l.contains("too few")), "{log:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_restart_costs_nothing_that_has_arrived() {
    let mut r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    // Many new blocks in the front, middle and end.
    let v1 = image_v1();
    let mut v2 = noise(5, 30);
    v2.extend_from_slice(&v1[..200 * B]);
    v2.extend(noise(6, 30));
    v2.extend_from_slice(&v1[200 * B..]);
    v2.extend(noise(8, 30));
    let new = 90 * B as u64;
    r.publish(KEY, &v1).await;
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;

    // The server goes away in the middle of a transfer and another process
    // takes over its port and directory.
    let cfg = r.core.config().clone();
    let tls = TlsConfig {
        ca_cert: r.ca_cert.clone(),
        server_cert: r.tmp.path().join("issued/server.crt"),
        server_key: r.tmp.path().join("issued/server.key"),
    };
    let tls = if tls.server_cert.exists() {
        tls
    } else {
        let s = ca::issue_server(
            &r.ca_dir,
            &r.tmp.path().join("issued"),
            &["127.0.0.1".to_string()],
            30,
            true,
        )
        .unwrap();
        TlsConfig {
            ca_cert: r.ca_cert.clone(),
            server_cert: s.cert,
            server_key: s.key,
        }
    };
    let restart = |old: tokio::task::JoinHandle<()>| {
        let (cfg, tls, addr) = (cfg.clone(), tls.clone(), r.addr);
        let rt = tokio::runtime::Handle::current();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let hook: Hook = Box::new(move || {
            old.abort();
            rt.spawn(async move {
                let _ = old.await;
                // For a moment nobody answers.
                tokio::time::sleep(std::time::Duration::from_millis(400)).await;
                let clock = Arc::new(ManualClock::new(T0));
                let core = Core::open(cfg, clock).await.unwrap();
                let sec = WorkerSecurity::Mtls(mtls_server_config(&tls).unwrap());
                let (_, l) = serve_workers(core.clone(), addr, sec).await.unwrap();
                let _ = tx.send((core, l));
            });
        });
        (hook, rx)
    };

    let cut = 40 * B as u64 + 100;
    let first = std::mem::replace(&mut r._listener, tokio::spawn(async {}));
    let (hook, up) = restart(first);
    let p = Probe::new(r.store("mac"));
    *p.cut.lock().unwrap() = Some((cut, hook));
    let (p, log) = r.publish_with(p, KEY2, &v2).await;
    let (core, listener) = up.await.unwrap();
    (r.core, r._listener) = (core, listener);
    assert!(
        log.iter().any(|l| l.contains("resuming at byte")),
        "{log:?}"
    );
    let (whole, sent) = p.sent();
    assert_eq!(whole, 0, "{log:?}");
    // What was still in flight when the wire broke is the only loss.
    assert!(sent < new + 2 * cut, "{sent}");
    assert_eq!(
        std::fs::read(r.stored(KEY2).join("files/disk.img")).unwrap(),
        v2
    );

    let first = std::mem::replace(&mut r._listener, tokio::spawn(async {}));
    let (hook, up) = restart(first);
    let p = Probe::new(r.store("pi1"));
    *p.cut.lock().unwrap() = Some((cut, hook));
    let (p, log) = r.fetch(&pi, p, KEY2).await;
    let (_core, _listener) = up.await.unwrap();
    let (whole, got) = p.got();
    assert_eq!(whole, 0, "{log:?}");
    // The cut block arrives twice, nothing else.
    assert_eq!(got, new + 100, "{log:?}");
    assert_eq!(std::fs::read(pi.file(KEY2)).unwrap(), v2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_killed_fetch_goes_on_from_its_partial_file() {
    let r = rig().await;
    let pi = Arc::new(PiCache::new(&r, "pi"));
    let v2 = image_v2();
    r.publish(KEY, &image_v1()).await;
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY).await;
    r.publish(KEY2, &v2).await;
    let partial = pi.cache.partial(&pi.guard, &id(KEY2)).unwrap();
    std::fs::write(partial.join("files/disk.img"), &v2[..15 * B + 7]).unwrap();
    let (p, _) = r.fetch(&pi, Probe::new(r.store("pi1")), KEY2).await;
    assert_eq!(p.got(), (0, NEW - 5 * B as u64));
    // A leftover that is wrong is fetched again, whole.
    let pi = Arc::new(PiCache::new(&r, "other"));
    let partial = pi.cache.partial(&pi.guard, &id(KEY2)).unwrap();
    std::fs::write(partial.join("files/disk.img"), vec![9u8; 5000]).unwrap();
    r.fetch(&pi, Probe::new(r.store("pi1")), KEY2).await;
    assert_eq!(std::fs::read(pi.file(KEY2)).unwrap(), v2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_delta_endpoints_check_who_asks_and_what_for() {
    use fleet_delta::Range;
    let r = rig().await;
    r.publish(KEY, &image_v1()).await;
    let refused = |e: Result<u64, StoreError>, want: u16| match e {
        Err(StoreError::Status(s, _)) => assert_eq!(s, want),
        other => panic!("{other:?}"),
    };
    let ask = |who: &str, key: &'static str, ranges: Vec<Range>| {
        let s = r.store(who);
        blocking(move || s.get_blocks(&id(key), "disk.img", &ranges, 1 << 40, &mut std::io::sink()))
    };
    let one = |start| vec![Range { start, count: 1 }];
    // Policy 4.3 holds for blocks and indexes too.
    refused(ask("mac", KEY, one(0)).await, 403);
    let s = r.store("mac");
    refused(
        blocking(move || s.get_index(&id(KEY), "disk.img").map(|_| 0)).await,
        403,
    );
    refused(ask("ghost", KEY, one(0)).await, 403);
    refused(ask("pi1", KEY2, one(0)).await, 404);
    refused(ask("pi1", KEY, one(800)).await, 400);
    refused(ask("pi1", KEY, [one(5), one(5)].concat()).await, 400);
    let many = (0..fleet_delta::MAX_REQUEST_RANGES as u32 + 1)
        .flat_map(one)
        .collect();
    refused(ask("pi1", KEY, many).await, 400);
    // No upload without an offer, none to a complete artifact, no nonsense.
    let put = |key: &'static str| {
        let s = r.store("mac");
        blocking(move || {
            s.put_delta(&id(key), "disk.img", &mut &b"x"[..], 1)
                .map(|_| 0)
        })
    };
    refused(put(KEY2).await, 409);
    refused(put(KEY).await, 409);
    let s = r.store("mac");
    refused(
        blocking(move || s.offer(&id(KEY2), "disk.img", b"nonsense").map(|_| 0)).await,
        400,
    );
    for what in ["index", "blocks", "offer", "delta"] {
        let method = match what {
            "index" => "GET",
            "delta" => "PUT",
            _ => "POST",
        };
        let base = format!("/worker/v1/artifacts/{KEY2}/aarch64/-/{what}");
        for bad in ["..%2F..%2Fx", ".hidden", "a%00b", "%2Fabs"] {
            let s = raw(&r.core, method, &format!("{base}/{bad}"), b"").await;
            assert_eq!(s, StatusCode::BAD_REQUEST, "{what} {bad}");
        }
    }
    assert!(!r.stored(KEY2).exists());
}
