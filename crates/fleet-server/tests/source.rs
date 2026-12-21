//! The source endpoint over the real worker listener (mutual TLS on
//! loopback), driven by the worker's own client: a commit travels as a git
//! pack and lands in an empty mirror; a second ask sends only what is new.

mod common;

use common::fleet::*;
use common::*;
use fleet_server::ca;
use fleet_server::config::TlsConfig;
use fleet_server::net::{mtls_server_config, serve_workers, WorkerSecurity};
use fleet_server::{Core, ManualClock};
use fleet_worker::store::{HttpStore, HttpStoreCfg, StoreError};
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@localhost")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@localhost")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn index(mirror: &Path, pack: &[u8]) {
    use std::io::Write;
    let mut c = Command::new("git")
        .arg("-C")
        .arg(mirror)
        .args(["index-pack", "--stdin", "--fix-thin"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    c.stdin.take().unwrap().write_all(pack).unwrap();
    assert!(c.wait().unwrap().success());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_travels_to_an_empty_mirror_and_then_incrementally() {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    std::fs::create_dir_all(&src).unwrap();
    git(&src, &["init", "-q"]);
    // Bytes that do not compress, so the two packs differ in size.
    let mut x = 0x2545_f491_4f6c_dd1du64;
    let noise: Vec<u8> = (0..200_000)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect();
    std::fs::write(src.join("a"), &noise).unwrap();
    git(&src, &["add", "a"]);
    git(&src, &["commit", "-q", "-m", "one"]);
    let one = git(&src, &["rev-parse", "HEAD"]);
    std::fs::write(src.join("b"), b"small").unwrap();
    git(&src, &["add", "b"]);
    git(&src, &["commit", "-q", "-m", "two"]);
    let two = git(&src, &["rev-parse", "HEAD"]);

    let ca_dir = tmp.path().join("ca");
    let ca_files = ca::init(&ca_dir).unwrap();
    let issued = tmp.path().join("issued");
    let server = ca::issue_server(&ca_dir, &issued, &["127.0.0.1".to_string()], 30, false).unwrap();
    let mut cfg = fleet_config(tmp.path());
    cfg.source_git_dir = Some(src.join(".git"));
    let core = Core::open(cfg, Arc::new(ManualClock::new(T0)))
        .await
        .unwrap();
    let tls = TlsConfig {
        ca_cert: ca_files.cert.clone(),
        server_cert: server.cert.clone(),
        server_key: server.key.clone(),
    };
    let security = WorkerSecurity::Mtls(mtls_server_config(&tls).unwrap());
    let (addr, _listener) = serve_workers(core.clone(), "127.0.0.1:0".parse().unwrap(), security)
        .await
        .unwrap();
    let client = |machine: &str| {
        let c = ca::issue_client(&ca_dir, &issued, machine, 30, true).unwrap();
        Arc::new(
            HttpStore::new(&HttpStoreCfg {
                base: format!("https://127.0.0.1:{}", addr.port()),
                ca: Some(ca_files.cert.clone()),
                cert: Some(c.cert),
                key: Some(c.key),
            })
            .unwrap(),
        )
    };
    let pi = client("pi1");

    let mirror = tmp.path().join("mirror");
    git(
        tmp.path(),
        &["init", "-q", "--bare", mirror.to_str().unwrap()],
    );
    let (p, sha) = (pi.clone(), one.clone());
    let full = tokio::task::spawn_blocking(move || {
        let mut v = Vec::new();
        p.get_source_pack(&sha, &[], &mut v).map(|_| v)
    })
    .await
    .unwrap()
    .unwrap();
    index(&mirror, &full);
    git(&mirror, &["cat-file", "-e", &format!("{one}^{{commit}}")]);
    assert_eq!(
        git(&mirror, &["cat-file", "-s", &format!("{one}:a")]),
        "200000"
    );

    // The next commit, with the first as a `have`, and a have the server
    // does not know: a small pack that completes the mirror.
    let (p, sha, have) = (pi.clone(), two.clone(), one.clone());
    let inc = tokio::task::spawn_blocking(move || {
        let mut v = Vec::new();
        p.get_source_pack(&sha, &[have, "f".repeat(40)], &mut v)
            .map(|_| v)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        inc.len() < full.len() / 2,
        "{} vs {}",
        inc.len(),
        full.len()
    );
    index(&mirror, &inc);
    assert_eq!(
        git(&mirror, &["cat-file", "-p", &format!("{two}:b")]),
        "small"
    );

    // Unknown commits and malformed names are refused; so is a stranger.
    let p = pi.clone();
    let e = tokio::task::spawn_blocking(move || {
        p.get_source_pack(&"0".repeat(40), &[], &mut Vec::new())
    })
    .await
    .unwrap();
    assert!(matches!(e, Err(StoreError::Status(404, _))), "{e:?}");
    let p = pi.clone();
    let e = tokio::task::spawn_blocking(move || p.get_source_pack("HEAD", &[], &mut Vec::new()))
        .await
        .unwrap();
    assert!(matches!(e, Err(StoreError::Status(400, _))), "{e:?}");
    let stranger = client("nobody");
    let sha = one.clone();
    let e =
        tokio::task::spawn_blocking(move || stranger.get_source_pack(&sha, &[], &mut Vec::new()))
            .await
            .unwrap();
    assert!(matches!(e, Err(StoreError::Status(403, _))), "{e:?}");
}
