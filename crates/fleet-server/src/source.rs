//! Source transport for workers (design 5, 10.3): a worker whose local
//! mirror lacks a commit asks the server for it.
//!
//! ```text
//! GET /worker/v1/source/{sha}/pack?have=<sha>,<sha>,...
//! ```
//!
//! The answer is a git pack with every object of `sha` that the commits
//! named in `have` do not reach. The worker indexes it into its own mirror.
//! Workers dial the server and nothing else, so this is the only way source
//! reaches a machine: no ssh, no push, no shared filesystem. The server
//! runs `git pack-objects` in the configured git dir, read-only.

use crate::api::ApiFail;
use crate::hub::{Core, Peer};
use axum::body::Body;
use axum::extract::{Extension, Path as AxPath, Query, State};
use axum::http::header::CONTENT_LENGTH;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

/// At most this many `have` commits are looked at.
const MAX_HAVES: usize = 64;

pub fn full_sha(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(serde::Deserialize)]
pub struct PackQuery {
    #[serde(default)]
    have: String,
}

async fn has_commit(git_dir: &Path, sha: &str) -> bool {
    tokio::process::Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["cat-file", "-e", &format!("{sha}^{{commit}}")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .map(|s| s.success())
        .unwrap_or(false)
}

/// Writes the pack of `sha` minus `haves` into `out`. The caller has
/// checked that every name is a full sha that exists in `git_dir`.
pub async fn write_pack(
    git_dir: &Path,
    sha: &str,
    haves: &[String],
    out: &Path,
) -> anyhow::Result<()> {
    let file = std::fs::File::create(out)?;
    let mut child = tokio::process::Command::new("git")
        .arg("--git-dir")
        .arg(git_dir)
        .args(["pack-objects", "--revs", "--stdout", "-q"])
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::piped())
        .stdout(file)
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let mut input = format!("{sha}\n");
    for h in haves {
        input.push_str(&format!("^{h}\n"));
    }
    let mut stdin = child.stdin.take().expect("piped stdin");
    stdin.write_all(input.as_bytes()).await?;
    drop(stdin);
    let st = child.wait().await?;
    anyhow::ensure!(st.success(), "git pack-objects failed ({st})");
    Ok(())
}

pub async fn get_pack(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath(sha): AxPath<String>,
    Query(q): Query<PackQuery>,
) -> Result<Response, ApiFail> {
    // Only a configured machine (or the loopback test listener) asks.
    if let Peer::Cert { cn } = &peer {
        if core
            .cfg
            .machine(&fleet_proto::MachineId::new(cn.clone()))
            .is_none()
        {
            return Err(ApiFail::new(
                StatusCode::FORBIDDEN,
                "refused",
                format!("{cn:?} is not a configured machine"),
            ));
        }
    }
    if !full_sha(&sha) {
        return Err(ApiFail::usage("the commit must be a full lowercase sha"));
    }
    let Some(git_dir) = core.cfg.source_git_dir() else {
        return Err(ApiFail::not_found(
            "this server has no source git dir configured",
        ));
    };
    if !has_commit(&git_dir, &sha).await {
        return Err(ApiFail::not_found("no such commit in the server's git dir"));
    }
    let mut haves = Vec::new();
    for h in q.have.split(',').filter(|h| !h.is_empty()).take(MAX_HAVES) {
        // A commit the server does not know cannot shrink the pack.
        if full_sha(h) && h != sha && has_commit(&git_dir, h).await {
            haves.push(h.to_string());
        }
    }
    let dir = core.cfg.state_dir().join("tmp");
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(ApiFail::internal)?;
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp = dir.join(format!(
        "source-{}-{}.pack",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let made = write_pack(&git_dir, &sha, &haves, &tmp).await;
    let opened = match made {
        Ok(()) => tokio::fs::File::open(&tmp).await.map_err(ApiFail::internal),
        Err(e) => Err(ApiFail::internal(e)),
    };
    // The open handle keeps the data; the name goes away now.
    let _ = tokio::fs::remove_file(&tmp).await;
    let f = opened?;
    let size = f.metadata().await.map_err(ApiFail::internal)?.len();
    let stream = futures_util::stream::unfold((f, size), |(mut f, left)| async move {
        use tokio::io::AsyncReadExt;
        if left == 0 {
            return None;
        }
        let mut buf = vec![0u8; (256 * 1024).min(left as usize)];
        match f.read(&mut buf).await {
            Ok(0) => Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the pack shrank",
                )),
                (f, 0),
            )),
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(axum::body::Bytes::from(buf)), (f, left - n as u64)))
            }
            Err(e) => Some((Err(e), (f, 0))),
        }
    });
    let mut resp = Body::from_stream(stream).into_response();
    resp.headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from(size));
    Ok(resp)
}
