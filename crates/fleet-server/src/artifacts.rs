//! The server's artifact store (design 5, 8.2, 10.5) and its HTTP endpoints
//! on the worker listener.
//!
//! Layout under the artifact dir: `<key>/<arch>/<board or "-">/files/<path>`,
//! plus `record.json` and `.complete` once the record has been verified.
//! `index/<path>` keeps the block index of a large file, `offer/<path>` the
//! one of a file that is being uploaded as a delta ([`crate::delta`]).
//!
//! ```text
//! PUT/HEAD/GET /worker/v1/artifacts/{key}/{arch}/{board|-}/files/{path}
//! PUT/GET      /worker/v1/artifacts/{key}/{arch}/{board|-}/record
//! GET          .../{board|-}/index/{path}
//! POST         .../{board|-}/blocks/{path}   .../{board|-}/offer/{path}
//! PUT          .../{board|-}/delta/{path}
//! ```
//!
//! The caller is the machine named by the verified client certificate.
//! Uploads resume with `Content-Range`, downloads with `Range`. Every path
//! component is checked before the filesystem is touched. An image is only
//! ever sent to a machine that receives images (policy 4.3).

use crate::api::ApiFail;
use crate::hub::{Core, Peer};
use anyhow::{Context, Result};
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Extension, Path as AxPath, State};
use axum::http::header::{ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, RANGE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use fleet_proto::{Arch, ArtifactKind, ArtifactRecord, BuildKey, MachineId};
use futures_util::StreamExt;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// Header that says whether the artifact's record has been verified.
pub const COMPLETE_HEADER: &str = "x-fleet-complete";
/// Header with the bytes stored so far (also on HEAD, where some stacks
/// drop `Content-Length`).
pub const SIZE_HEADER: &str = "x-fleet-size";

pub(crate) const CHUNK: usize = 256 * 1024;

/// A build key in a path: lowercase hex, 8 to 64 characters.
pub fn valid_key(key: &str) -> bool {
    (8..=64).contains(&key.len())
        && key
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A board name, or `-` for none.
pub fn valid_board(board: &str) -> bool {
    board == "-"
        || (!board.is_empty()
            && board.len() <= 32
            && board
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
            && !board.starts_with('-'))
}

/// A relative file path inside an artifact: `/`-separated components of
/// letters, digits, `.`, `_`, `+` and `-`; no empty, `.` or `..` component,
/// no leading `/`. A name may start with a dot only in a subdirectory: the
/// image set holds the kernel's `target/kconfig-<arch>/.config`.
pub fn valid_rel_path(path: &str) -> bool {
    if path.is_empty() || path.len() > 512 {
        return false;
    }
    let mut depth = 0;
    for c in path.split('/') {
        depth += 1;
        if c.is_empty()
            || c == "."
            || c == ".."
            || (depth == 1 && c.starts_with('.'))
            || c.len() > 128
            || !c
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-'))
        {
            return false;
        }
    }
    depth <= 16
}

/// A validated artifact address.
#[derive(Clone, Debug)]
pub(crate) struct Addr {
    pub key: BuildKey,
    pub arch: Arch,
    pub board: Option<String>,
}

impl Addr {
    pub fn parse(key: &str, arch: &str, board: &str) -> Result<Self, ApiFail> {
        if !valid_key(key) {
            return Err(ApiFail::usage(
                "the key must be 8 to 64 lowercase hex characters",
            ));
        }
        let arch: Arch = arch.parse().map_err(ApiFail::usage)?;
        if !valid_board(board) {
            return Err(ApiFail::usage(
                "the board must be a short lowercase name or -",
            ));
        }
        Ok(Addr {
            key: BuildKey::new(key),
            arch,
            board: (board != "-").then(|| board.to_string()),
        })
    }

    pub fn board_str(&self) -> &str {
        self.board.as_deref().unwrap_or("-")
    }

    pub fn dir(&self, root: &Path) -> PathBuf {
        root.join(self.key.as_str())
            .join(self.arch.as_str())
            .join(self.board_str())
    }
}

fn refused(message: impl Into<String>) -> ApiFail {
    ApiFail::new(StatusCode::FORBIDDEN, "refused-by-policy", message)
}

pub(crate) fn internal(e: impl std::fmt::Display) -> ApiFail {
    ApiFail::internal(e)
}

/// The sha256 of a file, hex.
pub fn sha256_file(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut f = std::fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(hex::encode(h.finalize()))
}

impl Core {
    /// The configured machine behind a worker connection. With
    /// `--insecure-workers` (loopback only) there is no identity to check.
    pub(crate) fn artifact_peer(&self, peer: &Peer) -> Result<Option<MachineId>, ApiFail> {
        match peer {
            Peer::Insecure => Ok(None),
            Peer::Cert { cn } => {
                let id = MachineId::new(cn.clone());
                if self.cfg.machine(&id).is_none() {
                    return Err(refused(format!("{cn:?} is not a configured machine")));
                }
                Ok(Some(id))
            }
        }
    }

    /// Policy 4.3: moving an image to a host that does not receive images is
    /// an error, not a fallback.
    pub(crate) async fn may_receive(
        &self,
        who: Option<&MachineId>,
        addr: &Addr,
        rel: &str,
    ) -> Result<(), ApiFail> {
        let Some(m) = who else {
            return Ok(());
        };
        if self
            .cfg
            .machine(m)
            .is_some_and(|c| c.policy.receives_images)
        {
            return Ok(());
        }
        let _ = self
            .emit_full(
                "artifact.transfer-refused",
                Some(m),
                None,
                None,
                "server",
                json!({"key": addr.key, "arch": addr.arch, "board": addr.board, "path": rel}),
            )
            .await;
        Err(refused(format!(
            "{m} does not receive images (policy 4.3): it builds what it tests"
        )))
    }

    /// Server artifact store GC (design 10.5): keep main's last N keys,
    /// every key open work references, and what is pinned; evict the rest.
    /// Returns the evicted `(key, arch, board)`.
    pub async fn gc_artifacts(&self) -> Result<Vec<(BuildKey, Arch, Option<String>)>> {
        let mut keep: BTreeSet<BuildKey> = self
            .db
            .main_keys(self.cfg.artifacts.keep_main_keys)
            .await?
            .into_iter()
            .collect();
        keep.extend(self.keys_in_use().await.into_iter().map(|(_, k)| k));
        let root = self.cfg.artifact_dir();
        let mut evicted = Vec::new();
        let all = self.db.artifacts(None, None).await?;
        let mut newest: Vec<_> = all
            .iter()
            .filter(|a| a.view.gc_state != "evicted")
            .collect();
        newest.sort_by_key(|a| std::cmp::Reverse(a.view.created));
        let mut kept: BTreeMap<(Arch, Option<String>), u32> = BTreeMap::new();
        for a in newest {
            let n = kept.entry((a.view.arch, a.view.board.clone())).or_default();
            if *n < self.cfg.artifacts.keep_recent {
                *n += 1;
                keep.insert(a.view.key.clone());
            }
        }
        for a in all {
            if a.view.gc_state != "live" || keep.contains(&a.view.key) {
                continue;
            }
            let addr = Addr {
                key: a.view.key.clone(),
                arch: a.view.arch,
                board: a.view.board.clone(),
            };
            let dir = addr.dir(&root);
            // The directory name comes from validated components only.
            if valid_key(addr.key.as_str())
                && valid_board(addr.board_str())
                && dir.starts_with(&root)
            {
                // A transfer reads from it: the next sweep takes it.
                let Some(going) = self.delta.remove(&dir) else {
                    continue;
                };
                let d = dir.clone();
                tokio::task::spawn_blocking(move || {
                    let _going = going;
                    match std::fs::remove_dir_all(&d) {
                        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
                        _ => Ok(()),
                    }
                })
                .await??;
            }
            self.db
                .set_artifact_gc(
                    &addr.key,
                    Some(addr.arch),
                    Some(a.view.board.as_deref().unwrap_or("")),
                    "evicted",
                )
                .await?;
            self.emit_full(
                "artifact.evicted",
                None,
                None,
                None,
                "server",
                json!({"key": addr.key, "arch": addr.arch, "board": addr.board, "size": a.view.size}),
            )
            .await?;
            evicted.push((addr.key, addr.arch, addr.board));
        }
        Ok(evicted)
    }

    /// Pins or unpins every artifact of a key.
    pub async fn pin_artifact(&self, key: &BuildKey, pin: bool, actor: &str) -> Result<u64> {
        let mut n = 0;
        for a in self.db.artifacts(Some(key.as_str()), None).await? {
            if a.view.key != *key || a.view.gc_state == "evicted" {
                continue;
            }
            n += self
                .db
                .set_artifact_gc(
                    key,
                    Some(a.view.arch),
                    Some(a.view.board.as_deref().unwrap_or("")),
                    if pin { "pinned" } else { "live" },
                )
                .await?;
        }
        if n > 0 {
            self.emit_full(
                if pin {
                    "artifact.pinned"
                } else {
                    "artifact.unpinned"
                },
                None,
                None,
                None,
                actor,
                json!({"key": key}),
            )
            .await?;
        }
        Ok(n)
    }
}

/// The artifact routes of the worker listener. The listener adds the
/// connection's [`Peer`] as a request extension.
pub fn worker_router(core: Arc<Core>) -> Router {
    Router::new()
        .route(
            "/worker/v1/artifacts/{key}/{arch}/{board}/files/{*path}",
            get(get_file).head(head_file).put(put_file),
        )
        .route(
            "/worker/v1/artifacts/{key}/{arch}/{board}/record",
            get(get_record).put(put_record),
        )
        .route(
            "/worker/v1/artifacts/{key}/{arch}/{board}/index/{*path}",
            get(crate::delta::get_index),
        )
        .route(
            "/worker/v1/artifacts/{key}/{arch}/{board}/blocks/{*path}",
            post(crate::delta::post_blocks),
        )
        .route(
            "/worker/v1/artifacts/{key}/{arch}/{board}/offer/{*path}",
            post(crate::delta::post_offer),
        )
        .route(
            "/worker/v1/artifacts/{key}/{arch}/{board}/delta/{*path}",
            put(crate::delta::put_delta),
        )
        .route(
            "/worker/v1/evidence/{task}/{attempt}/{item}",
            put(crate::evidence::put),
        )
        .route("/worker/v1/source/{sha}/pack", get(crate::source::get_pack))
        .fallback(|| async { ApiFail::not_found("no such worker endpoint") })
        .layer(DefaultBodyLimit::disable())
        .with_state(core)
}

pub(crate) fn complete_marker(dir: &Path) -> PathBuf {
    dir.join(".complete")
}

pub(crate) fn file_target(
    core: &Core,
    addr: &Addr,
    rel: &str,
) -> Result<(PathBuf, PathBuf), ApiFail> {
    if !valid_rel_path(rel) {
        return Err(ApiFail::usage(
            "the file path must be relative, without empty, hidden or .. components",
        ));
    }
    let dir = addr.dir(&core.cfg.artifact_dir());
    Ok((dir.join("files").join(rel), dir))
}

fn parse_content_range(v: &str) -> Option<(u64, Option<u64>)> {
    // bytes <start>-<end>/<total or *>
    let rest = v.trim().strip_prefix("bytes ")?;
    let (range, total) = rest.split_once('/')?;
    let (start, _end) = range.split_once('-')?;
    Some((start.trim().parse().ok()?, total.trim().parse().ok()))
}

fn parse_range(v: &str, size: u64) -> Option<(u64, u64)> {
    // bytes=<start>-[<end>]
    let rest = v.trim().strip_prefix("bytes=")?;
    let (start, end) = rest.split_once('-')?;
    let start: u64 = start.trim().parse().ok()?;
    let end: u64 = match end.trim() {
        "" => size.checked_sub(1)?,
        e => e.parse::<u64>().ok()?.min(size.checked_sub(1)?),
    };
    (start <= end).then_some((start, end))
}

/// Refuses an upload while the disk is nearly full.
pub(crate) fn room_for_upload(core: &Core) -> Result<(), ApiFail> {
    match core.uploads_stopped() {
        Some(why) => Err(ApiFail::new(
            StatusCode::INSUFFICIENT_STORAGE,
            "no-space",
            why,
        )),
        None => Ok(()),
    }
}

async fn put_file(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): AxPath<(String, String, String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    core.artifact_peer(&peer)?;
    room_for_upload(&core)?;
    let (path, dir) = file_target(&core, &addr, &rel)?;
    // An interrupted delta may still be putting its last blocks in place.
    drop(core.delta.busy(&dir).await?);
    if tokio::fs::try_exists(complete_marker(&dir))
        .await
        .unwrap_or(false)
    {
        // Verified already: nothing may change under a complete artifact.
        let mut resp = Json(json!({"complete": true})).into_response();
        resp.headers_mut()
            .insert(COMPLETE_HEADER, HeaderValue::from_static("true"));
        return Ok(resp);
    }
    let range = match headers.get(CONTENT_RANGE) {
        Some(v) => Some(
            v.to_str()
                .ok()
                .and_then(parse_content_range)
                .ok_or_else(|| {
                    ApiFail::usage("bad Content-Range; want: bytes <start>-<end>/<total>")
                })?,
        ),
        None => None,
    };
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(internal)?;
    }
    let mut f = tokio::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .open(&path)
        .await
        .map_err(internal)?;
    let have = f.metadata().await.map_err(internal)?.len();
    let start = range.map_or(0, |(s, _)| s);
    if start > have {
        // A hole would hide missing bytes: tell the worker where to resume.
        let mut resp = ApiFail::new(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "conflict",
            format!("the upload has {have} bytes; resume from there"),
        )
        .into_response();
        resp.headers_mut()
            .insert(SIZE_HEADER, HeaderValue::from(have));
        return Ok(resp);
    }
    f.set_len(start).await.map_err(internal)?;
    f.seek(SeekFrom::Start(start)).await.map_err(internal)?;
    // Disk images are mostly holes: a chunk of zeros is not written, the
    // file only gets its length. `size` is where the next byte belongs,
    // `at` where the file cursor is.
    let mut size = start;
    let mut at = start;
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(c) => c,
            Err(e) => {
                // Keep what arrived: the next attempt resumes after it.
                let _ = f.set_len(size).await;
                let _ = f.flush().await;
                let _ = f.sync_data().await;
                return Err(ApiFail::usage(format!("the upload broke off: {e}")));
            }
        };
        if chunk.iter().any(|b| *b != 0) {
            if at != size {
                f.seek(SeekFrom::Start(size)).await.map_err(internal)?;
            }
            f.write_all(&chunk).await.map_err(internal)?;
            at = size + chunk.len() as u64;
        }
        size += chunk.len() as u64;
    }
    f.flush().await.map_err(internal)?;
    f.set_len(size).await.map_err(internal)?;
    f.sync_data().await.map_err(internal)?;
    let total = range.and_then(|(_, t)| t);
    let mut resp = Json(json!({"size": size, "total": total, "complete": false})).into_response();
    resp.headers_mut()
        .insert(SIZE_HEADER, HeaderValue::from(size));
    Ok(resp)
}

async fn head_file(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): AxPath<(String, String, String, String)>,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    core.artifact_peer(&peer)?;
    let (path, dir) = file_target(&core, &addr, &rel)?;
    let meta = tokio::fs::metadata(&path)
        .await
        .map_err(|_| ApiFail::not_found("no such artifact file"))?;
    let complete = tokio::fs::try_exists(complete_marker(&dir))
        .await
        .unwrap_or(false);
    let mut resp = StatusCode::OK.into_response();
    let h = resp.headers_mut();
    h.insert(CONTENT_LENGTH, HeaderValue::from(meta.len()));
    h.insert(SIZE_HEADER, HeaderValue::from(meta.len()));
    h.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(
        COMPLETE_HEADER,
        HeaderValue::from_static(if complete { "true" } else { "false" }),
    );
    Ok(resp)
}

async fn get_file(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): AxPath<(String, String, String, String)>,
    headers: HeaderMap,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    let who = core.artifact_peer(&peer)?;
    core.may_receive(who.as_ref(), &addr, &rel).await?;
    let (path, dir) = file_target(&core, &addr, &rel)?;
    if !tokio::fs::try_exists(complete_marker(&dir))
        .await
        .unwrap_or(false)
    {
        return Err(ApiFail::not_found(
            "the artifact is not complete in the store",
        ));
    }
    let mut f = tokio::fs::File::open(&path)
        .await
        .map_err(|_| ApiFail::not_found("no such artifact file"))?;
    let size = f.metadata().await.map_err(internal)?.len();
    let range = match headers.get(RANGE).and_then(|v| v.to_str().ok()) {
        None => None,
        Some(v) => match parse_range(v, size) {
            Some(r) => Some(r),
            None => {
                let mut resp = ApiFail::new(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "usage",
                    format!("bad Range for a file of {size} bytes"),
                )
                .into_response();
                if let Ok(v) = HeaderValue::from_str(&format!("bytes */{size}")) {
                    resp.headers_mut().insert(CONTENT_RANGE, v);
                }
                return Ok(resp);
            }
        },
    };
    let (start, end) = range.unwrap_or((0, size.saturating_sub(1)));
    let len = if size == 0 { 0 } else { end - start + 1 };
    f.seek(SeekFrom::Start(start)).await.map_err(internal)?;
    let _ = core
        .db
        .touch_artifact(
            &addr.key,
            addr.arch,
            addr.board.as_deref().unwrap_or(""),
            core.now(),
        )
        .await;
    let stream = futures_util::stream::unfold((f, len), |(mut f, left)| async move {
        if left == 0 {
            return None;
        }
        let mut buf = vec![0u8; CHUNK.min(left as usize)];
        match f.read(&mut buf).await {
            Ok(0) => Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "the file shrank",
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
    let mut resp = Response::new(Body::from_stream(stream));
    *resp.status_mut() = if range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let h = resp.headers_mut();
    h.insert(CONTENT_LENGTH, HeaderValue::from(len));
    h.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if range.is_some() {
        if let Ok(v) = HeaderValue::from_str(&format!("bytes {start}-{end}/{size}")) {
            h.insert(CONTENT_RANGE, v);
        }
    }
    Ok(resp)
}

async fn put_record(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board)): AxPath<(String, String, String)>,
    Json(rec): Json<ArtifactRecord>,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    let who = core.artifact_peer(&peer)?;
    if rec.key != addr.key || rec.arch != addr.arch || rec.board != addr.board {
        return Err(ApiFail::usage(
            "the record does not describe the artifact of this URL",
        ));
    }
    if let Some(m) = &who {
        if &rec.built_on != m {
            return Err(refused(format!(
                "the record says built_on {}, but the certificate is {m}'s",
                rec.built_on
            )));
        }
    }
    if rec.files.is_empty() {
        return Err(ApiFail::usage("a record without files describes nothing"));
    }
    for f in &rec.files {
        if !valid_rel_path(&f.path) {
            return Err(ApiFail::usage(format!(
                "file path {:?} is not acceptable",
                f.path
            )));
        }
    }
    let dir = addr.dir(&core.cfg.artifact_dir());
    let busy = core.delta.busy(&dir).await?;
    let (check, state, at) = (rec.clone(), core.clone(), dir.clone());
    // Sizes and digests of what is on disk, before anything is called complete.
    let problems = tokio::task::spawn_blocking(move || -> Vec<String> {
        let mut bad = Vec::new();
        for f in &check.files {
            let p = at.join("files").join(&f.path);
            match std::fs::metadata(&p) {
                Err(_) => bad.push(format!("{}: missing", f.path)),
                Ok(m) if m.len() != f.size => bad.push(format!(
                    "{}: {} bytes stored, {} in the record",
                    f.path,
                    m.len(),
                    f.size
                )),
                Ok(_) => match state.delta.check_file(&at, &f.path, f.size, &f.sha256) {
                    Ok(true) => {}
                    Ok(false) => bad.push(format!("{}: sha256 differs", f.path)),
                    Err(e) => bad.push(format!("{}: {e}", f.path)),
                },
            }
        }
        bad
    })
    .await
    .map_err(internal)?;
    if !problems.is_empty() {
        return Err(ApiFail::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "conflict",
            format!(
                "the stored files do not match the record: {}",
                problems.join("; ")
            ),
        ));
    }
    let text = serde_json::to_vec_pretty(&rec).map_err(internal)?;
    tokio::fs::write(dir.join("record.json"), text)
        .await
        .map_err(internal)?;
    tokio::fs::write(complete_marker(&dir), b"")
        .await
        .map_err(internal)?;
    core.delta.uploaded(&dir);
    drop(busy);
    let now = core.now();
    core.db.save_artifact(&rec, now).await.map_err(internal)?;
    core.emit_full(
        "artifact.stored",
        who.as_ref(),
        None,
        None,
        &who.as_ref()
            .map_or("worker".to_string(), |m| format!("worker:{m}")),
        json!({"key": rec.key, "arch": rec.arch, "board": rec.board, "kind": rec.kind,
               "files": rec.files.len(), "size": rec.files.iter().map(|f| f.size).sum::<u64>()}),
    )
    .await
    .map_err(internal)?;
    let mut resp = Json(json!({"complete": true})).into_response();
    resp.headers_mut()
        .insert(COMPLETE_HEADER, HeaderValue::from_static("true"));
    Ok(resp)
}

async fn get_record(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board)): AxPath<(String, String, String)>,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    core.artifact_peer(&peer)?;
    let dir = addr.dir(&core.cfg.artifact_dir());
    if !tokio::fs::try_exists(complete_marker(&dir))
        .await
        .unwrap_or(false)
    {
        return Err(ApiFail::not_found(
            "the artifact is not complete in the store",
        ));
    }
    let text = tokio::fs::read(dir.join("record.json"))
        .await
        .map_err(|_| ApiFail::not_found("the artifact has no record"))?;
    let rec: ArtifactRecord = serde_json::from_slice(&text).map_err(internal)?;
    let _ = ArtifactKind::ImageSet;
    Ok(Json(rec).into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_components_are_strict() {
        for ok in [
            "target/kconfig-aarch64/.config",
            "a/.b",
            "disk.img",
            "boot/kernel",
            "a/b/c.d-e_f+g",
            "x.files",
        ] {
            assert!(valid_rel_path(ok), "{ok}");
        }
        for bad in [
            ".complete",
            ".hidden/x",
            "a/../b",
            "a/./b",
            "",
            "/abs",
            "a//b",
            "../x",
            "a/../b",
            "a/./b",
            ".",
            "..",
            ".hidden",
            "a\\b",
            "a b",
            "a\0b",
            "a/",
            "é",
        ] {
            assert!(!valid_rel_path(bad), "{bad:?}");
        }
        assert!(!valid_rel_path(
            &"a/".repeat(17).trim_end_matches('/').to_string()
        ));
        assert!(valid_key("0123456789abcdef"));
        for bad in [
            "",
            "short",
            "ABCDEF0123",
            "../../etc",
            "0123456g",
            "01234567/",
        ] {
            assert!(!valid_key(bad), "{bad:?}");
        }
        assert!(valid_board("-") && valid_board("rpi5"));
        for bad in ["", "..", "a/b", "RPI", "-x", "a.b"] {
            assert!(!valid_board(bad), "{bad:?}");
        }
    }

    #[test]
    fn ranges() {
        assert_eq!(
            parse_content_range("bytes 10-19/100"),
            Some((10, Some(100)))
        );
        assert_eq!(parse_content_range("bytes 0-9/*"), Some((0, None)));
        assert_eq!(parse_content_range("10-19"), None);
        assert_eq!(parse_range("bytes=5-", 10), Some((5, 9)));
        assert_eq!(parse_range("bytes=0-3", 10), Some((0, 3)));
        assert_eq!(parse_range("bytes=0-99", 10), Some((0, 9)));
        assert_eq!(parse_range("bytes=10-", 10), None);
        assert_eq!(parse_range("bytes=-5", 10), None);
    }
}
