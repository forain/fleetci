//! Delta transfers of the artifact store: only the blocks the other side
//! lacks travel, and what the store already holds is shared or copied from
//! an older artifact (see the `fleet-delta` crate for the formats).
//!
//! ```text
//! GET  .../index/{path}    block index of a file of a complete artifact
//! POST .../blocks/{path}   range list -> the bytes of those blocks
//! POST .../offer/{path}    index of a file to upload -> what lacks
//! PUT  .../delta/{path}    framed blocks; the store builds the file
//! ```
//!
//! An upload is built strictly from front to back, so the stored length is
//! its progress, as with a whole upload: after a broken connection or a
//! restart the worker offers again and gets what lacks from there on. The
//! index of an offer is kept beside the files until the record is accepted.

use crate::api::ApiFail;
use crate::artifacts::{complete_marker, file_target, internal, sha256_file, Addr, CHUNK};
use crate::hub::{Core, Peer};
use axum::body::{Body, Bytes};
use axum::extract::{Extension, Path as AxPath, State};
use axum::http::header::CONTENT_LENGTH;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use fleet_delta::{
    check_ranges, decode_ranges, hash_file, load_index, range_bytes, save_index, summary,
    total_bytes, AsmError, Assembler, FrameSink, Index, Offer, Plan, PlanBuilder, Stats, BLOCK,
    MAX_INDEX_BYTES, MAX_REQUEST_BYTES, MAX_REQUEST_RANGES, MIN_LEN,
};
use fleet_proto::ArtifactRecord;
use futures_util::StreamExt;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::OwnedMutexGuard;

/// No more old artifacts than this are looked at for one file.
const MAX_BASES: usize = 4;
/// A sender that is silent for this long is gone.
const IDLE: Duration = Duration::from_secs(60);
/// How long a request waits for another one on the same artifact: longer
/// than a dead sender holds it.
const BUSY_WAIT: Duration = Duration::from_secs(90);

/// Identity of a file's content as far as the filesystem knows it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Stamp(u64, u64, i64, i64, i64, i64);

fn stamp(p: &Path) -> std::io::Result<Stamp> {
    let m = std::fs::metadata(p)?;
    Ok(Stamp(
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec(),
    ))
}

#[derive(Default)]
struct Pins {
    /// Artifact directories transfers read from.
    held: HashMap<PathBuf, usize>,
    /// Directories the GC is deleting.
    going: HashSet<PathBuf>,
}

#[derive(Default)]
pub struct DeltaState {
    pins: Arc<Mutex<Pins>>,
    /// One writer per artifact directory.
    busy: Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
    /// A missing index is computed once, not once per asking worker.
    indexing: tokio::sync::Mutex<()>,
    /// Files whose sha256 was computed right after they were built: the
    /// record check need not read them again.
    verified: Mutex<HashMap<PathBuf, (Stamp, String)>>,
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Keeps an artifact from the GC.
pub struct Pin(Arc<Mutex<Pins>>, PathBuf);
impl Drop for Pin {
    fn drop(&mut self) {
        let mut p = locked(&self.0);
        if let Some(n) = p.held.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                p.held.remove(&self.1);
            }
        }
    }
}

/// Keeps transfers off an artifact that is being deleted.
pub struct Going(Arc<Mutex<Pins>>, PathBuf);
impl Drop for Going {
    fn drop(&mut self) {
        locked(&self.0).going.remove(&self.1);
    }
}

impl DeltaState {
    fn pin(&self, dir: &Path) -> Option<Pin> {
        let mut p = locked(&self.pins);
        if p.going.contains(dir) {
            return None;
        }
        *p.held.entry(dir.to_path_buf()).or_default() += 1;
        Some(Pin(self.pins.clone(), dir.to_path_buf()))
    }

    /// `None` while a transfer reads from `dir`.
    pub(crate) fn remove(&self, dir: &Path) -> Option<Going> {
        let mut p = locked(&self.pins);
        if p.held.contains_key(dir) || !p.going.insert(dir.to_path_buf()) {
            return None;
        }
        Some(Going(self.pins.clone(), dir.to_path_buf()))
    }

    /// The right to change the files of an artifact.
    pub(crate) async fn busy(&self, dir: &Path) -> Result<OwnedMutexGuard<()>, ApiFail> {
        let lock = {
            let mut b = locked(&self.busy);
            b.retain(|_, l| Arc::strong_count(l) > 1);
            b.entry(dir.to_path_buf()).or_default().clone()
        };
        tokio::time::timeout(BUSY_WAIT, lock.lock_owned())
            .await
            .map_err(|_| conflict("another upload of this artifact is still running"))
    }

    /// Whether a stored file is the recorded one. Gives a large file its
    /// index in the same read. A file that was built from offered blocks
    /// and is wrong is deleted, so that the worker can send it whole.
    pub(crate) fn check_file(
        &self,
        dir: &Path,
        rel: &str,
        size: u64,
        sha256: &str,
    ) -> anyhow::Result<bool> {
        let file = dir.join("files").join(rel);
        let known = locked(&self.verified).get(&file).cloned();
        let sha = match known {
            Some((s, sha)) if s == stamp(&file)? => sha,
            _ if size < MIN_LEN => sha256_file(&file)?,
            _ => {
                let h = hash_file(&file)?;
                if h.index.is_of(size, sha256) {
                    // Only a help for later transfers.
                    if let Err(e) = save_index(&dir.join("index").join(rel), &h.index) {
                        tracing::warn!("block index not stored: {e}");
                    }
                }
                h.sha256
            }
        };
        let ok = sha.eq_ignore_ascii_case(sha256);
        let offer = dir.join("offer").join(rel);
        if !ok && offer.exists() {
            std::fs::remove_file(&file)?;
            let _ = std::fs::remove_file(&offer);
        }
        Ok(ok)
    }

    /// The artifact is complete: forget what only the upload needed.
    pub(crate) fn uploaded(&self, dir: &Path) {
        locked(&self.verified).retain(|p, _| !p.starts_with(dir));
        let _ = std::fs::remove_dir_all(dir.join("offer"));
    }
}

fn conflict(message: impl Into<String>) -> ApiFail {
    ApiFail::new(StatusCode::CONFLICT, "conflict", message)
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Result<T, ApiFail> {
    tokio::task::spawn_blocking(f).await.map_err(internal)
}

async fn is_complete(dir: &Path) -> bool {
    tokio::fs::try_exists(complete_marker(dir))
        .await
        .unwrap_or(false)
}

async fn read_body(body: Body, limit: u64) -> Result<Bytes, ApiFail> {
    axum::body::to_bytes(body, limit as usize)
        .await
        .map_err(|e| ApiFail::usage(format!("reading the request: {e}")))
}

fn binary(data: Vec<u8>) -> Response {
    Response::new(Body::from(data))
}

/// A file of a complete artifact, as its record describes it.
struct Stored {
    path: PathBuf,
    index: PathBuf,
    size: u64,
    sha256: String,
    _pin: Pin,
}

fn stored(core: &Core, dir: &Path, rel: &str) -> Option<Stored> {
    let pin = core.delta.pin(dir)?;
    if !complete_marker(dir).exists() {
        return None;
    }
    let rec: ArtifactRecord =
        serde_json::from_slice(&std::fs::read(dir.join("record.json")).ok()?).ok()?;
    let f = rec.files.into_iter().find(|f| f.path == rel)?;
    Some(Stored {
        path: dir.join("files").join(rel),
        index: dir.join("index").join(rel),
        size: f.size,
        sha256: f.sha256,
        _pin: pin,
    })
}

/// Reads the file for its index. `None` when it is not what its record says.
fn make_index(s: &Stored) -> Option<Index> {
    let h = hash_file(&s.path).ok()?;
    if !h.index.is_of(s.size, &s.sha256) {
        tracing::warn!(file = %s.path.display(), "a stored file differs from its record");
        return None;
    }
    if let Err(e) = save_index(&s.index, &h.index) {
        tracing::warn!("block index not stored: {e}");
    }
    Some(h.index)
}

type FilePath = AxPath<(String, String, String, String)>;

pub(crate) async fn get_index(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): FilePath,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    let who = core.artifact_peer(&peer)?;
    core.may_receive(who.as_ref(), &addr, &rel).await?;
    let (_, dir) = file_target(&core, &addr, &rel)?;
    let s = Arc::new(
        stored(&core, &dir, &rel).ok_or_else(|| ApiFail::not_found("no such artifact file"))?,
    );
    let load = |s: Arc<Stored>| blocking(move || load_index(&s.index, s.size, &s.sha256));
    let mut index = load(s.clone()).await?;
    if index.is_none() {
        let _one = core.delta.indexing.lock().await;
        index = load(s.clone()).await?;
        if index.is_none() {
            index = blocking(move || make_index(&s)).await?;
        }
    }
    let _ = core
        .db
        .touch_artifact(
            &addr.key,
            addr.arch,
            addr.board.as_deref().unwrap_or(""),
            core.now(),
        )
        .await;
    match index {
        Some(i) => Ok(binary(i.encode())),
        None => Err(conflict("the stored file differs from its record")),
    }
}

pub(crate) async fn post_blocks(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): FilePath,
    body: Body,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    let who = core.artifact_peer(&peer)?;
    core.may_receive(who.as_ref(), &addr, &rel).await?;
    let (path, dir) = file_target(&core, &addr, &rel)?;
    let body = read_body(body, 4 + 8 * MAX_REQUEST_RANGES as u64).await?;
    let ranges = decode_ranges(&body).map_err(ApiFail::usage)?;
    if !is_complete(&dir).await {
        return Err(ApiFail::not_found(
            "the artifact is not complete in the store",
        ));
    }
    let (file, len) = blocking(move || {
        let f = File::open(path)?;
        let len = f.metadata()?.len();
        std::io::Result::Ok((Arc::new(f), len))
    })
    .await?
    .map_err(|_| ApiFail::not_found("no such artifact file"))?;
    check_ranges(&ranges, len).map_err(ApiFail::usage)?;
    let total = total_bytes(&ranges, len);
    if total > MAX_REQUEST_BYTES {
        return Err(ApiFail::usage(format!(
            "one request gets at most {MAX_REQUEST_BYTES} bytes"
        )));
    }
    // Position: range number and the bytes of it already sent. No thread
    // waits for a slow receiver: each piece is one short blocking read.
    let stream = futures_util::stream::unfold(Some((ranges, 0usize, 0u64)), move |state| {
        let file = file.clone();
        async move {
            let (ranges, mut i, mut off) = state?;
            if i == ranges.len() {
                return None;
            }
            let read = tokio::task::spawn_blocking(move || {
                let mut buf = Vec::with_capacity(CHUNK);
                while buf.len() < CHUNK && i < ranges.len() {
                    let left = range_bytes(&ranges[i], len) - off;
                    let n = left.min((CHUNK - buf.len()) as u64) as usize;
                    let old = buf.len();
                    buf.resize(old + n, 0);
                    let at = ranges[i].start as u64 * BLOCK + off;
                    file.read_exact_at(&mut buf[old..], at)?;
                    off += n as u64;
                    if off == range_bytes(&ranges[i], len) {
                        i += 1;
                        off = 0;
                    }
                }
                std::io::Result::Ok((Bytes::from(buf), (ranges, i, off)))
            })
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e)));
            Some(match read {
                Ok((b, next)) => (Ok(b), Some(next)),
                Err(e) => (Err(e), None),
            })
        }
    });
    let mut resp = Response::new(Body::from_stream(stream));
    resp.headers_mut()
        .insert(CONTENT_LENGTH, HeaderValue::from(total));
    Ok(resp)
}

/// The same file in the newest complete artifacts of the arch and board.
async fn bases(core: &Arc<Core>, addr: &Addr, rel: &str) -> Result<Vec<Stored>, ApiFail> {
    let mut views: Vec<_> = core
        .db
        .artifacts(None, None)
        .await
        .map_err(internal)?
        .into_iter()
        .map(|a| a.view)
        .filter(|v| {
            v.arch == addr.arch
                && v.board == addr.board
                && v.key != addr.key
                && v.gc_state != "evicted"
        })
        .collect();
    views.sort_by_key(|v| std::cmp::Reverse(v.created));
    let root = core.cfg.artifact_dir();
    let mut out = Vec::new();
    for v in views {
        // The directory name comes from validated components only.
        let Ok(a) = Addr::parse(v.key.as_str(), v.arch.as_str(), addr.board_str()) else {
            continue;
        };
        if let Some(s) = stored(core, &a.dir(&root), rel).filter(|s| s.size >= MIN_LEN) {
            out.push(s);
            if out.len() == MAX_BASES {
                break;
            }
        }
    }
    Ok(out)
}

struct Planned {
    plan: Plan,
    files: Vec<File>,
    /// Bases that give blocks.
    used: Vec<Stored>,
}

/// Only the newest base is worth a full read when it has no index yet.
fn make_plan(want: &Index, bases: Vec<Stored>) -> Planned {
    let mut b = PlanBuilder::new(want);
    let (mut files, mut used) = (Vec::new(), Vec::new());
    for (n, s) in bases.into_iter().enumerate() {
        if !b.is_open() {
            break;
        }
        let index = match load_index(&s.index, s.size, &s.sha256) {
            None if n == 0 => make_index(&s),
            i => i,
        };
        let (Some(index), Ok(file)) = (index, File::open(&s.path)) else {
            continue;
        };
        files.push(file);
        if b.add_base(&index) > 0 {
            used.push(s);
        }
    }
    Planned {
        plan: b.finish(),
        files,
        used,
    }
}

pub(crate) async fn post_offer(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): FilePath,
    body: Body,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    core.artifact_peer(&peer)?;
    let (path, dir) = file_target(&core, &addr, &rel)?;
    let body = read_body(body, MAX_INDEX_BYTES).await?;
    let want = blocking(move || Index::decode(&body))
        .await?
        .map_err(ApiFail::usage)?;
    if want.file_len() < MIN_LEN {
        return Err(ApiFail::usage("a file this small is sent whole"));
    }
    let busy = core.delta.busy(&dir).await?;
    if is_complete(&dir).await {
        return Err(conflict("the artifact is complete already"));
    }
    let bases = bases(&core, &addr, &rel).await?;
    let offer = blocking(move || {
        let _busy = busy;
        let have = std::fs::metadata(&path).map_or(0, |m| m.len());
        if have > want.file_len() {
            return Err(conflict(format!("the store holds {have} bytes already")));
        }
        let p = make_plan(&want, bases);
        let from = have / BLOCK;
        if !p.files.is_empty() {
            save_index(&dir.join("offer").join(&rel), &want).map_err(internal)?;
        }
        Ok(Offer {
            base: !p.files.is_empty(),
            from: from * BLOCK,
            missing: p.plan.missing(from as u32),
        })
    })
    .await??;
    Ok(binary(offer.encode()))
}

/// What the sender's connection gives the building thread. The channel
/// closing without an `End` means that the connection broke.
enum Piece {
    Data(Bytes),
    End,
}

/// Runs in a blocking thread; the guards it holds end with it, also when
/// the request is long gone.
struct Build {
    core: Arc<Core>,
    _busy: OwnedMutexGuard<()>,
    dir: PathBuf,
    rel: String,
    path: PathBuf,
    want: Index,
    bases: Vec<Stored>,
}

impl Build {
    fn run(self, mut rx: tokio::sync::mpsc::Receiver<Piece>) -> Result<Stats, ApiFail> {
        if let Some(p) = self.path.parent() {
            std::fs::create_dir_all(p).map_err(internal)?;
        }
        let out = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&self.path)
            .map_err(internal)?;
        let Planned { plan, files, used } = make_plan(&self.want, self.bases);
        let mut asm = Assembler::new(out, plan, files).map_err(internal)?;
        let mut sink = FrameSink::frames(&mut asm);
        let ended = loop {
            match rx.blocking_recv() {
                Some(Piece::Data(b)) => {
                    if sink.write_all(&b).is_err() {
                        break false;
                    }
                }
                Some(Piece::End) => break true,
                None => break false,
            }
        };
        let mut error = sink.error.take();
        if ended {
            error = asm.finish().err();
        }
        let stats = asm.stats;
        // Before it serves again, a doubtful base is read and compared with
        // its record.
        let distrust = || {
            for b in &used {
                let _ = std::fs::remove_file(&b.index);
            }
        };
        if !ended || error.is_some() {
            asm.park().map_err(internal)?;
            return Err(match error {
                None => ApiFail::usage("the upload broke off"),
                Some(AsmError::Out(e)) => internal(e),
                Some(e) => {
                    if matches!(e, AsmError::Base(_)) {
                        distrust();
                    }
                    conflict(format!("{e}; offer the file again"))
                }
            });
        }
        drop(asm);
        let before = stamp(&self.path).map_err(internal)?;
        let h = hash_file(&self.path).map_err(internal)?;
        if !h.index.is_of(self.want.file_len(), &self.want.sha256_hex()) {
            distrust();
            std::fs::remove_file(&self.path).map_err(internal)?;
            let _ = std::fs::remove_file(self.dir.join("offer").join(&self.rel));
            return Err(ApiFail::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "conflict",
                "the file built from these blocks has another sha256",
            ));
        }
        save_index(&self.dir.join("index").join(&self.rel), &h.index).map_err(internal)?;
        locked(&self.core.delta.verified).insert(self.path, (before, h.sha256));
        Ok(stats)
    }
}

pub(crate) async fn put_delta(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((key, arch, board, rel)): FilePath,
    body: Body,
) -> Result<Response, ApiFail> {
    let addr = Addr::parse(&key, &arch, &board)?;
    let who = core.artifact_peer(&peer)?;
    crate::artifacts::room_for_upload(&core)?;
    let (path, dir) = file_target(&core, &addr, &rel)?;
    let started = std::time::Instant::now();
    let busy = core.delta.busy(&dir).await?;
    if is_complete(&dir).await {
        return Err(conflict("the artifact is complete already"));
    }
    let offer = dir.join("offer").join(&rel);
    let want = blocking(move || {
        let b = std::fs::read(offer).ok()?;
        Index::decode(&b).ok()
    })
    .await?
    .ok_or_else(|| conflict("offer the file first"))?;
    let (len, used) = (want.file_len(), want.used_bytes());
    let build = Build {
        bases: bases(&core, &addr, &rel).await?,
        core: core.clone(),
        _busy: busy,
        dir,
        rel: rel.clone(),
        path,
        want,
    };
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let thread = tokio::task::spawn_blocking(move || build.run(rx));
    let mut stream = body.into_data_stream();
    let mut taken = true;
    // The body is read to its end even when the thread has given up:
    // the sender only then reads the answer.
    let clean = loop {
        match tokio::time::timeout(IDLE, stream.next()).await {
            Ok(Some(Ok(b))) => taken = taken && tx.send(Piece::Data(b)).await.is_ok(),
            Ok(None) => break true,
            Ok(Some(Err(_))) | Err(_) => break false,
        }
    };
    if clean {
        let _ = tx.send(Piece::End).await;
    }
    drop(tx);
    let stats = thread.await.map_err(internal)??;
    tracing::info!(
        "upload {rel} of {}: {}",
        addr.key,
        summary(len, used, &stats, started.elapsed())
    );
    core.emit_full(
        "artifact.delta",
        who.as_ref(),
        None,
        None,
        &who.as_ref()
            .map_or("worker".to_string(), |m| format!("worker:{m}")),
        json!({"key": addr.key, "arch": addr.arch, "board": addr.board, "path": rel,
               "size": len, "used": used, "received": stats.received,
               "shared": stats.shared, "copied": stats.copied}),
    )
    .await
    .map_err(internal)?;
    Ok(Json(
        json!({"size": len, "complete": false, "received": stats.received,
                   "shared": stats.shared, "copied": stats.copied}),
    )
    .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_artifact_that_is_read_from_is_not_deleted() {
        let s = DeltaState::default();
        let d = Path::new("/store/a");
        let (one, two) = (s.pin(d).unwrap(), s.pin(d).unwrap());
        assert!(s.remove(d).is_none());
        drop(one);
        assert!(s.remove(d).is_none());
        assert!(s.remove(Path::new("/store/b")).is_some());
        drop(two);
        let going = s.remove(d).unwrap();
        assert!(s.pin(d).is_none(), "nobody starts to read from it now");
        assert!(s.remove(d).is_none());
        drop(going);
        assert!(s.pin(d).is_some());
    }

    #[tokio::test]
    async fn one_writer_per_artifact() {
        let s = DeltaState::default();
        let d = Path::new("/store/a");
        let first = s.busy(d).await.ok().unwrap();
        let second = tokio::time::timeout(Duration::from_millis(50), s.busy(d)).await;
        assert!(second.is_err(), "it waits");
        assert!(s.busy(Path::new("/store/b")).await.is_ok());
        drop(first);
        assert!(s.busy(d).await.is_ok());
    }
}
