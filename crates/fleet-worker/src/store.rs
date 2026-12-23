//! Artifact transfer between a worker and the server's artifact store
//! (design 7.5, policy 4.3).
//!
//! The store is reached over the server's worker listener, with the
//! worker's own mTLS identity:
//!
//! ```text
//! HEAD|GET|PUT /worker/v1/artifacts/{key}/{arch}/{board or "-"}/files/{path}
//!     GET|PUT  /worker/v1/artifacts/{key}/{arch}/{board or "-"}/record
//!     GET      .../{board or "-"}/index/{path}    block index of a stored file
//!     POST     .../{board or "-"}/blocks/{path}   the bytes of named blocks
//!     POST     .../{board or "-"}/offer/{path}    index of a file to upload;
//!                                                 the answer names what lacks
//!     PUT      .../{board or "-"}/delta/{path}    those blocks
//! ```
//!
//! `HEAD` answers the stored length of a file, `PUT` with `Content-Range`
//! appends from that length and `GET` with `Range` reads from an offset,
//! so both directions resume a half-transferred file. The record is put
//! once every file is up. The last four serve transfers of only the blocks
//! the other side lacks ([`crate::delta`]); a server without them answers
//! 404 and gets and sends whole files.
//!
//! The client sits behind [`ArtifactStore`]; [`MemoryStore`] is the store
//! of the tests. [`upload`] and [`download`] are the two transfers. A
//! download verifies the sha256 of every file against the record.

use crate::cache::{safe_rel, ArtifactId, BaseSets};
use fleet_delta::{Offer, Range, Stats};
use fleet_proto::{ArtifactFile, ArtifactRecord};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Mutex;

#[derive(Debug)]
pub enum StoreError {
    /// The transfer broke; trying again may resume it.
    Transport(String),
    /// The server answered with an error status.
    Status(u16, String),
    /// A local file could not be read or written.
    Local(String),
    /// A downloaded file does not match the record (design 8.2).
    Mismatch(String),
    Bad(String),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StoreError::Transport(s) => write!(f, "transfer failed: {s}"),
            StoreError::Status(c, s) => write!(f, "the artifact store answered {c}: {s}"),
            StoreError::Local(s) | StoreError::Mismatch(s) | StoreError::Bad(s) => f.write_str(s),
        }
    }
}

/// The server's artifact store, as a worker sees it. Blocking.
pub trait ArtifactStore: Send + Sync {
    /// Bytes of `path` the store holds; `None` when it has none.
    fn stored_len(&self, id: &ArtifactId, path: &str) -> Result<Option<u64>, StoreError>;
    /// Appends `body` (exactly `total - offset` bytes) at `offset`.
    fn put_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        total: u64,
        body: &mut dyn Read,
    ) -> Result<(), StoreError>;
    /// Writes the bytes of `path` from `offset` on into `out`; returns how
    /// many arrived. An error may come after some bytes were written.
    fn get_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError>;
    fn put_record(&self, id: &ArtifactId, rec: &ArtifactRecord) -> Result<(), StoreError>;
    fn get_record(&self, id: &ArtifactId) -> Result<Option<ArtifactRecord>, StoreError>;

    /// The encoded block index of a stored file.
    fn get_index(&self, _id: &ArtifactId, _path: &str) -> Result<Vec<u8>, StoreError> {
        Err(no_delta())
    }
    /// Writes the bytes of `ranges` of a file of `size` bytes into `out`,
    /// one after the other. At most one request's worth of ranges.
    fn get_blocks(
        &self,
        _id: &ArtifactId,
        _path: &str,
        _ranges: &[Range],
        _size: u64,
        _out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        Err(no_delta())
    }
    /// Offers a file by its encoded index; the store says what it lacks.
    fn offer(&self, _id: &ArtifactId, _path: &str, _index: &[u8]) -> Result<Offer, StoreError> {
        Err(no_delta())
    }
    /// Sends the framed blocks of an offered file, `len` bytes in all. The
    /// store builds the file and checks its sha256.
    fn put_delta(
        &self,
        _id: &ArtifactId,
        _path: &str,
        _body: &mut dyn Read,
        _len: u64,
    ) -> Result<Stats, StoreError> {
        Err(no_delta())
    }
}

fn no_delta() -> StoreError {
    StoreError::Status(404, "no such endpoint".into())
}

/// An in-memory store with fault injection, for tests.
#[derive(Default)]
pub struct MemoryStore {
    pub files: Mutex<HashMap<(ArtifactId, String), Vec<u8>>>,
    pub records: Mutex<HashMap<ArtifactId, ArtifactRecord>>,
    /// Each transfer call takes the front value: the call fails after that
    /// many bytes.
    pub cut_after: Mutex<Vec<u64>>,
    /// (operation, path, offset) of every transfer call.
    pub calls: Mutex<Vec<(&'static str, String, u64)>>,
}

impl MemoryStore {
    fn cut(&self) -> Option<u64> {
        let mut c = self.cut_after.lock().unwrap();
        if c.is_empty() {
            None
        } else {
            Some(c.remove(0))
        }
    }

    pub fn file(&self, id: &ArtifactId, path: &str) -> Option<Vec<u8>> {
        self.files
            .lock()
            .unwrap()
            .get(&(id.clone(), path.to_string()))
            .cloned()
    }
}

impl ArtifactStore for MemoryStore {
    fn stored_len(&self, id: &ArtifactId, path: &str) -> Result<Option<u64>, StoreError> {
        Ok(self
            .files
            .lock()
            .unwrap()
            .get(&(id.clone(), path.to_string()))
            .map(|v| v.len() as u64))
    }

    fn put_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        total: u64,
        body: &mut dyn Read,
    ) -> Result<(), StoreError> {
        self.calls
            .lock()
            .unwrap()
            .push(("put", path.to_string(), offset));
        let mut data = Vec::new();
        body.read_to_end(&mut data)
            .map_err(|e| StoreError::Local(e.to_string()))?;
        if offset + data.len() as u64 != total {
            return Err(StoreError::Bad("body does not fill the range".into()));
        }
        let cut = self.cut();
        let mut files = self.files.lock().unwrap();
        let have = files.entry((id.clone(), path.to_string())).or_default();
        if have.len() as u64 != offset {
            return Err(StoreError::Status(
                409,
                format!("stored length is {}", have.len()),
            ));
        }
        match cut {
            Some(n) if (n as usize) < data.len() => {
                have.extend_from_slice(&data[..n as usize]);
                Err(StoreError::Transport("connection reset (injected)".into()))
            }
            _ => {
                have.extend_from_slice(&data);
                Ok(())
            }
        }
    }

    fn get_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        self.calls
            .lock()
            .unwrap()
            .push(("get", path.to_string(), offset));
        let data = self
            .file(id, path)
            .ok_or_else(|| StoreError::Status(404, "no such file".into()))?;
        let rest = data.get(offset as usize..).unwrap_or(&[]);
        let w = |out: &mut dyn Write, b: &[u8]| {
            out.write_all(b)
                .map_err(|e| StoreError::Local(e.to_string()))
        };
        match self.cut() {
            Some(n) if (n as usize) < rest.len() => {
                w(out, &rest[..n as usize])?;
                Err(StoreError::Transport("connection reset (injected)".into()))
            }
            _ => {
                w(out, rest)?;
                Ok(rest.len() as u64)
            }
        }
    }

    fn put_record(&self, id: &ArtifactId, rec: &ArtifactRecord) -> Result<(), StoreError> {
        self.records.lock().unwrap().insert(id.clone(), rec.clone());
        Ok(())
    }

    fn get_record(&self, id: &ArtifactId) -> Result<Option<ArtifactRecord>, StoreError> {
        Ok(self.records.lock().unwrap().get(id).cloned())
    }
}

/// How often a broken transfer of one file is resumed.
pub const TRIES: u32 = 5;

/// How long a request waits for a server that does not answer at all: a
/// restart takes seconds, and a task that needs the store must survive it.
pub const SERVER_WAIT: std::time::Duration = std::time::Duration::from_secs(180);

/// Repeats `f` while it fails in transport, for at most `limit`. Only for
/// requests that can be sent twice.
pub(crate) fn patiently<T>(
    limit: std::time::Duration,
    mut f: impl FnMut() -> Result<T, StoreError>,
) -> Result<T, StoreError> {
    let start = std::time::Instant::now();
    let mut pause = std::time::Duration::from_millis(250);
    loop {
        match f() {
            Err(StoreError::Transport(_)) if start.elapsed() < limit => {
                std::thread::sleep(pause.min(limit));
                pause = (pause * 2).min(std::time::Duration::from_secs(5));
            }
            r => return r,
        }
    }
}

/// Uploads the files of `rec` from `files_dir`, resuming what the store
/// already holds, then the record.
pub fn upload(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    files_dir: &Path,
    rec: &ArtifactRecord,
    log: &mut dyn FnMut(String),
) -> Result<(), StoreError> {
    upload_with(store, id, files_dir, None, rec, log)
}

/// [`upload`] with the directory of the files' block indexes, which are
/// computed where they are missing.
pub fn upload_with(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    files_dir: &Path,
    index_dir: Option<&Path>,
    rec: &ArtifactRecord,
    log: &mut dyn FnMut(String),
) -> Result<(), StoreError> {
    let mut delta = true;
    loop {
        // Whether the store holds bytes this call has not sent whole.
        let mut mixed = false;
        for f in &rec.files {
            let rel = safe_rel(&f.path).map_err(StoreError::Bad)?;
            let local = files_dir.join(rel);
            let have = store.stored_len(id, &f.path)?.unwrap_or(0);
            mixed |= have > 0;
            if delta && have < f.size {
                let index = index_dir.map(|d| d.join(rel));
                mixed |= crate::delta::push(store, id, f, &local, index.as_deref(), log)?;
            }
            upload_whole(store, id, f, &local, log)?;
        }
        match store.put_record(id, rec) {
            // The store has thrown a badly assembled file away.
            Err(StoreError::Status(422, e)) if delta && mixed => {
                log(format!("upload: {e}; sending what lacks whole"));
                delta = false;
            }
            Err(e) => return Err(e),
            Ok(()) => break,
        }
    }
    log(format!("uploaded {} file(s) of {id}", rec.files.len()));
    Ok(())
}

/// Appends to the stored file until it is complete.
fn upload_whole(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    f: &ArtifactFile,
    local: &Path,
    log: &mut dyn FnMut(String),
) -> Result<(), StoreError> {
    use std::io::Seek;
    let started = std::time::Instant::now();
    let mut first = None;
    let mut tries = 0;
    loop {
        let have = store.stored_len(id, &f.path)?.unwrap_or(0);
        let first = *first.get_or_insert(have);
        if have == f.size {
            if first < have {
                let sent = Stats {
                    received: have - first,
                    ..Stats::default()
                };
                log(format!(
                    "upload {}: {}",
                    f.path,
                    fleet_delta::summary(
                        f.size,
                        crate::delta::disk_used(local),
                        &sent,
                        started.elapsed()
                    )
                ));
            }
            return Ok(());
        }
        if have > f.size {
            return Err(StoreError::Bad(format!(
                "{}: the store holds {have} bytes, the file has {}",
                f.path, f.size
            )));
        }
        if have > 0 {
            log(format!(
                "upload {}: resuming at byte {have} of {}",
                f.path, f.size
            ));
        }
        let mut file = std::fs::File::open(local)
            .map_err(|e| StoreError::Local(format!("{}: {}", f.path, e.kind())))?;
        file.seek(std::io::SeekFrom::Start(have))
            .map_err(|e| StoreError::Local(format!("{}: {}", f.path, e.kind())))?;
        let mut body = file.take(f.size - have);
        match store.put_range(id, &f.path, have, f.size, &mut body) {
            Ok(()) => {}
            Err(StoreError::Transport(e)) if tries + 1 < TRIES => {
                tries += 1;
                log(format!("upload {}: {e}; trying again", f.path));
            }
            Err(e) => return Err(e),
        }
    }
}

/// [`download_with`] without any base: whole files.
pub fn download(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    dest: &Path,
    log: &mut dyn FnMut(String),
) -> Result<ArtifactRecord, StoreError> {
    download_with(store, id, dest, None, log)
}

/// Downloads the artifact `id` into `dest/files`, resuming partial files
/// left there by an earlier attempt, and verifies every sha256. Blocks that
/// `bases` hold are taken from there. The block indexes of large files go
/// to `dest/index`. Returns the record. A file that does not match is
/// deleted, so the next attempt starts it again.
pub fn download_with(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    dest: &Path,
    bases: Option<&BaseSets>,
    log: &mut dyn FnMut(String),
) -> Result<ArtifactRecord, StoreError> {
    let rec = store
        .get_record(id)?
        .ok_or_else(|| StoreError::Status(404, format!("the store has no artifact {id}")))?;
    if rec.key != id.key || rec.arch != id.arch || rec.board != id.board {
        return Err(StoreError::Mismatch(format!(
            "the store's record is not the one of {id}"
        )));
    }
    if rec.files.is_empty() {
        return Err(StoreError::Mismatch(
            "the artifact record lists no files".into(),
        ));
    }
    let local_err = |p: &str, e: std::io::Error| StoreError::Local(format!("{p}: {e}"));
    for f in &rec.files {
        let rel = safe_rel(&f.path).map_err(StoreError::Bad)?;
        let local = dest.join("files").join(rel);
        let index_file = dest.join("index").join(rel);
        if let Some(p) = local.parent() {
            std::fs::create_dir_all(p).map_err(|e| local_err(&f.path, e))?;
        }
        let started = std::time::Instant::now();
        let mut stats = Stats::default();
        let mut bases = bases;
        loop {
            // Bytes this call has not received itself may be the reason of
            // a mismatch; then the file is fetched once more, whole.
            let leftover = std::fs::metadata(&local).is_ok_and(|m| m.len() > 0);
            let mut used = Vec::new();
            if let Some(b) = bases {
                crate::delta::fetch(
                    store,
                    id,
                    f,
                    &local,
                    &index_file,
                    b,
                    &mut used,
                    &mut stats,
                    log,
                )?;
            }
            stats.received += download_whole(store, id, f, &local, log)?;
            let h = fleet_delta::hash_file(&local).map_err(|e| local_err(&f.path, e))?;
            if h.index.is_of(f.size, &f.sha256) {
                fleet_delta::save_index(&index_file, &h.index)
                    .map_err(|e| local_err(&f.path, e))?;
                log(format!(
                    "fetch {}: {}",
                    f.path,
                    fleet_delta::summary(f.size, h.index.used_bytes(), &stats, started.elapsed())
                ));
                break;
            }
            let _ = std::fs::remove_file(&local);
            let what = format!(
                "{}: downloaded sha256 {}.., the record says {}..",
                f.path,
                &h.sha256[..12],
                f.sha256.chars().take(12).collect::<String>()
            );
            if !leftover && used.is_empty() {
                return Err(StoreError::Mismatch(what));
            }
            log(format!("fetch {what}; fetching it whole"));
            if let Some(b) = bases.take() {
                used.iter().for_each(|u| b.distrust(u));
            }
        }
    }
    log(format!("fetched {} file(s) of {id}", rec.files.len()));
    Ok(rec)
}

/// Appends to `local` until it is complete. Returns the bytes received.
fn download_whole(
    store: &dyn ArtifactStore,
    id: &ArtifactId,
    f: &ArtifactFile,
    local: &Path,
    log: &mut dyn FnMut(String),
) -> Result<u64, StoreError> {
    let local_err = |p: &str, e: std::io::Error| StoreError::Local(format!("{p}: {e}"));
    let mut tries = 0;
    let mut received = 0;
    loop {
        let have = std::fs::metadata(local).map(|m| m.len()).unwrap_or(0);
        if have > f.size {
            std::fs::remove_file(local).map_err(|e| local_err(&f.path, e))?;
            continue;
        }
        if have == f.size && local.exists() {
            return Ok(received);
        }
        if have > 0 {
            log(format!(
                "fetch {}: resuming at byte {have} of {}",
                f.path, f.size
            ));
        }
        // Images are mostly holes: zeros are not written.
        let mut out = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(local)
            .and_then(crate::sparse::SparseWriter::append)
            .map_err(|e| local_err(&f.path, e))?;
        if f.size == 0 {
            return Ok(0);
        }
        let got = store.get_range(id, &f.path, have, &mut out);
        let now = out.len();
        out.finish().map_err(|e| local_err(&f.path, e))?;
        drop(out);
        received += now - have;
        match got {
            Ok(_) => {
                if now < f.size {
                    tries += 1;
                    if tries >= TRIES {
                        return Err(StoreError::Transport(format!(
                            "{}: only {now} of {} bytes arrived",
                            f.path, f.size
                        )));
                    }
                }
            }
            Err(StoreError::Transport(e)) if tries + 1 < TRIES => {
                tries += 1;
                log(format!("fetch {}: {e}; trying again", f.path));
            }
            Err(e) => return Err(e),
        }
    }
}

/// Where the HTTP store lives and how to reach it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HttpStoreCfg {
    /// `https://host:port` (or `http://` to a loopback address).
    pub base: String,
    pub ca: Option<std::path::PathBuf>,
    pub cert: Option<std::path::PathBuf>,
    pub key: Option<std::path::PathBuf>,
}

/// Derives the store's base URL from the worker's WebSocket URL: same
/// host and port, `wss` becomes `https`.
pub fn base_from_ws_url(ws: &str) -> Option<String> {
    let (scheme, rest) = ws.split_once("://")?;
    let scheme = match scheme {
        "wss" | "https" => "https",
        "ws" | "http" => "http",
        _ => return None,
    };
    let authority = rest.split('/').next()?;
    (!authority.is_empty()).then(|| format!("{scheme}://{authority}"))
}

trait Conn: Read + Write {}
impl<T: Read + Write> Conn for T {}

/// A small blocking HTTP/1.1 client for the artifact endpoints: one
/// request per connection.
pub struct HttpStore {
    /// See [`SERVER_WAIT`]; tests shorten it.
    pub wait: std::time::Duration,
    tls: bool,
    host: String,
    port: u16,
    #[cfg(feature = "tls")]
    tls_cfg: Option<std::sync::Arc<rustls::ClientConfig>>,
}

struct Response {
    status: u16,
    content_length: Option<u64>,
    chunked: bool,
    conn: std::io::BufReader<Box<dyn Conn>>,
}

fn pct(seg: &str) -> String {
    let mut s = String::new();
    for b in seg.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            s.push(b as char);
        } else {
            s.push_str(&format!("%{b:02X}"));
        }
    }
    s
}

impl HttpStore {
    pub fn new(cfg: &HttpStoreCfg) -> Result<Self, StoreError> {
        let bad = |s: &str| StoreError::Bad(format!("artifact store URL {:?}: {s}", cfg.base));
        let (scheme, rest) = cfg.base.split_once("://").ok_or_else(|| bad("no scheme"))?;
        let tls = match scheme {
            "https" => true,
            "http" => false,
            _ => return Err(bad("scheme must be http or https")),
        };
        let authority = rest.trim_end_matches('/');
        if authority.contains('/') {
            return Err(bad("must not have a path"));
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) if !h.is_empty() && !p.contains(']') => {
                (h.to_string(), p.parse().map_err(|_| bad("bad port"))?)
            }
            _ => (authority.to_string(), if tls { 443 } else { 80 }),
        };
        let host = host.trim_matches(|c| c == '[' || c == ']').to_string();
        if !tls && !crate::transport::is_loopback_host(&host) {
            return Err(bad("plain http is only allowed to a loopback address"));
        }
        #[cfg(feature = "tls")]
        let tls_cfg = if tls {
            match (&cfg.ca, &cfg.cert, &cfg.key) {
                (Some(ca), Some(cert), Some(key)) => Some(
                    crate::transport::tls::client_config(&crate::transport::TlsFiles {
                        ca: ca.clone(),
                        cert: cert.clone(),
                        key: key.clone(),
                    })
                    .map_err(|e| StoreError::Bad(format!("TLS files: {e}")))?,
                ),
                _ => return Err(bad("https needs ca, cert and key")),
            }
        } else {
            None
        };
        #[cfg(not(feature = "tls"))]
        if tls {
            return Err(bad("this worker was built without TLS"));
        }
        Ok(Self {
            wait: SERVER_WAIT,
            tls,
            host,
            port,
            #[cfg(feature = "tls")]
            tls_cfg,
        })
    }

    fn connect(&self) -> Result<Box<dyn Conn>, StoreError> {
        let t = |e: std::io::Error| StoreError::Transport(format!("connect: {}", e.kind()));
        // Nothing has been sent yet, so this can wait for any request.
        let tcp = patiently(self.wait, || {
            std::net::TcpStream::connect((self.host.as_str(), self.port)).map_err(t)
        })?;
        let idle = Some(std::time::Duration::from_secs(120));
        tcp.set_read_timeout(idle).map_err(t)?;
        tcp.set_write_timeout(idle).map_err(t)?;
        let _ = tcp.set_nodelay(true);
        if !self.tls {
            return Ok(Box::new(tcp));
        }
        #[cfg(feature = "tls")]
        {
            let name = rustls::pki_types::ServerName::try_from(self.host.clone())
                .map_err(|e| StoreError::Bad(format!("server name: {e}")))?;
            let cfg = self.tls_cfg.clone().expect("https has a TLS config");
            let conn = rustls::ClientConnection::new(cfg, name)
                .map_err(|e| StoreError::Transport(format!("TLS: {e}")))?;
            Ok(Box::new(rustls::StreamOwned::new(conn, tcp)))
        }
        #[cfg(not(feature = "tls"))]
        Err(StoreError::Bad("this worker was built without TLS".into()))
    }

    fn file_path(id: &ArtifactId, path: &str) -> Result<String, StoreError> {
        Self::path_under(id, "files", path)
    }

    fn path_under(id: &ArtifactId, what: &str, path: &str) -> Result<String, StoreError> {
        let rel = safe_rel(path).map_err(StoreError::Bad)?;
        let segs: Vec<String> = rel
            .components()
            .map(|c| pct(&c.as_os_str().to_string_lossy()))
            .collect();
        Ok(format!("{}/{what}/{}", Self::base_path(id), segs.join("/")))
    }

    fn base_path(id: &ArtifactId) -> String {
        format!(
            "/worker/v1/artifacts/{}/{}/{}",
            pct(id.key.as_str()),
            id.arch.as_str(),
            pct(id.board_seg())
        )
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, String)],
        body: Option<(&mut dyn Read, u64)>,
    ) -> Result<Response, StoreError> {
        self.request_with(method, path, headers, body, false)
    }

    /// With `expect`, the body is sent only after the server has asked for
    /// it. A server that refuses at once would otherwise close the
    /// connection under a long body, and its answer would be lost.
    fn request_with(
        &self,
        method: &str,
        path: &str,
        headers: &[(&str, String)],
        body: Option<(&mut dyn Read, u64)>,
        expect: bool,
    ) -> Result<Response, StoreError> {
        let t = |e: std::io::Error| StoreError::Transport(format!("{method}: {}", e.kind()));
        let mut conn = self.connect()?;
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\nUser-Agent: fleet-worker\r\n",
            self.host, self.port
        );
        for (k, v) in headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        if let Some((_, len)) = &body {
            head.push_str(&format!("Content-Length: {len}\r\n"));
        }
        if expect {
            head.push_str("Expect: 100-continue\r\n");
        }
        head.push_str("\r\n");
        conn.write_all(head.as_bytes()).map_err(t)?;
        conn.flush().map_err(t)?;
        let mut conn = std::io::BufReader::new(conn);
        let mut early = None;
        if expect {
            let h = read_head(&mut conn, method)?;
            if h.0 != 100 {
                early = Some(h);
            }
        }
        let (status, content_length, chunked) = match early {
            // Refused before the body was sent.
            Some(h) => h,
            None => {
                if let Some((r, len)) = body {
                    let conn = conn.get_mut();
                    let sent = std::io::copy(&mut r.take(len), conn).map_err(t)?;
                    if sent != len {
                        return Err(StoreError::Local(format!(
                            "body ended after {sent} of {len} bytes"
                        )));
                    }
                    conn.flush().map_err(t)?;
                }
                read_head(&mut conn, method)?
            }
        };
        Ok(Response {
            status,
            content_length,
            chunked,
            conn,
        })
    }
}

/// Reads a status line and the headers: status, `Content-Length`, chunked.
fn read_head(
    conn: &mut std::io::BufReader<Box<dyn Conn>>,
    method: &str,
) -> Result<(u16, Option<u64>, bool), StoreError> {
    use std::io::BufRead;
    let mut line = String::new();
    let mut read_line = |line: &mut String| {
        line.clear();
        match conn.read_line(line) {
            Ok(0) => Err(StoreError::Transport(
                "connection closed before the response".into(),
            )),
            Ok(_) => Ok(()),
            Err(e) => Err(StoreError::Transport(format!("{method}: {}", e.kind()))),
        }
    };
    read_line(&mut line)?;
    let status: u16 = line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| StoreError::Transport("malformed status line".into()))?;
    let mut content_length = None;
    let mut chunked = false;
    loop {
        read_line(&mut line)?;
        let l = line.trim_end();
        if l.is_empty() {
            break;
        }
        if let Some((k, v)) = l.split_once(':') {
            let v = v.trim();
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.parse().ok();
            } else if k.eq_ignore_ascii_case("transfer-encoding") {
                chunked = v.to_ascii_lowercase().contains("chunked");
            }
        }
    }
    Ok((status, content_length, chunked))
}

impl HttpStore {
    /// Sends the evidence of one failed command. One try, without waiting for
    /// a server that is away: the caller comes back.
    pub fn put_evidence(
        mut self,
        task: &str,
        attempt: u32,
        name: &str,
        meta: &fleet_proto::EvidenceMeta,
        data: &[u8],
    ) -> Result<(), StoreError> {
        self.wait = std::time::Duration::ZERO;
        let meta = serde_json::to_string(meta).expect("meta serialises");
        let path = format!(
            "/worker/v1/evidence/{}/{attempt}/{}?meta={}",
            pct(task),
            pct(name),
            pct(&meta)
        );
        let body: Option<(&mut dyn Read, u64)> = Some((&mut &data[..], data.len() as u64));
        let r = self.request_with("PUT", &path, &[], body, true)?;
        match r.status {
            200..=299 => Ok(()),
            s => Err(StoreError::Status(s, r.text())),
        }
    }

    /// Downloads the git pack of `sha` without what the `haves` commits
    /// reach (the server's source endpoint) into `out`.
    pub fn get_source_pack(
        &self,
        sha: &str,
        haves: &[String],
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        let path = format!(
            "/worker/v1/source/{}/pack?have={}",
            pct(sha),
            haves.join(",")
        );
        let r = self.request("GET", &path, &[], None)?;
        match r.status {
            200 => r.body_to(out),
            s => Err(StoreError::Status(s, r.text())),
        }
    }
}

impl Response {
    /// Copies the body into `out`; returns the byte count. On a broken
    /// connection, what arrived so far stays written.
    fn body_to(mut self, out: &mut dyn Write) -> Result<u64, StoreError> {
        use std::io::BufRead;
        let t = |e: std::io::Error| StoreError::Transport(format!("body: {}", e.kind()));
        let mut n = 0u64;
        let mut copy =
            |src: &mut dyn Read, limit: Option<u64>, n: &mut u64| -> Result<u64, StoreError> {
                let mut buf = vec![0u8; 256 * 1024];
                let mut left = limit;
                let mut got = 0u64;
                loop {
                    let want = match left {
                        Some(0) => break,
                        Some(l) => buf.len().min(l as usize),
                        None => buf.len(),
                    };
                    let k = src.read(&mut buf[..want]).map_err(t)?;
                    if k == 0 {
                        if left.is_some() {
                            return Err(StoreError::Transport(
                                "connection closed inside the body".into(),
                            ));
                        }
                        break;
                    }
                    out.write_all(&buf[..k])
                        .map_err(|e| StoreError::Local(e.to_string()))?;
                    got += k as u64;
                    *n += k as u64;
                    if let Some(l) = &mut left {
                        *l -= k as u64;
                    }
                }
                Ok(got)
            };
        if self.chunked {
            loop {
                let mut line = String::new();
                self.conn.read_line(&mut line).map_err(t)?;
                let size = u64::from_str_radix(line.trim().split(';').next().unwrap_or(""), 16)
                    .map_err(|_| StoreError::Transport("malformed chunk".into()))?;
                if size == 0 {
                    break;
                }
                copy(&mut self.conn, Some(size), &mut n)?;
                line.clear();
                self.conn.read_line(&mut line).map_err(t)?;
            }
        } else {
            copy(&mut self.conn, self.content_length, &mut n)?;
        }
        Ok(n)
    }

    /// The whole body, if it has at most `limit` bytes.
    fn bytes(self, limit: u64) -> Result<Vec<u8>, StoreError> {
        struct Capped(Vec<u8>, u64);
        impl Write for Capped {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                if (self.0.len() + b.len()) as u64 > self.1 {
                    return Err(std::io::Error::other("the answer is too long"));
                }
                self.0.extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut v = Capped(Vec::new(), limit);
        self.body_to(&mut v)?;
        Ok(v.0)
    }

    fn text(self) -> String {
        let mut v = Vec::new();
        let _ = self.body_to(&mut v);
        String::from_utf8_lossy(&v).chars().take(300).collect()
    }
}

impl ArtifactStore for HttpStore {
    fn stored_len(&self, id: &ArtifactId, path: &str) -> Result<Option<u64>, StoreError> {
        let url = Self::file_path(id, path)?;
        let r = patiently(self.wait, || self.request("HEAD", &url, &[], None))?;
        match r.status {
            200 | 204 => Ok(Some(r.content_length.unwrap_or(0))),
            404 => Ok(None),
            s => Err(StoreError::Status(s, "HEAD".into())),
        }
    }

    fn put_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        total: u64,
        body: &mut dyn Read,
    ) -> Result<(), StoreError> {
        if offset >= total && total != 0 {
            return Ok(());
        }
        let mut headers = vec![("Content-Type", "application/octet-stream".to_string())];
        if total > 0 {
            headers.push((
                "Content-Range",
                format!("bytes {offset}-{}/{total}", total - 1),
            ));
        }
        let r = self.request(
            "PUT",
            &Self::file_path(id, path)?,
            &headers,
            Some((body, total - offset)),
        )?;
        match r.status {
            200..=299 => Ok(()),
            s => Err(StoreError::Status(s, r.text())),
        }
    }

    fn get_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        let headers = if offset > 0 {
            vec![("Range", format!("bytes={offset}-"))]
        } else {
            Vec::new()
        };
        let r = self.request("GET", &Self::file_path(id, path)?, &headers, None)?;
        match r.status {
            206 => r.body_to(out),
            200 if offset == 0 => r.body_to(out),
            200 => Err(StoreError::Bad("the store ignored the Range header".into())),
            // Nothing beyond the offset.
            416 => Ok(0),
            s => Err(StoreError::Status(s, r.text())),
        }
    }

    fn put_record(&self, id: &ArtifactId, rec: &ArtifactRecord) -> Result<(), StoreError> {
        let body = serde_json::to_vec(rec).expect("record serialises");
        let len = body.len() as u64;
        let url = format!("{}/record", Self::base_path(id));
        let r = patiently(self.wait, || {
            self.request(
                "PUT",
                &url,
                &[("Content-Type", "application/json".to_string())],
                Some((&mut &body[..], len)),
            )
        })?;
        match r.status {
            200..=299 => Ok(()),
            s => Err(StoreError::Status(s, r.text())),
        }
    }

    fn get_index(&self, id: &ArtifactId, path: &str) -> Result<Vec<u8>, StoreError> {
        let url = Self::path_under(id, "index", path)?;
        patiently(self.wait, || {
            let r = self.request("GET", &url, &[], None)?;
            match r.status {
                200 => r.bytes(fleet_delta::MAX_INDEX_BYTES),
                s => Err(StoreError::Status(s, r.text())),
            }
        })
    }

    fn get_blocks(
        &self,
        id: &ArtifactId,
        path: &str,
        ranges: &[Range],
        size: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        let body = fleet_delta::encode_ranges(ranges);
        let len = body.len() as u64;
        let r = self.request(
            "POST",
            &Self::path_under(id, "blocks", path)?,
            &[("Content-Type", "application/octet-stream".to_string())],
            Some((&mut &body[..], len)),
        )?;
        match r.status {
            200 if r.content_length == Some(fleet_delta::total_bytes(ranges, size)) => {
                r.body_to(out)
            }
            200 => Err(StoreError::Bad(
                "the store sends another number of bytes than asked for".into(),
            )),
            s => Err(StoreError::Status(s, r.text())),
        }
    }

    fn offer(&self, id: &ArtifactId, path: &str, index: &[u8]) -> Result<Offer, StoreError> {
        let url = Self::path_under(id, "offer", path)?;
        patiently(self.wait, || {
            let r = self.request_with(
                "POST",
                &url,
                &[("Content-Type", "application/octet-stream".to_string())],
                Some((&mut &index[..], index.len() as u64)),
                true,
            )?;
            match r.status {
                200 => {
                    Offer::decode(&r.bytes(fleet_delta::MAX_INDEX_BYTES)?).map_err(StoreError::Bad)
                }
                s => Err(StoreError::Status(s, r.text())),
            }
        })
    }

    fn put_delta(
        &self,
        id: &ArtifactId,
        path: &str,
        body: &mut dyn Read,
        len: u64,
    ) -> Result<Stats, StoreError> {
        let r = self.request_with(
            "PUT",
            &Self::path_under(id, "delta", path)?,
            &[("Content-Type", "application/octet-stream".to_string())],
            Some((body, len)),
            true,
        )?;
        if r.status != 200 {
            return Err(StoreError::Status(r.status, r.text()));
        }
        #[derive(serde::Deserialize)]
        struct Done {
            received: u64,
            shared: u64,
            copied: u64,
        }
        let d: Done = serde_json::from_slice(&r.bytes(64 * 1024)?)
            .map_err(|e| StoreError::Bad(format!("the store's answer does not parse: {e}")))?;
        Ok(Stats {
            received: d.received,
            shared: d.shared,
            copied: d.copied,
        })
    }

    fn get_record(&self, id: &ArtifactId) -> Result<Option<ArtifactRecord>, StoreError> {
        let url = format!("{}/record", Self::base_path(id));
        patiently(self.wait, || {
            let r = self.request("GET", &url, &[], None)?;
            match r.status {
                200 => {
                    let mut v = Vec::new();
                    r.body_to(&mut v)?;
                    serde_json::from_slice(&v).map(Some).map_err(|e| {
                        StoreError::Bad(format!("the store's record does not parse: {e}"))
                    })
                }
                404 => Ok(None),
                s => Err(StoreError::Status(s, r.text())),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::{Arch, ArtifactFile, ArtifactKind, BuildKey, MachineId};

    fn fixture() -> (tempfile::TempDir, ArtifactId, ArtifactRecord, Vec<u8>) {
        let t = tempfile::tempdir().unwrap();
        let id =
            ArtifactId::new(&BuildKey::new("ab".repeat(32)), Arch::Aarch64, Some("rpi5")).unwrap();
        let data: Vec<u8> = (0..5000u32).map(|i| (i % 251) as u8).collect();
        std::fs::create_dir_all(t.path().join("src/boot")).unwrap();
        std::fs::write(t.path().join("src/boot/disk.img"), &data).unwrap();
        std::fs::write(t.path().join("src/kernel"), b"kernel").unwrap();
        let rec = ArtifactRecord {
            key: id.key.clone(),
            arch: id.arch,
            board: id.board.clone(),
            kind: ArtifactKind::ImageSet,
            built_on: MachineId::new("builder"),
            files: vec![
                ArtifactFile {
                    path: "boot/disk.img".into(),
                    size: data.len() as u64,
                    sha256: crate::buildkey::sha256_hex(&data),
                    written: None,
                },
                ArtifactFile {
                    path: "kernel".into(),
                    size: 6,
                    sha256: crate::buildkey::sha256_hex(b"kernel"),
                    written: None,
                },
            ],
            kernel_tag: Some("0123456789".into()),
        };
        (t, id, rec, data)
    }

    #[test]
    fn upload_and_download_resume_a_half_transferred_file() {
        let (t, id, rec, data) = fixture();
        let store = MemoryStore::default();
        let mut log = Vec::new();
        // The first PUT breaks after 1200 bytes.
        store.cut_after.lock().unwrap().push(1200);
        upload(&store, &id, &t.path().join("src"), &rec, &mut |l| {
            log.push(l)
        })
        .unwrap();
        assert_eq!(store.file(&id, "boot/disk.img").unwrap(), data);
        assert_eq!(store.get_record(&id).unwrap(), Some(rec.clone()));
        let puts: Vec<u64> = store
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.0 == "put" && c.1 == "boot/disk.img")
            .map(|c| c.2)
            .collect();
        assert_eq!(
            puts,
            vec![0, 1200],
            "the second PUT starts where the first one broke"
        );
        assert!(
            log.iter().any(|l| l.contains("resuming at byte 1200")),
            "{log:?}"
        );
        // Uploading again sends nothing.
        store.calls.lock().unwrap().clear();
        upload(&store, &id, &t.path().join("src"), &rec, &mut |_| {}).unwrap();
        assert!(store.calls.lock().unwrap().is_empty());

        // Download: the first GET breaks after 2000 bytes.
        let dest = t.path().join("dest");
        store.cut_after.lock().unwrap().push(2000);
        let got = download(&store, &id, &dest, &mut |l| log.push(l)).unwrap();
        assert_eq!(got, rec);
        assert_eq!(
            std::fs::read(dest.join("files/boot/disk.img")).unwrap(),
            data
        );
        let gets: Vec<u64> = store
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.0 == "get" && c.1 == "boot/disk.img")
            .map(|c| c.2)
            .collect();
        assert_eq!(gets, vec![0, 2000]);
        // A partial file left by an earlier, killed attempt is resumed too.
        let dest2 = t.path().join("dest2");
        std::fs::create_dir_all(dest2.join("files/boot")).unwrap();
        std::fs::write(dest2.join("files/boot/disk.img"), &data[..777]).unwrap();
        store.calls.lock().unwrap().clear();
        download(&store, &id, &dest2, &mut |_| {}).unwrap();
        assert_eq!(
            store.calls.lock().unwrap()[0],
            ("get", "boot/disk.img".to_string(), 777)
        );
        assert_eq!(
            std::fs::read(dest2.join("files/boot/disk.img")).unwrap(),
            data
        );
    }

    #[test]
    fn a_corrupt_download_is_a_mismatch_and_is_not_kept() {
        let (t, id, rec, mut data) = fixture();
        let store = MemoryStore::default();
        upload(&store, &id, &t.path().join("src"), &rec, &mut |_| {}).unwrap();
        data[100] ^= 1;
        store
            .files
            .lock()
            .unwrap()
            .insert((id.clone(), "boot/disk.img".into()), data);
        let dest = t.path().join("dest");
        let e = download(&store, &id, &dest, &mut |_| {}).unwrap_err();
        assert!(matches!(e, StoreError::Mismatch(_)), "{e}");
        assert!(!dest.join("files/boot/disk.img").exists());
        // No record: nothing to fetch.
        let other = ArtifactId::new(&id.key, Arch::Aarch64, None).unwrap();
        assert!(matches!(
            download(&store, &other, &dest, &mut |_| {}),
            Err(StoreError::Status(404, _))
        ));
    }

    #[test]
    fn a_request_waits_for_a_server_that_restarts() {
        use std::io::{Read as _, Write as _};
        // A port that was just free: nothing answers there at first.
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut store = HttpStore::new(&HttpStoreCfg {
            base: format!("http://{addr}"),
            ca: None,
            cert: None,
            key: None,
        })
        .unwrap();
        let (_t, id, _, _) = fixture();
        store.wait = std::time::Duration::from_millis(50);
        assert!(matches!(
            store.stored_len(&id, "disk.img"),
            Err(StoreError::Transport(_))
        ));

        store.wait = std::time::Duration::from_secs(20);
        let server = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(600));
            let l = std::net::TcpListener::bind(addr).unwrap();
            // The first connection breaks off without an answer.
            drop(l.accept().unwrap());
            let (mut c, _) = l.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = c.read(&mut buf).unwrap();
            c.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        });
        assert_eq!(store.stored_len(&id, "disk.img").unwrap(), None);
        server.join().unwrap();
    }

    #[test]
    fn urls() {
        assert_eq!(
            base_from_ws_url("wss://fleet.example:7443/worker/v1/connect").as_deref(),
            Some("https://fleet.example:7443")
        );
        assert_eq!(
            base_from_ws_url("ws://127.0.0.1:9/x").as_deref(),
            Some("http://127.0.0.1:9")
        );
        assert!(base_from_ws_url("ftp://x").is_none());
        let id = ArtifactId::new(&BuildKey::new("ab".repeat(32)), Arch::X86_64, None).unwrap();
        assert_eq!(
            HttpStore::file_path(&id, "a dir/disk.img").unwrap(),
            format!(
                "/worker/v1/artifacts/{}/x86_64/-/files/a%20dir/disk.img",
                "ab".repeat(32)
            )
        );
        assert!(HttpStore::file_path(&id, "../x").is_err());
        let plain = |base: &str| {
            HttpStore::new(&HttpStoreCfg {
                base: base.into(),
                ca: None,
                cert: None,
                key: None,
            })
        };
        assert!(plain("http://127.0.0.1:8080").is_ok());
        assert!(
            plain("http://fleet.example:8080").is_err(),
            "plain http only to loopback"
        );
        assert!(
            plain("https://fleet.example:7443").is_err(),
            "https needs the TLS files"
        );
        assert!(plain("http://127.0.0.1:8080/x").is_err());
    }
}
