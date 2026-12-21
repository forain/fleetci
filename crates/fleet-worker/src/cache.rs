//! The per-host artifact cache (design 7.5, 8.2, 10.5).
//!
//! Layout under the cache root, which must lie in a farm root:
//!
//! ```text
//! <root>/<arch>/<board or "-">/<key>/files/...   the artifact's files
//!                                    record.json  its ArtifactRecord
//!                                    .used        touched on every use (LRU)
//!                                    .complete    written last
//! <root>/.tmp-*.<pid>/                            an artifact being stored
//! <root>/.partial/<arch>/<board>/<key>/files/...  a download in progress (resumable)
//! <root>/.pins/<arch>_<board>_<key>.<pid>         held by a running task
//! <root>/.inputs/<key>.json                       the input list of a key
//! <root>/.manifest.json                           what the worker created here
//! ```
//!
//! An entry without `.complete` does not exist. The cache is an LRU with a
//! size limit; an entry is never evicted while a live task pins it or
//! while its key is in the pinned set the worker core passes in. Every
//! write is checked by the filesystem guard and every deletion goes through
//! it, against the cache's own manifest.

use crate::buildkey::sha256_file;
use crate::guard::{FsGuard, GuardError, Manifest};
use fleet_proto::{Arch, ArtifactRecord, BuildKey};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const COMPLETE: &str = ".complete";
const USED: &str = ".used";
const RECORD: &str = "record.json";
const FILES: &str = "files";
const MANIFEST: &str = ".manifest.json";
const PINS: &str = ".pins";
const PARTIAL: &str = ".partial";

/// Names one artifact: the rpi5 board image is a different artifact than
/// the QEMU image of the same key (design 8.2).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ArtifactId {
    pub key: BuildKey,
    pub arch: Arch,
    pub board: Option<String>,
}

impl ArtifactId {
    /// Keys and board names end up in paths and URLs: only plain ones pass.
    pub fn new(key: &BuildKey, arch: Arch, board: Option<&str>) -> Result<Self, String> {
        let k = key.as_str();
        if k.len() < 16
            || k.len() > 64
            || !k
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(format!("build key {k:?} is not lowercase hex"));
        }
        if let Some(b) = board {
            if b.is_empty()
                || b == "-"
                || b.len() > 32
                || !b.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
            {
                return Err(format!("board {b:?} is not a plain name"));
            }
        }
        Ok(Self {
            key: key.clone(),
            arch,
            board: board.map(str::to_string),
        })
    }

    pub fn board_seg(&self) -> &str {
        self.board.as_deref().unwrap_or("-")
    }

    fn rel(&self) -> PathBuf {
        Path::new(self.arch.as_str())
            .join(self.board_seg())
            .join(self.key.as_str())
    }

    fn pin_prefix(&self) -> String {
        format!(
            "{}_{}_{}.",
            self.arch.as_str(),
            self.board_seg(),
            self.key.as_str()
        )
    }
}

impl std::fmt::Display for ArtifactId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{}/{}",
            self.arch.as_str(),
            self.board_seg(),
            &self.key.as_str()[..12]
        )
    }
}

/// A relative artifact path that stays inside the artifact.
pub fn safe_rel(path: &str) -> Result<&Path, String> {
    let p = Path::new(path);
    let ok = !path.is_empty()
        && !path.contains('\0')
        && p.components()
            .all(|c| matches!(c, std::path::Component::Normal(_)));
    if ok {
        Ok(p)
    } else {
        Err(format!(
            "artifact path {path:?} is not a plain relative path"
        ))
    }
}

#[derive(Debug)]
pub enum CacheError {
    Guard(GuardError),
    Io(&'static str, std::io::Error),
    /// A file does not match its record (design 8.2).
    Mismatch(String),
    Bad(String),
}

impl std::fmt::Display for CacheError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CacheError::Guard(e) => write!(f, "{e}"),
            CacheError::Io(op, e) => write!(f, "{op}: {e}"),
            CacheError::Mismatch(s) | CacheError::Bad(s) => f.write_str(s),
        }
    }
}

impl From<GuardError> for CacheError {
    fn from(e: GuardError) -> Self {
        CacheError::Guard(e)
    }
}

/// Removes its pin file when the task is done with the artifact.
pub struct Pin(PathBuf);
impl Drop for Pin {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// What an eviction pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Evicted {
    pub removed: Vec<String>,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

#[derive(Clone, Debug)]
pub struct Cache {
    root: PathBuf,
    limit_bytes: u64,
}

/// What a file takes on disk. Images are mostly holes, so their length says
/// little; a small file counts its length, not a whole block.
fn used_bytes(m: &std::fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    m.len().min(m.blocks() * 512)
}

fn dir_size(p: &Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(p) else {
        return 0;
    };
    rd.flatten()
        .map(|e| match e.file_type() {
            Ok(t) if t.is_dir() => dir_size(&e.path()),
            Ok(t) if t.is_file() => e.metadata().map(|m| used_bytes(&m)).unwrap_or(0),
            _ => 0,
        })
        .sum()
}

fn pid_alive(pid: i32) -> bool {
    pid > 0 && crate::procs::lookup(pid).is_some()
}

impl Cache {
    pub fn new(root: PathBuf, limit_bytes: u64) -> Self {
        Self { root, limit_bytes }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn entry_dir(&self, id: &ArtifactId) -> PathBuf {
        self.root.join(id.rel())
    }

    pub fn files_dir(&self, id: &ArtifactId) -> PathBuf {
        self.entry_dir(id).join(FILES)
    }

    /// Where a download of `id` keeps its partial files between attempts.
    pub fn partial_dir(&self, id: &ArtifactId) -> PathBuf {
        self.root.join(PARTIAL).join(id.rel())
    }

    fn load_manifest(&self) -> Manifest {
        Manifest::load(&self.root.join(MANIFEST)).unwrap_or_default()
    }

    fn save_manifest(&self, m: &Manifest) -> Result<(), CacheError> {
        // Forget what is gone, so the manifest does not grow for ever.
        let mut kept = Manifest::default();
        for p in m.paths().filter(|p| p.exists()) {
            kept.record(p.to_path_buf());
        }
        kept.save(&self.root.join(MANIFEST))
            .map_err(|e| CacheError::Io("save cache manifest", e))
    }

    /// Serialises changes of the cache between tasks and the worker core.
    fn lock(&self, guard: &FsGuard) -> Result<nix::fcntl::Flock<std::fs::File>, CacheError> {
        self.ensure_root(guard)?;
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join(".lock"))
            .map_err(|e| CacheError::Io("open cache lock", e))?;
        nix::fcntl::Flock::lock(f, nix::fcntl::FlockArg::LockExclusive)
            .map_err(|(_, e)| CacheError::Io("lock cache", e.into()))
    }

    /// Serialises two tasks that build or fetch the same artifact: the
    /// second one finds the first one's result.
    pub fn lock_artifact(
        &self,
        guard: &FsGuard,
        id: &ArtifactId,
    ) -> Result<nix::fcntl::Flock<std::fs::File>, CacheError> {
        self.ensure_root(guard)?;
        let name = format!(".lock-{}", id.pin_prefix().trim_end_matches('.'));
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.root.join(name))
            .map_err(|e| CacheError::Io("open artifact lock", e))?;
        nix::fcntl::Flock::lock(f, nix::fcntl::FlockArg::LockExclusive)
            .map_err(|(_, e)| CacheError::Io("lock artifact", e.into()))
    }

    fn ensure_root(&self, guard: &FsGuard) -> Result<(), CacheError> {
        if self.root.is_dir() {
            guard.check_write(&self.root)?;
            return Ok(());
        }
        let mut m = Manifest::default();
        guard.create_dir_all(&self.root, &mut m)?;
        // The root itself stays for good; only entries are ever deleted.
        Ok(())
    }

    /// Pins `id` for the life of the returned guard (and of this process).
    pub fn pin(&self, guard: &FsGuard, id: &ArtifactId) -> Result<Pin, CacheError> {
        self.ensure_root(guard)?;
        let dir = guard.check_write(&self.root.join(PINS))?;
        std::fs::create_dir_all(&dir).map_err(|e| CacheError::Io("mkdir pins", e))?;
        let file = dir.join(format!("{}{}", id.pin_prefix(), std::process::id()));
        std::fs::write(&file, b"").map_err(|e| CacheError::Io("write pin", e))?;
        Ok(Pin(file))
    }

    fn live_pins(&self) -> Vec<String> {
        let Ok(rd) = std::fs::read_dir(self.root.join(PINS)) else {
            return Vec::new();
        };
        rd.flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                let (prefix, pid) = name.rsplit_once('.')?;
                pid_alive(pid.parse().ok()?).then(|| format!("{prefix}."))
            })
            .collect()
    }

    /// The record of a complete entry, or `None`. Marks the entry as used.
    pub fn lookup(&self, id: &ArtifactId) -> Option<ArtifactRecord> {
        let dir = self.entry_dir(id);
        if !dir.join(COMPLETE).is_file() {
            return None;
        }
        let rec: ArtifactRecord =
            serde_json::from_slice(&std::fs::read(dir.join(RECORD)).ok()?).ok()?;
        let _ = std::fs::write(dir.join(USED), b"");
        Some(rec)
    }

    /// Checks every file of a complete entry against its record: presence,
    /// size and sha256. Also checks that the record is the one of `id`.
    pub fn verify(&self, id: &ArtifactId, rec: &ArtifactRecord) -> Result<(), CacheError> {
        if rec.key != id.key || rec.arch != id.arch || rec.board != id.board {
            return Err(CacheError::Mismatch(format!(
                "the record in the cache is for {}/{}/{}, not for {id}",
                rec.arch.as_str(),
                rec.board.as_deref().unwrap_or("-"),
                rec.key.short12(),
            )));
        }
        if rec.files.is_empty() {
            return Err(CacheError::Mismatch(
                "the artifact record lists no files".into(),
            ));
        }
        let files = self.files_dir(id);
        for f in &rec.files {
            let rel = safe_rel(&f.path).map_err(CacheError::Bad)?;
            let (sha, size) = sha256_file(&files.join(rel))
                .map_err(|e| CacheError::Mismatch(format!("{}: {}", f.path, e.kind())))?;
            if size != f.size || sha != f.sha256 {
                return Err(CacheError::Mismatch(format!(
                    "{}: sha256 {}.. size {size}, the record says {}.. size {}",
                    f.path,
                    &sha[..12],
                    f.sha256.chars().take(12).collect::<String>(),
                    f.size
                )));
            }
        }
        Ok(())
    }

    /// A fresh staging directory (with `files/` inside) for an artifact
    /// that is about to be stored.
    pub fn stage(&self, guard: &FsGuard, id: &ArtifactId) -> Result<PathBuf, CacheError> {
        let _l = self.lock(guard)?;
        let mut m = self.load_manifest();
        let dir = self
            .root
            .join(format!(".tmp-{}{}", id.pin_prefix(), std::process::id()));
        if dir.exists() {
            guard.remove_tree(&dir, &m)?;
        }
        let made = guard.create_dir_all(&dir.join(FILES), &mut m)?;
        self.save_manifest(&m)?;
        Ok(made.parent().unwrap_or(&dir).to_path_buf())
    }

    /// The resumable download directory of `id`, created on first use.
    pub fn partial(&self, guard: &FsGuard, id: &ArtifactId) -> Result<PathBuf, CacheError> {
        let _l = self.lock(guard)?;
        let mut m = self.load_manifest();
        let dir = self.partial_dir(id);
        let made = guard.create_dir_all(&dir.join(FILES), &mut m)?;
        self.save_manifest(&m)?;
        Ok(made.parent().unwrap_or(&dir).to_path_buf())
    }

    /// Turns a staging or partial directory into the entry of `id`:
    /// writes the record, then `.complete` last, then moves it into place.
    /// An entry that completed in the meantime wins.
    pub fn commit(
        &self,
        guard: &FsGuard,
        id: &ArtifactId,
        staged: &Path,
        rec: &ArtifactRecord,
    ) -> Result<(), CacheError> {
        let _l = self.lock(guard)?;
        let mut m = self.load_manifest();
        let staged = guard.check_write(staged)?;
        if !m.covers(&staged) {
            return Err(CacheError::Bad(
                "staging directory is not the worker's".into(),
            ));
        }
        let dest = guard.check_write(&self.entry_dir(id))?;
        if dest.join(COMPLETE).is_file() {
            guard.remove_tree(&staged, &m)?;
            return Ok(());
        }
        let io = |op: &'static str| move |e| CacheError::Io(op, e);
        std::fs::write(
            staged.join(RECORD),
            serde_json::to_vec_pretty(rec).expect("record serialises"),
        )
        .map_err(io("write record"))?;
        std::fs::write(staged.join(USED), b"").map_err(io("write used"))?;
        let done = std::fs::File::create(staged.join(COMPLETE)).map_err(io("write .complete"))?;
        done.sync_all().map_err(io("sync .complete"))?;
        if dest.exists() {
            // An incomplete leftover of ours.
            guard.remove_tree(&dest, &m)?;
        }
        if let Some(parent) = dest.parent() {
            guard.create_dir_all(parent, &mut m)?;
        }
        std::fs::rename(&staged, &dest).map_err(io("move artifact into place"))?;
        m.record(dest);
        self.save_manifest(&m)
    }

    /// Removes an entry that failed its integrity check, so that a fresh
    /// build or download can take its place.
    pub fn discard(&self, guard: &FsGuard, id: &ArtifactId) -> Result<(), CacheError> {
        let _l = self.lock(guard)?;
        let m = self.load_manifest();
        guard.remove_tree(&self.entry_dir(id), &m)?;
        self.save_manifest(&m)
    }

    /// Total size and the complete entries, least recently used first.
    fn entries(&self) -> Vec<(PathBuf, String, BuildKey, u64, SystemTime)> {
        let mut out = Vec::new();
        for arch in Arch::ALL {
            let Ok(boards) = std::fs::read_dir(self.root.join(arch.as_str())) else {
                continue;
            };
            for b in boards.flatten() {
                let Ok(keys) = std::fs::read_dir(b.path()) else {
                    continue;
                };
                for k in keys.flatten() {
                    let dir = k.path();
                    let key = k.file_name().to_string_lossy().into_owned();
                    let used = std::fs::metadata(dir.join(USED))
                        .or_else(|_| std::fs::metadata(&dir))
                        .and_then(|m| m.modified())
                        .unwrap_or(SystemTime::UNIX_EPOCH);
                    let prefix = format!(
                        "{}_{}_{}.",
                        arch.as_str(),
                        b.file_name().to_string_lossy(),
                        key
                    );
                    out.push((
                        dir.clone(),
                        prefix,
                        BuildKey::new(key),
                        dir_size(&dir),
                        used,
                    ));
                }
            }
        }
        out.sort_by_key(|e| e.4);
        out
    }

    /// Bytes the cache holds, downloads in progress included.
    pub fn size(&self) -> u64 {
        dir_size(&self.root)
    }

    /// Evicts least recently used entries until the cache holds at most
    /// `target` bytes (`None`: the configured limit). Pinned entries stay,
    /// whatever the size. Staging directories of dead tasks are removed.
    pub fn evict(
        &self,
        guard: &FsGuard,
        pinned: &[BuildKey],
        target: Option<u64>,
    ) -> Result<Evicted, CacheError> {
        if !self.root.is_dir() {
            return Ok(Evicted::default());
        }
        let _l = self.lock(guard)?;
        let m = self.load_manifest();
        let mut out = Evicted {
            bytes_before: self.size(),
            ..Default::default()
        };
        let mut total = out.bytes_before;
        if let Ok(rd) = std::fs::read_dir(&self.root) {
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let dead = name.starts_with(".tmp-")
                    && name
                        .rsplit_once('.')
                        .and_then(|(_, p)| p.parse::<i32>().ok())
                        .map(|p| !pid_alive(p))
                        .unwrap_or(true);
                if dead {
                    let sz = dir_size(&e.path());
                    if guard.remove_tree(&e.path(), &m).is_ok() {
                        total = total.saturating_sub(sz);
                        out.removed.push(name);
                    }
                }
            }
        }
        let target = target.unwrap_or(self.limit_bytes);
        let live = self.live_pins();
        // Downloads nobody works on go before complete artifacts.
        let mut victims: Vec<(PathBuf, String, BuildKey, u64, SystemTime)> = Vec::new();
        for arch in Arch::ALL {
            let base = self.root.join(PARTIAL).join(arch.as_str());
            let Ok(boards) = std::fs::read_dir(&base) else {
                continue;
            };
            for b in boards.flatten() {
                let Ok(keys) = std::fs::read_dir(b.path()) else {
                    continue;
                };
                for k in keys.flatten() {
                    let key = k.file_name().to_string_lossy().into_owned();
                    let prefix = format!(
                        "{}_{}_{}.",
                        arch.as_str(),
                        b.file_name().to_string_lossy(),
                        key
                    );
                    victims.push((
                        k.path(),
                        prefix,
                        BuildKey::new(key),
                        dir_size(&k.path()),
                        SystemTime::UNIX_EPOCH,
                    ));
                }
            }
        }
        victims.extend(self.entries());
        for (dir, prefix, key, size, _) in victims {
            if total <= target {
                break;
            }
            if pinned.contains(&key) || live.contains(&prefix) {
                continue;
            }
            match guard.remove_tree(&dir, &m) {
                Ok(()) => {
                    total = total.saturating_sub(size);
                    out.removed.push(prefix.trim_end_matches('.').to_string());
                }
                Err(e) => tracing::warn!("cache entry not evicted: {e}"),
            }
        }
        self.save_manifest(&m)?;
        out.bytes_after = total;
        Ok(out)
    }

    /// Keeps the input list of a key next to the cache, so two keys of one
    /// sha can be compared later (design 8.1).
    pub fn save_inputs(
        &self,
        guard: &FsGuard,
        key: &BuildKey,
        inputs: &[fleet_proto::KeyInput],
    ) -> Result<(), CacheError> {
        self.ensure_root(guard)?;
        let file = guard.check_write(&crate::buildkey::inputs_file(&self.root, key))?;
        if let Some(p) = file.parent() {
            std::fs::create_dir_all(p).map_err(|e| CacheError::Io("mkdir inputs", e))?;
        }
        std::fs::write(&file, serde_json::to_vec(inputs).expect("inputs serialise"))
            .map_err(|e| CacheError::Io("write inputs", e))
    }

    pub fn load_inputs(&self, key: &BuildKey) -> Option<Vec<fleet_proto::KeyInput>> {
        let k = key.as_str();
        if k.is_empty() || !k.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        serde_json::from_slice(&std::fs::read(crate::buildkey::inputs_file(&self.root, key)).ok()?)
            .ok()
    }
}

/// Display helper: the first 12 characters of a key.
pub trait Short12 {
    fn short12(&self) -> &str;
}
impl Short12 for BuildKey {
    fn short12(&self) -> &str {
        &self.as_str()[..self.as_str().len().min(12)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::{ArtifactFile, ArtifactKind, MachineId};

    fn key(c: char) -> BuildKey {
        BuildKey::new(c.to_string().repeat(64))
    }

    fn put(cache: &Cache, guard: &FsGuard, id: &ArtifactId, data: &[u8]) -> ArtifactRecord {
        let st = cache.stage(guard, id).unwrap();
        std::fs::write(st.join("files/disk.img"), data).unwrap();
        let rec = ArtifactRecord {
            key: id.key.clone(),
            arch: id.arch,
            board: id.board.clone(),
            kind: ArtifactKind::ImageSet,
            built_on: MachineId::new("testhost"),
            files: vec![ArtifactFile {
                path: "disk.img".into(),
                size: data.len() as u64,
                sha256: crate::buildkey::sha256_hex(data),
            }],
            kernel_tag: None,
        };
        cache.commit(guard, id, &st, &rec).unwrap();
        rec
    }

    fn setup() -> (tempfile::TempDir, FsGuard, Cache) {
        let t = tempfile::tempdir().unwrap();
        let farm = t.path().canonicalize().unwrap().join("farm");
        std::fs::create_dir_all(&farm).unwrap();
        let guard = FsGuard::new(&[farm.to_str().unwrap()], &[]);
        let cache = Cache::new(farm.join("cache"), 1 << 30);
        (t, guard, cache)
    }

    #[test]
    fn holes_do_not_count_toward_the_size() {
        let t = tempfile::tempdir().unwrap();
        let f = std::fs::File::create(t.path().join("disk.img")).unwrap();
        f.set_len(1 << 30).unwrap();
        std::fs::write(t.path().join("small"), b"12345").unwrap();
        let used = dir_size(t.path());
        assert!((5..1 << 20).contains(&used), "{used}");
    }

    #[test]
    fn complete_marker_and_integrity() {
        let (_t, guard, cache) = setup();
        let id = ArtifactId::new(&key('a'), Arch::X86_64, None).unwrap();
        assert!(cache.lookup(&id).is_none());
        let rec = put(&cache, &guard, &id, b"image-bytes");
        assert_eq!(cache.lookup(&id), Some(rec.clone()));
        cache.verify(&id, &rec).unwrap();
        // The rpi5 artifact of the same key is another artifact.
        let pi = ArtifactId::new(&key('a'), Arch::X86_64, Some("rpi5")).unwrap();
        assert!(cache.lookup(&pi).is_none());
        assert!(matches!(
            cache.verify(&pi, &rec),
            Err(CacheError::Mismatch(_))
        ));
        // A flipped byte is found.
        std::fs::write(cache.files_dir(&id).join("disk.img"), b"image-bytez").unwrap();
        assert!(matches!(
            cache.verify(&id, &rec),
            Err(CacheError::Mismatch(_))
        ));
        // Without `.complete` the entry does not exist.
        std::fs::remove_file(cache.entry_dir(&id).join(COMPLETE)).unwrap();
        assert!(cache.lookup(&id).is_none());
    }

    #[test]
    fn lru_eviction_spares_pinned_keys() {
        let (_t, guard, cache) = setup();
        let ids: Vec<ArtifactId> = ['a', 'b', 'c', 'd']
            .iter()
            .map(|c| ArtifactId::new(&key(*c), Arch::Aarch64, None).unwrap())
            .collect();
        for (i, id) in ids.iter().enumerate() {
            put(&cache, &guard, id, &vec![b'x'; 100_000]);
            // Distinct, increasing use times.
            let when = SystemTime::now() - std::time::Duration::from_secs(1000 - 100 * i as u64);
            let f = std::fs::File::options()
                .write(true)
                .open(cache.entry_dir(id).join(USED))
                .unwrap();
            f.set_modified(when).unwrap();
        }
        // `a` is the oldest but pinned by a running task; `b` is pinned by
        // the worker core's set. `c` goes, `d` (newest) stays.
        let _pin = cache.pin(&guard, &ids[0]).unwrap();
        let ev = cache.evict(&guard, &[key('b')], Some(350_000)).unwrap();
        assert_eq!(ev.removed.len(), 1, "{ev:?}");
        assert!(cache.lookup(&ids[0]).is_some());
        assert!(cache.lookup(&ids[1]).is_some());
        assert!(cache.lookup(&ids[2]).is_none());
        assert!(cache.lookup(&ids[3]).is_some());
        // Pins hold even when the target cannot be met.
        let ev = cache.evict(&guard, &[key('b')], Some(0)).unwrap();
        assert!(cache.lookup(&ids[0]).is_some() && cache.lookup(&ids[1]).is_some());
        assert!(cache.lookup(&ids[3]).is_none());
        assert!(ev.bytes_after > 0);
        // A pin of a dead process does not hold.
        drop(_pin);
        std::fs::write(
            cache
                .root()
                .join(PINS)
                .join(format!("{}2147483646", ids[0].pin_prefix())),
            b"",
        )
        .unwrap();
        cache.evict(&guard, &[key('b')], Some(0)).unwrap();
        assert!(cache.lookup(&ids[0]).is_none());
        assert!(cache.lookup(&ids[1]).is_some());
    }

    #[test]
    fn the_guard_decides_where_the_cache_may_live() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        std::fs::create_dir_all(base.join("farm")).unwrap();
        let guard = FsGuard::new(&[base.join("farm").to_str().unwrap()], &[]);
        let cache = Cache::new(base.join("elsewhere"), 1000);
        let id = ArtifactId::new(&key('a'), Arch::X86_64, None).unwrap();
        assert!(cache.stage(&guard, &id).is_err());
        assert!(!base.join("elsewhere").exists());
        assert!(ArtifactId::new(&BuildKey::new("../../etc"), Arch::X86_64, None).is_err());
        assert!(ArtifactId::new(&key('a'), Arch::X86_64, Some("../x")).is_err());
        assert!(
            safe_rel("../x").is_err() && safe_rel("/abs").is_err() && safe_rel("a/b.img").is_ok()
        );
    }
}
