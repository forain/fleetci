//! Task workspaces (design 10.3, 10.5).
//!
//! One directory per task attempt under a farm root. Everything the worker
//! creates there is recorded in a manifest that lives in the worker's state
//! directory, and only recorded paths are ever deleted. All filesystem
//! access goes through the [`FsGuard`].

use crate::guard::{FsGuard, GuardError, Manifest};
use fleet_proto::{
    BuildKey, CommandResult, EvidenceMeta, HeldImages, InfraCause, MachinePolicy, TaskId,
    TaskResult, TaskSpec,
};
use std::path::{Path, PathBuf};

/// Directory under each farm root that holds the task workspaces.
pub const WORKSPACES_DIR: &str = "ws";

/// The directory name of a task attempt. Task ids come from the server, but
/// they end up in paths, so only plain names are accepted.
pub fn task_dir_name(id: &TaskId, attempt: u32) -> Result<String, String> {
    let s = id.as_str();
    let ok = !s.is_empty()
        && s.len() <= 120
        && !s.starts_with('.')
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !ok {
        return Err(format!("task id {s:?} is not a plain name"));
    }
    Ok(format!("{s}.a{attempt}"))
}

/// Where the workspace of a task goes under `root`.
pub fn workspace_path(root: &Path, dir_name: &str) -> PathBuf {
    root.join(WORKSPACES_DIR).join(dir_name)
}

/// A created workspace and the record of what was created for it.
#[derive(Debug)]
pub struct Workspace {
    pub dir: PathBuf,
    pub manifest: Manifest,
    manifest_file: PathBuf,
}

impl Workspace {
    /// Creates the workspace directory. An existing directory is refused:
    /// the worker did not create it, so it could never delete it either.
    pub fn create(guard: &FsGuard, dir: &Path, manifest_file: &Path) -> Result<Self, GuardError> {
        let resolved = guard.check_write(dir)?;
        if resolved.exists() {
            return Err(GuardError::Io {
                op: "create workspace",
                path: resolved,
                source: std::io::Error::new(std::io::ErrorKind::AlreadyExists, "already exists"),
            });
        }
        let mut manifest = Manifest::default();
        let dir = guard.create_dir_all(&resolved, &mut manifest)?;
        // Parents shared with other tasks (`<root>/ws`) stay: only the
        // workspace itself belongs to this task.
        let mut own = Manifest::default();
        own.record(dir.clone());
        let ws = Self {
            dir,
            manifest: own,
            manifest_file: manifest_file.to_path_buf(),
        };
        ws.save()?;
        Ok(ws)
    }

    /// Persists the manifest. Call after a prepare step created more paths
    /// outside the workspace directory.
    pub fn save(&self) -> Result<(), GuardError> {
        self.manifest
            .save(&self.manifest_file)
            .map_err(|source| GuardError::Io {
                op: "save manifest",
                path: self.manifest_file.clone(),
                source,
            })
    }

    /// Deletes everything the manifest records (garbage collection, 10.5).
    /// Returns the first refusal or error but keeps going.
    pub fn remove(guard: &FsGuard, manifest_file: &Path) -> Result<(), GuardError> {
        let manifest = match Manifest::load(manifest_file) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(source) => {
                return Err(GuardError::Io {
                    op: "load manifest",
                    path: manifest_file.to_path_buf(),
                    source,
                })
            }
        };
        let mut first_err = None;
        let paths: Vec<PathBuf> = manifest.paths().map(|p| p.to_path_buf()).collect();
        // Children before parents.
        for p in paths.iter().rev() {
            if let Err(e) = guard.remove_tree(p, &manifest) {
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// A prepare step failed; the task ends as an infrastructure error.
#[derive(Debug, Clone)]
pub struct PrepareError {
    pub cause: InfraCause,
    pub detail: String,
}

/// Follows a task's scrubbed output line by line. The seam for the
/// `runtests` ledger parser of a later phase.
pub trait LineObserver: Send {
    /// One complete, scrubbed line. Returns the commands that reached their
    /// final status with it.
    fn line(&mut self, line: &str) -> Vec<CommandResult>;
    /// Last chance to fill `commands`, `final_lines_seen` and `boots_seen`.
    fn finish(&mut self, result: &mut TaskResult);
}

/// Why the artifact cache is to be cut down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheNeed {
    /// The routine pass: down to the configured size.
    Limit,
    /// The disk is below its floor: down to the configured low-disk size.
    LowDisk,
    /// The next task would not find room: this many bytes less, but the
    /// image set used last stays, as the base of the next transfer.
    Room(u64),
}

/// Why evidence did not reach the server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendError {
    /// It is away, has no room, or does not know how yet.
    Later(String),
    /// It never will.
    Never(String),
}

/// Task-kind specific behaviour around the generic executor. The default
/// does nothing: the task runs in an empty workspace.
///
/// Later phases plug in here: git worktree creation from the local mirror
/// (`prepare`) and the per-command ledger (`observer`).
pub trait TaskHooks: Send + Sync + 'static {
    /// Fills the fresh workspace before the task starts. Runs on a blocking
    /// thread. Every path it creates must go through `guard` and, when it
    /// lies outside `ws.dir`, into `ws.manifest`.
    fn prepare(
        &self,
        _spec: &TaskSpec,
        _ws: &mut Workspace,
        _guard: &FsGuard,
    ) -> Result<(), PrepareError> {
        Ok(())
    }

    /// An observer for the task's output, if its kind has a ledger.
    fn observer(&self, _spec: &TaskSpec) -> Option<Box<dyn LineObserver>> {
        None
    }

    /// The command line of a task whose kind the worker runs by itself
    /// (the server sends no argv for it). `None`: the task's own argv.
    fn argv(&self, _spec: &TaskSpec) -> Option<Vec<String>> {
        None
    }

    /// What the configuration of these hooks can run beyond the plain task
    /// kinds (`MachineInfo::capabilities`).
    fn capabilities(&self) -> Vec<String> {
        Vec::new()
    }

    /// The complete image sets in the artifact cache. `None`: not known.
    /// Called with every heartbeat, so it must be quick.
    fn held(&self) -> Option<Vec<HeldImages>> {
        None
    }

    /// How much the artifact cache may hold.
    fn image_cache_mb(&self) -> Option<u64> {
        None
    }

    /// Image sets that must stay until the next call says otherwise.
    fn keep_images(&self, _guard: &FsGuard, _keys: &[BuildKey]) {}

    /// Called often while no speed test runs here: whatever one changed on
    /// this machine is undone ([`crate::controls`]). Must return at once.
    fn restore_host(&self) {}

    /// Whether there is a server that takes evidence ([`crate::evidence`]).
    fn takes_evidence(&self) -> bool {
        false
    }

    /// Sends one archive. Blocking, on a thread of its own.
    fn send_evidence(
        &self,
        _task: &TaskId,
        _attempt: u32,
        _name: &str,
        _meta: &EvidenceMeta,
        _file: &Path,
    ) -> Result<(), SendError> {
        Err(SendError::Never("nobody takes it".into()))
    }

    /// The server sent a (new) machine policy.
    fn policy(&self, _policy: &MachinePolicy) {}

    /// Collects what the hooks keep on disk beyond task workspaces (the
    /// artifact cache, design 10.5). `pinned` are the build keys of the
    /// tasks this worker holds; `need` says how much has to go. Runs on a blocking thread; deletions go through `guard`.
    fn gc(&self, _guard: &FsGuard, _pinned: &[BuildKey], _need: CacheNeed) {}
}

/// No preparation, no ledger.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoHooks;
impl TaskHooks for NoHooks {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_dir_names_are_plain() {
        assert_eq!(
            task_dir_name(&TaskId::new("j-000123.t7"), 2).unwrap(),
            "j-000123.t7.a2"
        );
        for bad in ["", ".", "..", "../x", "a/b", "a b", ".hidden", "x\ny", "é"] {
            assert!(task_dir_name(&TaskId::new(bad), 1).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn create_then_remove_only_what_was_created() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        let farm = base.join("farm");
        std::fs::create_dir_all(&farm).unwrap();
        let guard = FsGuard::new(&[farm.to_str().unwrap()], &[]);
        let mf = base.join("manifest.json");
        let dir = workspace_path(&farm, "j-1.t1.a1");
        let ws = Workspace::create(&guard, &dir, &mf).unwrap();
        std::fs::write(ws.dir.join("out"), b"x").unwrap();
        // A second task shares `<farm>/ws`.
        std::fs::create_dir_all(farm.join("ws/other")).unwrap();
        // The same workspace cannot be created twice.
        assert!(Workspace::create(&guard, &dir, &base.join("m2.json")).is_err());
        Workspace::remove(&guard, &mf).unwrap();
        assert!(!dir.exists());
        assert!(
            farm.join("ws/other").exists(),
            "shared parent and siblings stay"
        );
        // Removing again, or with no manifest at all, is fine.
        Workspace::remove(&guard, &mf).unwrap();
        Workspace::remove(&guard, &base.join("never.json")).unwrap();
    }

    #[test]
    fn workspace_outside_the_farm_is_refused() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        std::fs::create_dir_all(base.join("farm")).unwrap();
        let guard = FsGuard::new(&[base.join("farm").to_str().unwrap()], &[]);
        let e = Workspace::create(&guard, &base.join("elsewhere/ws"), &base.join("m.json"))
            .unwrap_err();
        assert!(matches!(e, GuardError::OutsideFarm { .. }));
        assert!(!base.join("elsewhere").exists());
    }

    #[test]
    fn a_tampered_manifest_cannot_delete_outside_the_farm() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        std::fs::create_dir_all(base.join("farm")).unwrap();
        std::fs::create_dir_all(base.join("precious")).unwrap();
        let guard = FsGuard::new(&[base.join("farm").to_str().unwrap()], &[]);
        let mut m = Manifest::default();
        m.record(base.join("precious"));
        let mf = base.join("m.json");
        m.save(&mf).unwrap();
        assert!(Workspace::remove(&guard, &mf).is_err());
        assert!(base.join("precious").exists());
    }
}
