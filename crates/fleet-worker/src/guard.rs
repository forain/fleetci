//! Filesystem guard (design 10.4, policy 4.8).
//!
//! Every path the worker creates, writes or deletes on behalf of a task is
//! canonicalised (symlinks resolved, also when the leaf does not exist yet)
//! and then checked: it must lie under one of the farm roots and must not
//! touch a protected path. Deletions are further limited to paths recorded
//! in the workspace manifest, i.e. things the worker itself created.

use std::collections::BTreeSet;
use std::io;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, thiserror::Error)]
pub enum GuardError {
    #[error("path is not absolute: {0}")]
    NotAbsolute(PathBuf),
    #[error("path {path} resolves to {resolved}, outside the farm roots")]
    OutsideFarm { path: PathBuf, resolved: PathBuf },
    #[error("path {path} resolves to {resolved}, which touches protected path {protected}")]
    Protected {
        path: PathBuf,
        resolved: PathBuf,
        protected: PathBuf,
    },
    #[error("path {0} is a farm root itself and is never deleted")]
    IsFarmRoot(PathBuf),
    #[error("path {0} was not created by the worker (not in the workspace manifest)")]
    NotInManifest(PathBuf),
    #[error("cannot resolve {path}: {source}")]
    Resolve { path: PathBuf, source: io::Error },
    #[error("{op} {path}: {source}")]
    Io {
        op: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    #[error("no farm roots configured")]
    NoRoots,
}

/// Expands a leading `~/` with `$HOME`. Policy paths may be written that way.
pub fn expand_home(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/") {
        if let Some(home) = std::env::var_os("HOME") {
            return Path::new(&home).join(rest);
        }
    }
    if p == "~" {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home);
        }
    }
    PathBuf::from(p)
}

/// Resolves `path` to its canonical form without requiring the leaf (or any
/// trailing part) to exist. Symlinks in the existing prefix are resolved;
/// `.` and `..` are applied after resolution, so `a/link/..` goes to the
/// parent of the link's target, as the kernel would.
pub fn canonicalize_lenient(path: &Path) -> Result<PathBuf, GuardError> {
    if !path.is_absolute() {
        return Err(GuardError::NotAbsolute(path.to_path_buf()));
    }
    let mut cur = PathBuf::from("/");
    // Once a component does not exist nothing below it can be a symlink.
    let mut missing = false;
    for comp in path.components() {
        match comp {
            Component::RootDir | Component::Prefix(_) | Component::CurDir => {}
            Component::ParentDir => {
                cur.pop();
            }
            Component::Normal(name) => {
                cur.push(name);
                if missing {
                    continue;
                }
                match std::fs::symlink_metadata(&cur) {
                    Ok(_) => {
                        // Resolves the symlink (if any). A dangling or looping
                        // link is refused: its target cannot be vetted.
                        cur =
                            std::fs::canonicalize(&cur).map_err(|source| GuardError::Resolve {
                                path: path.to_path_buf(),
                                source,
                            })?;
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => missing = true,
                    Err(source) => {
                        return Err(GuardError::Resolve {
                            path: path.to_path_buf(),
                            source,
                        })
                    }
                }
            }
        }
    }
    Ok(cur)
}

/// The allowlist/denylist check. Cheap to clone and rebuild on `Config`.
#[derive(Clone, Debug, Default)]
pub struct FsGuard {
    roots: Vec<PathBuf>,
    protected: Vec<PathBuf>,
}

impl FsGuard {
    /// Builds a guard from policy strings. Roots and protected paths are
    /// canonicalised now; relative entries are ignored (a relative root would
    /// depend on the working directory).
    pub fn new<S: AsRef<str>>(farm_roots: &[S], protected_paths: &[S]) -> Self {
        let canon = |v: &[S]| -> Vec<PathBuf> {
            v.iter()
                .map(|s| expand_home(s.as_ref()))
                .filter(|p| p.is_absolute())
                .filter_map(|p| canonicalize_lenient(&p).ok())
                .filter(|p| p != Path::new("/"))
                .collect()
        };
        Self {
            roots: canon(farm_roots),
            protected: canon(protected_paths),
        }
    }

    /// Canonical farm roots.
    pub fn roots(&self) -> &[PathBuf] {
        &self.roots
    }

    fn resolve(&self, path: &Path) -> Result<PathBuf, GuardError> {
        if self.roots.is_empty() {
            return Err(GuardError::NoRoots);
        }
        // Protected paths are re-resolved on every check so that a symlink
        // created later inside one does not open a second name for it.
        canonicalize_lenient(path)
    }

    fn check_protected(
        &self,
        path: &Path,
        resolved: &Path,
        also_parents: bool,
    ) -> Result<(), GuardError> {
        for p in &self.protected {
            if resolved.starts_with(p) || (also_parents && p.starts_with(resolved)) {
                return Err(GuardError::Protected {
                    path: path.to_path_buf(),
                    resolved: resolved.to_path_buf(),
                    protected: p.clone(),
                });
            }
        }
        Ok(())
    }

    /// Checks a path the worker wants to create or write. Returns the
    /// canonical path, which is what the caller must then use.
    pub fn check_write(&self, path: &Path) -> Result<PathBuf, GuardError> {
        let resolved = self.resolve(path)?;
        if !self.roots.iter().any(|r| resolved.starts_with(r)) {
            return Err(GuardError::OutsideFarm {
                path: path.to_path_buf(),
                resolved,
            });
        }
        self.check_protected(path, &resolved, false)?;
        Ok(resolved)
    }

    /// Checks a program a task wants to execute. Reading system binaries is
    /// fine; anything inside a protected path is not.
    pub fn check_exec(&self, path: &Path) -> Result<PathBuf, GuardError> {
        let resolved = canonicalize_lenient(path)?;
        self.check_protected(path, &resolved, false)?;
        Ok(resolved)
    }

    /// Checks a deletion: strictly inside a farm root, not a parent of or
    /// inside a protected path, and recorded in `manifest` (the path itself
    /// or one of its parents was created by the worker).
    pub fn check_delete(&self, path: &Path, manifest: &Manifest) -> Result<PathBuf, GuardError> {
        let resolved = self.resolve(path)?;
        if self.roots.iter().any(|r| r == &resolved) {
            return Err(GuardError::IsFarmRoot(resolved));
        }
        if !self.roots.iter().any(|r| resolved.starts_with(r)) {
            return Err(GuardError::OutsideFarm {
                path: path.to_path_buf(),
                resolved,
            });
        }
        self.check_protected(path, &resolved, true)?;
        if !manifest.covers(&resolved) {
            return Err(GuardError::NotInManifest(resolved));
        }
        Ok(resolved)
    }

    /// `mkdir -p` under the guard. Every directory that did not exist before
    /// is recorded in `manifest`.
    pub fn create_dir_all(
        &self,
        path: &Path,
        manifest: &mut Manifest,
    ) -> Result<PathBuf, GuardError> {
        let resolved = self.check_write(path)?;
        let mut missing = Vec::new();
        let mut p = resolved.as_path();
        while !p.exists() {
            missing.push(p.to_path_buf());
            match p.parent() {
                Some(parent) => p = parent,
                None => break,
            }
        }
        std::fs::create_dir_all(&resolved).map_err(|source| GuardError::Io {
            op: "mkdir",
            path: resolved.clone(),
            source,
        })?;
        for m in missing.into_iter().rev() {
            manifest.record(m);
        }
        Ok(resolved)
    }

    /// Writes a file under the guard and records it.
    pub fn write_file(
        &self,
        path: &Path,
        data: &[u8],
        manifest: &mut Manifest,
    ) -> Result<PathBuf, GuardError> {
        let resolved = self.check_write(path)?;
        let existed = resolved.exists();
        std::fs::write(&resolved, data).map_err(|source| GuardError::Io {
            op: "write",
            path: resolved.clone(),
            source,
        })?;
        if !existed {
            manifest.record(resolved.clone());
        }
        Ok(resolved)
    }

    /// Removes a file or a whole tree under the guard. A path that is already
    /// gone is not an error. Symlinks inside the tree are removed, never
    /// followed.
    pub fn remove_tree(&self, path: &Path, manifest: &Manifest) -> Result<(), GuardError> {
        // The leaf itself may be a symlink the worker created: delete the
        // link, not its target, so resolve only the parent.
        let (parent, leaf) = match (path.parent(), path.file_name()) {
            (Some(p), Some(l)) => (p, l),
            _ => return Err(GuardError::IsFarmRoot(path.to_path_buf())),
        };
        let lexical = canonicalize_lenient(parent)?.join(leaf);
        let meta = match std::fs::symlink_metadata(&lexical) {
            Ok(m) => m,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(source) => {
                return Err(GuardError::Io {
                    op: "stat",
                    path: lexical,
                    source,
                })
            }
        };
        if meta.file_type().is_symlink() {
            // Check where the link lives, not where it points.
            let parent_resolved = self.check_write(parent)?;
            let link = parent_resolved.join(leaf);
            self.check_protected(path, &link, true)?;
            if !manifest.covers(&link) {
                return Err(GuardError::NotInManifest(link));
            }
            return std::fs::remove_file(&link).map_err(|source| GuardError::Io {
                op: "unlink",
                path: link,
                source,
            });
        }
        let resolved = self.check_delete(path, manifest)?;
        let r = if meta.is_dir() {
            std::fs::remove_dir_all(&resolved)
        } else {
            std::fs::remove_file(&resolved)
        };
        match r {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(GuardError::Io {
                op: "remove",
                path: resolved,
                source,
            }),
        }
    }
}

/// The paths a worker created for one task (design 10.4). Persisted as JSON
/// in the worker's state directory, never inside the workspace itself.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Manifest {
    created: BTreeSet<PathBuf>,
}

impl Manifest {
    pub fn record(&mut self, path: PathBuf) {
        self.created.insert(path);
    }

    /// True when `path` or one of its parents was created by the worker.
    pub fn covers(&self, path: &Path) -> bool {
        path.ancestors().any(|a| self.created.contains(a))
    }

    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        self.created.iter().map(|p| p.as_path())
    }

    pub fn is_empty(&self) -> bool {
        self.created.is_empty()
    }

    pub fn load(file: &Path) -> io::Result<Self> {
        let s = std::fs::read(file)?;
        serde_json::from_slice(&s).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    pub fn save(&self, file: &Path) -> io::Result<()> {
        let tmp = file.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(self).expect("manifest serialises"))?;
        std::fs::rename(&tmp, file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    struct Fx {
        _t: tempfile::TempDir,
        farm: PathBuf,
        outside: PathBuf,
        guard: FsGuard,
    }

    fn fx() -> Fx {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        let farm = base.join("farm");
        let outside = base.join("outside");
        std::fs::create_dir_all(farm.join("keepout")).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("precious"), b"x").unwrap();
        let guard = FsGuard::new(
            &[farm.to_str().unwrap().to_string()],
            &[farm.join("keepout").to_str().unwrap().to_string()],
        );
        Fx {
            _t: t,
            farm,
            outside,
            guard,
        }
    }

    #[test]
    fn allows_paths_under_the_farm_root_even_when_missing() {
        let f = fx();
        let p = f.farm.join("ws/j-1.t1/build/out.img");
        assert_eq!(f.guard.check_write(&p).unwrap(), p);
        assert_eq!(f.guard.check_write(&f.farm).unwrap(), f.farm);
    }

    #[test]
    fn refuses_outside_relative_and_prefix_lookalikes() {
        let f = fx();
        assert!(matches!(
            f.guard.check_write(&f.outside.join("x")),
            Err(GuardError::OutsideFarm { .. })
        ));
        assert!(matches!(
            f.guard.check_write(Path::new("farm/x")),
            Err(GuardError::NotAbsolute(_))
        ));
        // "<farm>-evil" shares a string prefix with the root but is a sibling.
        let sibling = PathBuf::from(format!("{}-evil/x", f.farm.display()));
        assert!(matches!(
            f.guard.check_write(&sibling),
            Err(GuardError::OutsideFarm { .. })
        ));
        assert!(matches!(
            f.guard.check_write(Path::new("/")),
            Err(GuardError::OutsideFarm { .. })
        ));
    }

    #[test]
    fn refuses_dotdot_escape() {
        let f = fx();
        let p = f.farm.join("ws/../../outside/precious");
        assert!(matches!(
            f.guard.check_write(&p),
            Err(GuardError::OutsideFarm { .. })
        ));
        // Missing directories followed by enough `..` to climb out.
        let p = f.farm.join("nope/nope2/../../../outside/x");
        assert!(matches!(
            f.guard.check_write(&p),
            Err(GuardError::OutsideFarm { .. })
        ));
        // `..` that stays inside is fine and is normalised away.
        let p = f.farm.join("ws/../ws2/file");
        assert_eq!(f.guard.check_write(&p).unwrap(), f.farm.join("ws2/file"));
    }

    #[test]
    fn refuses_symlink_escape() {
        let f = fx();
        symlink(&f.outside, f.farm.join("link")).unwrap();
        // Existing target through the link.
        let e = f
            .guard
            .check_write(&f.farm.join("link/precious"))
            .unwrap_err();
        assert!(matches!(e, GuardError::OutsideFarm { .. }), "{e}");
        // Not-yet-existing leaf through the link.
        let e = f
            .guard
            .check_write(&f.farm.join("link/new/deep/file"))
            .unwrap_err();
        assert!(matches!(e, GuardError::OutsideFarm { .. }), "{e}");
        // The link itself resolves outside.
        assert!(f.guard.check_write(&f.farm.join("link")).is_err());
        // A chain of links.
        symlink(f.farm.join("link"), f.farm.join("link2")).unwrap();
        assert!(f.guard.check_write(&f.farm.join("link2/x")).is_err());
    }

    #[test]
    fn symlink_then_dotdot_follows_the_link_target() {
        let f = fx();
        std::fs::create_dir_all(f.outside.join("deep/er")).unwrap();
        symlink(f.outside.join("deep/er"), f.farm.join("l")).unwrap();
        // Lexically `<farm>/l/../x` looks like `<farm>/x`; really it is `<outside>/deep/x`.
        let e = f.guard.check_write(&f.farm.join("l/../x")).unwrap_err();
        assert!(matches!(e, GuardError::OutsideFarm { .. }), "{e}");
    }

    #[test]
    fn refuses_dangling_symlink() {
        let f = fx();
        symlink(
            f.outside.join("does-not-exist-yet"),
            f.farm.join("dangling"),
        )
        .unwrap();
        assert!(matches!(
            f.guard.check_write(&f.farm.join("dangling")),
            Err(GuardError::Resolve { .. })
        ));
        assert!(f.guard.check_write(&f.farm.join("dangling/x")).is_err());
    }

    #[test]
    fn protected_wins_over_farm_root() {
        let f = fx();
        let e = f.guard.check_write(&f.farm.join("keepout/x")).unwrap_err();
        assert!(matches!(e, GuardError::Protected { .. }), "{e}");
        assert!(f.guard.check_write(&f.farm.join("keepout")).is_err());
        // Also through a symlink inside the farm.
        symlink(f.farm.join("keepout"), f.farm.join("alias")).unwrap();
        let e = f.guard.check_write(&f.farm.join("alias/x")).unwrap_err();
        assert!(matches!(e, GuardError::Protected { .. }), "{e}");
        // A sibling with the same string prefix is not protected.
        assert!(f.guard.check_write(&f.farm.join("keepout2/x")).is_ok());
    }

    #[test]
    fn symlinked_farm_root_is_canonicalised() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        std::fs::create_dir_all(base.join("real")).unwrap();
        symlink(base.join("real"), base.join("farm")).unwrap();
        let g = FsGuard::new(&[base.join("farm").to_str().unwrap()], &[]);
        assert_eq!(g.roots(), &[base.join("real")]);
        assert_eq!(
            g.check_write(&base.join("farm/a")).unwrap(),
            base.join("real/a")
        );
    }

    #[test]
    fn no_roots_refuses_everything_and_slash_is_never_a_root() {
        let g = FsGuard::new::<&str>(&[], &[]);
        assert!(matches!(
            g.check_write(Path::new("/tmp/x")),
            Err(GuardError::NoRoots)
        ));
        let g = FsGuard::new(&["/", "relative/root"], &[]);
        assert!(g.roots().is_empty());
    }

    #[test]
    fn deletion_needs_the_manifest() {
        let f = fx();
        let mut m = Manifest::default();
        let ws = f
            .guard
            .create_dir_all(&f.farm.join("ws/t1/sub"), &mut m)
            .unwrap();
        f.guard
            .write_file(&ws.join("file"), b"data", &mut m)
            .unwrap();
        // A file the worker did not create, next to the workspace.
        std::fs::write(f.farm.join("users-file"), b"mine").unwrap();
        let e = f
            .guard
            .remove_tree(&f.farm.join("users-file"), &m)
            .unwrap_err();
        assert!(matches!(e, GuardError::NotInManifest(_)), "{e}");
        assert!(f.farm.join("users-file").exists());
        // The farm root itself is never deleted, whatever the manifest says.
        let mut evil = Manifest::default();
        evil.record(f.farm.clone());
        assert!(matches!(
            f.guard.remove_tree(&f.farm, &evil),
            Err(GuardError::IsFarmRoot(_))
        ));
        // A parent of a protected path is not deleted either.
        std::fs::create_dir_all(f.farm.join("p")).unwrap();
        let g2 = FsGuard::new(
            &[f.farm.to_str().unwrap()],
            &[f.farm.join("p/inner").to_str().unwrap()],
        );
        let mut m2 = Manifest::default();
        m2.record(f.farm.join("p"));
        assert!(matches!(
            g2.remove_tree(&f.farm.join("p"), &m2),
            Err(GuardError::Protected { .. })
        ));
        // Outside the farm: refused even when listed.
        let mut m3 = Manifest::default();
        m3.record(f.outside.join("precious"));
        assert!(matches!(
            f.guard.remove_tree(&f.outside.join("precious"), &m3),
            Err(GuardError::OutsideFarm { .. })
        ));
        assert!(f.outside.join("precious").exists());
        // What the worker created goes away, including children.
        f.guard.remove_tree(&f.farm.join("ws"), &m).unwrap();
        assert!(!f.farm.join("ws").exists());
        // Already gone: fine.
        f.guard.remove_tree(&f.farm.join("ws"), &m).unwrap();
    }

    #[test]
    fn deleting_a_tree_does_not_follow_symlinks() {
        let f = fx();
        let mut m = Manifest::default();
        let ws = f
            .guard
            .create_dir_all(&f.farm.join("ws/t2"), &mut m)
            .unwrap();
        // A task left a link to something precious inside its workspace.
        symlink(&f.outside, ws.join("escape")).unwrap();
        // Deleting through the link is refused ...
        assert!(f
            .guard
            .remove_tree(&ws.join("escape/precious"), &m)
            .is_err());
        // ... deleting the link itself removes only the link ...
        f.guard.remove_tree(&ws.join("escape"), &m).unwrap();
        assert!(f.outside.join("precious").exists());
        // ... and deleting the tree leaves the target alone.
        symlink(&f.outside, ws.join("escape")).unwrap();
        f.guard.remove_tree(&ws, &m).unwrap();
        assert!(!ws.exists());
        assert!(f.outside.join("precious").exists());
    }

    #[test]
    fn manifest_round_trips_and_records_only_new_dirs() {
        let f = fx();
        let mut m = Manifest::default();
        f.guard.create_dir_all(&f.farm.join("a/b"), &mut m).unwrap();
        let got: Vec<_> = m.paths().map(|p| p.to_path_buf()).collect();
        assert_eq!(got, vec![f.farm.join("a"), f.farm.join("a/b")]);
        assert!(!m.covers(&f.farm));
        assert!(m.covers(&f.farm.join("a/b/c/d")));
        let file = f.outside.join("manifest.json");
        m.save(&file).unwrap();
        assert_eq!(Manifest::load(&file).unwrap(), m);
    }

    #[test]
    fn exec_check_only_refuses_protected() {
        let f = fx();
        assert!(f.guard.check_exec(Path::new("/usr/bin/true")).is_ok());
        assert!(f.guard.check_exec(&f.farm.join("keepout/tool")).is_err());
    }
}
