//! Warm builds: a build starts from a copy of the tree of an earlier one.
//!
//! The copy shares its blocks with the original (`cp --reflink` on XFS and
//! btrfs, a clone on APFS), so it costs seconds and hardly any space, and
//! each build has a tree of its own: builds may run side by side, and one
//! that fails or is killed spoils nothing for the next.
//!
//! ```text
//! <dir>/<kind>/place-<n>/tree    a build at work
//!              base-<n>/tree     the last good tree of that place
//!              base-<n>/info     its commit, generation, and whether it is
//!                                one of main
//! ```
//!
//! A kind is an architecture, with the board or the kernel config if the
//! build is for one. cargo writes absolute paths into its fingerprints, those
//! of the tools in `.cargo/config.toml` too, so at another path everything is
//! built anew, crates of the registry included. Therefore there are fixed
//! places instead of the task's own workspace, one build at a time in each,
//! and each has its own base. One place per kind is enough where builds take
//! a minute: waiting for it is shorter than a build from nothing. A good tree
//! becomes the base by being renamed: no build ever writes to a base.
//!
//! A tree of main (or of a merge batch, which is about to be main) always
//! becomes the base. One of a lane does only when there is none of main that
//! is less than a day old.
//!
//! What git does not track and does not ignore is removed, tracked files are
//! those of the commit, and the files of an artifact are removed before the
//! build, so an old image cannot pass for a new one. After
//! [`MAX_GENERATIONS`] builds on top of each other one starts from nothing.

use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

/// Builds in a row that may start from their predecessor.
pub const MAX_GENERATIONS: u32 = 30;

/// Where a build works, while it does. Dropped without [`Place::keep`] (the
/// build failed) its tree is removed.
#[derive(Debug)]
pub struct Place {
    kind: PathBuf,
    n: u32,
    /// Generation of the tree: 1 is a build from nothing.
    generation: u32,
    kept: bool,
    _lock: nix::fcntl::Flock<File>,
}

/// What a place was given to start from.
#[derive(Debug, PartialEq, Eq)]
pub enum Start {
    /// A copy of the tree built from this commit.
    Copy { from: String },
    /// No tree: the caller makes one. With the reason.
    Nothing { why: String },
}

struct Info {
    sha: String,
    generation: u32,
    main: bool,
}

/// A tree of main is preferred to newer ones of lanes for this long.
const MAIN_FOR: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

fn info(base: &Path) -> Option<Info> {
    let text = std::fs::read_to_string(base.join("info")).ok()?;
    let mut it = text.split_whitespace();
    Some(Info {
        sha: it.next()?.to_string(),
        generation: it.next()?.parse().ok()?,
        main: it.next()? == "main",
    })
}

fn quiet(cmd: &mut Command) -> Result<(), String> {
    let out = cmd
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("{:?}: {}", cmd.get_program(), e.kind()))?;
    if out.status.success() {
        return Ok(());
    }
    let err = String::from_utf8_lossy(&out.stderr);
    let line = err.lines().next().unwrap_or("it failed");
    Err(line.chars().take(200).collect())
}

/// Copies a tree without copying its data, or fails.
fn clone_tree(from: &Path, to: &Path) -> Result<(), String> {
    // macOS: the system's own cp. A GNU cp earlier in PATH (coreutils) has no
    // option for clonefile.
    let mut c = if cfg!(target_os = "macos") {
        let mut c = Command::new("/bin/cp");
        c.args(["-c", "-R", "-p"]);
        c
    } else {
        let mut c = Command::new("cp");
        c.args(["-a", "--reflink=always"]);
        c
    };
    quiet(c.arg(from).arg(to))
}

fn lock(path: &Path) -> io::Result<Option<nix::fcntl::Flock<File>>> {
    use nix::fcntl::{Flock, FlockArg};
    let f = File::options().create(true).append(true).open(path)?;
    match Flock::lock(f, FlockArg::LockExclusiveNonblock) {
        Ok(l) => Ok(Some(l)),
        Err((_, nix::errno::Errno::EWOULDBLOCK)) => Ok(None),
        Err((_, e)) => Err(e.into()),
    }
}

impl Place {
    /// Takes a free place of `kind` (`x86_64`, `aarch64-rpi5`) below `dir`,
    /// one with a base if there is one. `None` when all are at work.
    pub fn take(dir: &Path, kind: &str, places: u32) -> io::Result<Option<Place>> {
        let kind = dir.join(kind);
        std::fs::create_dir_all(&kind)?;
        let mut all: Vec<u32> = (0..places.max(1)).collect();
        all.sort_by_key(|n| (info(&kind.join(format!("base-{n}"))).is_none(), *n));
        for n in all {
            if let Some(l) = lock(&kind.join(format!("place-{n}.lock")))? {
                let p = Place {
                    kind,
                    n,
                    generation: 1,
                    kept: false,
                    _lock: l,
                };
                // A build that was killed left it.
                p.clear()?;
                std::fs::create_dir_all(p.dir())?;
                return Ok(Some(p));
            }
        }
        Ok(None)
    }

    /// The directory of the tree; links to siblings belong here.
    pub fn dir(&self) -> PathBuf {
        self.kind.join(format!("place-{}", self.n))
    }

    pub fn tree(&self) -> PathBuf {
        self.dir().join("tree")
    }

    /// `x86_64-0`: a name that is the same for every build of this place.
    pub fn name(&self) -> String {
        let kind = self.kind.file_name().unwrap_or_default();
        format!("{}-{}", kind.to_string_lossy(), self.n)
    }

    fn base(&self) -> PathBuf {
        self.kind.join(format!("base-{}", self.n))
    }

    fn clear(&self) -> io::Result<()> {
        match std::fs::remove_dir_all(self.tree()) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Puts a copy of this place's base there. The commit is still the old
    /// one's, and git's index is made to believe in the copied files.
    pub fn fill(&mut self) -> Start {
        let base = self.base();
        let nothing = |why: &str| Start::Nothing { why: why.into() };
        let Some(i) = info(&base) else {
            return nothing("no earlier build here");
        };
        if i.generation >= MAX_GENERATIONS {
            return nothing("enough builds on top of each other");
        }
        let tree = self.tree();
        let copied = clone_tree(&base.join("tree"), &tree).and_then(|()| {
            let _ = std::fs::remove_file(tree.join(".git/index.lock"));
            // The copies have new inodes. Without this git takes every file
            // for changed, writes them all again at the checkout, and cargo
            // builds everything anew for the new file times.
            quiet(Command::new("git").arg("-C").arg(&tree).args([
                "update-index",
                "-q",
                "--refresh",
            ]))
            // It fails when a file really differs; the checkout settles that.
            .or(Ok(()))
        });
        match copied {
            Ok(()) => {
                self.generation = i.generation + 1;
                Start::Copy { from: i.sha }
            }
            Err(e) => {
                let _ = self.clear();
                Start::Nothing {
                    why: format!("the last tree could not be cloned: {e}"),
                }
            }
        }
    }

    /// The base is no good: a build failed in a copy of it and not from
    /// nothing.
    pub fn drop_base(&self) -> io::Result<()> {
        remove(&self.base())
    }

    /// The build was good. Its tree becomes the base of the next ones, if it
    /// is the better one; true if it did.
    pub fn keep(mut self, sha: &str, main: bool) -> io::Result<bool> {
        let (base, old) = (self.base(), self.kind.join(format!("old-{}", self.n)));
        let young = || {
            let t = std::fs::metadata(base.join("info")).and_then(|m| m.modified());
            t.is_ok_and(|t| t.elapsed().is_ok_and(|d| d < MAIN_FOR))
        };
        if !main && info(&base).is_some_and(|i| i.main) && young() {
            return Ok(false);
        }
        remove(&old)?;
        if base.exists() {
            std::fs::rename(&base, &old)?;
        }
        std::fs::create_dir_all(&base)?;
        std::fs::rename(self.tree(), base.join("tree"))?;
        self.kept = true;
        // Last: a base without it does not count.
        let whose = if main { "main" } else { "lane" };
        let text = format!("{sha} {} {whose}\n", self.generation);
        std::fs::write(base.join("info"), text)?;
        remove(&old)?;
        Ok(true)
    }
}

fn remove(p: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(p) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if !self.kept {
            let _ = self.clear();
        }
    }
}

/// Removes the bases, for a host that is out of disk, but not that of a
/// build at work. Returns how many. The next builds start from nothing.
pub fn drop_bases(dir: &Path) -> usize {
    let entries = |d: &Path| std::fs::read_dir(d).into_iter().flatten().flatten();
    let mut n = 0;
    for e in entries(dir).flat_map(|kind| entries(&kind.path())) {
        let name = e.file_name().to_string_lossy().into_owned();
        let base = name.strip_prefix("base-");
        let Some(i) = base.or_else(|| name.strip_prefix("old-")) else {
            continue;
        };
        let place = e.path().with_file_name(format!("place-{i}.lock"));
        if let Ok(Some(_free)) = lock(&place) {
            n += usize::from(remove(&e.path()).is_ok());
        }
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Temporary directories may be on a file system that cannot clone.
    fn can_clone(dir: &Path) -> bool {
        std::fs::create_dir_all(dir.join("probe")).unwrap();
        clone_tree(&dir.join("probe"), &dir.join("probe2")).unwrap();
        std::fs::write(dir.join("a"), "x").unwrap();
        clone_tree(&dir.join("a"), &dir.join("b")).is_ok()
    }

    #[test]
    fn places_are_taken_kept_and_cleared() {
        let t = tempfile::tempdir().unwrap();
        let take = || Place::take(t.path(), "x86_64", 2).unwrap();
        let mut a = take().unwrap();
        let b = take().unwrap();
        assert_ne!(a.tree(), b.tree(), "side by side");
        assert!(take().is_none(), "both are at work");
        assert!(matches!(a.fill(), Start::Nothing { .. }));
        // One fails, one is good.
        for p in [&a, &b] {
            std::fs::create_dir_all(p.tree()).unwrap();
            std::fs::write(p.tree().join("f"), "1").unwrap();
        }
        let (failed, good) = (a.tree(), b.tree());
        drop(a);
        assert!(!failed.exists());
        assert!(b.keep("abc", false).unwrap());
        assert!(!good.exists(), "it became the base");
        // The place with a base goes first.
        let mut c = take().unwrap();
        assert_eq!(c.tree(), good);
        let start = c.fill();
        if can_clone(t.path()) {
            assert_eq!(start, Start::Copy { from: "abc".into() });
            // The base is not what the build writes to.
            std::fs::write(c.tree().join("f"), "2").unwrap();
            let base = c.base().join("tree/f");
            assert_eq!(std::fs::read_to_string(base).unwrap(), "1");
            assert_eq!(c.generation, 2);
        } else {
            assert!(matches!(start, Start::Nothing { .. }));
            assert!(!c.tree().exists(), "nothing half copied");
        }
        // Main's tree replaces a lane's, but not the other way round.
        drop(c);
        let base = t.path().join("x86_64/base-1");
        let done = |sha: &str, main: bool| {
            let p = take().unwrap();
            std::fs::create_dir_all(p.tree()).unwrap();
            let taken = p.keep(sha, main).unwrap();
            (taken, info(&base).unwrap().sha)
        };
        assert_eq!(done("m1", true), (true, "m1".into()));
        assert_eq!(done("lane", false), (false, "m1".into()));
        assert_eq!(done("m2", true), (true, "m2".into()));
        // Unless it is old.
        let f = File::options().write(true).open(base.join("info")).unwrap();
        f.set_modified(std::time::SystemTime::now() - 2 * MAIN_FOR)
            .unwrap();
        assert_eq!(done("lane", false), (true, "lane".into()));
        // Low on disk: not the base of a build at work.
        let c = take().unwrap();
        assert_eq!(drop_bases(t.path()), 0);
        drop(c);
        assert_eq!(drop_bases(t.path()), 1);
        assert!(!base.exists());
    }

    #[test]
    fn now_and_then_a_build_starts_from_nothing() {
        let t = tempfile::tempdir().unwrap();
        let mut p = Place::take(t.path(), "x86_64", 1).unwrap().unwrap();
        std::fs::create_dir_all(p.tree()).unwrap();
        p.generation = MAX_GENERATIONS;
        p.keep("abc", true).unwrap();
        let mut p = Place::take(t.path(), "x86_64", 1).unwrap().unwrap();
        assert!(matches!(p.fill(), Start::Nothing { why } if why.contains("enough")));
        assert_eq!(p.generation, 1);
    }
}
