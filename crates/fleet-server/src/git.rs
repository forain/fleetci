//! Git plumbing in one git dir (design 12).
//!
//! Every call is `git --git-dir <dir> <plumbing>`: object and ref commands
//! only. [`Git`] needs, reads and writes no worktree and no index, and there
//! is no fetch, pull or push. The only command that changes a ref is
//! [`Git::update_ref`], and it always names the value it expects to replace.
//! The one exception with a worktree is [`Checkout`], which moves no ref.
//! All calls block; run them on the blocking pool.

use anyhow::{bail, Context, Result};
use fleet_proto::Sha;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

#[derive(Clone, Debug)]
pub struct Git {
    dir: PathBuf,
}

/// The identity written into test-merge commits.
#[derive(Clone, Debug)]
pub struct Ident {
    pub name: String,
    pub email: String,
    /// Commit time, seconds since the epoch (the server clock).
    pub when: i64,
}

impl Git {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn cmd(&self) -> Command {
        let mut c = Command::new("git");
        c.arg("--git-dir")
            .arg(&self.dir)
            // No hook of the repository runs for anything the server does.
            .args(["-c", "core.hooksPath=/dev/null"])
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("LC_ALL", "C")
            .stdin(std::process::Stdio::null());
        c
    }

    fn output(&self, args: &[&str]) -> Result<Output> {
        self.cmd()
            .args(args)
            .output()
            .with_context(|| format!("running git {}", args.first().copied().unwrap_or("")))
    }

    /// Runs a command that must succeed; returns its stdout.
    pub fn run(&self, args: &[&str]) -> Result<String> {
        let out = self.output(args)?;
        if !out.status.success() {
            bail!(
                "git {} failed: {}",
                args.join(" "),
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    }

    /// The commit a revision names, or `None` when it names none.
    pub fn rev_parse(&self, rev: &str) -> Result<Option<Sha>> {
        if rev.starts_with('-') {
            bail!("revision {rev:?} is not acceptable");
        }
        let out = self.output(&[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{rev}^{{commit}}"),
        ])?;
        if !out.status.success() {
            return Ok(None);
        }
        let sha = Sha::new(String::from_utf8_lossy(&out.stdout).trim().to_string());
        Ok(sha.is_full().then_some(sha))
    }

    /// The id of what is at `path` in a commit, or of its whole tree for an
    /// empty path. `None` when there is no such commit or path.
    pub fn content_id(&self, commit: &Sha, path: &str) -> Result<Option<String>> {
        let out = self.output(&[
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            &format!("{commit}:{path}"),
        ])?;
        let id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        Ok((out.status.success() && id.len() >= 40).then_some(id))
    }

    /// Every line of the text files at these paths in a commit.
    pub fn all_text(&self, commit: &Sha, paths: &[String]) -> Result<String> {
        let mut args = vec!["grep", "-h", "-I", "-e", "", commit.as_str(), "--"];
        args.extend(paths.iter().map(String::as_str));
        let out = self.output(&args)?;
        match out.status.code() {
            // 1: nothing there.
            Some(0 | 1) => Ok(String::from_utf8_lossy(&out.stdout).into_owned()),
            _ => bail!(
                "git grep failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }

    /// Commits in `to` and not in `from`, without the merge commits.
    pub fn count_commits(&self, from: &str, to: &str) -> Result<u32> {
        let range = format!("{from}..{to}");
        let n = self.run(&[
            "rev-list",
            "--count",
            "--no-merges",
            "--end-of-options",
            &range,
        ])?;
        Ok(n.trim().parse()?)
    }

    /// True when `a` is an ancestor of (or equal to) `b`.
    pub fn is_ancestor(&self, a: &Sha, b: &Sha) -> Result<bool> {
        let out = self.output(&["merge-base", "--is-ancestor", a.as_str(), b.as_str()])?;
        match out.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => bail!(
                "git merge-base failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }

    /// The one branch under `prefix` that is at `sha`, or else the only one
    /// that contains it, without the prefix.
    pub fn branch_of(&self, prefix: &str, sha: &Sha) -> Option<String> {
        for how in ["--points-at", "--contains"] {
            let out = self
                .run(&[
                    "for-each-ref",
                    "--format=%(refname)",
                    how,
                    sha.as_str(),
                    prefix,
                ])
                .unwrap_or_default();
            let names: Vec<&str> = out.lines().filter_map(|l| l.strip_prefix(prefix)).collect();
            match names[..] {
                [] => {}
                [one] => return Some(one.to_string()),
                // Several lanes at one commit are one lane's work.
                [first, ..] if how == "--points-at" => return Some(first.to_string()),
                _ => return None,
            }
        }
        None
    }

    /// Merges `theirs` into `ours` in the object store only. `Ok(tree)` on a
    /// clean merge, `Err(detail)` on a conflict.
    pub fn merge_tree(
        &self,
        ours: &Sha,
        theirs: &Sha,
    ) -> Result<std::result::Result<String, String>> {
        let out = self.output(&["merge-tree", "--write-tree", ours.as_str(), theirs.as_str()])?;
        let text = String::from_utf8_lossy(&out.stdout);
        match out.status.code() {
            Some(0) => Ok(Ok(text.lines().next().unwrap_or("").trim().to_string())),
            Some(1) => {
                let files: Vec<&str> = text
                    .lines()
                    .filter(|l| l.starts_with("CONFLICT"))
                    .take(5)
                    .collect();
                Ok(Err(if files.is_empty() {
                    "merge conflict".to_string()
                } else {
                    files.join("; ")
                }))
            }
            _ => bail!(
                "git merge-tree failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        }
    }

    /// Writes a commit object. The message is used as given: no trailer is
    /// ever added.
    pub fn commit_tree(
        &self,
        tree: &str,
        parents: &[&Sha],
        message: &str,
        who: &Ident,
    ) -> Result<Sha> {
        let date = format!("{} +0000", who.when);
        let mut c = self.cmd();
        c.arg("commit-tree").arg(tree);
        for p in parents {
            c.arg("-p").arg(p.as_str());
        }
        c.arg("-m").arg(message);
        for role in ["AUTHOR", "COMMITTER"] {
            c.env(format!("GIT_{role}_NAME"), &who.name)
                .env(format!("GIT_{role}_EMAIL"), &who.email)
                .env(format!("GIT_{role}_DATE"), &date);
        }
        let out = c.output().context("running git commit-tree")?;
        if !out.status.success() {
            bail!(
                "git commit-tree failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
        }
        let sha = Sha::new(String::from_utf8_lossy(&out.stdout).trim().to_string());
        if !sha.is_full() {
            bail!("git commit-tree printed no sha");
        }
        Ok(sha)
    }

    /// Moves `name` from `old` to `new`, and only if it still is `old`.
    pub fn update_ref(
        &self,
        name: &str,
        new: &Sha,
        old: &Sha,
        why: &str,
    ) -> Result<std::result::Result<(), String>> {
        if !name.starts_with("refs/") {
            bail!("ref {name:?} is not acceptable");
        }
        let out = self.output(&["update-ref", "-m", why, name, new.as_str(), old.as_str()])?;
        if out.status.success() {
            Ok(Ok(()))
        } else {
            Ok(Err(String::from_utf8_lossy(&out.stderr).trim().to_string()))
        }
    }

    /// `diff --name-only a b` (two dots) or of the merge base (`three`).
    pub fn diff_names(&self, a: &Sha, b: &Sha, three: bool) -> Result<Vec<String>> {
        let range = if three {
            format!("{a}...{b}")
        } else {
            format!("{a}..{b}")
        };
        let out = self.run(&["diff", "--name-only", "-z", "--no-renames", &range])?;
        Ok(out
            .split('\0')
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect())
    }
}

/// A worktree a person works in, which follows a branch the queue moves.
#[derive(Clone, Debug)]
pub struct Checkout {
    path: PathBuf,
}

/// What [`Checkout::sync`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Synced {
    /// Files and index are at the new commit, apart from local changes.
    Done,
    /// Another branch (or no branch) is checked out: nothing to do.
    OtherBranch,
    /// Something is in the way. Nothing was touched.
    Refused(String),
}

impl Checkout {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    fn output(&self, args: &[&str]) -> Result<Output> {
        Command::new("git")
            .arg("-C")
            .arg(&self.path)
            .args(["-c", "core.hooksPath=/dev/null"])
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("LC_ALL", "C")
            .stdin(std::process::Stdio::null())
            .args(args)
            .output()
            .with_context(|| format!("running git {}", args.first().copied().unwrap_or("")))
    }

    /// The command that does by hand what [`Checkout::sync`] does.
    pub fn command(&self, old: &Sha, new: &Sha) -> String {
        format!(
            "git -C '{}' read-tree -m -u {old} {new}",
            self.path.display()
        )
    }

    /// Brings index and files from `old` to `new`, after `branch` was moved
    /// from the one to the other: what `git merge --ff-only` does besides
    /// moving the branch. Git itself refuses, before it touches anything,
    /// when a file that has to change has a local change or an untracked
    /// file is in the way; local changes of other files are kept. Doing it
    /// twice is harmless.
    pub fn sync(&self, branch: &str, old: &Sha, new: &Sha) -> Result<Synced> {
        let text = |b: &[u8]| String::from_utf8_lossy(b).trim().to_string();
        let top = self.output(&["rev-parse", "--is-inside-work-tree"])?;
        if text(&top.stdout) != "true" {
            return Ok(Synced::Refused(format!(
                "{} is no worktree: {}",
                self.path.display(),
                text(&top.stderr)
            )));
        }
        let head = self.output(&["symbolic-ref", "--quiet", "HEAD"])?;
        if text(&head.stdout) != branch {
            return Ok(Synced::OtherBranch);
        }
        let tip = self.output(&["rev-parse", "--verify", "--quiet", branch])?;
        if text(&tip.stdout) != new.as_str() {
            return Ok(Synced::Refused(format!(
                "{branch} is not at {} there: the worktree belongs to another repository, or somebody moved the branch",
                new.short()
            )));
        }
        // Stat data only; it says with its exit status that files differ.
        self.output(&["update-index", "-q", "--refresh"])?;
        if let Some(path) = self.in_the_way(old, new)? {
            return Ok(Synced::Refused(format!(
                "the untracked file {path} would be overwritten"
            )));
        }
        let out = self.output(&["read-tree", "-m", "-u", old.as_str(), new.as_str()])?;
        if out.status.success() {
            Ok(Synced::Done)
        } else {
            let why: Vec<&str> = std::str::from_utf8(&out.stderr)
                .unwrap_or("git read-tree failed")
                .lines()
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .take(8)
                .collect();
            Ok(Synced::Refused(why.join("; ")))
        }
    }

    /// An untracked file where `new` adds one. Git refuses those too, but
    /// not when an ignore rule matches the file, and then it is lost.
    fn in_the_way(&self, old: &Sha, new: &Sha) -> Result<Option<String>> {
        let list = |args: &[&str]| -> Result<Vec<Vec<u8>>> {
            let out = self.output(args)?;
            if !out.status.success() {
                bail!(
                    "git {} failed: {}",
                    args[0],
                    String::from_utf8_lossy(&out.stderr).trim()
                );
            }
            let parts = out.stdout.split(|b| *b == 0);
            Ok(parts
                .filter(|p| !p.is_empty())
                .map(<[u8]>::to_vec)
                .collect())
        };
        let added = list(&[
            "diff-tree",
            "-r",
            "-z",
            "--name-only",
            "--no-renames",
            "--diff-filter=A",
            old.as_str(),
            new.as_str(),
        ])?;
        if added.is_empty() {
            return Ok(None);
        }
        let tracked: std::collections::HashSet<Vec<u8>> =
            list(&["ls-files", "-z", "--full-name", ":/"])?
                .into_iter()
                .collect();
        let top = self.output(&["rev-parse", "--show-toplevel"])?;
        let top = PathBuf::from(String::from_utf8_lossy(&top.stdout).trim_end_matches('\n'));
        for path in added {
            use std::os::unix::ffi::OsStrExt;
            let rel = Path::new(std::ffi::OsStr::from_bytes(&path));
            // The path itself, or a file where it needs a directory.
            for p in rel.ancestors().filter(|p| !p.as_os_str().is_empty()) {
                let Ok(meta) = std::fs::symlink_metadata(top.join(p)) else {
                    continue;
                };
                let blocks = !meta.is_dir() || p == rel;
                if blocks && !tracked.contains(p.as_os_str().as_bytes()) {
                    // A directory that only holds tracked files makes room.
                    let holds_tracked = meta.is_dir()
                        && tracked
                            .iter()
                            .any(|t| Path::new(std::ffi::OsStr::from_bytes(t)).starts_with(p));
                    if !holds_tracked {
                        return Ok(Some(p.display().to_string()));
                    }
                }
            }
        }
        Ok(None)
    }
}

pub mod testrepo {
    //! Test support: a throwaway bare repository built with plumbing only,
    //! inside a directory the caller owns (a temp dir).
    use super::*;
    use std::io::Write;

    pub struct Repo {
        pub git: Git,
        scratch: PathBuf,
    }

    pub fn ident() -> Ident {
        Ident {
            name: "Test Author".into(),
            email: "author@example.invalid".into(),
            when: 1_800_000_000,
        }
    }

    impl Repo {
        /// Creates `<dir>/repo.git`.
        pub fn new(dir: &Path) -> Self {
            let path = dir.join("repo.git");
            let ok = Command::new("git")
                .args(["init", "--quiet", "--bare", "--initial-branch=main"])
                .arg(&path)
                .status()
                .unwrap()
                .success();
            assert!(ok);
            Repo {
                git: Git::new(path),
                scratch: dir.to_path_buf(),
            }
        }

        fn blob(&self, content: &[u8]) -> String {
            let mut c = self.git.cmd();
            c.args(["hash-object", "-w", "--stdin"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped());
            let mut child = c.spawn().unwrap();
            child.stdin.take().unwrap().write_all(content).unwrap();
            let out = child.wait_with_output().unwrap();
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        }

        /// A commit whose tree is `parent`'s tree with `files` set.
        pub fn commit_as(
            &self,
            parent: Option<&Sha>,
            files: &[(&str, &[u8])],
            msg: &str,
            who: &Ident,
        ) -> Sha {
            let index = self.scratch.join(format!("index-{}", std::process::id()));
            let _ = std::fs::remove_file(&index);
            let run = |args: &[&str]| {
                let out = Command::new("git")
                    .arg("--git-dir")
                    .arg(self.git.dir())
                    .env("GIT_INDEX_FILE", &index)
                    .args(args)
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "{args:?}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
                String::from_utf8_lossy(&out.stdout).trim().to_string()
            };
            if let Some(p) = parent {
                run(&["read-tree", p.as_str()]);
            }
            for (path, content) in files {
                let blob = self.blob(content);
                run(&[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    &format!("100644,{blob},{path}"),
                ]);
            }
            let tree = run(&["write-tree"]);
            let parents: Vec<&Sha> = parent.into_iter().collect();
            self.git.commit_tree(&tree, &parents, msg, who).unwrap()
        }

        pub fn commit(&self, parent: Option<&Sha>, files: &[(&str, &[u8])], msg: &str) -> Sha {
            self.commit_as(parent, files, msg, &ident())
        }

        pub fn set_ref(&self, name: &str, sha: &Sha) {
            self.git.run(&["update-ref", name, sha.as_str()]).unwrap();
        }
    }

    #[cfg(test)]
    #[test]
    fn plumbing_merges_without_a_worktree() {
        let tmp = tempfile::tempdir().unwrap();
        let r = Repo::new(tmp.path());
        let base = r.commit(None, &[("a.txt", b"a\n")], "base");
        r.set_ref("refs/heads/main", &base);
        let x = r.commit(Some(&base), &[("x.txt", b"x\n")], "x");
        let y = r.commit(Some(&base), &[("a.txt", b"changed\n")], "y");
        let z = r.commit(Some(&base), &[("a.txt", b"other\n")], "z");
        assert_eq!(
            r.git.rev_parse("refs/heads/main").unwrap(),
            Some(base.clone())
        );
        assert_eq!(r.git.rev_parse("refs/heads/nope").unwrap(), None);
        assert!(r.git.is_ancestor(&base, &x).unwrap());
        assert!(!r.git.is_ancestor(&x, &base).unwrap());
        let tree = r.git.merge_tree(&x, &y).unwrap().unwrap();
        let m = r
            .git
            .commit_tree(&tree, &[&x, &y], "merge", &ident())
            .unwrap();
        assert_eq!(
            r.git.diff_names(&base, &m, false).unwrap(),
            ["a.txt", "x.txt"]
        );
        assert!(r.git.merge_tree(&y, &z).unwrap().is_err());
        // A ref moves only from the value named.
        assert!(r
            .git
            .update_ref("refs/heads/main", &m, &x, "t")
            .unwrap()
            .is_err());
        assert_eq!(
            r.git.rev_parse("refs/heads/main").unwrap(),
            Some(base.clone())
        );
        assert!(r
            .git
            .update_ref("refs/heads/main", &m, &base, "t")
            .unwrap()
            .is_ok());
        assert_eq!(r.git.rev_parse("refs/heads/main").unwrap(), Some(m));
        // No worktree and no index file appeared in the git dir's parent.
        assert!(!r.git.dir().join("index").exists());
    }

    #[cfg(test)]
    #[test]
    fn a_checkout_follows_its_branch_and_loses_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let main = "refs/heads/main";
        let read = |p: &Path| std::fs::read_to_string(p).unwrap_or_else(|_| "(none)".into());
        // Returns (result, status) after main moved from `old` to `new`,
        // with `prepare` run in the worktree before.
        let mut n = 0;
        let mut case = |prepare: &dyn Fn(&Path)| {
            n += 1;
            let dir = tmp.path().join(format!("case{n}"));
            std::fs::create_dir(&dir).unwrap();
            let r = Repo::new(&dir);
            let old = r.commit(
                None,
                &[("a", b"a\n"), ("b", b"b\n"), (".gitignore", b"*.log\n")],
                "old",
            );
            r.set_ref(main, &old);
            let work = dir.join("work");
            let p = work.to_str().unwrap();
            r.git
                .run(&["worktree", "add", "--quiet", p, "main"])
                .unwrap();
            prepare(&work);
            let new = r.commit(
                Some(&old),
                &[("a", b"A\n"), ("d/new", b"new\n"), ("x.log", b"log\n")],
                "new",
            );
            r.git.update_ref(main, &new, &old, "t").unwrap().unwrap();
            let c = Checkout::new(&work);
            let res = c.sync(main, &old, &new).unwrap();
            if res == Synced::Done {
                assert_eq!(c.sync(main, &old, &new).unwrap(), res, "twice is harmless");
            }
            (res, work)
        };
        let refused = |r: &Synced, what: &str| match r {
            Synced::Refused(why) => assert!(why.contains(what), "{why}"),
            other => panic!("{other:?}"),
        };

        let (res, w) = case(&|_| {});
        assert_eq!(res, Synced::Done);
        assert_eq!(
            (read(&w.join("a")), read(&w.join("d/new"))),
            ("A\n".into(), "new\n".into())
        );

        // A change of another file stays, staged or not.
        let (res, w) = case(&|w| std::fs::write(w.join("b"), "mine\n").unwrap());
        assert_eq!(res, Synced::Done);
        assert_eq!(
            (read(&w.join("a")), read(&w.join("b"))),
            ("A\n".into(), "mine\n".into())
        );

        // A change of a file that has to change: nothing moves.
        let (res, w) = case(&|w| std::fs::write(w.join("a"), "mine\n").unwrap());
        refused(&res, "a");
        assert_eq!(
            (read(&w.join("a")), read(&w.join("d/new"))),
            ("mine\n".into(), "(none)".into())
        );

        // Untracked files in the way, an ignored one and one where a
        // directory has to be.
        for (file, name) in [("x.log", "x.log"), ("d", "d")] {
            let (res, w) = case(&|w| std::fs::write(w.join(file), "mine\n").unwrap());
            refused(&res, name);
            assert_eq!(
                (read(&w.join(file)), read(&w.join("a"))),
                ("mine\n".into(), "a\n".into())
            );
        }
        // Untracked, but not in the way.
        let (res, w) = case(&|w| std::fs::write(w.join("other"), "mine\n").unwrap());
        assert_eq!(
            (res, read(&w.join("other"))),
            (Synced::Done, "mine\n".into())
        );

        // Another branch, or none: left alone.
        for args in [
            &["checkout", "-q", "-b", "mine"][..],
            &["checkout", "-q", "--detach"],
        ] {
            let (res, w) = case(&|w| {
                let ok = Command::new("git")
                    .arg("-C")
                    .arg(w)
                    .args(args)
                    .status()
                    .unwrap();
                assert!(ok.success());
            });
            assert_eq!(
                (res, read(&w.join("a"))),
                (Synced::OtherBranch, "a\n".into())
            );
        }
        // No worktree there at all.
        let c = Checkout::new(tmp.path().join("nowhere"));
        let sha = Sha::new("a".repeat(40));
        refused(&c.sync(main, &sha, &sha).unwrap(), "no worktree");
    }
}
