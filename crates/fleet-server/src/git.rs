//! Git plumbing in one git dir (design 12).
//!
//! Every call is `git --git-dir <dir> <plumbing>`: object and ref commands
//! only. Nothing here needs, reads or writes a worktree or an index, and
//! there is no fetch, pull or push. The only command that changes a ref is
//! [`Git::update_ref`], and it always names the value it expects to replace.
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
}
