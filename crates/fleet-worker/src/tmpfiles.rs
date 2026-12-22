//! What tasks leave in `/tmp`.
//!
//! A task's `TMPDIR` is inside its workspace and goes with it. The harness
//! also writes to `/tmp` by fixed name, because the path of a Unix socket
//! must be short: `/tmp/leandros-<run id>-serial.sock`, logs, keys, and disk
//! images of gigabytes. Every such name carries the run id, and the run id
//! names the task and its attempt (see [`run_id`]), so what belongs to one
//! attempt can be told from everything else.
//!
//! Removed is only what all of these hold for: it lies directly in the
//! directory, belongs to this user, carries the run id as a whole word, and
//! no process that runs names that run id. Links are removed, not followed.

use crate::procs;
use std::collections::BTreeSet;
use std::path::Path;
use std::time::{Duration, SystemTime};

/// Where the harness puts them, whatever `TMPDIR` says.
pub const DIR: &str = "/tmp";

/// Leftovers of attempts this worker knows nothing about are removed at its
/// start when nobody has touched them for this long.
pub const ORPHAN_AGE: Duration = Duration::from_secs(3600);

/// The start of every run id of one attempt of a task, with the separator
/// that ends the attempt number: `a1-` is not a part of `a12-`.
pub fn run_id(task: &str, attempt: u32) -> String {
    let id: String = task
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    format!("fleet-{id}-a{attempt}-")
}

/// The run id a file name carries, if it is one of ours: `fleet-`, a job
/// (`j-<n>`), a task (`t<n>`), an attempt (`a<n>`), each complete.
pub fn run_id_in(name: &str) -> Option<&str> {
    let start = name.match_indices("fleet-j-").map(|(i, _)| i).find(|i| {
        let before = name[..*i].chars().next_back();
        before.is_none_or(|c| !c.is_ascii_alphanumeric())
    })?;
    let rest = &name[start..];
    let mut at = "fleet-j-".len();
    for mark in ["", "t", "a"] {
        let part = rest[at..].strip_prefix(mark)?;
        let digits = part.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 || !part[digits..].starts_with('-') {
            return None;
        }
        at += mark.len() + digits + 1;
    }
    Some(&rest[..at])
}

fn ours(path: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path).is_ok_and(|m| m.uid() == nix::unistd::getuid().as_raw())
}

fn remove(path: &Path) -> std::io::Result<()> {
    if std::fs::symlink_metadata(path)?.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}

/// Names directly in `dir` with the run id each carries.
fn leftovers(dir: &Path) -> Vec<(std::path::PathBuf, String)> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    rd.flatten()
        .filter_map(|e| {
            let name = e.file_name();
            let id = run_id_in(name.to_str()?)?.to_string();
            ours(&e.path()).then(|| (e.path(), id))
        })
        .collect()
}

/// The logs one attempt of a task has in `dir`.
pub fn logs_of_run(dir: &Path, task: &str, attempt: u32) -> Vec<std::path::PathBuf> {
    let id = run_id(task, attempt);
    let mut v: Vec<_> = leftovers(dir)
        .into_iter()
        .filter(|(p, i)| *i == id && p.extension().is_some_and(|e| e == "log"))
        .filter(|(p, _)| std::fs::symlink_metadata(p).is_ok_and(|m| m.is_file() && m.len() > 0))
        .map(|(p, _)| p)
        .collect();
    v.sort();
    v
}

fn sweep(files: Vec<(std::path::PathBuf, String)>, in_use: &str) -> usize {
    let mut n = 0;
    for (path, id) in files {
        if in_use.contains(&id) {
            tracing::warn!("{} stays: a process still uses {id}", path.display());
            continue;
        }
        match remove(&path) {
            Ok(()) => n += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!("{} not removed: {e}", path.display()),
        }
    }
    n
}

/// Removes what one ended attempt left in `dir`. Returns how many entries.
pub fn remove_run(dir: &Path, task: &str, attempt: u32) -> usize {
    let id = run_id(task, attempt);
    let files: Vec<_> = leftovers(dir).into_iter().filter(|f| f.1 == id).collect();
    if files.is_empty() {
        return 0;
    }
    sweep(files, &procs::command_lines())
}

/// Removes what attempts left that are neither in `known` nor running, and
/// that nobody has touched for `age`: this worker or another one on the
/// host may have crashed before it could.
pub fn remove_orphans(dir: &Path, known: &BTreeSet<String>, age: Duration) -> usize {
    let now = SystemTime::now();
    let old = |p: &Path| {
        std::fs::symlink_metadata(p)
            .and_then(|m| m.modified())
            .is_ok_and(|t| now.duration_since(t).is_ok_and(|d| d >= age))
    };
    let all = leftovers(dir);
    // One young file speaks for its whole attempt.
    let young: BTreeSet<&String> = all.iter().filter(|f| !old(&f.0)).map(|f| &f.1).collect();
    let files: Vec<_> = all
        .iter()
        .filter(|f| !known.contains(&f.1) && !young.contains(&f.1))
        .cloned()
        .collect();
    if files.is_empty() {
        return 0;
    }
    sweep(files, &procs::command_lines())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_id_is_only_recognised_whole() {
        assert_eq!(run_id("j-000208.t11", 3), "fleet-j-000208-t11-a3-");
        for (name, id) in [
            (
                "leandros-fleet-j-000208-t11-a3-g0-serial.log",
                Some("fleet-j-000208-t11-a3-"),
            ),
            (
                "blkfl-nvme-x86_64-fleet-j-1-t2-a1-g4",
                Some("fleet-j-1-t2-a1-"),
            ),
            ("leandros-fleet-j-000208-t11-a3", None),
            ("leandros-fleet-j-000208-t11-harness.lock", None),
            ("leandros-fleet-j-x-t1-a1-g0", None),
            ("leandros-rf-farm_1-ssh", None),
            ("myfleet-j-1-t2-a1-g4", None),
            ("leandros-ldrec-abc", None),
        ] {
            assert_eq!(run_id_in(name), id, "{name}");
        }
    }

    #[test]
    fn only_the_ended_attempt_is_removed() {
        let t = tempfile::tempdir().unwrap();
        let mk = |n: &str| std::fs::write(t.path().join(n), "x").unwrap();
        let keep = [
            "leandros-fleet-j-1-t1-a12-g0-serial.log", // another attempt
            "leandros-fleet-j-1-t11-a1-g0-serial.log", // another task
            "leandros-fleet-j-11-t1-a1-g0-serial.log", // another job
            "leandros-other-serial.log",
        ];
        keep.iter().for_each(|n| mk(n));
        mk("leandros-fleet-j-1-t1-a1-g0-serial.log");
        mk("leandros-fleet-j-1-t1-a1-list-harness.lock");
        let d = t.path().join("blkfl-x-fleet-j-1-t1-a1-g2");
        std::fs::create_dir(&d).unwrap();
        std::fs::write(d.join("disk.img"), "x").unwrap();
        // A link of the attempt goes, what it points to stays.
        let target = t.path().join("precious");
        std::fs::write(&target, "x").unwrap();
        let link = t.path().join("leandros-fleet-j-1-t1-a1-g0-link");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert_eq!(remove_run(t.path(), "j-1.t1", 1), 4);
        assert!(keep.iter().all(|n| t.path().join(n).exists()));
        assert!(target.exists() && !d.exists() && link.symlink_metadata().is_err());
        assert_eq!(remove_run(t.path(), "j-1.t1", 1), 0);
    }

    #[test]
    fn orphans_go_known_young_and_used_ones_stay() {
        let t = tempfile::tempdir().unwrap();
        let mk = |n: &str, age_s: u64| {
            let p = t.path().join(n);
            std::fs::write(&p, "x").unwrap();
            let f = std::fs::File::options().write(true).open(&p).unwrap();
            f.set_modified(SystemTime::now() - Duration::from_secs(age_s))
                .unwrap();
            p
        };
        let gone = mk("leandros-fleet-j-7-t1-a1-g0-serial.log", 7200);
        let known = mk("leandros-fleet-j-7-t2-a1-g0-serial.log", 7200);
        let half = mk("leandros-fleet-j-7-t3-a1-g0-ssh", 7200);
        mk("leandros-fleet-j-7-t3-a1-g0-serial.log", 5);
        let used = mk("leandros-fleet-j-7-t4-a1-g0-root.img", 7200);
        let mut child = std::process::Command::new("sh")
            .args([
                "-c",
                "sleep 30; : $0",
                "drive=leandros-fleet-j-7-t4-a1-g0-root.img",
            ])
            .spawn()
            .unwrap();
        let ids = [run_id("j-7.t2", 1)].into();
        // The child has to be past its fork to show its arguments.
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(remove_orphans(t.path(), &ids, ORPHAN_AGE), 1);
        let _ = child.kill();
        let _ = child.wait();
        assert!(!gone.exists());
        assert!(known.exists() && half.exists() && used.exists());
        assert_eq!(
            remove_orphans(t.path(), &ids, ORPHAN_AGE),
            1,
            "no longer used"
        );
    }
}
