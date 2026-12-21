//! Coexistence with the farm scripts' slot locks (design section 20).
//!
//! While the scripts and FleetCI share machines, a worker does not start a
//! guest while the scripts hold a conflicting slot. This module is the read
//! side of the scripts' lock format, and nothing else: it never creates,
//! reclaims or deletes a lock.
//!
//! Format: the lock directory holds one directory per held slot,
//! `<kind>.<n>` (for example `box.3`), with the holder's pid in a file
//! `pid`. A slot is live while that pid exists; a slot directory without a
//! pid is live for its first two minutes (the holder is between `mkdir` and
//! writing the pid). A timing benchmark announces itself with
//! `quiet.<host>.want.<pid>` files and holds `quiet.<host>.held/pid`.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// How long a slot directory without a pid counts as held.
const NO_PID_GRACE: Duration = Duration::from_secs(120);

/// Which of the scripts' locks stop this worker from starting a guest.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Lock3Cfg {
    /// The scripts' lock directory. `None` switches the check off.
    pub dir: Option<PathBuf>,
    /// Slot kinds that conflict on this host (`box`, `mac`, `laptop`, ...).
    pub kinds: Vec<String>,
    /// Live slots of those kinds tolerated before the worker waits.
    pub max_held: u32,
    /// The scripts' name of this host for the quiet lock (`desk`, `mac`).
    pub quiet_host: Option<String>,
}

/// One live lock of the scripts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Holder {
    pub name: String,
    pub pid: Option<i32>,
}

fn pid_alive(pid: i32) -> bool {
    pid > 0 && crate::procs::lookup(pid).is_some()
}

fn read_pid(file: &Path) -> Option<i32> {
    std::fs::read_to_string(file).ok()?.trim().parse().ok()
}

fn slot_live(dir: &Path, now: SystemTime) -> Option<Option<i32>> {
    let meta = std::fs::symlink_metadata(dir).ok()?;
    if !meta.is_dir() {
        return None;
    }
    match read_pid(&dir.join("pid")) {
        Some(pid) => pid_alive(pid).then_some(Some(pid)),
        None => {
            let young = meta
                .modified()
                .ok()
                .and_then(|m| now.duration_since(m).ok())
                .map(|age| age < NO_PID_GRACE)
                // A clock that went backwards: assume the slot is held.
                .unwrap_or(true);
            young.then_some(None)
        }
    }
}

/// The scripts' live locks that conflict with starting a guest here.
/// An unreadable lock directory holds nothing.
pub fn holders(cfg: &Lock3Cfg) -> Vec<Holder> {
    let Some(dir) = &cfg.dir else {
        return Vec::new();
    };
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let now = SystemTime::now();
    let mut out = Vec::new();
    for e in rd.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let path = e.path();
        if let Some(host) = &cfg.quiet_host {
            if name == format!("quiet.{host}.held") {
                if let Some(pid) = read_pid(&path.join("pid")).filter(|p| pid_alive(*p)) {
                    out.push(Holder {
                        name,
                        pid: Some(pid),
                    });
                }
                continue;
            }
            if let Some(pid) = name
                .strip_prefix(&format!("quiet.{host}.want."))
                .and_then(|p| p.parse::<i32>().ok())
            {
                if pid_alive(pid) {
                    out.push(Holder {
                        name,
                        pid: Some(pid),
                    });
                }
                continue;
            }
        }
        let Some((kind, n)) = name.rsplit_once('.') else {
            continue;
        };
        if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if !cfg.kinds.iter().any(|k| k == kind) {
            continue;
        }
        if let Some(pid) = slot_live(&path, now) {
            out.push(Holder { name, pid });
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// The locks that currently stop a guest from starting; empty when it may
/// start. Quiet locks always block; slots block above `max_held`.
pub fn blocking(cfg: &Lock3Cfg) -> Vec<Holder> {
    let all = holders(cfg);
    let quiet = all.iter().any(|h| h.name.starts_with("quiet."));
    let slots = all.iter().filter(|h| !h.name.starts_with("quiet.")).count();
    if quiet || slots as u64 > cfg.max_held as u64 {
        all
    } else {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(dir: &Path) -> Lock3Cfg {
        Lock3Cfg {
            dir: Some(dir.to_path_buf()),
            kinds: vec!["box".into()],
            max_held: 0,
            quiet_host: Some("desk".into()),
        }
    }

    #[test]
    fn reads_the_lock_directory_and_never_changes_it() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let me = std::process::id().to_string();
        // Live: our own pid.
        std::fs::create_dir(d.join("box.1")).unwrap();
        std::fs::write(d.join("box.1/pid"), format!("{me}\n")).unwrap();
        // Stale: a pid that cannot exist.
        std::fs::create_dir(d.join("box.2")).unwrap();
        std::fs::write(d.join("box.2/pid"), "2147483646\n").unwrap();
        // Young slot without a pid: held.
        std::fs::create_dir(d.join("box.3")).unwrap();
        // Another kind, a sibling checkout, a ticket directory.
        std::fs::create_dir(d.join("laptop.1")).unwrap();
        std::fs::write(d.join("laptop.1/pid"), &me).unwrap();
        std::fs::create_dir(d.join("brush")).unwrap();
        std::fs::create_dir(d.join("tickets")).unwrap();
        let c = cfg(d);
        let names: Vec<String> = holders(&c).into_iter().map(|h| h.name).collect();
        assert_eq!(names, vec!["box.1", "box.3"]);
        assert_eq!(blocking(&c).len(), 2);
        // Up to `max_held` live slots are tolerated.
        let mut c2 = c.clone();
        c2.max_held = 2;
        assert!(blocking(&c2).is_empty());
        // A quiet lock always blocks.
        std::fs::write(d.join(format!("quiet.desk.want.{me}")), "").unwrap();
        assert_eq!(blocking(&c2).len(), 3);
        std::fs::write(d.join("quiet.mac.want.1"), "").unwrap();
        assert_eq!(
            holders(&c2).len(),
            3,
            "another host's quiet lock is not ours"
        );
        // The stale lock is still there: reclaiming is the scripts' business.
        assert!(d.join("box.2/pid").exists());
        // Switched off.
        assert!(holders(&Lock3Cfg::default()).is_empty());
        let mut off = c;
        off.dir = Some(d.join("missing"));
        assert!(holders(&off).is_empty());
    }
}
