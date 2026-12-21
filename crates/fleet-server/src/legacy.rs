//! Coexistence with the farm scripts while both share machines (design 20).
//!
//! The scripts run on the server's host and keep one lock directory for
//! every machine of the farm: `<kind>.<n>/pid` per held slot, and a file
//! `<kind>.want` while a queue leg has announced that it needs the machine.
//! A worker on another machine cannot see that directory, so the server
//! reads it: a machine whose kinds are held gets no new task until the
//! scripts let go. Read only: no lock is ever created, reclaimed or deleted.

use fleet_proto::MachineId;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// A slot directory without a pid counts as held this long (the holder is
/// between `mkdir` and writing its pid).
const NO_PID_GRACE: Duration = Duration::from_secs(120);
/// An announcement older than this is stale.
const WANT_MAX_AGE: Duration = Duration::from_secs(45 * 60);

/// `[legacy_locks]` of the server config.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LegacyLocks {
    /// The scripts' lock directory. Unset: nothing is checked.
    pub dir: Option<PathBuf>,
    /// Per machine, the slot kinds that mean "the scripts use it now".
    pub kinds: BTreeMap<MachineId, Vec<String>>,
}

fn pid_alive(pid: u32) -> bool {
    pid > 0 && Path::new("/proc").join(pid.to_string()).exists()
}

fn age(path: &Path, now: SystemTime) -> Option<Duration> {
    let m = std::fs::symlink_metadata(path).ok()?.modified().ok()?;
    // A clock that went backwards: treat the entry as new.
    Some(now.duration_since(m).unwrap_or_default())
}

/// The live holder of one kind, by name, if any.
fn held_kind(dir: &Path, kind: &str, now: SystemTime) -> Option<String> {
    let want = dir.join(format!("{kind}.want"));
    if age(&want, now).is_some_and(|a| a < WANT_MAX_AGE) {
        return Some(format!("{kind}.want"));
    }
    for e in std::fs::read_dir(dir).ok()?.flatten() {
        let name = e.file_name().to_string_lossy().into_owned();
        let Some((k, n)) = name.rsplit_once('.') else {
            continue;
        };
        if k != kind || n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let path = e.path();
        if !std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir()) {
            continue;
        }
        let pid = std::fs::read_to_string(path.join("pid"))
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok());
        let live = match pid {
            Some(p) => pid_alive(p),
            None => age(&path, now).is_some_and(|a| a < NO_PID_GRACE),
        };
        if live {
            return Some(name);
        }
    }
    None
}

impl LegacyLocks {
    /// The machines the scripts hold right now, each with the lock's name.
    /// An unreadable directory holds nothing.
    pub fn held(&self) -> Vec<(MachineId, String)> {
        let Some(dir) = &self.dir else {
            return Vec::new();
        };
        let now = SystemTime::now();
        let mut out = Vec::new();
        for (machine, kinds) in &self.kinds {
            if let Some(name) = kinds.iter().find_map(|k| held_kind(dir, k, now)) {
                out.push((machine.clone(), name));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_slots_and_fresh_announcements_hold_a_machine() {
        let t = tempfile::tempdir().unwrap();
        let d = t.path();
        let cfg = |kinds: &[(&str, &[&str])]| LegacyLocks {
            dir: Some(d.to_path_buf()),
            kinds: kinds
                .iter()
                .map(|(m, k)| {
                    (
                        MachineId::new(*m),
                        k.iter().map(|s| s.to_string()).collect(),
                    )
                })
                .collect(),
        };
        let all = cfg(&[
            ("lap", &["laptop"]),
            ("mac", &["mac", "maclane"]),
            ("pi", &["pi"]),
        ]);
        assert!(all.held().is_empty());

        // Our own pid is alive; pid 0 and a dead pid are not.
        std::fs::create_dir_all(d.join("laptop.1")).unwrap();
        std::fs::write(d.join("laptop.1/pid"), format!("{}\n", std::process::id())).unwrap();
        std::fs::create_dir_all(d.join("maclane.1")).unwrap();
        std::fs::write(d.join("maclane.1/pid"), "4194999\n").unwrap();
        // Other entries of the directory are not slots.
        std::fs::write(d.join("mac.health.cache"), "x").unwrap();
        std::fs::create_dir_all(d.join("pi.x")).unwrap();
        assert_eq!(
            all.held(),
            vec![(MachineId::new("lap"), "laptop.1".to_string())]
        );

        // A slot without a pid is held while it is young.
        std::fs::create_dir_all(d.join("pi.2")).unwrap();
        assert!(all
            .held()
            .iter()
            .any(|(m, n)| m.as_str() == "pi" && n == "pi.2"));

        // An announcement holds the machine too.
        std::fs::write(d.join("mac.want"), "").unwrap();
        assert!(all
            .held()
            .iter()
            .any(|(m, n)| m.as_str() == "mac" && n == "mac.want"));

        // No directory configured, or an unreadable one: nothing is held.
        assert!(LegacyLocks::default().held().is_empty());
        let gone = LegacyLocks {
            dir: Some(d.join("missing")),
            ..all.clone()
        };
        assert!(gone.held().is_empty());
    }
}
