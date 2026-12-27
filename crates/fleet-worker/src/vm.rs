//! When the kernel writes dirty pages to the disk (`[vm]` in `worker.toml`).
//!
//! Linux lets a share of the memory fill up with data that is still to be
//! written. On an SD card or a USB stick that is many seconds of writing, and
//! everything that touches the disk waits for it. Lower limits make it write
//! earlier and less at a time.
//!
//! Only root may change them, and most workers are ordinary users. Such a
//! worker says so once and goes on: the values can come from
//! `/etc/sysctl.d` as well.

use serde::Deserialize;
use std::path::Path;

/// Where the kernel has these settings.
pub const DIR: &str = "/proc/sys/vm";

/// The settings, named as in the kernel. What is absent is not touched.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VmConfig {
    /// From here on the kernel writes in the background.
    pub dirty_background_bytes: Option<u64>,
    /// From here on a program that writes has to wait.
    pub dirty_bytes: Option<u64>,
    /// Older data is written in any case.
    pub dirty_expire_centisecs: Option<u64>,
}

impl VmConfig {
    fn settings(&self) -> impl Iterator<Item = (&'static str, u64)> {
        [
            ("dirty_background_bytes", self.dirty_background_bytes),
            ("dirty_bytes", self.dirty_bytes),
            ("dirty_expire_centisecs", self.dirty_expire_centisecs),
        ]
        .into_iter()
        .filter_map(|(name, value)| Some((name, value?)))
    }

    /// Finds values that cannot be meant. To the kernel, 0 bytes means "the
    /// ratio counts", and it halves a background limit above the other one.
    pub fn check(&self) -> anyhow::Result<()> {
        if let Some((name, _)) = self.settings().find(|(_, v)| *v == 0) {
            anyhow::bail!("[vm] {name} must not be 0: leave it out to change nothing");
        }
        if let (Some(background), Some(all)) = (self.dirty_background_bytes, self.dirty_bytes) {
            if background >= all {
                anyhow::bail!("[vm] dirty_background_bytes must be less than dirty_bytes");
            }
        }
        Ok(())
    }

    /// Sets what differs, in `dir` ([`DIR`]). Returns what was changed; the
    /// error names all that could not be.
    pub fn apply(&self, dir: &Path) -> (Vec<String>, Option<String>) {
        let mut changed = Vec::new();
        let mut failed = Vec::new();
        for (name, value) in self.settings() {
            let file = dir.join(name);
            let now = std::fs::read_to_string(&file).unwrap_or_default();
            if now.trim() == value.to_string() {
                continue;
            }
            // Never create it: what the kernel does not have is an error.
            let set = std::fs::OpenOptions::new()
                .write(true)
                .open(&file)
                .and_then(|mut f| std::io::Write::write_all(&mut f, value.to_string().as_bytes()));
            match set {
                Ok(()) => changed.push(format!("vm.{name}={value}")),
                Err(e) => failed.push(format!("vm.{name}={value} ({e})")),
            }
        }
        let failed = (!failed.is_empty()).then(|| failed.join(", "));
        (changed, failed)
    }

    /// [`Self::apply`] at the start of the worker. It never fails.
    pub fn apply_and_log(&self) {
        let (changed, failed) = self.apply(Path::new(DIR));
        if !changed.is_empty() {
            tracing::info!("set {}", changed.join(", "));
        }
        if let Some(failed) = failed {
            tracing::warn!(
                "[vm] of worker.toml: cannot set {failed}; going on without. \
                 Only root on Linux can: /etc/sysctl.d does it for a worker that is not"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kernel(names: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for n in names {
            std::fs::write(dir.path().join(n), "0\n").unwrap();
        }
        dir
    }

    const ALL: [&str; 3] = [
        "dirty_background_bytes",
        "dirty_bytes",
        "dirty_expire_centisecs",
    ];

    #[test]
    fn sets_only_what_is_asked_for_and_differs() {
        let dir = kernel(&ALL);
        let get = |n: &str| std::fs::read_to_string(dir.path().join(n)).unwrap();
        assert_eq!(VmConfig::default().apply(dir.path()), (vec![], None));
        let vm = VmConfig {
            dirty_background_bytes: Some(16 << 20),
            dirty_bytes: Some(64 << 20),
            dirty_expire_centisecs: None,
        };
        let (changed, failed) = vm.apply(dir.path());
        assert_eq!(
            changed,
            [
                "vm.dirty_background_bytes=16777216",
                "vm.dirty_bytes=67108864"
            ]
        );
        assert_eq!(failed, None);
        // The kernel adds a newline when it is read.
        for n in ["dirty_background_bytes", "dirty_bytes"] {
            std::fs::write(dir.path().join(n), format!("{}\n", get(n))).unwrap();
        }
        assert_eq!(get("dirty_expire_centisecs"), "0\n", "not touched");
        assert_eq!(vm.apply(dir.path()), (vec![], None), "as wanted already");
    }

    #[test]
    fn one_warning_for_all_that_fails() {
        // As on a system without these files; none is created.
        let dir = kernel(&["dirty_bytes"]);
        let vm = VmConfig {
            dirty_background_bytes: Some(1 << 20),
            dirty_bytes: Some(2 << 20),
            dirty_expire_centisecs: Some(500),
        };
        let (changed, failed) = vm.apply(dir.path());
        assert_eq!(changed, ["vm.dirty_bytes=2097152"], "the rest still counts");
        let failed = failed.unwrap();
        for n in [
            "vm.dirty_background_bytes=1048576 (",
            "vm.dirty_expire_centisecs=500 (",
        ] {
            assert!(failed.contains(n), "{failed}");
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn no_rights_is_an_error_and_no_more() {
        use std::os::unix::fs::PermissionsExt;
        if nix::unistd::geteuid().is_root() {
            return;
        }
        let dir = kernel(&ALL);
        let file = dir.path().join("dirty_bytes");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o444)).unwrap();
        let vm = VmConfig {
            dirty_bytes: Some(1 << 20),
            ..Default::default()
        };
        let (changed, failed) = vm.apply(dir.path());
        assert!(changed.is_empty());
        assert!(failed.unwrap().contains("ermission denied"));
        // Set by the system already: nothing to complain about.
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        std::fs::write(&file, "1048576\n").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o444)).unwrap();
        assert_eq!(vm.apply(dir.path()), (vec![], None));
    }
}
