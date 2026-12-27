//! The worker's config file, `~/.config/leandros-fleet/worker.toml`
//! (design 15). It is private to the host and never lives in a repo.

use serde::Deserialize;
use std::path::{Path, PathBuf};

/// The config file as written by the operator.
///
/// ```toml
/// name = "pi1"
/// server_url = "wss://fleet-server:7443/worker/v1/connect"
/// ca = "~/.config/leandros-fleet/ca.pem"
/// cert = "~/.config/leandros-fleet/pi1.pem"
/// key = "~/.config/leandros-fleet/pi1.key"
/// state_dir = "~/.local/state/leandros-fleet"
/// farm_roots = ["~/leandros-farm"]
/// is_pi = true
/// ```
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    /// The machine name. Equals the CN of the client certificate and
    /// `MachineInfo.id`.
    pub name: String,
    pub server_url: String,
    #[serde(default)]
    pub ca: Option<String>,
    #[serde(default)]
    pub cert: Option<String>,
    #[serde(default)]
    pub key: Option<String>,
    pub state_dir: String,
    /// Used until the server's `Welcome` delivers the policy.
    #[serde(default)]
    pub farm_roots: Vec<String>,
    /// Bootstrap free-disk floor in GB, until the policy arrives.
    #[serde(default = "default_floor")]
    pub disk_floor_gb: u32,
    /// Role hints: which optional probes to run.
    #[serde(default)]
    pub is_pi: bool,
    #[serde(default)]
    pub is_laptop: bool,
    /// `auto` (default): use `systemd-run --user --scope` when a user manager
    /// is reachable. `never`: process groups only.
    #[serde(default)]
    pub systemd_scope: ScopeMode,
    /// Seconds between TERM and KILL when a task is stopped.
    #[serde(default = "default_grace")]
    pub kill_grace_s: u64,
    /// How long the workspaces of jobs started with `--keep` stay.
    #[serde(default = "default_keep")]
    pub keep_hours: u64,
    /// Let programs of tasks dump core. Off by default: a QEMU that crashes
    /// at its exit would fill the system disk with dumps. How a QEMU died
    /// is in the task's log either way.
    #[serde(default)]
    pub core_dumps: bool,
    /// Share of the CPU for builds and compile checks while all CPUs are
    /// busy; tests have 100. Absent: the same as tests.
    #[serde(default)]
    pub build_cpu_weight: Option<u32>,
    /// Gives freed blocks of the work volume back to the host's disk, e.g.
    /// `["sudo", "-n", "/usr/bin/fstrim", "<farm>/fleet/work/cache"]`. Run
    /// after the image cache was cut down and the disk still lacks room for
    /// a task, at most once an hour. Empty: off.
    #[serde(default)]
    pub trim_command: Vec<String>,
    /// The worker waits no longer than this for it.
    #[serde(default = "default_trim_timeout")]
    pub trim_timeout_s: u64,
    /// When the kernel writes dirty pages. Absent: nothing is touched.
    #[serde(default)]
    pub vm: crate::vm::VmConfig,
    /// Host settings of the real task kinds (plan, build, test, fetch).
    /// Without this table the worker only runs tasks that carry an argv.
    #[serde(default)]
    pub runner: Option<crate::tasks::RunnerConfig>,
}

fn default_floor() -> u32 {
    20
}
fn default_keep() -> u64 {
    72
}
fn default_trim_timeout() -> u64 {
    300
}
fn default_grace() -> u64 {
    10
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ScopeMode {
    #[default]
    Auto,
    Never,
}

impl WorkerConfig {
    /// `~/.config/leandros-fleet/worker.toml`
    pub fn default_path() -> PathBuf {
        crate::guard::expand_home("~/.config/leandros-fleet/worker.toml")
    }

    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let cfg: Self = toml::from_str(text)?;
        if cfg.name.is_empty()
            || !cfg
                .name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            anyhow::bail!("name must be a plain machine name");
        }
        if cfg.state_dir.is_empty() {
            anyhow::bail!("state_dir must be set");
        }
        cfg.vm.check()?;
        if cfg
            .build_cpu_weight
            .is_some_and(|w| !(1..=100).contains(&w))
        {
            anyhow::bail!("build_cpu_weight must be 1 to 100");
        }
        Ok(cfg)
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read {}: {e}", path.display()))?;
        Self::parse(&text)
    }

    /// The TLS files, when all three are given.
    pub fn tls_files(&self) -> anyhow::Result<Option<crate::transport::TlsFiles>> {
        match (&self.ca, &self.cert, &self.key) {
            (Some(ca), Some(cert), Some(key)) => Ok(Some(crate::transport::TlsFiles {
                ca: crate::guard::expand_home(ca),
                cert: crate::guard::expand_home(cert),
                key: crate::guard::expand_home(key),
            })),
            (None, None, None) => Ok(None),
            _ => anyhow::bail!("ca, cert and key must be given together"),
        }
    }

    /// The hooks of the real task kinds, when `[runner]` is configured.
    /// `exe` is the worker binary, which doubles as the task runner.
    pub fn runner_hooks(&self, exe: &Path) -> anyhow::Result<Option<crate::tasks::RunnerHooks>> {
        let Some(runner) = &self.runner else {
            return Ok(None);
        };
        let base = match &runner.artifact_store_url {
            Some(u) => Some(u.clone()),
            None => crate::store::base_from_ws_url(&self.server_url),
        };
        let tls = self.tls_files()?;
        let store = base.map(|base| crate::store::HttpStoreCfg {
            base,
            ca: tls.as_ref().map(|t| t.ca.clone()),
            cert: tls.as_ref().map(|t| t.cert.clone()),
            key: tls.as_ref().map(|t| t.key.clone()),
        });
        Ok(Some(crate::tasks::RunnerHooks::new(
            runner.clone(),
            exe.to_path_buf(),
            &self.name,
            crate::guard::expand_home(&self.state_dir),
            store,
        )))
    }

    /// The runtime options this config stands for.
    pub fn options(&self) -> crate::WorkerOptions {
        let mut o = crate::WorkerOptions::new(
            &self.name,
            crate::guard::expand_home(&self.state_dir),
            self.farm_roots.clone(),
        );
        o.disk_floor_gb = self.disk_floor_gb;
        o.keep_for = std::time::Duration::from_secs(self.keep_hours * 3600);
        o.is_pi = self.is_pi;
        o.is_laptop = self.is_laptop;
        o.scope = self.systemd_scope;
        o.trim_command = self.trim_command.clone();
        o.trim_timeout = std::time::Duration::from_secs(self.trim_timeout_s);
        o.core_dumps = self.core_dumps;
        o.build_cpu_weight = self.build_cpu_weight;
        o.kill_grace = std::time::Duration::from_secs(self.kill_grace_s);
        o
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_full_config() {
        let cfg = WorkerConfig::parse(
            r#"
            name = "pi1"
            server_url = "wss://fleet-server.example:7443/worker/v1/connect"
            ca = "/etc/fleet/ca.pem"
            cert = "/etc/fleet/pi1.pem"
            key = "/etc/fleet/pi1.key"
            state_dir = "/var/lib/fleet"
            farm_roots = ["/srv/farm"]
            is_pi = true
            systemd_scope = "never"
            kill_grace_s = 3
            build_cpu_weight = 20
            "#,
        )
        .unwrap();
        assert_eq!(cfg.name, "pi1");
        assert!(cfg.is_pi && !cfg.is_laptop);
        assert_eq!(cfg.systemd_scope, ScopeMode::Never);
        assert_eq!(cfg.disk_floor_gb, 20);
        assert!(cfg.tls_files().unwrap().is_some());
        assert!(cfg.runner.is_none());
        assert!(cfg
            .runner_hooks(Path::new("/usr/bin/fleet-worker"))
            .unwrap()
            .is_none());
        let o = cfg.options();
        assert_eq!(o.kill_grace, std::time::Duration::from_secs(3));
        assert_eq!(o.farm_roots, vec!["/srv/farm".to_string()]);
        assert_eq!(o.build_cpu_weight, Some(20));
        for bad in ["0", "101"] {
            let text = format!(
                "name = \"a\"\nserver_url = \"wss://x\"\nstate_dir = \"/s\"\nbuild_cpu_weight = {bad}"
            );
            assert!(WorkerConfig::parse(&text).is_err(), "{bad}");
        }
    }

    #[test]
    fn runner_table() {
        let cfg = WorkerConfig::parse(
            r#"
            name = "desk"
            server_url = "wss://fleet-server.example:7443/worker/v1/connect"
            ca = "/etc/fleet/ca.pem"
            cert = "/etc/fleet/desk.pem"
            key = "/etc/fleet/desk.key"
            state_dir = "/var/lib/fleet"
            [runner]
            mirror = "/srv/farm/siblings/leandros"
            artifact_cache = "/srv/farm/cache"
            harness = "tools/runtests.py"
            key_never_inputs = ["docs", "tools"]
            artifact_cache_gb = 80
            harness_interpreter = "/usr/bin/python3"
            [runner.base_image]
            x86_64 = "/srv/oci/alpine-x86_64.tar"
            [runner.boards.rpi5]
            build_args = ["--board", "rpi5"]
            artifact_files = ["rpi5-{arch}.img"]
            [runner.env]
            PATH = "/opt/qemu/bin:/usr/bin:/bin"
            "#,
        )
        .unwrap();
        let r = cfg.runner.as_ref().unwrap();
        assert_eq!(r.artifact_cache_gb, 80);
        assert_eq!(r.boards["rpi5"].build_args, vec!["--board", "rpi5"]);
        assert_eq!(r.env["PATH"], "/opt/qemu/bin:/usr/bin:/bin");
        assert_eq!(r.harness, "tools/runtests.py");
        assert_eq!(r.key_never_inputs, vec!["docs", "tools"]);
        assert!(cfg
            .runner_hooks(Path::new("/usr/bin/fleet-worker"))
            .unwrap()
            .is_some());
        // Unknown keys are typos here too.
        assert!(WorkerConfig::parse(
            "name = \"d\"\nserver_url = \"x\"\nstate_dir = \"/x\"\n[runner]\nmirror = \"/m\"\nartifact_cache = \"/c\"\nharness = \"h\"\nmiror = 1\n"
        )
        .is_err());
    }

    #[test]
    fn vm_table() {
        let parse = |vm: &str| {
            WorkerConfig::parse(&format!(
                "name = \"pi1\"\nserver_url = \"x\"\nstate_dir = \"/x\"\n[vm]\n{vm}"
            ))
        };
        let vm = parse("dirty_background_bytes = 16777216\ndirty_expire_centisecs = 500\n")
            .unwrap()
            .vm;
        assert_eq!(vm.dirty_background_bytes, Some(16 << 20));
        assert_eq!(vm.dirty_bytes, None);
        assert_eq!(vm.dirty_expire_centisecs, Some(500));
        assert!(parse("dirty_bytes = 0\n").is_err());
        assert!(parse("dirty_ratio = 5\n").is_err());
        assert!(parse("dirty_background_bytes = 2\ndirty_bytes = 2\n").is_err());
    }

    #[test]
    fn minimal_config_and_errors() {
        let cfg = WorkerConfig::parse(
            "name = \"dev\"\nserver_url = \"ws://127.0.0.1:1/x\"\nstate_dir = \"/tmp/x\"\n",
        )
        .unwrap();
        assert_eq!(cfg.systemd_scope, ScopeMode::Auto);
        assert!(cfg.tls_files().unwrap().is_none());
        assert!(cfg.farm_roots.is_empty());
        assert_eq!(cfg.vm, Default::default());
        // Unknown keys are typos, not extensions.
        assert!(WorkerConfig::parse(
            "name = \"dev\"\nserver_url = \"x\"\nstate_dir = \"/x\"\nfarm_root = []\n"
        )
        .is_err());
        assert!(
            WorkerConfig::parse("name = \"../x\"\nserver_url = \"x\"\nstate_dir = \"/x\"\n")
                .is_err()
        );
        assert!(WorkerConfig::parse("server_url = \"x\"\nstate_dir = \"/x\"\n").is_err());
        let half = WorkerConfig::parse(
            "name = \"d\"\nserver_url = \"x\"\nstate_dir = \"/x\"\nca = \"a\"\n",
        )
        .unwrap();
        assert!(half.tls_files().is_err());
    }
}
