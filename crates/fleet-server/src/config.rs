//! The private server config (design section 15).
//!
//! It lives in `~/.config/leandros-fleet/server.toml` on the desktop and is
//! never committed to a public repo: it is the only place that knows host
//! paths. `deploy/server.example.toml` shows every field.

use anyhow::{bail, Context, Result};
use fleet_proto::{
    Arch, MachineId, MachinePolicy, MachineTag, PlannedCommand, ScrubConfig, ScrubPattern,
};
use fleet_sched::{HostClass, SchedConfig, SkipLists, SkipScope};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Default port of the client API and web UI.
pub const DEFAULT_API_PORT: u16 = 7080;
/// Default port of the worker endpoint.
pub const DEFAULT_WORKER_PORT: u16 = 7443;

fn default_api_bind() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], DEFAULT_API_PORT))
}
fn default_worker_bind() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], DEFAULT_WORKER_PORT))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// HTTP listener for `/api/v1` and the web UI. Set it to the LAN
    /// interface address; the default is loopback.
    #[serde(default = "default_api_bind")]
    pub api_bind: SocketAddr,
    /// mTLS WebSocket listener for workers. Same rule as `api_bind`.
    #[serde(default = "default_worker_bind")]
    pub worker_bind: SocketAddr,
    /// More addresses for the worker listener, one per LAN interface the
    /// workers arrive on. Unlike `worker_bind`, an address that cannot be
    /// bound yet (an interface that is still down) is retried, not fatal.
    /// Never an unspecified address: the listener is for the LAN only.
    #[serde(default)]
    pub worker_bind_extra: Vec<SocketAddr>,
    /// SQLite database file.
    pub db_path: PathBuf,
    /// Certificates of the worker listener. Optional only with
    /// `--insecure-workers`.
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    /// API tokens. Every mutating call needs one.
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    #[serde(default)]
    pub machines: Vec<MachineConfig>,
    /// Log scrubber patterns, pushed to every worker.
    #[serde(default)]
    pub scrub: ScrubConfig,
    /// Scheduler thresholds (design 7.2, 7.3, 7.4, 8.5, 8.6). The keys and
    /// defaults are exactly those of [`fleet_sched::SchedConfig`]: there is
    /// no second copy of the numbers. Unknown keys are refused.
    #[serde(default)]
    pub admission: SchedConfig,
    /// Where logs, artifacts and the queue ledger live. Default: the
    /// directory of `db_path`.
    #[serde(default)]
    pub state_dir: Option<PathBuf>,
    /// Skip lists (design 7.1): one entry per command and host class or
    /// machine, each with its reason.
    #[serde(default)]
    pub skip: Vec<SkipConfig>,
    /// Resource needs and timeouts of the tasks the engine creates.
    #[serde(default)]
    pub tasks: TaskDefaults,
    /// Speed tests (`fleet perf`).
    #[serde(default)]
    pub perf: crate::engine::perf::PerfSettings,
    /// The scheduled run of main's tests that no batch runs.
    #[serde(default)]
    pub main_tests: crate::engine::main_tests::MainTests,
    /// The merge queue (design 12).
    #[serde(default)]
    pub queue: QueueSettings,
    /// Patterns of the lane hygiene check and the push gate (design 12.2, 12.6).
    #[serde(default)]
    pub hygiene: HygieneConfig,
    /// The server's artifact store (design 10.5).
    #[serde(default)]
    pub artifacts: ArtifactConfig,
    /// The git dir workers get commits from (`/worker/v1/source`), read
    /// only. Default: `queue.git_dir`.
    #[serde(default)]
    pub source_git_dir: Option<PathBuf>,
    /// When the server's own disks run full.
    #[serde(default)]
    pub disk: crate::disk::DiskConfig,
    /// What one lane may take of the fleet.
    #[serde(default)]
    pub lanes: LaneLimits,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// The private CA certificate that signs worker client certificates.
    pub ca_cert: PathBuf,
    /// The server certificate (chain) and key for the worker listener.
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenConfig {
    /// The audit actor recorded for calls made with this token.
    pub user: String,
    pub token: String,
}

impl std::fmt::Debug for TokenConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenConfig")
            .field("user", &self.user)
            .field("token", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MachineConfig {
    /// The config name (`desktop`, `mac`, ...). It is the client certificate
    /// CN and the machine id on the wire; never a hostname.
    pub name: MachineId,
    pub arch: Arch,
    #[serde(default)]
    pub tags: Vec<MachineTag>,
    pub policy: MachinePolicy,
    /// The host class for skip lists, duration history and flaky re-runs
    /// (design 7.1, 7.4, 8.6). Default: the machine name.
    #[serde(default)]
    pub class: Option<String>,
    /// Measured seconds to send an image set to this machine, when it has
    /// `receives_images`.
    #[serde(default)]
    pub transfer_s: Option<f64>,
}

impl MachineConfig {
    pub fn host_class(&self) -> HostClass {
        HostClass::new(self.class.clone().unwrap_or_else(|| self.name.to_string()))
    }
}

/// One skip-list line. Exactly one of `class`, `machine` and `only_on` is set.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkipConfig {
    /// The exact command name.
    pub command: String,
    #[serde(default)]
    pub class: Option<String>,
    #[serde(default)]
    pub machine: Option<MachineId>,
    /// The other way round: the command is placed on these machines only, so
    /// on no other one, a machine added later included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub only_on: Vec<MachineId>,
    /// Why. Required: a skip without a reason is refused.
    pub reason: String,
}

/// `[lanes]`: limits of lane runs. The merge queue has none.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LaneLimits {
    /// Runs of one lane that are worked on; its others wait. 0: no limit.
    pub max_open_jobs: u32,
    /// Test shards of one lane that run at once; more only where nobody
    /// else wants the machine (`admission.lane_extras`). 0: no limit.
    pub max_running_shards: u32,
    /// Refuse a lane run that names no suite, unless it says `full`: the
    /// merge queue tests everything anyway.
    pub refuse_full_runs: bool,
    /// Take over tests that passed in another job for the same images and
    /// with the same test files (`tasks.guest_test_paths`), for lane runs one
    /// by one, for the merge queue only a whole leg. Needs `queue.git_dir`.
    pub share_results: bool,
}

impl Default for LaneLimits {
    fn default() -> Self {
        Self {
            max_open_jobs: 2,
            max_running_shards: 8,
            refuse_full_runs: true,
            share_results: true,
        }
    }
}

/// Resource needs and timeouts of engine-made tasks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TaskDefaults {
    /// Suites of a job that names none.
    pub default_suites: Vec<String>,
    pub plan_timeout_s: u64,
    pub build_timeout_s: u64,
    pub fetch_timeout_s: u64,
    /// The suite's own timeout: the cap of every per-command timeout (7.4).
    pub suite_timeout_s: u64,
    /// Upper bound of a whole test shard.
    pub shard_timeout_max_s: u64,
    pub shard_cpus: u32,
    pub shard_mem_mb: u64,
    pub shard_disk_mb: u64,
    pub build_cpus: u32,
    pub build_mem_mb: u64,
    pub build_disk_mb: u64,
    /// Room a host needs to receive one image set.
    pub fetch_disk_mb: u64,
    /// ... and what the same takes when the host has an image set of the
    /// architecture already: only the blocks it lacks are written.
    pub fetch_delta_disk_mb: u64,
    pub check_cpus: u32,
    pub check_mem_mb: u64,
    pub check_disk_mb: u64,
    /// The first check on a host compiles from nothing.
    pub check_timeout_s: u64,
    /// Commands that may skip themselves on an architecture without the leg
    /// losing its PASS. They are still counted and shown as skipped. Any
    /// other command that skips itself on every machine that could run it
    /// ends its leg as an infra error.
    pub accepted_skips: Vec<AcceptedSkip>,
    /// Commands whose result depends on timing, by exact name or by suite.
    /// They are cut into shards of their own, and such a shard, a flaky
    /// re-run included, runs while nothing else runs on its machine.
    pub exclusive_commands: Vec<String>,
    /// Where the tests that run in the guest are kept, with the harness that
    /// starts them: paths in the repository, as whole directories. Such a
    /// test says the same for another commit with the same images if nothing
    /// there differs. Any other test, and all of them without this list, may
    /// read any file: for those the whole tree has to be the same.
    pub guest_test_paths: Vec<String>,
    /// In a lane run, so many guest commands that are new or changed against
    /// main get a boot of their own: one that needs what another leaves
    /// behind fails there, and not only in the merge queue. 0: none. Needs
    /// `guest_test_paths` and `queue.git_dir`.
    pub new_commands_alone: u32,
    /// Scripts of the repository that the build runs first and that need
    /// nothing built. The plan step runs them, so a commit that fails one is
    /// refused in seconds; in a queue batch the lanes that fail one alone
    /// get their strike without a search.
    pub quick_checks: Vec<String>,
}

/// One entry of [`TaskDefaults::accepted_skips`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedSkip {
    /// The exact command name.
    pub command: String,
    pub arch: Arch,
    /// Why nothing is lost. Required.
    pub reason: String,
    /// The skip depends on the architecture alone: no other machine is
    /// asked. Without it every machine that could run the command is tried
    /// before the skip counts.
    #[serde(default)]
    pub whole_arch: bool,
}

impl TaskDefaults {
    /// The free disk above its floor a machine needs for its largest task.
    pub fn headroom_mb(&self, m: &MachineConfig) -> u64 {
        use MachineTag::*;
        let has = |t: &[MachineTag]| t.iter().any(|t| m.tags.contains(t));
        let mut need = 0;
        if has(&[TesterX86, TesterA64]) {
            need = self.shard_disk_mb;
            if m.policy.receives_images {
                need += self.fetch_delta_disk_mb;
            }
        }
        if has(&[BuilderX86, BuilderA64, OverflowBuilderA64]) {
            need = need.max(self.build_disk_mb);
        }
        need
    }

    /// Whether the command has to run alone on its machine.
    pub fn runs_alone(&self, c: &PlannedCommand) -> bool {
        self.exclusive_commands
            .iter()
            .any(|e| e == &c.name || e == &c.suite)
    }

    pub fn accepted_skip(&self, command: &str, arch: Arch) -> Option<&AcceptedSkip> {
        self.accepted_skips
            .iter()
            .find(|s| s.arch == arch && s.command == command)
    }
}

impl Default for TaskDefaults {
    fn default() -> Self {
        Self {
            default_suites: Vec::new(),
            quick_checks: Vec::new(),
            plan_timeout_s: 900,
            build_timeout_s: 7200,
            fetch_timeout_s: 3600,
            suite_timeout_s: 3600,
            shard_timeout_max_s: 4 * 3600,
            shard_cpus: 2,
            shard_mem_mb: 2048,
            shard_disk_mb: 4096,
            build_cpus: 2,
            build_mem_mb: 4096,
            build_disk_mb: 20 * 1024,
            fetch_disk_mb: 7 * 1024,
            fetch_delta_disk_mb: 2 * 1024,
            accepted_skips: Vec::new(),
            exclusive_commands: Vec::new(),
            guest_test_paths: Vec::new(),
            new_commands_alone: 12,
            check_cpus: 2,
            check_mem_mb: 4096,
            check_disk_mb: 4096,
            check_timeout_s: 1800,
        }
    }
}

/// How the merge queue acts (rollout phases P2 and P3).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum QueueMode {
    /// The queue does nothing; entries can be listed and edited.
    #[default]
    Off,
    /// Everything runs, but a fast-forward is only recorded as the event
    /// `queue.shadow-verdict`; no ref ever moves.
    Shadow,
    /// Passing batches fast-forward local main.
    Live,
}

impl QueueMode {
    pub fn as_str(self) -> &'static str {
        match self {
            QueueMode::Off => "off",
            QueueMode::Shadow => "shadow",
            QueueMode::Live => "live",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct QueueSettings {
    pub mode: QueueMode,
    /// The git dir (a bare mirror, or the primary checkout's `.git`) all git
    /// plumbing runs in with `git --git-dir`. No worktree is ever touched
    /// and nothing is ever pushed.
    pub git_dir: Option<PathBuf>,
    /// A worktree of the same repository that a person works in. When it has
    /// `main_ref` checked out, a fast-forward brings its files and index
    /// along, like `git merge --ff-only` in it would. Local changes and
    /// untracked files are never overwritten: if one is in the way, main
    /// stays moved, the files stay as they are and an alert says what to do.
    pub checkout: Option<PathBuf>,
    pub main_ref: String,
    /// A lane `x` is the branch `<lane_ref_prefix>x`.
    pub lane_ref_prefix: String,
    /// Identity of the test-merge commits. They carry no trailers.
    pub committer_name: String,
    pub committer_email: String,
    /// Suites of every batch job. Empty: `tasks.default_suites`.
    pub suites: Vec<String>,
    /// Speculative train depth while no host is held for timing.
    pub depth: u32,
    /// The state machine's tunables (batch sizes, strikes, gate path rules).
    pub tuning: fleet_queue::QueueConfig,
    /// What `push-check` compares against before any push was recorded,
    /// e.g. `refs/remotes/origin/main`.
    pub push_base_ref: Option<String>,
    /// Build the full Pi 5 image of main when no such build passed or was
    /// tried for this many hours. 0: never.
    pub rpi5_nightly_hours: u32,
    /// Every builder that builds in copies of earlier trees also builds main
    /// from nothing this often and compares the images, when no other work
    /// waits. A difference is an alert, and the copies start over from the
    /// tree built from nothing. 0: never.
    pub warm_check_hours: u32,
    /// Run the failed commands of a batch on its base, on the machines they
    /// failed on, before the batch counts as failed.
    pub base_check: bool,
    /// Without an answer of the base after this long the failures count.
    pub base_check_timeout_s: u64,
    /// Let a batch merge whose failures all fail on the base too, also when
    /// they have not passed for its lanes on another machine.
    pub merge_base_broken: bool,
}

impl Default for QueueSettings {
    fn default() -> Self {
        Self {
            mode: QueueMode::Off,
            git_dir: None,
            checkout: None,
            main_ref: "refs/heads/main".to_string(),
            lane_ref_prefix: "refs/heads/lane/".to_string(),
            committer_name: "FleetCI merge queue".to_string(),
            committer_email: "fleet-queue@localhost".to_string(),
            suites: Vec::new(),
            depth: 2,
            tuning: fleet_queue::QueueConfig::default(),
            push_base_ref: None,
            rpi5_nightly_hours: 0,
            warm_check_hours: 0,
            base_check: true,
            base_check_timeout_s: 45 * 60,
            merge_base_broken: false,
        }
    }
}

/// Patterns of the hygiene check and the push gate. They are data: the
/// defaults are written with one-letter character classes so that a plain
/// text search of this repository for the words they catch finds nothing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct HygieneConfig {
    /// Regexes matched against author, committer and message of every commit.
    pub attribution_patterns: Vec<String>,
    /// Globs (`*`, `**`, `?`) of paths no lane or push may touch.
    pub forbidden_paths: Vec<String>,
    /// Regexes matched against added lines; a hit is reported by name only.
    pub secret_patterns: Vec<ScrubPattern>,
    /// Run `git fsck` in the push gate.
    pub fsck: bool,
    /// Check object contents too (slow on a big repository).
    pub fsck_full: bool,
}

impl Default for HygieneConfig {
    fn default() -> Self {
        let pat = |name: &str, regex: &str| ScrubPattern {
            name: name.to_string(),
            regex: regex.to_string(),
        };
        Self {
            attribution_patterns: [
                r"(?i)c[l]aude",
                r"(?i)anthrop[i]c",
                r"\bA[I]\b",
                r"(?i)\ba[i][- ](assisted|generated|written)",
                r"(?i)co-authored-by:.*\b(copilot|chatgpt|gpt-\d|gemini|llm)\b",
                r"(?i)generated (with|by) .{0,40}\b(llm|copilot|chatgpt)\b",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect(),
            forbidden_paths: [
                "ports/*/out",
                "ports/*/out/**",
                "graphify-out",
                "graphify-out/**",
                "**/graphify-out/**",
                ".graphifyignore",
                "**/.graphifyignore",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect(),
            secret_patterns: vec![
                pat(
                    "private-ip",
                    r"\b(?:10\.\d{1,3}|192\.168|172\.(?:1[6-9]|2\d|3[01]))\.\d{1,3}\.\d{1,3}\b",
                ),
                pat("mac", r"\b(?:[0-9a-fA-F]{2}:){5}[0-9a-fA-F]{2}\b"),
                pat(
                    "psk",
                    r#"(?i)\b(psk|wpa_passphrase|passphrase)\s*[=:]\s*["']?[^\s"']{8,}"#,
                ),
                pat("key-material", r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"),
            ],
            fsck: true,
            fsck_full: false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ArtifactConfig {
    /// Default: `<state_dir>/artifacts`.
    pub dir: Option<PathBuf>,
    /// Keys of main kept per architecture (design 10.5).
    pub keep_main_keys: u32,
    /// Newest image sets to keep per arch and board, whatever their commit:
    /// the next transfer sends only the blocks these lack.
    pub keep_recent: u32,
}

impl Default for ArtifactConfig {
    fn default() -> Self {
        Self {
            dir: None,
            keep_main_keys: 5,
            keep_recent: 2,
        }
    }
}

impl ServerConfig {
    /// A minimal config for tests and embedding: loopback binds, no TLS.
    pub fn minimal(db_path: impl Into<PathBuf>) -> Self {
        Self {
            api_bind: default_api_bind(),
            worker_bind: default_worker_bind(),
            worker_bind_extra: Vec::new(),
            db_path: db_path.into(),
            tls: None,
            tokens: Vec::new(),
            machines: Vec::new(),
            scrub: ScrubConfig::default(),
            admission: SchedConfig::default(),
            state_dir: None,
            skip: Vec::new(),
            tasks: TaskDefaults::default(),
            perf: Default::default(),
            main_tests: Default::default(),
            queue: QueueSettings::default(),
            hygiene: HygieneConfig::default(),
            artifacts: ArtifactConfig::default(),
            source_git_dir: None,
            lanes: LaneLimits {
                max_open_jobs: 0,
                max_running_shards: 0,
                refuse_full_runs: false,
                share_results: false,
            },
            disk: crate::disk::DiskConfig {
                reserve_mb: 0,
                ..Default::default()
            },
        }
    }

    pub fn from_toml(text: &str) -> Result<Self> {
        // `SchedConfig` belongs to the scheduler crate and accepts unknown
        // keys; a typo in a threshold must not pass silently here.
        let raw: toml::Table = toml::from_str(text).context("parsing server config")?;
        if let Some(toml::Value::Table(adm)) = raw.get("admission") {
            let known = serde_json::to_value(SchedConfig::default())?;
            for key in adm.keys() {
                if known.get(key).is_none() {
                    bail!("[admission]: unknown key {key:?}");
                }
            }
        }
        let cfg: ServerConfig = toml::from_str(text).context("parsing server config")?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::from_toml(&text).with_context(|| format!("in {}", path.display()))
    }

    /// `~/.config/leandros-fleet/server.toml` (honours `XDG_CONFIG_HOME`).
    pub fn default_path() -> Result<PathBuf> {
        Ok(config_dir()?.join("server.toml"))
    }

    /// Where workers' source packs are made from, if anywhere.
    pub fn source_git_dir(&self) -> Option<PathBuf> {
        self.source_git_dir
            .clone()
            .or_else(|| self.queue.git_dir.clone())
    }

    /// The directory of the log store, the artifact store and the ledger.
    pub fn state_dir(&self) -> PathBuf {
        match &self.state_dir {
            Some(d) => d.clone(),
            None => self
                .db_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(Path::to_path_buf)
                .unwrap_or_else(|| PathBuf::from(".")),
        }
    }

    pub fn artifact_dir(&self) -> PathBuf {
        self.artifacts
            .dir
            .clone()
            .unwrap_or_else(|| self.state_dir().join("artifacts"))
    }

    /// The skip lists in the scheduler's form.
    pub fn skip_lists(&self) -> SkipLists {
        let mut out = SkipLists::default();
        for s in &self.skip {
            if !s.only_on.is_empty() {
                for m in self
                    .machines
                    .iter()
                    .filter(|m| !s.only_on.contains(&m.name))
                {
                    let scope = SkipScope::Machine(m.name.clone());
                    out.add(s.command.clone(), scope, s.reason.clone());
                }
                continue;
            }
            let scope = match (&s.class, &s.machine) {
                (Some(c), _) => SkipScope::Class(HostClass::new(c.clone())),
                (None, Some(m)) => SkipScope::Machine(m.clone()),
                (None, None) => continue,
            };
            out.add(s.command.clone(), scope, s.reason.clone());
        }
        out
    }

    pub fn machine(&self, id: &MachineId) -> Option<&MachineConfig> {
        self.machines.iter().find(|m| &m.name == id)
    }

    pub fn validate(&self) -> Result<()> {
        let mut names = BTreeSet::new();
        for m in &self.machines {
            let n = m.name.as_str();
            if n.is_empty()
                || !n
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            {
                bail!("machine name {n:?}: use letters, digits, '-' and '_' only");
            }
            if !names.insert(n) {
                bail!("machine {n:?} is configured twice");
            }
            if m.policy.farm_roots.is_empty() {
                bail!("machine {n:?}: policy.farm_roots must not be empty");
            }
            for p in m.policy.farm_roots.iter().chain(&m.policy.protected_paths) {
                if !p.starts_with('/') {
                    bail!("machine {n:?}: path {p:?} must be absolute");
                }
            }
        }
        for p in &self.tasks.guest_test_paths {
            let odd = |part: &str| matches!(part, "" | "." | "..");
            if p.split('/').any(odd) {
                bail!("tasks.guest_test_paths: {p:?}: a path inside the repository is needed");
            }
        }
        for s in &self.skip {
            if s.command.trim().is_empty() {
                bail!("a [[skip]] entry has an empty command");
            }
            if s.reason.trim().is_empty() {
                bail!("[[skip]] {:?}: a reason is required", s.command);
            }
            if !s.only_on.is_empty() {
                if s.class.is_some() || s.machine.is_some() {
                    bail!(
                        "[[skip]] {:?}: `only_on` stands alone, without `class` or `machine`",
                        s.command
                    );
                }
                if let Some(m) = s.only_on.iter().find(|m| self.machine(m).is_none()) {
                    bail!("[[skip]] {:?}: unknown machine {m}", s.command);
                }
                let tests = |m: &MachineConfig| {
                    m.tags.contains(&MachineTag::TesterX86)
                        || m.tags.contains(&MachineTag::TesterA64)
                };
                if !s.only_on.iter().filter_map(|m| self.machine(m)).any(tests) {
                    bail!(
                        "[[skip]] {:?}: no machine of `only_on` runs tests: give one a tester tag",
                        s.command
                    );
                }
                let same = |o: &&SkipConfig| o.command == s.command && !o.only_on.is_empty();
                let all = self.skip.iter().filter(same);
                let common = |m: &&MachineId| all.clone().all(|o| o.only_on.contains(m));
                if !s.only_on.iter().any(|m| common(&m)) {
                    bail!(
                        "[[skip]] {:?}: its `only_on` entries have no machine in common",
                        s.command
                    );
                }
                continue;
            }
            match (&s.class, &s.machine) {
                (Some(_), None) => {}
                (None, Some(m)) if self.machine(m).is_some() => {}
                (None, Some(m)) => bail!("[[skip]] {:?}: unknown machine {m}", s.command),
                _ => bail!(
                    "[[skip]] {:?}: set exactly one of `class`, `machine` and `only_on`",
                    s.command
                ),
            }
        }
        for s in &self.tasks.accepted_skips {
            if s.command.trim().is_empty() || s.reason.trim().is_empty() {
                bail!(
                    "[[tasks.accepted_skips]] {:?}: a command and a reason are required",
                    s.command
                );
            }
        }
        self.main_tests.validate(|m| self.machine(m).is_some())?;
        for p in &self.hygiene.attribution_patterns {
            regex::Regex::new(p).with_context(|| format!("hygiene.attribution_patterns {p:?}"))?;
        }
        for p in &self.hygiene.secret_patterns {
            regex::Regex::new(&p.regex)
                .with_context(|| format!("hygiene.secret_patterns {:?}", p.name))?;
        }
        if self.queue.mode != QueueMode::Off && self.queue.git_dir.is_none() {
            bail!(
                "queue.mode = {:?} needs queue.git_dir",
                self.queue.mode.as_str()
            );
        }
        let p = &self.perf;
        if !(p.limit > 0.0 && p.limit < 1.0 && p.max_s >= 600 && p.drain_max_s >= 60) {
            bail!("[perf]: want 0 < limit < 1, max_s >= 600 and drain_max_s >= 60");
        }
        let d = &self.disk;
        if !(d.stop_gb >= 0.0 && d.warn_gb >= d.stop_gb) {
            bail!("[disk]: want 0 <= stop_gb <= warn_gb");
        }
        if self
            .queue
            .checkout
            .as_ref()
            .is_some_and(|c| !c.is_absolute())
        {
            bail!("queue.checkout must be an absolute path");
        }
        if !self.queue.main_ref.starts_with("refs/")
            || !self.queue.lane_ref_prefix.starts_with("refs/")
        {
            bail!("queue.main_ref and queue.lane_ref_prefix must start with refs/");
        }
        // A leg nobody knows could never pass: every batch would hang on it.
        let tuning = &self.queue.tuning;
        for leg in tuning
            .always_legs
            .iter()
            .chain(tuning.leg_rules.iter().map(|r| &r.leg))
        {
            if !crate::engine::is_extra_leg(leg) {
                bail!(
                    "queue.tuning: unknown leg {leg:?} (known: kvmgate, rpi5-build, <check>-check)"
                );
            }
        }
        let mut seen = BTreeSet::new();
        for t in &self.tokens {
            if t.user.trim().is_empty() {
                bail!("a token has an empty user name");
            }
            if t.token.len() < 16 {
                bail!(
                    "the token of user {:?} is shorter than 16 characters",
                    t.user
                );
            }
            if !seen.insert(t.token.as_str()) {
                bail!(
                    "the token of user {:?} is also used by another user",
                    t.user
                );
            }
        }
        Ok(())
    }

    /// The user a bearer token belongs to. The comparison does not stop at
    /// the first differing byte.
    pub fn user_for_token(&self, presented: &str) -> Option<&str> {
        let mut found = None;
        for t in &self.tokens {
            if constant_time_eq(t.token.as_bytes(), presented.as_bytes()) {
                found = Some(t.user.as_str());
            }
        }
        found
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// `$XDG_CONFIG_HOME/leandros-fleet` or `~/.config/leandros-fleet`.
pub fn config_dir() -> Result<PathBuf> {
    if let Some(x) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        return Ok(PathBuf::from(x).join("leandros-fleet"));
    }
    let home = std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .context("HOME is not set")?;
    Ok(PathBuf::from(home).join(".config").join("leandros-fleet"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXAMPLE: &str = include_str!("../../../deploy/server.example.toml");

    #[test]
    fn only_on_skips_every_other_machine() {
        let mut c = ServerConfig::from_toml(EXAMPLE).unwrap();
        let first = c.machines[0].name.clone();
        let entry = SkipConfig {
            command: "host:needs-a-gpu.py".into(),
            class: None,
            machine: None,
            only_on: vec![first.clone()],
            reason: "needs a QEMU with a host GPU".into(),
        };
        c.skip = vec![entry.clone()];
        c.validate().unwrap();
        let skips = c.skip_lists();
        assert!(c.machines.len() > 1);
        for m in &c.machines {
            let class = HostClass::new(m.name.as_str());
            let reason = skips.skip_reason(&entry.command, &class, Some(&m.name));
            assert_eq!(reason.is_some(), m.name != first, "{}", m.name);
        }
        for wrong in [
            SkipConfig {
                class: Some("pi".into()),
                ..entry.clone()
            },
            SkipConfig {
                only_on: vec![MachineId::new("nowhere")],
                ..entry.clone()
            },
        ] {
            c.skip = vec![wrong];
            assert!(c.validate().is_err());
        }
    }

    #[test]
    fn only_on_needs_a_machine_that_can_run_the_command() {
        let mut c = ServerConfig::from_toml(EXAMPLE).unwrap();
        let entry = |m: &MachineConfig| SkipConfig {
            command: "host:needs-a-gpu.py".into(),
            class: None,
            machine: None,
            only_on: vec![m.name.clone()],
            reason: "needs a QEMU with a host GPU".into(),
        };
        c.machines[0].tags = vec![MachineTag::TesterX86];
        c.machines[1].tags = vec![MachineTag::TesterX86];
        let (one, two) = (entry(&c.machines[0]), entry(&c.machines[1]));

        // Two entries for one command leave it what both name: nothing.
        c.skip = vec![one.clone(), two.clone()];
        let e = c.validate().unwrap_err().to_string();
        assert!(e.contains("have no machine in common"), "{e}");
        let mut both = two.clone();
        both.only_on.extend(one.only_on.clone());
        c.skip = vec![one.clone(), both];
        c.validate().unwrap();

        c.machines[0].tags = vec![MachineTag::BuilderX86];
        c.skip = vec![one];
        let e = c.validate().unwrap_err().to_string();
        assert!(e.contains("no machine of `only_on` runs tests"), "{e}");
    }

    #[test]
    fn accepted_skips_need_a_command_and_a_reason() {
        let c = ServerConfig::from_toml(EXAMPLE).unwrap();
        let name = "host:example-x86-only-test.py";
        let s = c.tasks.accepted_skip(name, Arch::Aarch64).unwrap();
        assert!(s.whole_arch);
        assert!(c.tasks.accepted_skip(name, Arch::X86_64).is_none());
        for (from, to) in [
            ("reason     = \"example entry: boots", "why = \"boots"),
            (
                "reason     = \"example entry: boots an x86_64 guest of its own\"",
                "reason = \" \"",
            ),
        ] {
            assert!(EXAMPLE.contains(from));
            assert!(ServerConfig::from_toml(&EXAMPLE.replace(from, to)).is_err());
        }
    }

    #[test]
    fn the_overflow_role_and_build_seeds_parse() {
        // The example with what its comments describe switched on.
        let text = EXAMPLE
            .replace(
                "# [[admission.build_seeds]]\n# machine = \"pi1\"\n# kind    = \"warm\"\n# seconds = 400.0",
                "[[admission.build_seeds]]\nmachine = \"pi1\"\nkind    = \"warm\"\nseconds = 400.0",
            )
            .replace(
                "tags = [\"tester-a64\", \"device-pi\"]",
                "tags = [\"tester-a64\", \"device-pi\", \"overflow-builder-a64\"]",
            );
        assert_ne!(text, EXAMPLE);
        let cfg = ServerConfig::from_toml(&text).unwrap();
        let pi1 = cfg.machine(&"pi1".into()).unwrap();
        assert!(pi1
            .tags
            .contains(&fleet_proto::MachineTag::OverflowBuilderA64));
        assert!(pi1.policy.receives_images, "it stays an image receiver");
        let seeds = &cfg.admission.build_seeds;
        assert_eq!(seeds.len(), 1);
        assert_eq!(
            (seeds[0].machine.as_str(), seeds[0].kind, seeds[0].seconds),
            ("pi1", fleet_sched::BuildKind::Warm, 400.0)
        );
        assert_eq!(cfg.admission.overflow_limit_factor, 3.0);
    }

    #[test]
    fn example_config_parses_with_the_five_machines() {
        let cfg = ServerConfig::from_toml(EXAMPLE).unwrap();
        let names: Vec<&str> = cfg.machines.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(names, ["desktop", "mac", "laptop", "pi1", "pi2"]);
        assert!(cfg.api_bind.ip().is_loopback());
        assert!(cfg.worker_bind.ip().is_loopback());
        let mac = cfg.machine(&"mac".into()).unwrap();
        assert!(mac.policy.never_reboot);
        assert_eq!(mac.policy.disk_floor_gb, 40);
        let pi2 = cfg.machine(&"pi2".into()).unwrap();
        assert!(pi2.policy.receives_images);
        assert_eq!(pi2.policy.disk_floor_gb, 12);
        assert_eq!(pi2.policy.farm_roots, ["/mnt/farm"]);
        for name in ["desktop", "mac", "laptop"] {
            assert!(
                !cfg.machine(&name.into()).unwrap().policy.receives_images,
                "{name} must build locally"
            );
        }
        let desktop = cfg.machine(&"desktop".into()).unwrap();
        assert!(desktop
            .policy
            .protected_paths
            .iter()
            .any(|p| p == "/path/to/backups"));
        assert!(!cfg.scrub.drop_line.is_empty());
    }

    #[test]
    fn a_laptop_can_receive_images_and_be_kept_for_speed_tests() {
        let laptop = r#"tags = ["builder-x86", "tester-x86", "device-laptop"]

[machines.policy]
receives_images     = false
max_guests          = 4
max_parallel_builds = 1
"#;
        let new = r#"tags = ["tester-x86", "device-laptop", "perf-host"]
transfer_s = 60.0

[machines.policy]
speed_first         = true
receives_images     = true
max_guests          = 4
max_parallel_builds = 0
"#;
        assert!(EXAMPLE.contains(laptop));
        let cfg = ServerConfig::from_toml(&EXAMPLE.replace(laptop, new)).unwrap();
        let l = cfg.machine(&"laptop".into()).unwrap();
        assert!(l.policy.speed_first && l.policy.receives_images);
        assert_eq!(
            (l.policy.max_parallel_builds, l.transfer_s),
            (0, Some(60.0))
        );
        let others = cfg.machines.iter().filter(|m| m.policy.speed_first);
        assert_eq!(others.count(), 1, "off when it is left out");

        // A worker or server that does not know a field takes the rest.
        let mut sent = serde_json::to_value(&l.policy).unwrap();
        assert_eq!(sent["speed_first"], true);
        sent["from_a_later_version"] = 1.into();
        sent.as_object_mut().unwrap().remove("speed_first");
        let old: fleet_proto::MachinePolicy = serde_json::from_value(sent).unwrap();
        assert!(!old.speed_first && old.receives_images);
    }

    #[test]
    fn rejects_duplicates_relative_paths_and_short_tokens() {
        let base = r#"
db_path = "/tmp/x.db"
[[machines]]
name = "a"
arch = "x86_64"
policy = { receives_images = false, max_guests = 1, max_parallel_builds = 1, disk_floor_gb = 20, farm_roots = ["/farm"] }
"#;
        assert!(ServerConfig::from_toml(base).is_ok());
        let dup = format!("{base}{}", &base[base.find("[[machines]]").unwrap()..]);
        assert!(ServerConfig::from_toml(&dup).is_err());
        assert!(ServerConfig::from_toml(&base.replace("\"/farm\"", "\"farm\"")).is_err());
        let short = format!("{base}\n[[tokens]]\nuser = \"u\"\ntoken = \"short\"\n");
        assert!(ServerConfig::from_toml(&short).is_err());
        assert!(ServerConfig::from_toml(&format!("{base}\nunknown_key = 1\n")).is_err());
    }

    #[test]
    fn token_lookup() {
        let mut cfg = ServerConfig::minimal("/tmp/x.db");
        cfg.tokens.push(TokenConfig {
            user: "alice".into(),
            token: "0123456789abcdef".into(),
        });
        assert_eq!(cfg.user_for_token("0123456789abcdef"), Some("alice"));
        assert_eq!(cfg.user_for_token("0123456789abcdeX"), None);
        assert_eq!(cfg.user_for_token(""), None);
        assert!(!format!("{:?}", cfg.tokens[0]).contains("0123456789abcdef"));
    }
}
