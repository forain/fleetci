//! The real task kinds: plan, build, fetch-artifact, test-shard, host-test
//! and manifest (design 7.3, 7.5, 8, 13).
//!
//! For these kinds the server sends no command line. The worker derives it:
//! the task's process is the worker binary itself in its `run-task` mode
//! (the *task runner*), started and supervised like any other task: its
//! own process group or scope, its output in the task log, stopped by the
//! worker core on cancel or time-out, found again after a worker restart.
//!
//! The runner does the steps of the kind in order (worktree from the
//! mirror, build key, build script or test harness, artifact cache and
//! transfer) and leaves a [`RunnerReport`] in the task's state directory.
//! The harness and the build script are exec'd by argv, never through a
//! shell, and stay unchanged.
//!
//! [`RunnerHooks`] is the worker-core side: it writes the [`TaskFile`] the
//! runner reads, supplies the runner's argv, and attaches the
//! [`LedgerObserver`](crate::ledger::LedgerObserver) that turns harness
//! output into ledger rows and merges the report into the task result.

mod mask;
mod measure;
pub use measure::PerfHostCfg;

use crate::buildkey::{self, KeyRequest};
use crate::cache::{ArtifactId, Cache, CacheError, Short12};
use crate::guard::{expand_home, FsGuard};
use crate::ledger::{self, LedgerObserver, LedgerParser, RunEnd};
use crate::skips::HostRows;
use crate::store::{self, ArtifactStore, HttpStore, HttpStoreCfg, StoreError};
use crate::workspace::{CacheNeed, LineObserver, PrepareError, SendError, TaskHooks, Workspace};
use fleet_proto::{
    Arch, ArtifactFile, ArtifactKind, ArtifactRecord, BuildKey, CommandStatus, InfraCause,
    KeyInput, MachineId, MachinePolicy, PlannedCommand, TaskKind, TaskSpec, ENV_BASE, ENV_COMPARE,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

mod check;
pub use check::{CheckCfg, KernelVariant};

pub const TASK_FILE: &str = "task.json";
pub const REPORT_FILE: &str = "report.json";
/// The worktree inside a task workspace. Sibling checkouts are linked next
/// to it, where the build looks for `../<name>`.
pub const TREE_DIR: &str = "tree";
/// Exit status of the runner when the task failed for an infra reason.
pub const RC_INFRA: i32 = 70;
/// Environment variable of a plan task: the suites to list, space separated.
pub const ENV_SUITES: &str = "FLEET_SUITES";
/// Environment variable of a test task: a kernel command line for the run.
pub const ENV_CMDLINE: &str = "FLEET_CMDLINE";

fn d_cache_gb() -> u64 {
    60
}
fn d_interp() -> String {
    "python3".into()
}
fn d_never() -> Vec<String> {
    buildkey::DEFAULT_NEVER_INPUT_TOP
        .iter()
        .map(|s| s.to_string())
        .collect()
}
fn d_build_script() -> String {
    "scripts/build-all.sh".into()
}
fn d_jobs() -> u32 {
    6
}
fn d_lock() -> String {
    "ports/alpine/toolchain.lock".into()
}
fn d_floor() -> Vec<String> {
    buildkey::DEFAULT_SIBLING_FLOOR
        .iter()
        .map(|s| s.to_string())
        .collect()
}
fn d_files() -> Vec<String> {
    [
        "leandros-limine-{arch}.img",
        "f2fs-data0-{arch}.img",
        "f2fs-data0-{arch}.img.files",
        "target/final-{arch}/kernel",
        "?f2fs-data1-{arch}.img",
        "?target/kconfig-{arch}/.config",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}
fn d_strict_files() -> Vec<String> {
    vec!["f2fs-data0-{arch}.img.files".into()]
}
fn d_strict_marker() -> String {
    "scripts/imgmanifest.py".into()
}
fn d_kernel() -> String {
    "target/final-{arch}/kernel".into()
}
fn d_suites() -> Vec<String> {
    vec!["regress".into()]
}
fn d_places() -> u32 {
    1
}
fn d_place_wait() -> u64 {
    240
}
fn d_placement_max() -> u64 {
    600
}
fn d_boot() -> u64 {
    900
}

/// Per-board build settings (`[runner.boards.<name>]`). For `rpi5` every
/// field has a default: an empty table is enough.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoardCfg {
    /// Extra arguments of the build script for this board.
    #[serde(default)]
    pub build_args: Vec<String>,
    /// The artifact's files; same syntax as `artifact_files`.
    #[serde(default)]
    pub artifact_files: Vec<String>,
    #[serde(default)]
    pub strict_files: Vec<String>,
    /// The kernel that must carry the build tag; empty: not checked.
    #[serde(default)]
    pub kernel_file: String,
    /// The build tag to give the kernel and to look for in `kernel_file`;
    /// `{sha}` is the short sha. Empty: the build script's own tag, which
    /// holds the short sha.
    #[serde(default)]
    pub kernel_tag: String,
    /// Extra environment of the build script.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Lines the kernel's resolved `.config` must have.
    #[serde(default)]
    pub kconfig: Vec<String>,
    /// The f2fs image to look into, and the paths it must hold.
    #[serde(default)]
    pub image: String,
    #[serde(default)]
    pub image_paths: Vec<String>,
}

/// The `[runner]` table of `worker.toml`: everything host specific about
/// running real tasks. No path is built in.
///
/// ```toml
/// [runner]
/// mirror = "/srv/farm/siblings/leandros"   # local mirror; worktrees are cloned from it
/// artifact_cache = "/srv/farm/cache"       # must lie in a farm root
/// artifact_cache_gb = 60
/// harness_interpreter = "python3"
/// [runner.boards.rpi5]                     # this host builds Pi 5 images
/// [runner.checks.rpi5]                     # and runs the Pi 5 compile check
/// tree = "/srv/farm/check/rpi5/tree"       # kept warm, about 1 GB
/// [runner.env]
/// PATH = "/opt/qemu/bin:/usr/bin:/bin"
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerConfig {
    /// The local mirror repository. Only read (and fetched into, when
    /// `mirror_remote` is set); never the checkout somebody works in.
    pub mirror: String,
    /// A remote of the mirror to fetch from when a sha is missing.
    #[serde(default)]
    pub mirror_remote: Option<String>,
    /// Where the sibling checkouts live. Default: the mirror's parent.
    #[serde(default)]
    pub siblings_dir: Option<String>,
    pub artifact_cache: String,
    /// Size limit of the artifact cache (design 10.5).
    #[serde(default = "d_cache_gb")]
    pub artifact_cache_gb: u64,
    /// What the cache is cut down to while the host is low on disk.
    /// Default: half the limit.
    #[serde(default)]
    pub artifact_cache_lowdisk_gb: Option<u64>,
    #[serde(default = "d_interp")]
    pub harness_interpreter: String,
    /// The harness, relative to the worktree.
    pub harness: String,
    /// Top-level entries of a commit that never reach an image and are
    /// left out of the build key (the directory of the harness, docs).
    #[serde(default = "d_never")]
    pub key_never_inputs: Vec<String>,
    /// The build script, relative to the worktree. It only knows release
    /// builds; there is no setting for anything else (policy 4.1).
    #[serde(default = "d_build_script")]
    pub build_script: String,
    #[serde(default = "d_jobs")]
    pub build_jobs: u32,
    #[serde(default = "d_lock")]
    pub toolchain_lock: String,
    /// Optional file in the repo naming sibling checkouts, one per line.
    #[serde(default)]
    pub sibling_list: Option<String>,
    #[serde(default = "d_floor")]
    pub sibling_floor: Vec<String>,
    /// The host's build environment file; a key input when set.
    #[serde(default)]
    pub build_env_file: Option<String>,
    /// Base image archive per arch; a key input when set.
    #[serde(default)]
    pub base_image: BTreeMap<String, String>,
    /// Files of an image-set artifact, relative to the worktree. `{arch}`
    /// is replaced; a leading `?` marks a file that may be absent.
    #[serde(default = "d_files")]
    pub artifact_files: Vec<String>,
    /// Files the strict image check wants present and non-empty.
    #[serde(default = "d_strict_files")]
    pub strict_files: Vec<String>,
    /// A file the sha must have for its packer to know the strict mode;
    /// empty: not checked.
    #[serde(default = "d_strict_marker")]
    pub strict_marker: String,
    /// The kernel that must carry the build tag; empty: not checked.
    #[serde(default = "d_kernel")]
    pub kernel_file: String,
    /// A regex with one group that captures the kernel's build tag in the
    /// harness output or the serial log, where the harness exposes it.
    #[serde(default)]
    pub kernel_banner_regex: Option<String>,
    #[serde(default)]
    pub boards: BTreeMap<String, BoardCfg>,
    /// Compile checks this host runs, each in a warm tree of its own.
    #[serde(default)]
    pub checks: BTreeMap<String, CheckCfg>,
    /// The suites of a plan task whose `FLEET_SUITES` is empty.
    #[serde(default = "d_suites")]
    pub default_suites: Vec<String>,
    /// Outputs of the build that are no image but that tests which build a
    /// variant of the tree read from the built tree (same syntax as
    /// `artifact_files`, all required). They are stored with the key's
    /// artifact, checked like the images, and laid into a shard's tree as
    /// own copies. A cached artifact without them is built again, and a
    /// shard with a `cargo_commands` command never runs without them.
    #[serde(default)]
    pub built_tree_files: Vec<String>,
    /// One build tree that this host keeps between builds, instead of a
    /// fresh worktree per build task: the next build of a nearby commit is
    /// incremental. It is reset to the task's commit (tracked files forced,
    /// untracked files that are not ignored removed) and holds one build at
    /// a time. For hosts where a from-scratch build is too slow to be of
    /// use; must be under a farm root, with room for the sibling links
    /// beside it.
    #[serde(default)]
    pub build_tree: Option<String>,
    /// Where builds find the trees of earlier ones ([`crate::warm`]): each
    /// starts from a copy that shares its blocks, in a tree of its own. Must
    /// be under a farm root, on XFS with reflink, btrfs or APFS; elsewhere
    /// every build starts from nothing.
    #[serde(default)]
    pub warm_builds: Option<String>,
    /// Builds of one architecture that can work there side by side, variants
    /// (boards, kernel configs) included. Each place keeps
    /// a tree of its own, and starts cold.
    #[serde(default = "d_places")]
    pub warm_places: u32,
    /// How long a build waits for a place before it starts from nothing in
    /// its workspace.
    #[serde(default = "d_place_wait")]
    pub warm_wait_s: u64,
    /// Files of an image that differ between two builds of one commit, so
    /// the comparison of warm and cold builds leaves them out. A `*` at the
    /// end stands for anything.
    #[serde(default)]
    pub warm_check_ignore: Vec<String>,
    /// A script in the repository that makes a placement control for a speed
    /// test: `<harness_interpreter> <script> <arch> <kernel of the base>
    /// <kernel of the commit> <checkout of the base>` changes the checkout so
    /// that its build puts the base's code at the commit's addresses. Needs
    /// `kernel_file`. Not set: speed tests have no such control.
    pub placement_script: Option<String>,
    /// How long it may take.
    #[serde(default = "d_placement_max")]
    pub placement_max_s: u64,
    /// Values inside files that differ between two builds of one commit,
    /// such as the time in a kernel's build tag: regular expressions over the
    /// file's bytes, whose one group is the value. The comparison leaves out
    /// only that value, and only where the expression matches exactly once.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "mask::checked"
    )]
    pub warm_check_mask: Vec<String>,
    /// Files of the tree (`{arch}` is replaced) that the comparison keeps of
    /// both builds when they differ, in `<warm_builds>/differ/<sha>/`, to see
    /// what differs: a program that now and then comes out another way.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warm_check_keep: Vec<String>,
    /// This host measures speed ([`fleet_proto::TaskKind::PerfRun`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<PerfHostCfg>,
    /// Commands (substring match) that need a Rust toolchain on the host.
    #[serde(default)]
    pub cargo_commands: Vec<String>,
    /// Added to a command's time limit: a boot may precede it.
    #[serde(default = "d_boot")]
    pub boot_timeout_s: u64,
    /// A test that fails while this host's disk completed nothing for so
    /// long, or the host itself stood still, is marked and repeated on
    /// another machine. 0: off. See [`crate::stall`].
    #[serde(default)]
    pub host_stall_s: u64,
    /// The artifact store; default: the server of `server_url`.
    #[serde(default)]
    pub artifact_store_url: Option<String>,
    /// Extra environment of builds and harness runs on this host.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// A program of the host that builds and harness runs are started
    /// through: `<wrapper...> <build|placement|test|check> <command...>`, in the worktree.
    /// It stages what a fresh worktree lacks on this host (prebuilt port
    /// trees, a per-commit toolchain or environment) and then execs the
    /// command. In the step `build` that is a script of the tree; in
    /// `placement` it is `harness_interpreter`, a program of the host. Exit status 70 from it is an infra failure. It sees
    /// `FLEET_STEP`, `FLEET_SHA`, `FLEET_ARCH` and `FLEET_WORKSPACE`, and in
    /// a warm build `FLEET_BUILD_PLACE` (`x86_64-0`, for variants too). A wrapper that gives
    /// the tree another path, such as a link, has to use the same one for
    /// the same place: cargo builds anew for a new path.
    #[serde(default)]
    pub wrapper: Vec<String>,
}

impl RunnerConfig {
    /// A config with the defaults and the two required paths.
    pub fn new(mirror: &str, artifact_cache: &str, harness: &str) -> Self {
        Self {
            mirror: mirror.into(),
            mirror_remote: None,
            siblings_dir: None,
            artifact_cache: artifact_cache.into(),
            artifact_cache_gb: d_cache_gb(),
            artifact_cache_lowdisk_gb: None,
            harness_interpreter: d_interp(),
            harness: harness.into(),
            key_never_inputs: d_never(),
            build_script: d_build_script(),
            build_jobs: d_jobs(),
            toolchain_lock: d_lock(),
            sibling_list: None,
            sibling_floor: d_floor(),
            build_env_file: None,
            base_image: BTreeMap::new(),
            artifact_files: d_files(),
            strict_files: d_strict_files(),
            strict_marker: d_strict_marker(),
            kernel_file: d_kernel(),
            kernel_banner_regex: None,
            boards: BTreeMap::new(),
            checks: BTreeMap::new(),
            default_suites: d_suites(),
            built_tree_files: Vec::new(),
            build_tree: None,
            warm_builds: None,
            warm_places: d_places(),
            warm_wait_s: d_place_wait(),
            warm_check_ignore: Vec::new(),
            placement_script: None,
            placement_max_s: d_placement_max(),
            warm_check_mask: Vec::new(),
            warm_check_keep: Vec::new(),
            perf: None,
            cargo_commands: Vec::new(),
            boot_timeout_s: d_boot(),
            host_stall_s: 0,
            artifact_store_url: None,
            env: BTreeMap::new(),
            wrapper: Vec::new(),
        }
    }

    pub fn cache(&self) -> Cache {
        Cache::new(
            expand_home(&self.artifact_cache),
            self.artifact_cache_gb.saturating_mul(1 << 30),
        )
    }

    fn lowdisk_bytes(&self) -> u64 {
        self.artifact_cache_lowdisk_gb
            .unwrap_or(self.artifact_cache_gb / 2)
            .saturating_mul(1 << 30)
    }
}

/// True for the kinds whose command line the worker derives itself.
pub fn is_derived(spec: &TaskSpec) -> bool {
    spec.argv.is_empty()
        && matches!(
            spec.kind,
            TaskKind::Plan
                | TaskKind::Build
                | TaskKind::TestShard
                | TaskKind::HostTest
                | TaskKind::FetchArtifact
                | TaskKind::Manifest
                | TaskKind::Check
                | TaskKind::PerfRun
        )
}

/// What the worker core hands to the task runner.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskFile {
    pub spec: TaskSpec,
    pub machine: String,
    pub workspace: PathBuf,
    pub report: PathBuf,
    /// The policy at the moment the task started (design 10.4, policy 4.3).
    pub farm_roots: Vec<String>,
    pub protected_paths: Vec<String>,
    pub receives_images: bool,
    pub cfg: RunnerConfig,
    pub store: Option<HttpStoreCfg>,
    /// Says that a speed test changed the machine's settings
    /// ([`crate::controls`]).
    #[serde(default)]
    pub perf_marker: Option<PathBuf>,
}

/// What the task runner leaves for the worker core.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RunnerReport {
    /// The task failed for a reason that says nothing about the commit.
    #[serde(default)]
    pub infra: Option<(InfraCause, String)>,
    #[serde(default)]
    pub planned: Vec<PlannedCommand>,
    #[serde(default)]
    pub key: Option<BuildKey>,
    #[serde(default)]
    pub key_inputs: Vec<KeyInput>,
    #[serde(default)]
    pub artifact: Option<ArtifactRecord>,
    /// Harness processes run to their end; each owes both final lines.
    #[serde(default)]
    pub invocations: u32,
    /// Builds: warm, cold or cached, and what that meant.
    #[serde(default)]
    pub how: Option<String>,
    /// Builds: why the tree of an earlier one could not be copied.
    #[serde(default)]
    pub copy_failed: Option<String>,
    /// Speed tests: the boots.
    #[serde(default)]
    pub perf: Option<fleet_proto::PerfSamples>,
    /// Plans: the quick checks that failed.
    #[serde(default)]
    pub failed_checks: Vec<fleet_proto::FailedCheck>,
}

impl RunnerReport {
    pub fn load(file: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(file).ok()?).ok()
    }

    pub fn save(&self, file: &Path) -> std::io::Result<()> {
        let tmp = file.with_extension("tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(self).expect("report serialises"))?;
        f.sync_all()?;
        std::fs::rename(&tmp, file)
    }
}

/// The worker-core side of the derived task kinds.
pub struct RunnerHooks {
    cfg: RunnerConfig,
    /// The worker binary; `<exe> run-task <task.json>` is the task.
    exe: PathBuf,
    machine: String,
    /// The worker's state directory.
    state_dir: PathBuf,
    store: Option<HttpStoreCfg>,
    policy: Mutex<Option<MachinePolicy>>,
    controls: crate::controls::Keeper,
}

impl RunnerHooks {
    pub fn new(
        cfg: RunnerConfig,
        exe: PathBuf,
        machine: &str,
        state_dir: PathBuf,
        store: Option<HttpStoreCfg>,
    ) -> Self {
        Self {
            cfg,
            exe,
            machine: machine.to_string(),
            state_dir,
            store,
            policy: Mutex::new(None),
            controls: Default::default(),
        }
    }

    fn task_dir(&self, spec: &TaskSpec) -> Option<PathBuf> {
        let name = crate::workspace::task_dir_name(&spec.id, spec.attempt).ok()?;
        Some(self.state_dir.join(crate::worker::TASKS_DIR).join(name))
    }
}

impl TaskHooks for RunnerHooks {
    fn argv(&self, spec: &TaskSpec) -> Option<Vec<String>> {
        if !is_derived(spec) {
            return None;
        }
        let dir = self.task_dir(spec)?;
        Some(vec![
            self.exe.to_string_lossy().into_owned(),
            "run-task".to_string(),
            dir.join(TASK_FILE).to_string_lossy().into_owned(),
        ])
    }

    fn prepare(
        &self,
        spec: &TaskSpec,
        ws: &mut Workspace,
        guard: &FsGuard,
    ) -> Result<(), PrepareError> {
        if !is_derived(spec) {
            return Ok(());
        }
        let err = |detail: String| PrepareError {
            cause: InfraCause::Other,
            detail,
        };
        let dir = self
            .task_dir(spec)
            .ok_or_else(|| err("task id is not a plain name".into()))?;
        let policy = self.policy.lock().expect("policy lock").clone();
        let tf = TaskFile {
            spec: spec.clone(),
            machine: self.machine.clone(),
            workspace: ws.dir.clone(),
            report: dir.join(REPORT_FILE),
            farm_roots: match &policy {
                Some(p) => p.farm_roots.clone(),
                None => guard
                    .roots()
                    .iter()
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect(),
            },
            protected_paths: policy
                .as_ref()
                .map(|p| p.protected_paths.clone())
                .unwrap_or_default(),
            // Until the server says otherwise, this host receives nothing.
            receives_images: policy.as_ref().map(|p| p.receives_images).unwrap_or(false),
            cfg: self.cfg.clone(),
            store: self.store.clone(),
            perf_marker: Some(self.state_dir.join(crate::controls::MARKER)),
        };
        std::fs::write(
            dir.join(TASK_FILE),
            serde_json::to_vec(&tf).expect("task file serialises"),
        )
        .map_err(|e| err(format!("cannot write the task file: {}", e.kind())))
    }

    fn observer(&self, spec: &TaskSpec) -> Option<Box<dyn LineObserver>> {
        if !is_derived(spec) {
            return None;
        }
        let dir = self.task_dir(spec)?;
        Some(Box::new(LedgerObserver::new(
            spec.id.clone(),
            MachineId::new(self.machine.clone()),
            spec.attempt,
            matches!(spec.kind, TaskKind::TestShard | TaskKind::HostTest),
            dir.join(REPORT_FILE),
            spec.commands
                .iter()
                .filter(|c| c.repeat > 1)
                .map(|c| (c.name.clone(), c.repeat))
                .collect(),
        )))
    }

    fn capabilities(&self) -> Vec<String> {
        let boards = self
            .cfg
            .boards
            .keys()
            .map(|b| fleet_proto::board_capability(b));
        let checks = self
            .cfg
            .checks
            .keys()
            .map(|c| fleet_proto::check_capability(c));
        let warm = self.cfg.warm_builds.is_some();
        let warm = warm.then(|| fleet_proto::WARM_CAPABILITY.to_string());
        let perf = self.cfg.perf.is_some();
        let perf = perf.then_some([
            fleet_proto::PERF_CAPABILITY,
            fleet_proto::PERF_CMDLINE_CAPABILITY,
        ]);
        let perf = perf.into_iter().flatten().map(str::to_string);
        let place = self.cfg.placement_script.is_some();
        let place = place.then(|| fleet_proto::PLACE_CAPABILITY.to_string());
        let all = boards.chain(checks).chain(warm).chain(perf);
        all.chain(place).collect()
    }

    fn restore_host(&self) {
        let marker = self.state_dir.join(crate::controls::MARKER);
        self.controls.restore(marker);
    }

    fn takes_evidence(&self) -> bool {
        self.store.is_some()
    }

    fn send_evidence(
        &self,
        task: &fleet_proto::TaskId,
        attempt: u32,
        name: &str,
        meta: &fleet_proto::EvidenceMeta,
        file: &Path,
    ) -> Result<(), SendError> {
        let Some(cfg) = &self.store else {
            return Err(SendError::Never("no server".into()));
        };
        let data = std::fs::read(file).map_err(|e| SendError::Never(e.to_string()))?;
        let store = HttpStore::new(cfg).map_err(|e| SendError::Later(e.to_string()))?;
        match store.put_evidence(task.as_str(), attempt, name, meta, &data) {
            Ok(()) => Ok(()),
            // An older server knows no such path; it may be updated.
            Err(StoreError::Status(c @ (400 | 403 | 410 | 413), s)) => {
                Err(SendError::Never(format!("{c}: {s}")))
            }
            Err(e) => Err(SendError::Later(e.to_string())),
        }
    }

    fn policy(&self, policy: &MachinePolicy) {
        *self.policy.lock().expect("policy lock") = Some(policy.clone());
    }

    fn held(&self) -> Option<Vec<fleet_proto::HeldImages>> {
        self.cfg.cache().held()
    }

    fn image_cache_mb(&self) -> Option<u64> {
        Some(self.cfg.cache().limit_bytes() >> 20)
    }

    fn keep_images(&self, guard: &FsGuard, keys: &[BuildKey]) {
        if let Err(e) = self.cfg.cache().keep(guard, keys) {
            tracing::warn!("the images of a speed test may be dropped: {e}");
        }
    }

    fn gc(&self, guard: &FsGuard, pinned: &[BuildKey], need: CacheNeed) {
        let cache = self.cfg.cache();
        let mut pinned = pinned.to_vec();
        let target = match need {
            CacheNeed::Limit => None,
            CacheNeed::LowDisk => Some(self.cfg.lowdisk_bytes()),
            CacheNeed::Room(bytes) => {
                pinned.extend(cache.newest());
                Some(cache.size().saturating_sub(bytes))
            }
        };
        let mut done = cache.evict(guard, &pinned, target);
        let short = |ev: &crate::cache::Evicted| target.is_some_and(|t| ev.bytes_after > t);
        if matches!(need, CacheNeed::LowDisk) && done.as_ref().is_ok_and(short) {
            // A full disk stops everything here, a speed test as well.
            let _ = cache.keep(guard, &[]);
            done = cache.evict(guard, &pinned, target);
        }
        match done {
            Ok(ev) if !ev.removed.is_empty() => tracing::info!(
                removed = ev.removed.len(),
                before_mb = ev.bytes_before >> 20,
                after_mb = ev.bytes_after >> 20,
                ?need,
                "artifact cache collected"
            ),
            Ok(_) => {}
            Err(e) => tracing::warn!("artifact cache not collected: {e}"),
        }
        // Trees for warm builds only save time.
        if let (CacheNeed::LowDisk, Some(dir)) = (need, &self.cfg.warm_builds) {
            let Ok(dir) = guard.check_write(&expand_home(dir)) else {
                return;
            };
            let n = crate::warm::drop_bases(&dir);
            if n > 0 {
                tracing::info!("low disk: dropped {n} tree(s) of earlier builds");
            }
        }
    }
}

// ---------------------------------------------------------------------
// The task runner process.

type Fail = (InfraCause, String);

fn other(detail: impl Into<String>) -> Fail {
    (InfraCause::Other, detail.into())
}

/// Longer than this no quick check may take.
const QUICK_CHECK_MAX: Duration = Duration::from_secs(300);

fn say(msg: impl AsRef<str>) {
    let out = std::io::stdout();
    let mut out = out.lock();
    let _ = writeln!(out, "[fleet-runner] {}", msg.as_ref());
    let _ = out.flush();
}

fn emit(line: &str) {
    let out = std::io::stdout();
    let mut out = out.lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

fn cache_fail(e: CacheError) -> Fail {
    match e {
        CacheError::Guard(g) => (InfraCause::PathRefused, format!("artifact cache: {g}")),
        CacheError::Mismatch(m) => (InfraCause::ImageMismatch, m),
        CacheError::Io(op, io) if io.raw_os_error() == Some(nix::libc::ENOSPC) => (
            InfraCause::Enospc,
            format!("artifact cache: {op}: no space left on device"),
        ),
        other_ => other(format!("artifact cache: {other_}")),
    }
}

fn io_fail(what: &str, e: std::io::Error) -> Fail {
    if e.raw_os_error() == Some(nix::libc::ENOSPC) {
        (
            InfraCause::Enospc,
            format!("{what}: no space left on device"),
        )
    } else {
        other(format!("{what}: {e}"))
    }
}

/// How long an upload waits for a server whose disk is nearly full.
const NO_SPACE_WAIT: Duration = Duration::from_secs(1800);

/// The built images are here and good: a full server disk is no reason to
/// lose them. An upload goes on where it was refused.
fn when_there_is_room(
    mut upload: impl FnMut() -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let end = Instant::now() + NO_SPACE_WAIT;
    loop {
        match upload() {
            Err(StoreError::Status(507, why)) if Instant::now() < end => {
                say(format!("the server takes no upload now: {why}; waiting"));
                std::thread::sleep(Duration::from_secs(20));
            }
            r => return r,
        }
    }
}

fn store_fail(what: &str, e: StoreError) -> Fail {
    match e {
        StoreError::Mismatch(m) => (InfraCause::ImageMismatch, format!("{what}: {m}")),
        e => other(format!("{what}: {e}")),
    }
}

struct Runner {
    tf: TaskFile,
    guard: FsGuard,
    cache: Cache,
    report: RunnerReport,
    store_override: Option<Box<dyn ArtifactStore>>,
    /// Held while this task uses the host's kept build tree.
    tree_lock: Option<nix::fcntl::Flock<std::fs::File>>,
    /// The place of a warm build. Dropped with its tree unless the build
    /// was good.
    place: Option<crate::warm::Place>,
    /// Known before the tree is made: why it is made from nothing.
    why_cold: Option<String>,
    /// This build works in a copy of an earlier one's tree.
    copied: bool,
    /// How the build started, for its summary line.
    start: String,
    /// ... and may not, because the last try in one failed.
    from_nothing: bool,
    /// Only a comparison ([`ENV_COMPARE`]): no cache is asked or filled, and
    /// what the last build made is kept here.
    made: Option<BTreeMap<String, String>>,
}

/// The same command under [`crate::reap`], which watches its QEMUs.
fn reaped(cmd: Command) -> Command {
    // On Linux also right when the program was replaced since it started.
    let exe = if cfg!(target_os = "linux") {
        Ok(PathBuf::from("/proc/self/exe"))
    } else {
        std::env::current_exe()
    };
    let Ok(exe) = exe else {
        return cmd;
    };
    let mut out = Command::new(exe);
    out.arg("reap")
        .arg("--")
        .arg(cmd.get_program())
        .args(cmd.get_args());
    for (k, v) in cmd.get_envs() {
        match v {
            Some(v) => out.env(k, v),
            None => out.env_remove(k),
        };
    }
    if let Some(d) = cmd.get_current_dir() {
        out.current_dir(d);
    }
    out
}

/// One child with its output forwarded line by line.
struct Piped {
    child: std::process::Child,
    rx: std::sync::mpsc::Receiver<String>,
}

/// A script of the tree. One that git keeps without the execute bit, because
/// the build names its interpreter, is started by its first line.
fn script_command(script: &Path) -> Command {
    use std::os::unix::fs::PermissionsExt;
    let runs = std::fs::metadata(script).is_ok_and(|m| m.permissions().mode() & 0o111 != 0);
    let text = match runs {
        true => Vec::new(),
        false => std::fs::read(script).unwrap_or_default(),
    };
    let first = String::from_utf8_lossy(text.split(|b| *b == b'\n').next().unwrap_or_default());
    // As the kernel does: the program, and the rest of the line as one argument.
    let line = first.strip_prefix("#!").map(str::trim).unwrap_or_default();
    let (program, arg) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
    if program.is_empty() {
        return Command::new(script);
    }
    let mut cmd = Command::new(program);
    if !arg.trim().is_empty() {
        cmd.arg(arg.trim());
    }
    cmd.arg(script);
    cmd
}

fn spawn_piped(mut cmd: Command) -> std::io::Result<Piped> {
    let (reader, writer) = std::io::pipe()?;
    cmd.stdin(std::process::Stdio::null())
        .stdout(writer.try_clone()?)
        .stderr(writer);
    let child = cmd.spawn()?;
    // The command holds the write ends: without this the pipe never ends.
    drop(cmd);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead;
        let mut r = std::io::BufReader::new(reader);
        let mut buf = Vec::new();
        loop {
            buf.clear();
            match r.read_until(b'\n', &mut buf) {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    let line = String::from_utf8_lossy(&buf);
                    if tx
                        .send(line.trim_end_matches(['\n', '\r']).to_string())
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    });
    Ok(Piped { child, rx })
}

fn exit_code(st: std::process::ExitStatus) -> i32 {
    crate::shim::exit_code(&st)
}

impl Piped {
    /// Forwards the child's output until it exits. `on_line` sees every
    /// line; `watch` may ask to stop the child (it returns a reason).
    /// `rows` corrects the harness's lines about host commands.
    fn run(
        mut self,
        mut rows: Option<HostRows>,
        mut on_line: impl FnMut(&str),
        mut watch: impl FnMut() -> Option<String>,
    ) -> (i32, Option<String>) {
        let mut stopped: Option<(String, Instant)> = None;
        let mut eof = false;
        let mut forward = |l: String| {
            emit(&l);
            on_line(&l);
        };
        let push = |rows: &mut Option<HostRows>, l: String| match rows {
            Some(r) => r.push(&l),
            None => vec![l],
        };
        let rc = loop {
            if !eof {
                match self.rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(l) => {
                        push(&mut rows, l).into_iter().for_each(&mut forward);
                        continue;
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => eof = true,
                }
            } else {
                std::thread::sleep(Duration::from_millis(50));
            }
            if let Some(l) = rows.as_mut().and_then(HostRows::poll) {
                forward(l);
            }
            match self.child.try_wait() {
                Ok(Some(st)) => break exit_code(st),
                Ok(None) => {}
                Err(_) => break -1,
            }
            match &stopped {
                None => {
                    if let Some(reason) = watch() {
                        // Our own child, by its pid: the harness stops its
                        // helpers on TERM where it can.
                        let _ = nix::sys::signal::kill(
                            nix::unistd::Pid::from_raw(self.child.id() as i32),
                            nix::sys::signal::Signal::SIGTERM,
                        );
                        stopped = Some((reason, Instant::now()));
                    }
                }
                Some((_, at)) if at.elapsed() > Duration::from_secs(10) => {
                    let _ = self.child.kill();
                }
                Some(_) => {}
            }
        };
        // What the child wrote last. Helpers it left behind may hold the
        // pipe open, so do not wait for its end.
        while let Ok(l) = self.rx.recv_timeout(Duration::from_millis(200)) {
            push(&mut rows, l).into_iter().for_each(&mut forward);
        }
        if let Some(l) = rows.as_mut().and_then(HostRows::flush) {
            forward(l);
        }
        (rc, stopped.map(|s| s.0))
    }
}

fn subst(pattern: &str, arch: &str) -> (String, bool) {
    let (p, optional) = match pattern.strip_prefix('?') {
        Some(p) => (p, true),
        None => (pattern, false),
    };
    (p.replace("{arch}", arch), optional)
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && hay.windows(needle.len()).any(|w| w == needle)
}

fn copy_file(from: &Path, to: &Path) -> std::io::Result<u64> {
    crate::sparse::copy(from, to)
}

/// Beside a build tree that was changed for a placement control.
fn placed_marker(tree: &Path) -> PathBuf {
    let mut name = tree.file_name().unwrap_or_default().to_os_string();
    name.push(".placed");
    tree.with_file_name(name)
}

/// The place of each time among all of them, the oldest first
/// ([`ArtifactFile::written`]).
fn places(times: &[SystemTime]) -> Vec<u32> {
    let mut order = times.to_vec();
    order.sort_unstable();
    order.dedup();
    let place = |t: &SystemTime| order.partition_point(|o| o < t) as u32;
    times.iter().map(place).collect()
}

/// Gives the images in a work folder times in the order in which the build
/// wrote them, all later than the sources there. The copies have the order of
/// the list otherwise, in which a root image comes before its kernel and so
/// looks older than that.
fn restore_order(tree: &Path, files: &[ArtifactFile]) -> std::io::Result<()> {
    let start = SystemTime::now();
    for f in files {
        // Image sets built by an older worker do not say.
        let Some(place) = f.written else { continue };
        let after = Duration::from_millis(place.min(files.len() as u32).into());
        std::fs::File::open(tree.join(&f.path))?.set_modified(start + after)?;
    }
    Ok(())
}

/// Whether a `host:` script, as it is at the task's sha, starts a compiler:
/// it runs `cargo` or one of the build scripts. Read from the script, so a
/// new test is never sent to a host that cannot run it. Tests that build in
/// a less direct way are named in `cargo_commands`.
fn compiles(harness_dir: &Path, command: &str) -> bool {
    let Some(rest) = command.strip_prefix("host:") else {
        return false;
    };
    let script = rest.split_whitespace().next().unwrap_or("");
    if crate::cache::safe_rel(script).is_err() {
        return false;
    }
    let Ok(text) = std::fs::read_to_string(harness_dir.join(script)) else {
        return false;
    };
    // An argument of a command line, so prose about a build does not count.
    text.lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .any(|l| {
            ['"', '\''].iter().any(|q| {
                l.contains(&format!("{q}cargo{q}"))
                    || l.contains(&format!("scripts/build-all.sh{q}"))
                    || l.contains(&format!("scripts/check-rpi5.sh{q}"))
            })
        })
}

/// The harness's own rule for a `host:` script that boots its own VM,
/// applied to the script at the task's sha. Anything else shares the boot.
fn self_boots(harness_dir: &Path, command: &str) -> bool {
    let Some(rest) = command.strip_prefix("host:") else {
        return false;
    };
    let script = rest.split_whitespace().next().unwrap_or("");
    if crate::cache::safe_rel(script).is_err() {
        return false;
    }
    match std::fs::read_to_string(harness_dir.join(script)) {
        Ok(t) => {
            t.contains("\"start\"")
                || t.contains("cmd_start(")
                || t.contains("ffsession.py")
                || t.contains("SELF_BOOTS")
        }
        Err(_) => false,
    }
}

impl Runner {
    fn new(tf: TaskFile, store: Option<Box<dyn ArtifactStore>>) -> Self {
        Runner {
            cache: tf.cfg.cache(),
            guard: FsGuard::new(&tf.farm_roots, &tf.protected_paths),
            tf,
            report: RunnerReport::default(),
            store_override: store,
            tree_lock: None,
            place: None,
            why_cold: None,
            copied: false,
            start: String::new(),
            from_nothing: false,
            made: None,
        }
    }

    fn spec(&self) -> &TaskSpec {
        &self.tf.spec
    }

    fn arch(&self) -> &'static str {
        self.tf.spec.requirements.arch.as_str()
    }

    fn tree(&self) -> PathBuf {
        self.tf.workspace.join(TREE_DIR)
    }

    fn siblings_dir(&self) -> PathBuf {
        match &self.tf.cfg.siblings_dir {
            Some(s) => expand_home(s),
            None => expand_home(&self.tf.cfg.mirror)
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_default(),
        }
    }

    fn store(&self) -> Result<Box<dyn ArtifactStore + '_>, Fail> {
        if let Some(s) = &self.store_override {
            return Ok(Box::new(Borrowed(s.as_ref())));
        }
        let cfg = self
            .tf
            .store
            .as_ref()
            .ok_or_else(|| other("no artifact store is configured on this worker"))?;
        Ok(Box::new(
            HttpStore::new(cfg).map_err(|e| other(e.to_string()))?,
        ))
    }

    /// The environment of builds and harness runs: the host's settings,
    /// then the task's, then what the worker itself fixes.
    fn child_env(&self, cmd: &mut Command, run_id: &str) {
        let ws = &self.tf.workspace;
        cmd.envs(&self.tf.cfg.env)
            .envs(&self.tf.spec.env)
            .env("LEANDROS_RUN_ID", run_id)
            .env("FFSESSION_OUT", ws.join("logs"))
            .env("TMPDIR", ws.join("tmp"))
            .env(
                "RUNTESTS_DURATIONS",
                ws.join("logs")
                    .join(format!("durations-{}.json", self.arch())),
            )
            .env(
                "RUNTESTS_FLAKE_LEDGER",
                ws.join("logs").join("flake-ledger.tsv"),
            )
            // Every try is one of ours, recorded and shown: the harness
            // must not retry a failed command by itself.
            .env("RUNTESTS_RETRY_FAILED", "0");
    }

    /// `program args...`, started through the host's wrapper when one is
    /// configured.
    fn wrapped(&self, step: &str, program: &std::ffi::OsStr) -> Command {
        let w = &self.tf.cfg.wrapper;
        let mut cmd = match w.split_first() {
            Some((first, rest)) => {
                let mut c = Command::new(expand_home(first));
                c.args(rest).arg(step).arg(program);
                c
            }
            None => Command::new(program),
        };
        cmd.env("FLEET_STEP", step)
            .env("FLEET_SHA", self.tf.spec.sha.as_str())
            .env("FLEET_ARCH", self.arch())
            .env("FLEET_WORKSPACE", &self.tf.workspace);
        if let Some(p) = &self.place {
            cmd.env("FLEET_BUILD_PLACE", p.name());
        }
        cmd
    }

    fn run_id(&self, suffix: &str) -> String {
        let id: String = self
            .tf
            .spec
            .id
            .as_str()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        format!("fleet-{id}-a{}{suffix}", self.tf.spec.attempt)
    }

    /// A worktree of the task's sha, cloned from the local mirror with
    /// shared objects. Nothing is written outside the workspace: the
    /// mirror is only read, there is no stash and no checkout elsewhere.
    fn checkout(&mut self) -> Result<PathBuf, Fail> {
        self.checkout_into(None)
    }

    /// The worktree of the task's commit: a fresh one in the workspace, or
    /// (`kept`) the host's one kept build tree, reset to the commit.
    fn checkout_into(&mut self, kept: Option<PathBuf>) -> Result<PathBuf, Fail> {
        let sha = self.spec().sha.clone();
        if !sha.is_full() {
            return Err(other(format!("{:?} is not a full sha", sha.as_str())));
        }
        let mirror = expand_home(&self.tf.cfg.mirror);
        let from_server = self.tf.cfg.mirror_remote.is_none() && self.tf.store.is_some();
        if !mirror.is_dir() {
            if !from_server {
                return Err(other("the mirror repository does not exist on this host"));
            }
            // A mirror that only ever holds what the server sent.
            let dir = self
                .guard
                .check_write(&mirror)
                .map_err(|e| (InfraCause::PathRefused, format!("mirror: {e}")))?;
            let out = Command::new("git")
                .args(["init", "--quiet", "--bare"])
                .arg(&dir)
                .stdin(std::process::Stdio::null())
                .output()
                .map_err(|e| other(format!("cannot run git: {}", e.kind())))?;
            if !out.status.success() {
                return Err(other(format!(
                    "cannot create the mirror: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            say("created an empty mirror");
        }
        let has = |m: &Path| {
            buildkey::git(
                m,
                &["cat-file", "-e", &format!("{}^{{commit}}", sha.as_str())],
            )
            .is_ok()
        };
        if !has(&mirror) {
            if let Some(remote) = self.tf.cfg.mirror_remote.clone() {
                say(format!(
                    "commit {} is not in the mirror: fetching {remote}",
                    sha.short()
                ));
                let out = Command::new("git")
                    .arg("-C")
                    .arg(&mirror)
                    .args(["fetch", "--quiet", "--no-tags", &remote])
                    .stdin(std::process::Stdio::null())
                    .output()
                    .map_err(|e| other(format!("cannot run git: {}", e.kind())))?;
                if !out.status.success() || !has(&mirror) {
                    return Err(other(format!(
                        "commit {} is not in the mirror after a fetch: {}",
                        sha.short(),
                        String::from_utf8_lossy(&out.stderr)
                            .trim()
                            .chars()
                            .take(200)
                            .collect::<String>()
                    )));
                }
            } else if from_server {
                self.fetch_source(&mirror, sha.as_str())?;
                if !has(&mirror) {
                    return Err(other(format!(
                        "commit {} is not in the mirror after the server sent it",
                        sha.short()
                    )));
                }
            } else {
                return Err(other(format!(
                    "commit {} is not in the mirror",
                    sha.short()
                )));
            }
        }
        let tree = self
            .guard
            .check_write(kept.as_deref().unwrap_or(&self.tree()))
            .map_err(|e| (InfraCause::PathRefused, format!("worktree: {e}")))?;
        if kept.is_some() && self.tree_lock.is_none() && self.place.is_none() {
            // One build at a time in the kept tree, for as long as this
            // task runs.
            if let Some(parent) = tree.parent() {
                std::fs::create_dir_all(parent).map_err(|e| io_fail("build tree", e))?;
            }
            let mut name = tree.file_name().unwrap_or_default().to_os_string();
            name.push(".lock");
            let lock = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(tree.with_file_name(name))
                .map_err(|e| io_fail("build tree lock", e))?;
            self.tree_lock = Some(
                nix::fcntl::Flock::lock(lock, nix::fcntl::FlockArg::LockExclusive)
                    .map_err(|(_, e)| other(format!("build tree lock: {e}")))?,
            );
        }
        let t0 = Instant::now();
        self.copied = false;
        self.start = match self.why_cold.take() {
            Some(why) => format!("cold: {why}"),
            None => "cold".into(),
        };
        let mut copy_of: Option<String> = None;
        if let Some(p) = self.place.as_mut().filter(|_| !self.from_nothing) {
            use crate::warm::Start;
            match p.fill() {
                Start::Copy { from, of } => {
                    self.copied = true;
                    self.start = format!(
                        "warm: copied {}{} in {:.1} s",
                        from.chars().take(10).collect::<String>(),
                        of.map_or(String::new(), |v| format!(" ({v})")),
                        t0.elapsed().as_secs_f64()
                    );
                    copy_of = Some(from);
                }
                Start::Nothing { why } => self.start = format!("cold: {why}"),
                Start::Failed { why } => {
                    self.start = format!("cold: {why}");
                    self.report.copy_failed = Some(why);
                }
            }
        }
        let reuse = kept.is_some() && tree.join(".git").exists();
        let git = |dir: Option<&Path>, args: &[&std::ffi::OsStr]| -> Result<(), Fail> {
            let mut c = Command::new("git");
            if let Some(d) = dir {
                c.arg("-C").arg(d);
            }
            let out = c
                .args(args)
                .stdin(std::process::Stdio::null())
                .output()
                .map_err(|e| other(format!("cannot run git: {}", e.kind())))?;
            if out.status.success() {
                return Ok(());
            }
            let err = String::from_utf8_lossy(&out.stderr);
            let short: String = err.trim().chars().take(300).collect();
            if err.contains("No space left on device") {
                Err((InfraCause::Enospc, format!("worktree: {short}")))
            } else {
                Err(other(format!("worktree: git failed: {short}")))
            }
        };
        if !reuse {
            git(
                None,
                &[
                    "clone".as_ref(),
                    "--quiet".as_ref(),
                    "--shared".as_ref(),
                    "--no-checkout".as_ref(),
                    mirror.as_os_str(),
                    tree.as_os_str(),
                ],
            )?;
        }
        let mut co: Vec<&std::ffi::OsStr> = vec!["checkout".as_ref(), "--quiet".as_ref()];
        if reuse {
            // Exactly the commit: changes to tracked files go, and so do
            // untracked files that are not ignored (ignored ones are the
            // build outputs that make the next build incremental).
            co.push("--force".as_ref());
        }
        co.push("--detach".as_ref());
        co.push(sha.as_str().as_ref());
        git(Some(&tree), &co)?;
        if reuse {
            git(Some(&tree), &["clean".as_ref(), "-fdq".as_ref()])?;
        }
        let placed = placed_marker(&tree);
        if kept.is_some() && placed.exists() {
            // The outputs too are those of the changed sources, and the
            // script may have left files that git ignores.
            if reuse {
                say("the kept build tree had a placement control: its outputs go");
                git(Some(&tree), &["clean".as_ref(), "-ffdxq".as_ref()])?;
            }
            std::fs::remove_file(&placed).map_err(|e| io_fail("build tree", e))?;
        }
        // The build reads `../<name>`: link the sibling checkouts next to
        // the worktree. Links only; the checkouts themselves are not touched.
        let sib = self.siblings_dir();
        let mirror_name = mirror.file_name().map(|n| n.to_os_string());
        if let Ok(rd) = std::fs::read_dir(&sib) {
            for e in rd.flatten() {
                let name = e.file_name();
                if Some(&name) == mirror_name.as_ref() || !e.path().is_dir() {
                    continue;
                }
                let beside = match &kept {
                    Some(_) => tree.parent().unwrap_or(&self.tf.workspace).to_path_buf(),
                    None => self.tf.workspace.clone(),
                };
                let link = beside.join(&name);
                if link.symlink_metadata().is_err() {
                    let _ = std::os::unix::fs::symlink(e.path(), &link);
                }
            }
        }
        for d in ["logs", "tmp"] {
            std::fs::create_dir_all(self.tf.workspace.join(d))
                .map_err(|e| io_fail("workspace", e))?;
        }
        if self.place.is_some() {
            if let Some(from) = copy_of {
                let diff = buildkey::git(&tree, &["diff", "--name-only", &from, sha.as_str()]);
                let n = diff.map_or("?".into(), |d| {
                    d.iter().filter(|b| **b == b'\n').count().to_string()
                });
                self.start += &format!(", {n} files differ");
            }
            say(format!("{}; build tree at {}", self.start, sha.short()));
            return Ok(tree);
        }
        if kept.is_some() {
            say(format!(
                "kept build tree {} at {}",
                if reuse { "reset" } else { "created" },
                sha.short()
            ));
            return Ok(tree);
        }
        say(format!("worktree at {} from the mirror", sha.short()));
        Ok(tree)
    }

    /// Brings `sha` into the mirror from the server: a pack of what the
    /// mirror's newest refs do not reach, indexed and kept under a ref.
    /// Serialised per mirror; a second task finds the commit there.
    fn fetch_source(&self, mirror: &Path, sha: &str) -> Result<(), Fail> {
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(mirror.join("fleet-source.lock"))
            .map_err(|e| io_fail("mirror lock", e))?;
        let _held = nix::fcntl::Flock::lock(lock, nix::fcntl::FlockArg::LockExclusive)
            .map_err(|(_, e)| other(format!("mirror lock: {e}")))?;
        if buildkey::git(mirror, &["cat-file", "-e", &format!("{sha}^{{commit}}")]).is_ok() {
            return Ok(());
        }
        let refs = buildkey::git(
            mirror,
            &[
                "for-each-ref",
                "--sort=-committerdate",
                "--count=32",
                "--format=%(objectname)",
            ],
        )
        .unwrap_or_default();
        let mut haves: Vec<String> = Vec::new();
        for l in String::from_utf8_lossy(&refs).lines() {
            if l.len() == 40 && !haves.iter().any(|h| h == l) {
                haves.push(l.to_string());
            }
        }
        say(format!(
            "commit {} is not in the mirror: asking the server ({} known tips)",
            &sha[..10.min(sha.len())],
            haves.len()
        ));
        let cfg = self
            .tf
            .store
            .as_ref()
            .ok_or_else(|| other("no server is configured on this worker"))?;
        let http = HttpStore::new(cfg).map_err(|e| other(e.to_string()))?;
        let pack = mirror.join(format!("fleet-source-{}.pack", std::process::id()));
        let got = (|| -> Result<u64, Fail> {
            // A pack that broke off is fetched again from its start.
            let n = crate::store::patiently(crate::store::SERVER_WAIT, || {
                let local = |e: std::io::Error| StoreError::Local(format!("source pack: {e}"));
                let mut f = std::fs::File::create(&pack).map_err(local)?;
                let n = http.get_source_pack(sha, &haves, &mut f)?;
                f.sync_all().map_err(local)?;
                Ok(n)
            })
            .map_err(|e| store_fail("source", e))?;
            let out = Command::new("git")
                .arg("-C")
                .arg(mirror)
                .args(["index-pack", "--stdin", "--fix-thin"])
                .stdin(std::fs::File::open(&pack).map_err(|e| io_fail("source pack", e))?)
                .output()
                .map_err(|e| other(format!("cannot run git: {}", e.kind())))?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                return Err(if err.contains("No space left on device") {
                    (
                        InfraCause::Enospc,
                        "source pack: no space left on device".into(),
                    )
                } else {
                    other(format!(
                        "the server's pack does not index: {}",
                        err.trim().chars().take(200).collect::<String>()
                    ))
                });
            }
            Ok(n)
        })();
        let _ = std::fs::remove_file(&pack);
        let n = got?;
        // Reachable from a ref: kept by a gc, and a `have` of the next ask.
        let out = Command::new("git")
            .arg("-C")
            .arg(mirror)
            .args(["update-ref", &format!("refs/fleet/{sha}"), sha])
            .stdin(std::process::Stdio::null())
            .output()
            .map_err(|e| other(format!("cannot run git: {}", e.kind())))?;
        if !out.status.success() {
            return Err(other(format!(
                "the commit did not arrive whole: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            )));
        }
        say(format!("source: {} KiB from the server", n >> 10));
        Ok(())
    }

    /// The build key of (sha, arch, board), computed from git objects and
    /// host files only. An error is an infra failure: never a guessed key.
    fn key(&mut self, tree: &Path) -> Result<(BuildKey, Vec<KeyInput>), Fail> {
        let cfg = &self.tf.cfg;
        let env_file = cfg.build_env_file.as_deref().map(expand_home);
        let base = cfg.base_image.get(self.arch()).map(|s| expand_home(s));
        let sib = self.siblings_dir();
        let kconfig = self.tf.spec.env.get("LEANDROS_KCONFIG").map(String::as_str);
        let req = KeyRequest {
            repo: tree,
            sha: self.tf.spec.sha.as_str(),
            arch: self.tf.spec.requirements.arch,
            board: self.tf.spec.board.as_deref(),
            kconfig,
            toolchain_lock: &cfg.toolchain_lock,
            build_script: &cfg.build_script,
            sibling_list: cfg.sibling_list.as_deref(),
            sibling_floor: &cfg.sibling_floor,
            never_inputs: &cfg.key_never_inputs,
            siblings_dir: &sib,
            env_file: env_file.as_deref(),
            base_image: base.as_deref(),
        };
        let (mut key, inputs) = buildkey::compute(&req).map_err(|e| other(e.to_string()))?;
        if let Some(salt) = self.tf.spec.env.get(fleet_proto::ENV_KEY_SALT) {
            // Images of a speed test's own.
            key = fleet_perf::salted(&key, salt);
        }
        say(format!(
            "build key {} ({} inputs)",
            key.short12(),
            inputs.len()
        ));
        if let Err(e) = self.cache.save_inputs(&self.guard, &key, &inputs) {
            say(format!("note: input list not kept: {e}"));
        }
        self.report.key = Some(key.clone());
        self.report.key_inputs = inputs.clone();
        Ok((key, inputs))
    }

    /// `wrap`: through the host's wrapper (a real run; the list mode
    /// boots nothing and needs nothing staged).
    fn harness_cmd(&self, tree: &Path, tag: &str, args: &[String], wrap: bool) -> Command {
        let mut cmd = if wrap {
            self.wrapped("test", self.tf.cfg.harness_interpreter.as_ref())
        } else {
            Command::new(&self.tf.cfg.harness_interpreter)
        };
        cmd.arg(&self.tf.cfg.harness)
            .arg(self.arch())
            .arg(tag)
            .args(args)
            .current_dir(tree);
        cmd
    }

    /// The harness's list mode: boots nothing.
    fn list(&self, tree: &Path, args: &[String]) -> Result<Vec<String>, Fail> {
        let mut cmd = self.harness_cmd(tree, "fleet-list", args, false);
        cmd.arg("--list").stdin(std::process::Stdio::null());
        self.child_env(&mut cmd, &self.run_id("-list"));
        let out = cmd.output().map_err(|e| {
            (
                InfraCause::HarnessCrash,
                format!("cannot start the harness: {}", e.kind()),
            )
        })?;
        let text = String::from_utf8_lossy(&out.stdout);
        if let Some(l) = text.lines().find(|l| l.starts_with("unknown suite")) {
            return Err(other(l.chars().take(400).collect::<String>()));
        }
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            let last = err
                .lines()
                .chain(text.lines())
                .last()
                .unwrap_or("")
                .to_string();
            return Err((
                InfraCause::HarnessCrash,
                format!(
                    "the harness's list mode failed (rc={}): {}",
                    exit_code(out.status),
                    last.chars().take(300).collect::<String>()
                ),
            ));
        }
        Ok(text
            .lines()
            .map(str::to_string)
            .filter(|l| !l.trim().is_empty())
            .collect())
    }

    /// Marks the commands as the commit's own harness sees them: those for
    /// another architecture, those that are never retried, and the time
    /// limits it declares. Without an answer nothing is guessed.
    fn mark(&self, tree: &Path, planned: &mut [PlannedCommand]) {
        let names: Vec<&str> = planned.iter().map(|p| p.name.as_str()).collect();
        let marks = self.ask_harness(tree, &names).unwrap_or_else(|why| {
            say(format!(
                "note: the harness did not say which scripts are for one architecture only ({why}); \
                 such scripts are recognised when they skip themselves. Nor did it say which \
                 commands are never retried and which need a longer time limit"
            ));
            HarnessMarks::default()
        });
        for why in &marks.notes {
            say(format!("note: {why}"));
        }
        for p in planned {
            let script = p
                .name
                .strip_prefix("host:")
                .and_then(|r| r.split_whitespace().next());
            p.not_applicable = script
                .and_then(|s| marks.arch_only.get(s))
                .filter(|a| a.as_str() != self.arch())
                .map(|a| format!("{a} only"));
            p.no_retry = marks.no_retry.contains(&p.name);
            p.limit_s = marks.limits.get(&p.name).copied();
        }
    }

    /// Asks the harness at the commit about these commands.
    fn ask_harness(&self, tree: &Path, names: &[&str]) -> Result<HarnessMarks, String> {
        // The question is a Python program. Another interpreter must never
        // see it: a shell would run its lines as commands.
        let interpreter = &self.tf.cfg.harness_interpreter;
        let python = Path::new(interpreter)
            .file_name()
            .is_some_and(|n| n.to_string_lossy().starts_with("python"));
        if !python {
            return Err("its interpreter is not Python".into());
        }
        let harness = tree.join(&self.tf.cfg.harness);
        let mut cmd = Command::new(interpreter);
        cmd.args(["-B", "-c", MARKS_PY])
            .arg(&harness)
            .current_dir(tree)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        self.child_env(&mut cmd, &self.run_id("-marks"));
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("the interpreter does not start: {}", e.kind()))?;
        if let Some(mut stdin) = child.stdin.take() {
            // It reads them before anything else. If it ends early, its
            // answer is missing.
            let _ = stdin.write_all(serde_json::json!(names).to_string().as_bytes());
        }
        let out = child
            .wait_with_output()
            .map_err(|e| format!("the interpreter is lost: {}", e.kind()))?;
        let text = String::from_utf8_lossy(&out.stdout);
        let answer = text.lines().rev().find_map(|l| l.strip_prefix(MARKS_MARK));
        let Some(answer) = answer.filter(|_| out.status.success()) else {
            let err = String::from_utf8_lossy(&out.stderr);
            let last = err.lines().last().unwrap_or("no answer");
            return Err(last.chars().take(300).collect());
        };
        let mut marks: HarnessMarks =
            serde_json::from_str(answer).map_err(|e| format!("not understood: {e}"))?;
        let known = |a: &String| a.parse::<Arch>().is_ok();
        if let Some((s, a)) = marks.arch_only.iter().find(|(_, a)| !known(a)) {
            let why = format!("{s} is for the unknown architecture {a:?}: no script is marked");
            marks.notes.push(why);
            marks.arch_only.clear();
        }
        Ok(marks)
    }

    // ---- quick checks

    fn words(&self, env: &str) -> Vec<String> {
        let v = self.tf.spec.env.get(env);
        v.map(|s| s.split_whitespace().map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// Runs the build's own quick checks before anything is built. False
    /// when one fails; for a queue batch the report then says with which of
    /// its lanes, each merged onto the base alone, and whether the base
    /// itself is at fault.
    fn quick_checks(&mut self, tree: &Path) -> Result<bool, Fail> {
        let mut failed = Vec::new();
        for check in self.words(fleet_proto::ENV_QUICK_CHECKS) {
            match self.quick_check(tree, &check)? {
                None => say(format!("quick check {check}: this commit does not have it")),
                Some((true, _)) => say(format!("quick check {check}: ok")),
                Some((false, lines)) => failed.push(fleet_proto::FailedCheck {
                    check,
                    lines,
                    on_base: false,
                    lanes: Vec::new(),
                }),
            }
        }
        if failed.is_empty() {
            return Ok(true);
        }
        if let Some(base) = self.tf.spec.env.get(ENV_BASE).cloned() {
            let lanes = self.words(fleet_proto::ENV_LANES);
            if let Err(why) = self.whose(&base, &lanes, &mut failed) {
                say(format!("note: no lane is named for it: {why}"));
                for f in &mut failed {
                    f.on_base = false;
                    f.lanes.clear();
                }
            }
        }
        for f in &failed {
            say(format!("plan FAILED: {}: {}", f.check, f.lines.join(" | ")));
        }
        self.report.failed_checks = failed;
        Ok(false)
    }

    /// One check in a tree: whether it passed, and its last lines. `None`:
    /// the tree does not have it.
    fn quick_check(&self, tree: &Path, check: &str) -> Result<Option<(bool, Vec<String>)>, Fail> {
        let script = tree.join(check);
        let plain = Path::new(check)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)));
        if !plain {
            return Err(other(format!(
                "quick check {check:?} is not a path in the tree"
            )));
        }
        if !script.is_file() {
            return Ok(None);
        }
        let mut cmd = script_command(&script);
        cmd.current_dir(tree);
        self.child_env(&mut cmd, &self.run_id("-quick"));
        let piped = spawn_piped(cmd).map_err(|e| {
            other(format!(
                "cannot start the quick check {check}: {}",
                e.kind()
            ))
        })?;
        let mut lines = std::collections::VecDeque::new();
        let t0 = Instant::now();
        let (rc, stopped) = piped.run(
            None,
            |l| {
                if !l.trim().is_empty() {
                    lines.push_back(l.chars().take(300).collect::<String>());
                    if lines.len() > 6 {
                        lines.pop_front();
                    }
                }
            },
            || (t0.elapsed() > QUICK_CHECK_MAX).then(|| "too slow".to_string()),
        );
        if stopped.is_some() {
            return Err(other(format!(
                "the quick check {check} ran for more than {} s",
                QUICK_CHECK_MAX.as_secs()
            )));
        }
        Ok(Some((rc == 0, lines.into())))
    }

    /// Runs the failed checks on the base and on each lane merged onto it.
    fn whose(
        &self,
        base: &str,
        lanes: &[String],
        failed: &mut [fleet_proto::FailedCheck],
    ) -> Result<(), String> {
        let mirror = expand_home(&self.tf.cfg.mirror);
        let dir = self.tf.workspace.join("quick-checks");
        let index = self.tf.workspace.join("quick-checks.index");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        // One tree for all: only what differs from the last one is written.
        let fill = |tree: &str| {
            let out = Command::new("git")
                .arg("-C")
                .arg(&mirror)
                .arg("--work-tree")
                .arg(&dir)
                .args(["read-tree", "--reset", "-u", tree])
                .env("GIT_INDEX_FILE", &index)
                .stdin(std::process::Stdio::null())
                .output()
                .map_err(|e| format!("cannot run git: {}", e.kind()))?;
            match out.status.success() {
                true => Ok(()),
                false => Err(format!(
                    "git read-tree: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )),
            }
        };
        let ask = |check: &str| {
            let r = self.quick_check(&dir, check).map_err(|(_, d)| d)?;
            Ok::<bool, String>(r.is_some_and(|(ok, _)| !ok))
        };
        say(format!(
            "the same on the base {}",
            &base[..10.min(base.len())]
        ));
        fill(&format!("{base}^{{tree}}"))?;
        for f in failed.iter_mut() {
            f.on_base = ask(&f.check)?;
        }
        for lane in lanes {
            // The batch's merge went through, so this one can only fail for
            // a git that is too old.
            let out = buildkey::git(&mirror, &["merge-tree", "--write-tree", base, lane])?;
            let text = String::from_utf8_lossy(&out);
            let tree = text.lines().next().unwrap_or("").trim();
            say(format!(
                "the same on the base with {} alone",
                &lane[..10.min(lane.len())]
            ));
            fill(tree)?;
            for f in failed.iter_mut() {
                if ask(&f.check)? {
                    f.lanes.push(fleet_proto::Sha::new(lane.clone()));
                }
            }
        }
        Ok(())
    }

    // ---- plan

    fn plan(&mut self) -> Result<i32, Fail> {
        let tree = self.checkout()?;
        self.key(&tree)?;
        if self.tf.spec.env.contains_key(fleet_proto::ENV_KEY_ONLY) {
            return Ok(0);
        }
        if !self.quick_checks(&tree)? {
            return Ok(4);
        }
        if self.tf.spec.env.contains_key(fleet_proto::ENV_LIST_SUITES) {
            return self.all_suites(&tree);
        }
        let asked: Vec<String> = self
            .tf
            .spec
            .env
            .get(ENV_SUITES)
            .map(|s| s.split_whitespace().map(str::to_string).collect())
            .unwrap_or_default();
        let suites = if asked.is_empty() {
            self.tf.cfg.default_suites.clone()
        } else {
            asked
        };
        let harness_dir = tree
            .join(&self.tf.cfg.harness)
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default();
        let mut seen = BTreeSet::new();
        let mut planned = Vec::new();
        for suite in &suites {
            let cmds = match self.list(&tree, &["--suite".to_string(), suite.clone()]) {
                Ok(c) => c,
                // The request is wrong, not the host: a failed task.
                Err((InfraCause::Other, d)) if d.starts_with("unknown suite") => {
                    say(format!("plan FAILED: {d}"));
                    return Ok(2);
                }
                Err(e) => return Err(e),
            };
            if cmds.is_empty() {
                say(format!("plan FAILED: suite {suite:?} lists no commands"));
                return Ok(3);
            }
            let mut repeats: BTreeMap<String, u32> = BTreeMap::new();
            for name in &cmds {
                *repeats.entry(name.clone()).or_default() += 1;
            }
            let mut here = BTreeSet::new();
            for name in cmds {
                // Listed again by the same suite: a run more, not a command
                // more. The harness runs it that often in one go.
                if !here.insert(name.clone()) {
                    continue;
                }
                let repeat = repeats[&name];
                if !seen.insert(name.clone()) {
                    let first = planned
                        .iter()
                        .position(|p: &PlannedCommand| p.name == name)
                        .expect("seen before");
                    if repeat <= planned[first].repeat {
                        say(format!(
                            "note: {name:?} is in more than one suite; planned once, in {}",
                            planned[first].suite
                        ));
                        continue;
                    }
                    say(format!(
                        "note: {name:?} is in more than one suite; planned in {suite}, which runs it {repeat} times"
                    ));
                    planned.remove(first);
                } else if repeat > 1 {
                    say(format!("note: {suite} runs {name:?} {repeat} times"));
                }
                planned.push(PlannedCommand {
                    not_applicable: None,
                    no_retry: false,
                    limit_s: None,
                    repeat,
                    self_boots: self_boots(&harness_dir, &name),
                    needs_cargo: compiles(&harness_dir, &name)
                        || self
                            .tf
                            .cfg
                            .cargo_commands
                            .iter()
                            .any(|c| name.contains(c.as_str())),
                    // Suites of one harness run share the boot and its
                    // kernel command line, so a suite is the boot group.
                    boot_group: suite.clone(),
                    suite: suite.clone(),
                    name,
                });
            }
        }
        if planned.is_empty() {
            say("plan FAILED: the planned command set is empty");
            return Ok(3);
        }
        self.mark(&tree, &mut planned);
        let apart: Vec<&str> = planned
            .iter()
            .filter(|p| p.not_applicable.is_some())
            .map(|p| p.name.as_str())
            .collect();
        say(format!(
            "planned {} command(s) in {} suite(s)",
            planned.len(),
            suites.len()
        ));
        if !apart.is_empty() {
            say(format!(
                "{} of them not applicable to {}: {}",
                apart.len(),
                self.arch(),
                apart.join(", ")
            ));
        }
        let strict: Vec<&str> = planned
            .iter()
            .filter(|p| p.no_retry)
            .map(|p| p.name.as_str())
            .collect();
        if !strict.is_empty() {
            say(format!(
                "one failed attempt is the verdict of: {}",
                strict.join(", ")
            ));
        }
        self.report.planned = planned;
        Ok(0)
    }

    /// Every suite the harness has, each with all of its commands.
    fn all_suites(&mut self, tree: &Path) -> Result<i32, Fail> {
        // There is no list mode for suites; the harness names them all when
        // it is asked for one it does not have.
        let mut cmd = self.harness_cmd(tree, "fleet-list", &["--suite".into(), "?".into()], false);
        cmd.arg("--list").stdin(std::process::Stdio::null());
        self.child_env(&mut cmd, &self.run_id("-list"));
        let out = cmd
            .output()
            .map_err(|e| other(format!("cannot start the harness: {}", e.kind())))?;
        let text = String::from_utf8_lossy(&out.stdout);
        let Some((_, known)) = text
            .lines()
            .find(|l| l.starts_with("unknown suite"))
            .and_then(|l| l.split_once("known: "))
        else {
            say("plan FAILED: the harness does not name its suites");
            return Ok(3);
        };
        let mut planned = Vec::new();
        for suite in known.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let cmds = match self.list(tree, &["--suite".to_string(), suite.to_string()]) {
                Ok(c) => c,
                Err((_, why)) => {
                    say(format!("note: suite {suite} is left out: {why}"));
                    continue;
                }
            };
            let mut seen = BTreeSet::new();
            for name in cmds {
                if !seen.insert(name.clone()) {
                    continue;
                }
                planned.push(PlannedCommand {
                    not_applicable: None,
                    no_retry: false,
                    limit_s: None,
                    repeat: 1,
                    self_boots: false,
                    needs_cargo: false,
                    boot_group: suite.to_string(),
                    suite: suite.to_string(),
                    name,
                });
            }
        }
        self.mark(tree, &mut planned);
        say(format!("listed {} commands", planned.len()));
        self.report.planned = planned;
        Ok(0)
    }

    // ---- build

    fn board_cfg(&self) -> Result<BoardCfg, Fail> {
        let cfg = &self.tf.cfg;
        match &self.tf.spec.board {
            None => Ok(BoardCfg {
                artifact_files: cfg.artifact_files.clone(),
                strict_files: cfg.strict_files.clone(),
                kernel_file: cfg.kernel_file.clone(),
                ..Default::default()
            }),
            Some(b) => {
                let bc = cfg
                    .boards
                    .get(b)
                    .ok_or_else(|| other(format!("board {b:?} is not configured on this host")))?
                    .resolved(b);
                if bc.artifact_files.is_empty() {
                    return Err(other(format!(
                        "board {b:?} has no artifact_files configured"
                    )));
                }
                Ok(bc)
            }
        }
    }

    /// The built-tree files of this host's config that `rec` lacks.
    fn missing_tree_files(&self, rec: &ArtifactRecord) -> Vec<String> {
        if rec.board.is_some() {
            return Vec::new();
        }
        let arch = self.arch();
        self.tf
            .cfg
            .built_tree_files
            .iter()
            .map(|pat| subst(pat, arch).0)
            .filter(|rel| !rec.files.iter().any(|f| &f.path == rel))
            .collect()
    }

    /// Takes a place for a warm build and returns where its tree goes.
    /// `None`: not configured, or no place is free; then the build works in
    /// the task's workspace as ever.
    fn warm_place(&mut self) -> Option<PathBuf> {
        let dir = expand_home(self.tf.cfg.warm_builds.as_ref()?);
        // Builds with other settings share the places: see `warm`.
        let mut variant = Vec::new();
        let kcfg = self.tf.spec.env.get("LEANDROS_KCONFIG");
        for x in self.tf.spec.board.iter().chain(kcfg) {
            let plain = |c: char| if c.is_ascii_alphanumeric() { c } else { '_' };
            variant.push(x.chars().map(plain).collect::<String>());
        }
        let (arch, variant) = (self.arch(), variant.join("-"));
        let taken = self
            .guard
            .check_write(&dir)
            .map_err(|e| e.to_string())
            .and_then(|d| {
                let t0 = Instant::now();
                loop {
                    let p = crate::warm::Place::take(&d, arch, &variant, self.tf.cfg.warm_places)
                        .map_err(|e| e.to_string())?;
                    let waited = t0.elapsed().as_secs();
                    if p.is_some() || waited >= self.tf.cfg.warm_wait_s {
                        return Ok(p);
                    }
                    if waited == 0 {
                        say("another build is at work in the warm place: waiting for it");
                    }
                    std::thread::sleep(Duration::from_secs(1));
                }
            });
        match taken {
            Ok(Some(p)) => {
                let tree = p.tree();
                self.place = Some(p);
                Some(tree)
            }
            Ok(None) => {
                self.why_cold = Some("all places for warm builds are at work".into());
                None
            }
            Err(e) => {
                self.why_cold = Some(e.clone());
                self.report.copy_failed = Some(e);
                None
            }
        }
    }

    /// Finished images in a copy of an earlier tree: what is there after the
    /// build was made by it. Files git tracks are the commit's and stay.
    fn remove_old_images(&self, tree: &Path, bc: &BoardCfg) -> Result<(), Fail> {
        let gone = |r: std::io::Result<()>| match r {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io_fail("old image", e)),
            _ => Ok(()),
        };
        // The copy can be of another variant: the files of all of them.
        let boards = &self.tf.cfg.boards;
        let boards: Vec<BoardCfg> = boards.iter().map(|(n, b)| b.resolved(n)).collect();
        let cfg = &self.tf.cfg;
        let all = cfg.artifact_files.iter().chain(&cfg.strict_files);
        let of_boards = boards
            .iter()
            .chain([bc])
            .flat_map(|b| b.artifact_files.iter().chain(&b.strict_files));
        for pat in all.chain(of_boards) {
            for arch in Arch::ALL {
                let (rel, _) = subst(pat, arch.as_str());
                let rel = crate::cache::safe_rel(&rel).map_err(other)?;
                gone(std::fs::remove_file(tree.join(rel)))?;
            }
        }
        for dir in ["", "target"] {
            let rd = std::fs::read_dir(tree.join(dir));
            for e in rd.into_iter().flatten().flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let image = name.ends_with(".img") || name.contains(".img.");
                let initrd = name.starts_with("initrd-") && name.contains(".cpio");
                if dir == "target" && name.starts_with("final-") {
                    gone(std::fs::remove_dir_all(e.path()))?;
                } else if dir.is_empty()
                    && (image || initrd)
                    && buildkey::git(tree, &["ls-files", "--error-unmatch", &name]).is_err()
                {
                    gone(std::fs::remove_file(e.path()))?;
                }
            }
        }
        Ok(())
    }

    /// Builds the task's images. What goes wrong in a copy of an earlier
    /// tree is tried once more from nothing: only that failure is the
    /// commit's own.
    fn build(&mut self) -> Result<i32, Fail> {
        if self.tf.spec.env.contains_key(ENV_COMPARE) {
            return self.compare_builds();
        }
        let first = self.build_once();
        let failed = !matches!(first, Ok(0));
        let no_space = matches!(first, Err((InfraCause::Enospc, _)));
        let hopeless = matches!(&first, Err((_, why))
            if why.starts_with(fleet_proto::NO_CONTROL) || why.contains(fleet_proto::IMAGES_GONE));
        if !(self.copied && failed && !no_space && !hopeless && self.place.is_some()) {
            return first;
        }
        let why = match first {
            Ok(rc) => format!("rc={rc}"),
            Err((_, why)) => why,
        };
        say(format!(
            "the build in a copy of an earlier tree failed ({why}): once more from nothing"
        ));
        self.place = None;
        self.from_nothing = true;
        self.why_cold = Some(format!(
            "built twice, the first time in a copy of an earlier tree failed ({why})"
        ));
        self.build_once()
    }

    /// Builds the commit warm and cold, at the same place, and compares. When
    /// they differ the cold tree becomes the base, and the task fails.
    fn compare_builds(&mut self) -> Result<i32, Fail> {
        self.made = Some(BTreeMap::new());
        let warm_rc = self.build_once()?;
        if !self.copied {
            self.report.how = Some("no earlier tree: nothing to compare".into());
            say("there is no earlier tree to build in: nothing to compare");
            return Ok(0);
        }
        let how = self.start.clone();
        let warm = self.made.replace(BTreeMap::new()).unwrap_or_default();
        // The cold build takes the warm one's place: what is to be kept is read now.
        let warm_kept = self.files_to_keep();
        self.place = None;
        self.from_nothing = true;
        let cold_rc = self.build_once()?;
        if cold_rc != 0 {
            // The commit does not build: that says nothing about the copy.
            self.report.how = Some("the commit does not build from nothing".into());
            return Ok(if warm_rc == 0 { 98 } else { 0 });
        }
        let cold = self.made.take().unwrap_or_default();
        let ignore = &self.tf.cfg.warm_check_ignore;
        let ignored = |p: &str| {
            ignore.iter().any(|i| match i.strip_suffix('*') {
                Some(start) => p.starts_with(start),
                None => p == i,
            })
        };
        let paths: BTreeSet<&String> = warm.keys().chain(cold.keys()).collect();
        let (unseen, seen): (Vec<_>, Vec<_>) = paths.into_iter().partition(|p| ignored(p));
        let differs = |p: &&String| warm.get(*p) != cold.get(*p);
        let differ: Vec<&String> = seen.into_iter().filter(differs).collect();
        // Shows which entries of the list are not needed any more.
        for p in unseen {
            let how = if differs(&p) { "differs" } else { "is equal" };
            say(format!("ignored: {p} {how}"));
        }
        if warm_rc == 0 && differ.is_empty() {
            let n = cold.len();
            self.report.how = Some(format!("warm and cold agree on {n} files ({how})"));
            say(format!("warm and cold agree on {n} files"));
            return Ok(0);
        }
        let what = if warm_rc != 0 {
            format!("the warm build failed (rc={warm_rc}), the cold one did not")
        } else {
            let first: Vec<&str> = differ.iter().take(10).map(|p| p.as_str()).collect();
            let n = differ.len();
            format!("warm and cold differ in {n} files: {}", first.join(", "))
        };
        for p in &differ {
            say(format!("differs: {p}"));
        }
        self.keep_differing(&warm_kept, &self.files_to_keep());
        say(what.as_str());
        self.report.how = Some(what);
        if let Some(p) = self.place.take() {
            match p.keep(self.tf.spec.sha.as_str(), true) {
                Ok(_) => say("the next builds start from the cold tree"),
                Err(e) => say(format!("note: the cold tree is not kept: {e}")),
            }
        }
        Ok(98)
    }

    /// The files of `warm_check_keep` in the tree of the last build.
    fn files_to_keep(&self) -> BTreeMap<String, Vec<u8>> {
        let Some(tree) = self.place.as_ref().map(|p| p.tree()) else {
            return BTreeMap::new();
        };
        let arch = self.arch();
        let rels = self.tf.cfg.warm_check_keep.iter();
        rels.filter_map(|pat| {
            let rel = subst(pat, arch).0;
            crate::cache::safe_rel(&rel).ok()?;
            let data = std::fs::read(tree.join(&rel)).ok()?;
            Some((rel, data))
        })
        .collect()
    }

    /// Writes both builds' copies of the kept files that differ. It only helps
    /// to find the cause: what goes wrong here is said and changes no result.
    fn keep_differing(&self, warm: &BTreeMap<String, Vec<u8>>, cold: &BTreeMap<String, Vec<u8>>) {
        let Some(warm_builds) = self.tf.cfg.warm_builds.as_ref() else {
            return;
        };
        let sha = self.tf.spec.sha.as_str();
        let dir = expand_home(warm_builds).join("differ").join(sha);
        for (rel, a) in warm {
            let Some(b) = cold.get(rel).filter(|b| *b != a) else {
                continue;
            };
            let kept = [("warm", a), ("cold", b)]
                .iter()
                .try_for_each(|(side, data)| {
                    let to = self.guard.check_write(&dir.join(side).join(rel));
                    let to = to.map_err(|e| e.to_string())?;
                    let made = to.parent().map_or(Ok(()), std::fs::create_dir_all);
                    made.and_then(|()| std::fs::write(&to, data))
                        .map_err(|e| e.to_string())
                });
            match kept {
                Ok(()) => say(format!("kept both: {}/{{warm,cold}}/{rel}", dir.display())),
                Err(e) => say(format!("note: {rel} is not kept: {e}")),
            }
        }
    }

    /// The files to compare of what a build made, with their contents'
    /// checksums, without the values of `warm_check_mask`. An image file
    /// differs with every build; the packer's list of the files in it
    /// (`<image>.files`) speaks for it. It has checksums only: a file in the
    /// image that is one of the build's own, byte for byte, is compared as
    /// that one is.
    fn made_files(&self, tree: &Path, rels: &[String]) -> Result<BTreeMap<String, String>, Fail> {
        let masks = self.tf.cfg.warm_check_mask.iter();
        let masks: Vec<_> = masks
            .map(|m| mask::compile(m))
            .collect::<Result<_, _>>()
            .map_err(other)?;
        let name = |rel: &str| rel.rsplit('/').next().unwrap_or(rel).to_string();
        let (lists, files): (Vec<_>, Vec<_>) =
            rels.iter().partition(|r| name(r).ends_with(".files"));
        let mut out = BTreeMap::new();
        // By the checksum of the whole file.
        let mut masked = BTreeMap::new();
        for rel in files {
            if name(rel).contains(".img") || name(rel).starts_with("initrd-") {
                continue;
            }
            let mut data = std::fs::read(tree.join(rel)).map_err(|e| io_fail("compare", e))?;
            let whole = buildkey::sha256_hex(&data);
            let sum = if mask::apply(&mut data, &masks) {
                let m = format!("masked:{}", buildkey::sha256_hex(&data));
                masked.insert(whole, m.clone());
                m
            } else {
                whole
            };
            out.insert(rel.clone(), sum);
        }
        for rel in lists {
            let text = std::fs::read(tree.join(rel)).map_err(|e| io_fail("file list", e))?;
            for line in String::from_utf8_lossy(&text).lines() {
                // The path is the last field; what precedes it is checksum,
                // mode, owner and size.
                let (rest, path) = line.rsplit_once('\t').unwrap_or(("", line));
                let fields: Vec<&str> = rest
                    .split('\t')
                    .map(|f| masked.get(f).map_or(f, String::as_str))
                    .collect();
                out.insert(path.to_string(), fields.join("\t"));
            }
        }
        Ok(out)
    }

    fn artifact_id(&self, key: &BuildKey) -> Result<ArtifactId, Fail> {
        ArtifactId::new(
            key,
            self.tf.spec.requirements.arch,
            self.tf.spec.board.as_deref(),
        )
        .map_err(other)
    }

    /// Keeps the artifact from being evicted, and other tasks from making it
    /// at the same time: one that waits here finds it made.
    fn hold_artifact(
        &self,
        id: &ArtifactId,
    ) -> Result<(crate::cache::Pin, nix::fcntl::Flock<std::fs::File>), Fail> {
        let pin = self.cache.pin(&self.guard, id).map_err(cache_fail)?;
        let serial = self
            .cache
            .lock_artifact(&self.guard, id)
            .map_err(cache_fail)?;
        Ok((pin, serial))
    }

    /// Ends the build if this host has a complete and whole artifact.
    fn build_cached(&mut self, id: &ArtifactId) -> Result<Option<i32>, Fail> {
        let Some(rec) = self.cache.lookup(id) else {
            return Ok(None);
        };
        let lacks = self.missing_tree_files(&rec);
        match self.cache.verify_and_index(&self.guard, id, &rec) {
            Ok(()) if lacks.is_empty() => {
                say(format!(
                    "build: cached {id} (built on {}); nothing to build",
                    rec.built_on
                ));
                self.report.how = Some("cached".into());
                return self.built(id, rec).map(Some);
            }
            // Stored before these files belonged to an artifact (or by
            // another host's list): incomplete here.
            Ok(()) => say(format!(
                "the cached artifact lacks {}: building again",
                lacks.join(", ")
            )),
            Err(e) => say(format!(
                "the cached artifact fails its integrity check ({e}): building again"
            )),
        }
        self.cache.discard(&self.guard, id).map_err(cache_fail)?;
        Ok(None)
    }

    /// Changes the checkout of the base so that its build puts the code at the
    /// addresses of another kernel (`placement_script`). It is a step of the
    /// build and runs like one.
    fn place_like(&self, tree: &Path, like: &str) -> Result<(), Fail> {
        let no = |why: String| other(format!("{}: {why}", fleet_proto::NO_CONTROL));
        let cfg = &self.tf.cfg;
        let words: Vec<&str> = like.split_whitespace().collect();
        let [sha, theirs, base] = words[..] else {
            return Err(no(format!("odd request {like:?}")));
        };
        let script = cfg
            .placement_script
            .as_ref()
            .ok_or_else(|| no("placement_script is not set in worker.toml".into()))?;
        if cfg.kernel_file.is_empty() {
            return Err(no("kernel_file is not set in worker.toml".into()));
        }
        let (rel, _) = subst(&cfg.kernel_file, self.arch());
        let kernel = |key: &str| {
            let id = self.artifact_id(&BuildKey::new(key))?;
            let file = self.cache.files_dir(&id).join(&rel);
            let there = self.cache.lookup(&id).is_some() && file.is_file();
            // The server has them made again.
            there.then_some(file).ok_or_else(|| {
                (
                    InfraCause::ImageMismatch,
                    format!(
                        "no artifact {id} on this host: {}",
                        fleet_proto::IMAGES_GONE
                    ),
                )
            })
        };
        let (base, theirs) = (kernel(base)?, kernel(theirs)?);
        // The newer of the two commits is more likely to have it.
        let git = |rev: &str| buildkey::git(tree, &["show", &format!("{rev}:{script}")]);
        let text = git(sha)
            .or_else(|_| git("HEAD"))
            .map_err(|_| no(format!("neither commit has {script}")))?;
        let file = self.tf.workspace.join("placement-script");
        std::fs::write(&file, text).map_err(|e| io_fail("placement script", e))?;
        if self.place.is_none() {
            // Before anything is changed: see `checkout_into`.
            std::fs::write(placed_marker(tree), "").map_err(|e| io_fail("build tree", e))?;
        }
        let mut cmd = self.wrapped("placement", cfg.harness_interpreter.as_ref());
        cmd.arg(&file)
            .arg(self.arch())
            .args([&base, &theirs])
            .arg(tree)
            .current_dir(tree);
        self.child_env(&mut cmd, &self.run_id("-placement"));
        say(format!("placement: {script}"));
        let piped =
            spawn_piped(cmd).map_err(|e| no(format!("cannot run {script}: {}", e.kind())))?;
        let mut last = String::new();
        let limit = Duration::from_secs(cfg.placement_max_s);
        let t0 = Instant::now();
        let (rc, stopped) = piped.run(
            None,
            |l| {
                if !l.trim().is_empty() {
                    last = l.chars().take(300).collect();
                }
            },
            || (t0.elapsed() > limit).then(|| "too slow".to_string()),
        );
        if stopped.is_some() {
            let max = cfg.placement_max_s;
            return Err(no(format!("{script} ran for more than {max} s")));
        }
        if rc != 0 {
            return Err(no(match last.is_empty() {
                true => format!("{script} ended with {rc}"),
                false => last,
            }));
        }
        Ok(())
    }

    fn build_once(&mut self) -> Result<i32, Fail> {
        let arch = self.arch();
        let bc = self.board_cfg()?;
        // The images may be here already, or in the making by another task:
        // that is known before any tree is made.
        let mut held = None;
        if let Some(want) = self.tf.spec.key.clone() {
            let id = self.artifact_id(&want)?;
            held = Some(self.hold_artifact(&id)?);
            if let Some(rc) = self.build_cached(&id)? {
                return Ok(rc);
            }
        }
        let kept = match (&self.tf.cfg.build_tree, &self.tf.spec.board) {
            (Some(t), None) => Some(expand_home(t)),
            _ => None,
        };
        let kept = kept.or_else(|| self.warm_place());
        let tree = self.checkout_into(kept)?;
        if self.place.is_some() {
            self.remove_old_images(&tree, &bc)?;
        }
        // Before anything is mutated.
        let (key, inputs) = self.key(&tree)?;
        if let Some(want) = self.tf.spec.key.clone() {
            if want != key {
                let diff = match self.cache.load_inputs(&want) {
                    Some(theirs) => buildkey::diff_inputs(&inputs, &theirs).join("; "),
                    None => format!(
                        "the input list of {} is not on this host; ours: {}",
                        want.short12(),
                        inputs
                            .iter()
                            .map(|i| format!(
                                "{}={}",
                                i.name,
                                i.digest.chars().take(12).collect::<String>()
                            ))
                            .collect::<Vec<_>>()
                            .join(" ")
                    ),
                };
                return Err(other(format!(
                    "build key mismatch for {}: computed {}, the task names {}; differing inputs: {diff}",
                    self.tf.spec.sha.short(),
                    key.short12(),
                    want.short12()
                )));
            }
        }
        let id = self.artifact_id(&key)?;
        let _held = match held {
            Some(h) => h,
            None => {
                let h = self.hold_artifact(&id)?;
                if self.made.is_none() {
                    if let Some(rc) = self.build_cached(&id)? {
                        return Ok(rc);
                    }
                }
                h
            }
        };
        let cfg = self.tf.cfg.clone();
        if !cfg.strict_marker.is_empty() && !tree.join(&cfg.strict_marker).is_file() {
            say(format!(
                "build FAILED: this commit has no {} (no strict image check): it cannot be built here",
                cfg.strict_marker
            ));
            return Ok(97);
        }
        if let Some(like) = self.tf.spec.env.get(fleet_proto::ENV_PLACE_LIKE).cloned() {
            self.place_like(&tree, &like)?;
        }
        // Release only: the script has no other mode and gets no flag for one.
        let mut cmd = self.wrapped("build", tree.join(&cfg.build_script).as_os_str());
        cmd.arg("--arch")
            .arg(arch)
            .args(&bc.build_args)
            .current_dir(&tree);
        self.child_env(&mut cmd, &self.run_id("-build"));
        cmd.envs(&bc.env)
            .env("BUILD_JOBS", cfg.build_jobs.to_string())
            .env("LEANDROS_IMAGE_STRICT", "1");
        let short: String = self.tf.spec.sha.as_str().chars().take(10).collect();
        let tag = if bc.kernel_tag.is_empty() {
            short
        } else {
            let tag = bc.kernel_tag.replace("{sha}", &short);
            cmd.env("LEANDROS_KERNEL_TAG", &tag);
            tag
        };
        say(format!(
            "build: {} --arch {arch} {}",
            cfg.build_script,
            bc.build_args.join(" ")
        ));
        let t0 = Instant::now();
        let piped = spawn_piped(cmd)
            .map_err(|e| other(format!("cannot start the build script: {}", e.kind())))?;
        let mut compile_error = false;
        // rustc rejected the code itself. A crate that cannot be found
        // (E0463) is as well a toolchain that lacks something.
        let mut refused = false;
        let mut enospc = false;
        let mut crates = 0u32;
        let (rc, _) = piped.run(
            None,
            |l| {
                if l.starts_with("error: could not compile")
                    || l.starts_with("error: ")
                    || (l.starts_with("error[E") && l.contains("]: "))
                {
                    compile_error = true;
                }
                refused |= l.starts_with("error[E") && !l.starts_with("error[E0463]");
                if l.contains("No space left on device") {
                    enospc = true;
                }
                crates += u32::from(l.trim_start().starts_with("Compiling "));
            },
            || None,
        );
        let mut how = format!("{}, {crates} crates compiled", self.start);
        if refused {
            // The commit's own fault: no other machine need try.
            how += ", compile error";
        }
        say(how.as_str());
        self.report.how = Some(how);
        say(format!("build rc={rc} {}s", t0.elapsed().as_secs()));
        if rc == RC_INFRA && !cfg.wrapper.is_empty() {
            return Err(other(
                "the host's build wrapper could not prepare the worktree (see the task log)",
            ));
        }
        if rc != 0 || compile_error {
            if enospc {
                return Err((
                    InfraCause::Enospc,
                    "no space left on device during the build".into(),
                ));
            }
            if rc == 0 {
                say("build FAILED: the script returned 0 but its log has compile errors");
                return Ok(96);
            }
            say("build FAILED");
            return Ok(rc);
        }
        // The strict image check: every file of the image set is there.
        let mut rels: Vec<String> = Vec::new();
        for pat in &bc.artifact_files {
            let (rel, optional) = subst(pat, arch);
            crate::cache::safe_rel(&rel).map_err(other)?;
            match std::fs::metadata(tree.join(&rel)) {
                Ok(m) if m.is_file() && m.len() > 0 => rels.push(rel),
                _ if optional => {}
                _ => {
                    say(format!(
                        "build FAILED: strict image check: {rel} is missing or empty"
                    ));
                    return Ok(96);
                }
            }
        }
        if self.tf.spec.board.is_none() {
            for pat in &cfg.built_tree_files {
                let (rel, _) = subst(pat, arch);
                crate::cache::safe_rel(&rel).map_err(other)?;
                if !std::fs::metadata(tree.join(&rel))
                    .map(|m| m.is_file() && m.len() > 0)
                    .unwrap_or(false)
                {
                    say(format!(
                        "build FAILED: built-tree file {rel} is missing or empty"
                    ));
                    return Ok(96);
                }
                if !rels.contains(&rel) {
                    rels.push(rel);
                }
            }
        }
        for pat in &bc.strict_files {
            let (rel, _) = subst(pat, arch);
            if !std::fs::metadata(tree.join(&rel))
                .map(|m| m.is_file() && m.len() > 0)
                .unwrap_or(false)
            {
                say(format!(
                    "build FAILED: strict image check: {rel} is missing or empty"
                ));
                return Ok(96);
            }
            if !rels.contains(&rel) {
                rels.push(rel);
            }
        }
        let mut kernel_tag = None;
        if !bc.kernel_file.is_empty() {
            let (rel, _) = subst(&bc.kernel_file, arch);
            let data = std::fs::read(tree.join(&rel)).map_err(|e| io_fail("kernel", e))?;
            if !contains(&data, tag.as_bytes()) {
                say(format!("build FAILED: {rel} does not carry the tag {tag}: not the kernel of this commit"));
                return Ok(96);
            }
            kernel_tag = Some(tag);
        }
        if self.tf.spec.board.is_some() {
            if let Some(why) = self.board_image(&tree, &bc)? {
                say(format!("build FAILED: image check: {why}"));
                return Ok(96);
            }
        }
        if self.made.is_some() {
            self.made = Some(self.made_files(&tree, &rels)?);
            return Ok(0);
        }
        // Into the cache: files, sha256 of what was stored, `.complete` last.
        let staged = self.cache.stage(&self.guard, &id).map_err(cache_fail)?;
        let time = |rel: &String| std::fs::metadata(tree.join(rel)).and_then(|m| m.modified());
        let times: std::io::Result<Vec<SystemTime>> = rels.iter().map(time).collect();
        let written = places(&times.map_err(|e| io_fail("store artifact", e))?);
        let mut recs = Vec::new();
        for (rel, place) in rels.iter().zip(written) {
            let to = staged.join("files").join(rel);
            copy_file(&tree.join(rel), &to).map_err(|e| io_fail("store artifact", e))?;
            // One read for the sha256 and for the index the upload offers.
            let h = fleet_delta::hash_file(&to).map_err(|e| io_fail("store artifact", e))?;
            fleet_delta::save_index(&staged.join("index").join(rel), &h.index)
                .map_err(|e| io_fail("store artifact", e))?;
            recs.push(ArtifactFile {
                path: rel.clone(),
                size: h.len,
                sha256: h.sha256,
                written: Some(place),
            });
        }
        let rec = ArtifactRecord {
            key: key.clone(),
            arch: self.tf.spec.requirements.arch,
            board: self.tf.spec.board.clone(),
            kind: ArtifactKind::ImageSet,
            built_on: MachineId::new(self.tf.machine.clone()),
            files: recs,
            kernel_tag,
        };
        self.cache
            .commit(&self.guard, &id, &staged, &rec)
            .map_err(cache_fail)?;
        say(format!("build: stored {id} ({} files)", rec.files.len()));
        if self.tf.spec.env.contains_key(fleet_proto::ENV_PLACE_LIKE) {
            // Nobody's tree: no build may start from it.
            self.place = None;
        }
        if let Some(p) = self.place.take() {
            // Before the upload: the next build need not wait for that.
            let main = self.tf.spec.env.contains_key("FLEET_MAIN");
            if self.from_nothing {
                // The same commit failed in a copy of the base.
                let _ = p.drop_base();
            }
            match p.keep(self.tf.spec.sha.as_str(), main) {
                Ok(true) => say("the next builds start from this tree"),
                Ok(false) => say("the next builds start from main's tree"),
                Err(e) => say(format!("note: the tree is not kept: {e}")),
            }
        }
        let r = self.built(&id, rec);
        if let Err(e) = self
            .cache
            .evict(&self.guard, std::slice::from_ref(&key), None)
        {
            say(format!("note: cache not collected: {e}"));
        }
        self.room_for_a_speed_test(&id)?;
        r
    }

    fn room_for_a_speed_test(&self, id: &ArtifactId) -> Result<(), Fail> {
        match self.tf.spec.env.contains_key(fleet_proto::ENV_PERF_SIDE) {
            true => self.cache.room_for_kept(id).map_err(other),
            false => Ok(()),
        }
    }

    fn built(&mut self, id: &ArtifactId, rec: ArtifactRecord) -> Result<i32, Fail> {
        if self.tf.spec.upload {
            let store = self.store()?;
            when_there_is_room(|| {
                store::upload_with(
                    store.as_ref(),
                    id,
                    &self.cache.files_dir(id),
                    Some(&self.cache.index_dir(id)),
                    &rec,
                    &mut |l| say(l),
                )
            })
            .map_err(|e| store_fail("upload", e))?;
            drop(store);
        }
        self.report.artifact = Some(rec);
        Ok(0)
    }

    // ---- fetch

    fn fetch(&mut self) -> Result<i32, Fail> {
        if !self.tf.receives_images {
            // Policy 4.3: only machines set to receive images do. Anywhere else this
            // task is a scheduler error, not something to work around.
            return Err((
                InfraCause::PathRefused,
                "image-policy: this host does not receive images (policy 4.3); it tests what it built itself".into(),
            ));
        }
        let key = self
            .tf
            .spec
            .key
            .clone()
            .ok_or_else(|| other("fetch-artifact without a build key"))?;
        let id = ArtifactId::new(
            &key,
            self.tf.spec.requirements.arch,
            self.tf.spec.board.as_deref(),
        )
        .map_err(other)?;
        let _pin = self.cache.pin(&self.guard, &id).map_err(cache_fail)?;
        let _serial = self
            .cache
            .lock_artifact(&self.guard, &id)
            .map_err(cache_fail)?;
        if let Some(rec) = self.cache.lookup(&id) {
            if self.cache.verify_and_index(&self.guard, &id, &rec).is_ok() {
                say(format!("fetch: {id} is already here"));
                self.report.artifact = Some(rec);
                return Ok(0);
            }
            say("the cached artifact fails its integrity check: fetching again");
            self.cache.discard(&self.guard, &id).map_err(cache_fail)?;
        }
        let partial = self.cache.partial(&self.guard, &id).map_err(cache_fail)?;
        let rec = {
            let store = self.store()?;
            // Pinned until the download is done.
            let bases = self.cache.bases(&self.guard, &id).map_err(cache_fail)?;
            store::download_with(store.as_ref(), &id, &partial, Some(&bases), &mut |l| say(l))
                .map_err(|e| store_fail("fetch", e))?
        };
        self.cache
            .commit(&self.guard, &id, &partial, &rec)
            .map_err(cache_fail)?;
        say(format!(
            "fetch: stored {id} ({} files, built on {})",
            rec.files.len(),
            rec.built_on
        ));
        self.report.artifact = Some(rec);
        if let Err(e) = self
            .cache
            .evict(&self.guard, std::slice::from_ref(&key), None)
        {
            say(format!("note: cache not collected: {e}"));
        }
        self.room_for_a_speed_test(&id)?;
        Ok(0)
    }

    // ---- manifest

    fn manifest(&mut self) -> Result<i32, Fail> {
        let key = self
            .tf
            .spec
            .key
            .clone()
            .ok_or_else(|| other("manifest task without a build key"))?;
        let id = ArtifactId::new(
            &key,
            self.tf.spec.requirements.arch,
            self.tf.spec.board.as_deref(),
        )
        .map_err(other)?;
        let _pin = self.cache.pin(&self.guard, &id).map_err(cache_fail)?;
        let rec = self
            .cache
            .lookup(&id)
            .ok_or_else(|| other(format!("no artifact {id} on this host")))?;
        self.cache
            .verify_and_index(&self.guard, &id, &rec)
            .map_err(cache_fail)?;
        let strict = self.board_cfg()?.strict_files;
        let names: Vec<String> = strict.iter().map(|p| subst(p, self.arch()).0).collect();
        let files: Vec<ArtifactFile> = rec
            .files
            .iter()
            .filter(|f| names.contains(&f.path))
            .cloned()
            .collect();
        if files.is_empty() {
            return Err(other("the artifact holds no image manifest file"));
        }
        // Only the manifest leaves the host, never the images (design 8.3).
        let man = ArtifactRecord {
            kind: ArtifactKind::Manifest,
            files,
            ..rec
        };
        let store = self.store()?;
        let no_record = SkipRecord(store.as_ref());
        store::upload(
            &no_record,
            &id,
            &self.cache.files_dir(&id),
            &man,
            &mut |l| say(l),
        )
        .map_err(|e| store_fail("upload", e))?;
        drop(store);
        self.report.artifact = Some(man);
        Ok(0)
    }

    // ---- tests

    fn test(&mut self) -> Result<i32, Fail> {
        let arch = self.arch();
        let key = self
            .tf
            .spec
            .key
            .clone()
            .ok_or_else(|| other("test task without a build key"))?;
        if self.tf.spec.commands.is_empty() {
            return Err(other(
                "test task with an empty command list: nothing would be tested",
            ));
        }
        // A QEMU test never gets a board image (design 8.2).
        if let Some(b) = &self.tf.spec.board {
            return Err((
                InfraCause::ImageMismatch,
                format!("a {b} board artifact cannot be booted by a QEMU test"),
            ));
        }
        let id = ArtifactId::new(&key, self.tf.spec.requirements.arch, None).map_err(other)?;
        let _pin = self.cache.pin(&self.guard, &id).map_err(cache_fail)?;
        let Some(rec) = self.cache.lookup(&id) else {
            let pi = self
                .cache
                .root()
                .join(arch)
                .read_dir()
                .ok()
                .into_iter()
                .flatten()
                .flatten()
                .any(|b| {
                    b.file_name() != "-" && b.path().join(key.as_str()).join(".complete").is_file()
                });
            return Err(if pi {
                (
                    InfraCause::ImageMismatch,
                    format!(
                        "only a board artifact of {} is on this host; a QEMU test cannot use it",
                        key.short12()
                    ),
                )
            } else {
                // The server believes it is here: this cause makes it forget
                // that and build or send the images again.
                (
                    InfraCause::ImageMismatch,
                    format!(
                        "no artifact {id} on this host: {}",
                        fleet_proto::IMAGES_GONE
                    ),
                )
            });
        };
        if rec.board.is_some() {
            return Err((
                InfraCause::ImageMismatch,
                "the artifact record names a board: a QEMU test cannot use it".into(),
            ));
        }
        // Every image file, before anything boots.
        self.cache
            .verify_and_index(&self.guard, &id, &rec)
            .map_err(cache_fail)?;
        // A command that builds a variant of the tree reads the built tree:
        // without those files it would fail as if the commit were broken.
        if self.tf.spec.commands.iter().any(|c| c.needs_cargo) {
            let lacks = self.missing_tree_files(&rec);
            if !lacks.is_empty() {
                return Err(other(format!(
                    "the artifact {id} lacks the built-tree file(s) {}: it must be built again on this host before these commands run",
                    lacks.join(", ")
                )));
            }
        }
        if let Some(tag) = &rec.kernel_tag {
            let (krel, _) = subst(&self.tf.cfg.kernel_file, arch);
            if !krel.is_empty() && rec.files.iter().any(|f| f.path == krel) {
                let data = std::fs::read(self.cache.files_dir(&id).join(&krel))
                    .map_err(|e| io_fail("kernel", e))?;
                if !contains(&data, tag.as_bytes()) {
                    return Err((
                        InfraCause::ImageMismatch,
                        format!("the artifact's kernel does not carry its tag {tag}"),
                    ));
                }
            }
        }
        say(format!(
            "artifact {id} verified ({} files, built on {})",
            rec.files.len(),
            rec.built_on
        ));
        let tree = self.checkout()?;
        for f in &rec.files {
            let to = self
                .guard
                .check_write(&tree.join(&f.path))
                .map_err(|e| (InfraCause::PathRefused, e.to_string()))?;
            // A private copy: a boot writes to its disk image.
            copy_file(&self.cache.files_dir(&id).join(&f.path), &to)
                .map_err(|e| io_fail("image copy", e))?;
        }
        restore_order(&tree, &rec.files).map_err(|e| io_fail("image times", e))?;

        // Boot groups in the order of the task; inside a group the scripts
        // that boot their own VM run apart from the shared boot.
        let mut runs: Vec<Vec<PlannedCommand>> = Vec::new();
        let mut index: BTreeMap<(String, bool), usize> = BTreeMap::new();
        for c in &self.tf.spec.commands {
            let k = (c.boot_group.clone(), c.self_boots);
            let i = *index.entry(k).or_insert_with(|| {
                runs.push(Vec::new());
                runs.len() - 1
            });
            runs[i].push(c.clone());
        }
        let banner = match &self.tf.cfg.kernel_banner_regex {
            Some(r) => {
                Some(regex::Regex::new(r).map_err(|e| other(format!("kernel_banner_regex: {e}")))?)
            }
            None => None,
        };
        let mut worst = 0;
        let total = runs.len();
        for (n, cmds) in runs.into_iter().enumerate() {
            let rc = self.harness_run(
                &tree,
                n,
                total,
                &cmds,
                banner.as_ref(),
                rec.kernel_tag.as_deref(),
            )?;
            match rc {
                HarnessEnd::Done(rc) => worst = worst.max(i32::from(rc != 0)),
                // A command ran into its time limit: the rest of the shard
                // stays unreported and is planned again by the server.
                HarnessEnd::Stopped => return Ok(1),
            }
        }
        Ok(worst)
    }

    fn harness_run(
        &mut self,
        tree: &Path,
        n: usize,
        total: usize,
        cmds: &[PlannedCommand],
        banner: Option<&regex::Regex>,
        kernel_tag: Option<&str>,
    ) -> Result<HarnessEnd, Fail> {
        let mut suites: Vec<String> = Vec::new();
        for c in cmds {
            if !suites.contains(&c.suite) {
                suites.push(c.suite.clone());
            }
        }
        let only = self.tf.workspace.join(format!("only-{n}.txt"));
        let mut text = String::new();
        for c in cmds {
            if c.name.contains('\n') {
                return Err(other("a command name contains a newline"));
            }
            text.push_str(&c.name);
            text.push('\n');
        }
        std::fs::write(&only, text).map_err(|e| io_fail("command list", e))?;
        let mut args: Vec<String> = Vec::new();
        for s in &suites {
            args.push("--suite".into());
            args.push(s.clone());
        }
        args.push("--only".into());
        args.push(only.to_string_lossy().into_owned());
        if let Some(c) = self.tf.spec.env.get(ENV_CMDLINE).filter(|c| !c.is_empty()) {
            args.push("--cmdline".into());
            args.push(c.clone());
        }
        // What the harness will really run at this sha, and in which order.
        let order = self.list(tree, &args)?;
        let pending: Vec<String> = order
            .iter()
            .filter(|o| cmds.iter().any(|c| &c.name == *o))
            .cloned()
            .collect();
        for c in cmds {
            if !pending.contains(&c.name) {
                // Never silently dropped: reported as not run.
                emit(&format!(
                    "=== {}: RC=? [not-run, 0.0s] fails=? not a command of suite {} at this commit",
                    c.name, c.suite
                ));
            }
        }
        if pending.is_empty() {
            return Ok(HarnessEnd::Done(1));
        }
        let tag = self.run_id(&format!("-g{n}"));
        let mut cmd = reaped(self.harness_cmd(tree, &tag, &args, true));
        self.child_env(&mut cmd, &tag);
        say(format!(
            "boot group {}/{total} ({}): {} command(s){}",
            n + 1,
            cmds[0].boot_group,
            pending.len(),
            if cmds[0].self_boots {
                ", each boots its own VM"
            } else {
                ""
            }
        ));
        let t0 = Instant::now();
        let _stalls = crate::stall::Watcher::start(
            &self.tf.workspace,
            Duration::from_secs(self.tf.cfg.host_stall_s),
            say,
        );
        let piped = match spawn_piped(cmd) {
            Ok(p) => p,
            Err(e) => {
                return Err((
                    InfraCause::HarnessCrash,
                    format!(
                        "cannot start the harness ({}): {}",
                        self.tf.cfg.harness_interpreter,
                        e.kind()
                    ),
                ))
            }
        };
        let limits = &self.tf.spec.command_timeouts;
        let fallback = self.tf.spec.timeout_s;
        let boot = self.tf.cfg.boot_timeout_s;
        // Shared between the two closures of the run.
        let state = std::cell::RefCell::new((
            LedgerParser::default(),
            pending.clone(),
            Instant::now(),
            false,
        ));
        let out_dir = self.tf.workspace.join("logs").join(format!("tests-{tag}"));
        let report_file = self.tf.report.as_path();
        let at = |command: Option<&String>| {
            let now = command.map(|c| ledger::Current {
                command: c.clone(),
                since: crate::now_ts(),
                limit_s: fallback,
            });
            ledger::Current::save(now.as_ref(), report_file);
        };
        at(pending.first());
        let (rc, stopped) = piped.run(
            Some(HostRows::new(out_dir.join("logs"))),
            |l| {
                let mut s = state.borrow_mut();
                if let Some(row) = s.0.feed(l) {
                    // One run: the harness runs a repeated command again.
                    if let Some(i) = s.1.iter().position(|p| p == &row.name) {
                        s.1.remove(i);
                    }
                    at(s.1.first());
                    s.2 = Instant::now();
                }
                if let (Some(re), Some(tag)) = (banner, kernel_tag) {
                    if let Some(c) = re.captures(l) {
                        if c.get(1).map(|m| m.as_str() != tag).unwrap_or(false) {
                            s.3 = true;
                        }
                    }
                }
            },
            || {
                let s = state.borrow();
                let current = s.1.first()?;
                let limit = limits
                    .get(current)
                    .copied()
                    .unwrap_or(fallback)
                    .saturating_add(boot);
                (s.2.elapsed().as_secs() > limit).then(|| format!("{current}\t{limit}"))
            },
        );
        let (parser, pending, since, mut wrong_kernel) = state.into_inner();
        if let Some(why) = &stopped {
            let (name, limit) = why.split_once('\t').unwrap_or((why, "?"));
            emit(&format!(
                "=== {name}: RC=? [timeout, {:.1}s] fails=? {}{limit}s",
                since.elapsed().as_secs_f64(),
                ledger::STOPPED_AFTER,
            ));
        }
        emit(&format!("runtests rc={rc} {}s", t0.elapsed().as_secs()));
        self.report.invocations += 1;

        // The serial log, where the harness keeps one: the booted kernel
        // must be the artifact's.
        if let (Some(re), Some(tag)) = (banner, kernel_tag) {
            let log = self
                .tf
                .workspace
                .join("logs")
                .join(format!(
                    "tests-{tag_dir}",
                    tag_dir = self.run_id(&format!("-g{n}"))
                ))
                .join("serial.log");
            if let Ok(m) = std::fs::metadata(&log) {
                if m.len() < 64 << 20 {
                    if let Ok(data) = std::fs::read(&log) {
                        for l in String::from_utf8_lossy(&data).lines() {
                            if let Some(c) = re.captures(l) {
                                if c.get(1).map(|m| m.as_str() != tag).unwrap_or(false) {
                                    wrong_kernel = true;
                                }
                            }
                        }
                    }
                }
            }
        }
        if wrong_kernel {
            return Err((
                InfraCause::ImageMismatch,
                "the booted guest's kernel is not the artifact's kernel".into(),
            ));
        }
        if stopped.is_some() {
            return Ok(HarnessEnd::Stopped);
        }
        let planned_rows: Vec<&ledger::Row> = parser
            .rows
            .iter()
            .filter(|r| cmds.iter().any(|c| c.name == r.name))
            .collect();
        let end = RunEnd {
            rc: Some(rc),
            planned_rows: planned_rows.len(),
            any_bad_row: planned_rows
                .iter()
                .any(|r| !matches!(r.status, CommandStatus::Ok | CommandStatus::Skip)),
        };
        if let Some((cause, detail)) = ledger::classify(&parser, &end) {
            return Err((cause, format!("boot group {} of {total}: {detail}", n + 1)));
        }
        if parser.footers > 0 && parser.boots != 1 {
            return Err((
                InfraCause::HarnessCrash,
                format!(
                    "boot group {} of {total}: boot count inconsistent: the harness reported {} boot(s) for one run",
                    n + 1,
                    parser.boots
                ),
            ));
        }
        // The harness says FAIL but no row does (a failure outside any
        // command): the ledger must not read as a pass.
        let any_fail_row = parser
            .rows
            .iter()
            .any(|r| !matches!(r.status, CommandStatus::Ok | CommandStatus::Skip));
        if (parser.overall_fail || rc != 0) && !any_fail_row && pending.is_empty() {
            emit(&format!(
                "=== fleet:overall[{}]: RC={rc} [fail, 0.0s] fails=1 the harness reported FAIL with every command ok",
                cmds[0].boot_group
            ));
        }
        Ok(HarnessEnd::Done(rc))
    }
}

/// What the harness says about its commands.
#[derive(Default, serde::Deserialize)]
struct HarnessMarks {
    /// Host scripts for one architecture only.
    arch_only: BTreeMap<String, String>,
    /// Commands of which one failed attempt is the verdict.
    no_retry: BTreeSet<String>,
    /// Declared time limits in seconds, by command.
    limits: BTreeMap<String, u64>,
    /// What it has, but in a form that is not understood.
    notes: Vec<String>,
}

/// Before the answer of [`MARKS_PY`], in case the harness prints something
/// while it is loaded.
const MARKS_MARK: &str = "FLEET-MARKS ";

/// Loads the harness as a module and prints its `HOST_ARCH_ONLY` and which
/// of the commands on stdin its `NO_RETRY` matches. The pattern is matched
/// here because it is Python's. A commit without one retries everything.
/// The time limits are looked up as the harness does it: `HOST_TIMEOUTS` by
/// the script of a host command, `GUEST_TIMEOUTS` by a part of a guest one.
const MARKS_PY: &str = r#"
import importlib.util, json, math, os, re, sys
names = json.load(sys.stdin)
path = os.path.abspath(sys.argv[1])
sys.argv = [path]
sys.path.insert(0, os.path.dirname(path))
spec = importlib.util.spec_from_file_location("runtests", path)
mod = importlib.util.module_from_spec(spec)
sys.modules["runtests"] = mod
spec.loader.exec_module(mod)
notes, arch_only, no_retry = [], {}, []
try:
    arch_only = {str(k): str(v) for k, v in dict(mod.HOST_ARCH_ONLY).items()}
except Exception as e:
    notes.append("the harness did not say which scripts are for one architecture only (%s)" % e)
pattern = getattr(mod, "NO_RETRY", None)
try:
    no_retry = [n for n in names if pattern is not None and re.search(pattern, n)]
except Exception as e:
    notes.append("NO_RETRY of the harness is not understood (%s): every command is retried" % e)
limits = {}
def declare(name, seconds):
    if seconds > 0:
        limits[name] = max(limits.get(name, 0), math.ceil(seconds))
try:
    for script, t in dict(getattr(mod, "HOST_TIMEOUTS", {})).items():
        for n in names:
            if n.split()[:1] == ["host:" + script]:
                declare(n, t)
except Exception as e:
    notes.append("HOST_TIMEOUTS of the harness is not understood (%s): limits come from estimates" % e)
try:
    for part, t in dict(getattr(mod, "GUEST_TIMEOUTS", {})).items():
        for n in names:
            if part in n and not n.startswith("host:"):
                declare(n, t)
except Exception as e:
    notes.append("GUEST_TIMEOUTS of the harness is not understood (%s): limits come from estimates" % e)
print("FLEET-MARKS " + json.dumps({"arch_only": arch_only, "no_retry": no_retry, "limits": limits, "notes": notes}))
"#;

enum HarnessEnd {
    Done(i32),
    Stopped,
}

/// A borrowed store as a boxed one.
struct Borrowed<'a>(&'a dyn ArtifactStore);
impl ArtifactStore for Borrowed<'_> {
    fn stored_len(&self, id: &ArtifactId, path: &str) -> Result<Option<u64>, StoreError> {
        self.0.stored_len(id, path)
    }
    fn put_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        total: u64,
        body: &mut dyn std::io::Read,
    ) -> Result<(), StoreError> {
        self.0.put_range(id, path, offset, total, body)
    }
    fn get_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        self.0.get_range(id, path, offset, out)
    }
    fn put_record(&self, id: &ArtifactId, rec: &ArtifactRecord) -> Result<(), StoreError> {
        self.0.put_record(id, rec)
    }
    fn get_record(&self, id: &ArtifactId) -> Result<Option<ArtifactRecord>, StoreError> {
        self.0.get_record(id)
    }
    fn get_index(&self, id: &ArtifactId, path: &str) -> Result<Vec<u8>, StoreError> {
        self.0.get_index(id, path)
    }
    fn get_blocks(
        &self,
        id: &ArtifactId,
        path: &str,
        ranges: &[fleet_delta::Range],
        size: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        self.0.get_blocks(id, path, ranges, size, out)
    }
    fn offer(
        &self,
        id: &ArtifactId,
        path: &str,
        index: &[u8],
    ) -> Result<fleet_delta::Offer, StoreError> {
        self.0.offer(id, path, index)
    }
    fn put_delta(
        &self,
        id: &ArtifactId,
        path: &str,
        body: &mut dyn std::io::Read,
        len: u64,
    ) -> Result<fleet_delta::Stats, StoreError> {
        self.0.put_delta(id, path, body, len)
    }
}

/// A manifest upload sends files only: the image set's record on the
/// server stays what the builder put there.
struct SkipRecord<'a>(&'a dyn ArtifactStore);
impl ArtifactStore for SkipRecord<'_> {
    fn stored_len(&self, id: &ArtifactId, path: &str) -> Result<Option<u64>, StoreError> {
        self.0.stored_len(id, path)
    }
    fn put_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        total: u64,
        body: &mut dyn std::io::Read,
    ) -> Result<(), StoreError> {
        self.0.put_range(id, path, offset, total, body)
    }
    fn get_range(
        &self,
        id: &ArtifactId,
        path: &str,
        offset: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        self.0.get_range(id, path, offset, out)
    }
    fn put_record(&self, _id: &ArtifactId, _rec: &ArtifactRecord) -> Result<(), StoreError> {
        Ok(())
    }
    fn get_record(&self, id: &ArtifactId) -> Result<Option<ArtifactRecord>, StoreError> {
        self.0.get_record(id)
    }
    fn get_index(&self, id: &ArtifactId, path: &str) -> Result<Vec<u8>, StoreError> {
        self.0.get_index(id, path)
    }
    fn get_blocks(
        &self,
        id: &ArtifactId,
        path: &str,
        ranges: &[fleet_delta::Range],
        size: u64,
        out: &mut dyn Write,
    ) -> Result<u64, StoreError> {
        self.0.get_blocks(id, path, ranges, size, out)
    }
    fn offer(
        &self,
        id: &ArtifactId,
        path: &str,
        index: &[u8],
    ) -> Result<fleet_delta::Offer, StoreError> {
        self.0.offer(id, path, index)
    }
    fn put_delta(
        &self,
        id: &ArtifactId,
        path: &str,
        body: &mut dyn std::io::Read,
        len: u64,
    ) -> Result<fleet_delta::Stats, StoreError> {
        self.0.put_delta(id, path, body, len)
    }
}

/// Runs the task described by `task_file` and returns the exit status of
/// the runner process. `store` replaces the HTTP store (tests).
pub fn run_with_store(task_file: &Path, store: Option<Box<dyn ArtifactStore>>) -> i32 {
    let tf: TaskFile = match std::fs::read(task_file)
        .map_err(|e| e.to_string())
        .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))
    {
        Ok(tf) => tf,
        Err(e) => {
            say(format!("cannot read the task file: {e}"));
            return RC_INFRA;
        }
    };
    let report_file = tf.report.clone();
    let kind = tf.spec.kind;
    let mut r = Runner::new(tf, store);
    say(format!(
        "{kind:?} task {} attempt {} at {} for {}",
        r.tf.spec.id,
        r.tf.spec.attempt,
        r.tf.spec.sha.short(),
        r.arch()
    ));
    let out = match kind {
        TaskKind::Plan => r.plan(),
        TaskKind::Build => r.build(),
        TaskKind::FetchArtifact => r.fetch(),
        TaskKind::Manifest => r.manifest(),
        TaskKind::Check => r.check(),
        TaskKind::PerfRun => r.measure(),
        TaskKind::TestShard | TaskKind::HostTest => r.test(),
        other_ => Err(other(format!("{other_:?} tasks need an argv"))),
    };
    let rc = match out {
        Ok(rc) => rc,
        Err((cause, detail)) => {
            say(format!("infra failure ({cause:?}): {detail}"));
            r.report.infra = Some((cause, detail));
            RC_INFRA
        }
    };
    if let Err(e) = r.report.save(&report_file) {
        say(format!("cannot write the report: {e}"));
        return RC_INFRA;
    }
    rc
}

/// The `run-task` mode of the worker binary.
pub fn run(task_file: &Path) -> i32 {
    run_with_store(task_file, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_test_that_compiles_is_recognised_from_its_script() {
        let t = tempfile::tempdir().unwrap();
        let has = |text: &str| {
            std::fs::write(t.path().join("x.py"), text).unwrap();
            compiles(t.path(), "host:x.py --fast")
        };
        assert!(has(
            "r = subprocess.run([\"./scripts/build-all.sh\", \"--arch\", arch], cwd=VAR)\n"
        ));
        assert!(has("cargo = ['cargo', 'test', '--release']\n"));
        assert!(has(
            "r = run([os.path.join(REPO, \"scripts/check-rpi5.sh\")])\n"
        ));
        // Prose, comments and hints are not builds.
        assert!(!has(
            "\"\"\"Needs a kernel from ./scripts/build-all.sh with KVM=y.\"\"\"\n"
        ));
        assert!(!has("# subprocess.run([\"cargo\", \"test\"])\n"));
        assert!(!has("print(\"run ./scripts/build-all.sh first\")\n"));
        assert!(!compiles(t.path(), "/bin/vfstest"));
        assert!(!compiles(t.path(), "host:../x.py"));
        assert!(!compiles(t.path(), "host:missing.py"));
    }

    #[test]
    fn patterns_and_tags() {
        assert_eq!(
            subst("a-{arch}.img", "x86_64"),
            ("a-x86_64.img".to_string(), false)
        );
        assert_eq!(
            subst("?t/{arch}/.config", "aarch64"),
            ("t/aarch64/.config".to_string(), true)
        );
        assert!(contains(b"xx0123456789yy", b"0123456789"));
        assert!(!contains(b"xx", b"0123456789"));
        assert!(!contains(b"xx", b""));
    }

    #[test]
    fn self_boot_follows_the_harness_rule() {
        let t = tempfile::tempdir().unwrap();
        std::fs::write(t.path().join("own.py"), "driver.cmd_start(arch)\n").unwrap();
        std::fs::write(t.path().join("shared.py"), "print('hi')\n").unwrap();
        assert!(self_boots(t.path(), "host:own.py --quick"));
        assert!(!self_boots(t.path(), "host:shared.py"));
        assert!(!self_boots(t.path(), "host:missing.py"));
        assert!(!self_boots(t.path(), "host:../own.py"));
        assert!(!self_boots(t.path(), "/bin/vfstest"));
    }

    #[test]
    fn config_defaults() {
        let cfg: RunnerConfig =
            toml::from_str("mirror = \"/m/leandros\"\nartifact_cache = \"/f/cache\"\nharness = \"tests/runtests.py\"\n").unwrap();
        assert_eq!(
            cfg,
            RunnerConfig::new("/m/leandros", "/f/cache", "tests/runtests.py")
        );
        assert_eq!(cfg.harness_interpreter, "python3");
        // A mask is checked here, and reaches the task runner as it is.
        let with = |mask: &str| {
            toml::from_str::<RunnerConfig>(&format!(
                "mirror = \"/m\"\nartifact_cache = \"/c\"\nharness = \"h\"\nwarm_check_mask = ['{mask}']\n"
            ))
        };
        let m = with(r"\x7fTAG\x01==\x02:[0-9a-f]{10}-([0-9]{8}T[0-9]{4}Z)\x00").unwrap();
        let sent = serde_json::to_string(&m).unwrap();
        assert_eq!(serde_json::from_str::<RunnerConfig>(&sent).unwrap(), m);
        assert!(with("no group").is_err());
        // There is no build-type setting to get wrong (policy 4.1).
        assert!(toml::from_str::<RunnerConfig>(
            "mirror = \"/m\"\nartifact_cache = \"/c\"\nbuild_type = \"debug\"\n"
        )
        .is_err());
    }

    #[test]
    fn only_argv_less_tasks_of_the_real_kinds_are_derived() {
        let spec = |kind, argv: &[&str]| TaskSpec {
            id: "j-1.t1".into(),
            job: "j-1".into(),
            kind,
            sha: "0123456789abcdef0123456789abcdef01234567".into(),
            requirements: fleet_proto::Requirements {
                arch: fleet_proto::Arch::X86_64,
                accel: vec![],
                cpus: 1,
                mem_mb: 1,
                disk_mb: 1,
                guests: 0,
                exclusive: Default::default(),
                image_policy: fleet_proto::ImagePolicy::NoImages,
                needs_cargo: false,
                pin: None,
            },
            depends_on: vec![],
            commands: vec![],
            argv: argv.iter().map(|s| s.to_string()).collect(),
            env: Default::default(),
            key: None,
            board: None,
            timeout_s: 1,
            command_timeouts: Default::default(),
            keep: false,
            keep_output: false,
            attempt: 1,
            upload: false,
            perf: None,
        };
        assert!(is_derived(&spec(TaskKind::Plan, &[])));
        assert!(is_derived(&spec(TaskKind::TestShard, &[])));
        assert!(!is_derived(&spec(TaskKind::Build, &["true"])));
        assert!(is_derived(&spec(TaskKind::PerfRun, &[])));
        assert!(!is_derived(&spec(TaskKind::DeviceStep, &[])));
    }
}
