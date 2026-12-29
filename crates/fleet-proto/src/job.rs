//! Jobs, tasks and the per-command ledger (design sections 6, 7.1, 8.4-8.6).

use crate::{Accel, Arch, BuildKey, JobId, MachineId, Sha, TaskId, Ts};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum JobKind {
    LaneRun,
    QueueBatch,
    Build,
    Perf,
    Device,
    CargoCheck,
    Soak,
}

/// Scheduling class, highest first (design 7.2.4):
/// queue legs > device jobs > lane runs > soak.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PriorityClass {
    Soak = 0,
    Lane = 1,
    Device = 2,
    Queue = 3,
}

impl JobKind {
    pub fn priority_class(self) -> PriorityClass {
        match self {
            JobKind::QueueBatch => PriorityClass::Queue,
            JobKind::Device | JobKind::Perf => PriorityClass::Device,
            JobKind::Soak => PriorityClass::Soak,
            JobKind::LaneRun | JobKind::Build | JobKind::CargoCheck => PriorityClass::Lane,
        }
    }
}

/// What a client asks for (`POST /jobs`). There is no build-type field:
/// builds are always release builds (policy 4.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobSpec {
    pub kind: JobKind,
    #[serde(rename = "ref")]
    pub sha: Sha,
    #[serde(default)]
    pub suites: Vec<String>,
    /// Empty means both architectures (policy 4.2).
    #[serde(default)]
    pub arches: Vec<Arch>,
    #[serde(default)]
    pub kcfg: Option<String>,
    #[serde(default)]
    pub board: Option<String>,
    #[serde(default)]
    pub cmdline: Option<String>,
    /// Run the tests on this machine only. A test it may not run, or a
    /// problem of the machine, ends the job as an infra error: the tests
    /// never move elsewhere.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<MachineId>,
    /// Compile checks to run by name (`rpi5`), each as a leg `<name>-check`.
    /// With the kind `cargo-check` they are the whole job.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checks: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Order within the priority class; higher runs first.
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub card_key: Option<String>,
    /// The lane the run is for. Without it the server looks for the lane
    /// branch the commit is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
    /// A lane run of every suite, on purpose.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub full: bool,
    /// Run every test, also those that passed for the same images before.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fresh: bool,
    /// Keep workspaces after the job (design 10.5).
    #[serde(default)]
    pub keep: bool,
    /// Bring the full output of every test to the server, also of those that
    /// passed. Nothing is taken over from other jobs then: it has no output.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep_output: bool,
    /// What a job of the kind `perf` measures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<crate::PerfSpec>,
}

impl JobSpec {
    /// The architectures the job covers: both unless the caller narrowed it.
    pub fn effective_arches(&self) -> Vec<Arch> {
        if self.arches.is_empty() {
            Arch::ALL.to_vec()
        } else {
            let mut a = self.arches.clone();
            a.sort();
            a.dedup();
            a
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum JobState {
    /// Not finished, and none of its tasks runs right now: also between two
    /// tasks of a job that has started.
    Queued,
    /// At least one of its tasks runs.
    Running,
    Finished,
    Cancelled,
}

impl JobState {
    pub fn as_str(self) -> &'static str {
        match self {
            JobState::Queued => "queued",
            JobState::Running => "running",
            JobState::Finished => "finished",
            JobState::Cancelled => "cancelled",
        }
    }
}

/// A job's verdict. Computed from the command ledger only (design 8.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Verdict {
    Pass,
    Fail,
    /// The infrastructure failed; says nothing about the commit (design 8.5).
    InfraError,
    Cancelled,
    /// A speed test whose machine was too noisy for an answer.
    Inconclusive,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: JobId,
    pub spec: JobSpec,
    pub state: JobState,
    pub verdict: Option<Verdict>,
    pub requested_by: String,
    pub created: Ts,
    pub started: Option<Ts>,
    pub finished: Option<Ts>,
    #[serde(default)]
    pub note: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskKind {
    Build,
    TestShard,
    HostTest,
    PerfRun,
    DeviceStep,
    FetchArtifact,
    Manifest,
    /// Runs first in every job, on a host with the source mirror: computes
    /// the build key (design 8.1) and the planned command set from
    /// `runtests --list` at the job's sha (design 8.4). Boots nothing.
    Plan,
    /// Runs one of the host's configured compile checks at the job's sha in
    /// a tree the host keeps warm. The environment names the check
    /// ([`ENV_CHECK`]). Offered only to workers that report it.
    Check,
}

/// Environment variable of a check task: the name of the check.
pub const ENV_CHECK: &str = "FLEET_CHECK";
/// Environment variable of check and board build tasks of a queue batch:
/// the commit the batch was merged onto.
pub const ENV_BASE: &str = "FLEET_BASE";

/// Environment variable of a build that is only a comparison: the commit is
/// built in a copy of an earlier tree and once more from nothing, and the
/// files of both images are compared. Nothing is stored.
pub const ENV_COMPARE: &str = "FLEET_BUILD_COMPARE";
/// The capability of a worker that builds in copies of earlier trees.
pub const WARM_CAPABILITY: &str = "warm-builds";

/// The capability of a worker with a `[runner.perf]` table.
pub const PERF_CAPABILITY: &str = "perf";
/// The capability of such a worker that boots each side of a speed test with
/// its own kernel command line. An older one would leave the options out and
/// measure something else.
pub const PERF_CMDLINE_CAPABILITY: &str = "perf-cmdline";
/// Environment variable of a build that is only for a speed test: its images
/// get a key of their own, made with this value (the builder's name).
pub const ENV_KEY_SALT: &str = "FLEET_KEY_SALT";
/// The capability of a worker that can build a placement control
/// (`placement_script`).
pub const PLACE_CAPABILITY: &str = "placement-control";
/// Environment variable of the build of a placement control: the base's code,
/// linked at the addresses of the commit's kernel. The value names the commit,
/// the key of its images and the key of the base's, with spaces between.
pub const ENV_PLACE_LIKE: &str = "FLEET_PLACE_LIKE";
/// In the detail of such a build that cannot be made: trying again is no use.
pub const NO_CONTROL: &str = "no placement control";
/// Environment variable of the plans, builds and transfers of a speed test:
/// which side they are for, `base` or `commit`.
pub const ENV_PERF_SIDE: &str = "FLEET_PERF_SIDE";
/// Environment variable of a plan: the scripts to run in the tree before
/// anything is built, separated by spaces.
pub const ENV_QUICK_CHECKS: &str = "FLEET_QUICK_CHECKS";
/// Environment variable of a queue batch's plan: the commits of its lanes,
/// separated by spaces.
pub const ENV_LANES: &str = "FLEET_LANES";
/// Environment variable of a plan that lists the commands of every suite the
/// harness has. Its result is no plan to run.
pub const ENV_LIST_SUITES: &str = "FLEET_LIST_SUITES";
/// Environment variable of a plan that only has to tell the build key.
pub const ENV_KEY_ONLY: &str = "FLEET_KEY_ONLY";

/// The capability a worker reports for a configured check.
pub fn check_capability(name: &str) -> String {
    format!("check:{name}")
}

/// The capability a worker reports for a board it can build images for.
pub fn board_capability(board: &str) -> String {
    format!("board:{board}")
}

/// Exclusive resources a task needs (design 7.1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Exclusive {
    #[default]
    None,
    /// Perf: the host runs nothing else.
    Quiet,
    /// Owns a device boot cycle.
    Device,
}

/// Where a task's images come from (policy 4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ImagePolicy {
    /// The host tests only images it built itself.
    BuildHere,
    /// The host may be sent images. Only honoured where the machine policy
    /// has `receives_images`.
    MayReceive,
    /// The task uses no images (cargo check, manifest compare).
    NoImages,
}

/// What a task needs from a host (design 7.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Requirements {
    pub arch: Arch,
    /// Acceptable acceleration, best first. Empty means the task runs no guest.
    #[serde(default)]
    pub accel: Vec<Accel>,
    pub cpus: u32,
    pub mem_mb: u64,
    pub disk_mb: u64,
    /// Guests the task boots at once.
    #[serde(default)]
    pub guests: u32,
    #[serde(default)]
    pub exclusive: Exclusive,
    pub image_policy: ImagePolicy,
    #[serde(default)]
    pub needs_cargo: bool,
    /// Pin to one machine (perf and device jobs name their host).
    #[serde(default)]
    pub pin: Option<MachineId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskState {
    /// Waiting for dependencies.
    Blocked,
    /// Ready and waiting for a host; re-placed on every tick (design 7.2.5).
    Queued,
    /// Offered to a worker under a lease, not started yet.
    Leased,
    Running,
    Done,
    Cancelled,
}

/// One exact runtests command (or host test) and how it must be booted.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PlannedCommand {
    /// The exact command name from `runtests --list` (or `host:<script>.py`).
    pub name: String,
    pub suite: String,
    /// Commands with the same boot group share one guest boot (design 7.3).
    pub boot_group: String,
    /// The test starts its own VM. Declared, never guessed (design 7.3).
    #[serde(default)]
    pub self_boots: bool,
    #[serde(default)]
    pub needs_cargo: bool,
    /// Why the command does not apply to the leg's architecture, known when
    /// the job was planned. Such a command stays in the plan and the ledger,
    /// is sent to no machine and counts neither as passed nor as failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_applicable: Option<String>,
    /// How often the suite lists the command. The harness then runs it that
    /// often in a row, and it passes only if every run passed.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub repeat: u32,
    /// The harness of the commit names it in `NO_RETRY`: one failed attempt
    /// is the verdict, and a later pass does not hide it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_retry: bool,
    /// The time limit in seconds that the harness of the commit declares for
    /// this command, on a host whose guests run at full speed. `None`: it
    /// declares none, or the worker that planned the job did not ask.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_s: Option<u64>,
}

fn one() -> u32 {
    1
}

fn is_one(n: &u32) -> bool {
    *n == 1
}

/// What the worker is asked to run. `argv` is exec'd directly, never via a shell.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskSpec {
    pub id: TaskId,
    pub job: JobId,
    pub kind: TaskKind,
    pub sha: Sha,
    pub requirements: Requirements,
    #[serde(default)]
    pub depends_on: Vec<TaskId>,
    /// The planned commands of a test shard. For other kinds it is empty.
    #[serde(default)]
    pub commands: Vec<PlannedCommand>,
    /// Program and arguments, relative to the task workspace.
    #[serde(default)]
    pub argv: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Build key whose artifact this task builds, fetches or tests.
    #[serde(default)]
    pub key: Option<BuildKey>,
    #[serde(default)]
    pub board: Option<String>,
    /// Hard limit for the whole task, seconds.
    pub timeout_s: u64,
    /// Per-command timeouts, seconds (design 7.4). Missing commands use `timeout_s`.
    #[serde(default)]
    pub command_timeouts: BTreeMap<String, u64>,
    #[serde(default)]
    pub keep: bool,
    /// See [`JobSpec::keep_output`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep_output: bool,
    /// 1 for the first attempt.
    pub attempt: u32,
    /// `Build` tasks: upload the finished artifact to the server's store,
    /// because a machine that receives images will fetch it. Never set for hosts' own test images.
    #[serde(default)]
    pub upload: bool,
    /// `PerfRun` tasks: what is measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<crate::PerfTask>,
}

impl TaskSpec {
    /// What a worker must have reported in `MachineInfo::capabilities` to be
    /// offered this task. `None`: every worker knows how to run it.
    pub fn capability(&self) -> Option<String> {
        match self.kind {
            TaskKind::Check => Some(check_capability(
                self.env.get(ENV_CHECK).map_or("", String::as_str),
            )),
            TaskKind::Build if self.env.contains_key(ENV_COMPARE) => {
                Some(WARM_CAPABILITY.to_string())
            }
            TaskKind::Build if self.env.contains_key(ENV_PLACE_LIKE) => {
                Some(PLACE_CAPABILITY.to_string())
            }
            TaskKind::Build => self.board.as_deref().map(board_capability),
            TaskKind::PerfRun => Some(
                self.perf
                    .as_ref()
                    .map_or(PERF_CAPABILITY, |p| p.spec.capability())
                    .to_string(),
            ),
            _ => None,
        }
    }
}

/// Final status of one command in the ledger (design 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CommandStatus {
    Ok,
    Fail,
    Timeout,
    Skip,
    NotRun,
}

/// One row of the per-command ledger.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CommandResult {
    pub task: TaskId,
    pub name: String,
    pub status: CommandStatus,
    pub rc: Option<i32>,
    pub seconds: f64,
    pub ran_host: MachineId,
    pub accel: Option<Accel>,
    /// 1 for the first run of this command in the job; re-runs count up.
    pub attempt: u32,
    /// Runs that failed inside this one, because the harness retried by
    /// itself. They are failed tries like any other.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub prior_failures: u32,
    /// `Skip` and `NotRun`: the reason. `Ok` after no measurable time: what
    /// shows that the command ran ([`RAN_BY_ITS_LOG`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Runs of the command this row stands for ([`PlannedCommand::repeat`]).
    /// `seconds` is their sum.
    #[serde(default = "one", skip_serializing_if = "is_one")]
    pub runs: u32,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// [`CommandResult::detail`] of a host command that was ok in 0.0 s and
/// whose own log was read and shows that it ran.
pub const RAN_BY_ITS_LOG: &str = "ran, by its log";

/// Start of the detail of a command that ended because a signal ended its
/// QEMU: that says nothing about the commit.
pub const QEMU_DIED: &str = "QEMU died";

/// How [`CommandResult::detail`] begins for a command the worker stopped
/// because its time was over.
pub const OVER_LIMIT: &str = "ran into its time limit";

/// In the detail of a command that failed while its host's disk, or the whole
/// host, stood still ([`CommandResult::host_stalled`]).
pub const HOST_STALL: &str = "host stall: ";

impl CommandResult {
    /// It failed while its host stood still. A failure like any other, but
    /// one to repeat on another machine.
    pub fn host_stalled(&self) -> bool {
        matches!(self.status, CommandStatus::Fail | CommandStatus::Timeout)
            && self.detail.as_ref().is_some_and(|d| d.contains(HOST_STALL))
    }

    /// It did not end within its time, and not because its QEMU crashed.
    pub fn timed_out(&self) -> bool {
        self.status == CommandStatus::Timeout && self.failed_itself()
    }

    /// It ran and failed, and not because its QEMU crashed.
    pub fn failed_itself(&self) -> bool {
        let died = self
            .detail
            .as_ref()
            .is_some_and(|d| d.starts_with(QEMU_DIED));
        matches!(self.status, CommandStatus::Fail | CommandStatus::Timeout) && !died
    }

    /// Seconds of one run.
    pub fn seconds_each(&self) -> f64 {
        self.seconds / f64::from(self.runs.max(1))
    }

    /// A host command that took no measurable time and passed, from a worker
    /// that did not say it had read the command's log. Nothing shows that it
    /// ran: it most likely skipped itself.
    pub fn unproven(&self) -> bool {
        self.status == CommandStatus::Ok
            && self.name.starts_with("host:")
            && self.seconds < 0.05
            && self.detail.is_none()
    }
}

/// In the detail of an [`InfraCause::ImageMismatch`]: the image set was
/// dropped from the host's cache since the server heard of it. Nothing
/// failed; the images have to be made or sent again.
pub const IMAGES_GONE: &str = "it must be built or fetched here first";

/// Why a machine cannot hold what a speed test needs, in GB.
pub fn cache_too_small(limit: f64, need: f64) -> String {
    format!(
        "the image cache may hold {limit:.1} GB, and the two images of a speed test need {need:.1} GB: \
         raise artifact_cache_gb in worker.toml; {BAD_SETUP}"
    )
}

/// In the detail of an infra error that comes from the machine's
/// configuration: another try gives the same.
pub const BAD_SETUP: &str = "somebody has to change that, it is not tried again";

/// Why a task failed, classified by the worker (design 8.5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InfraCause {
    GuestNeverBooted,
    Enospc,
    QemuMissing,
    QemuCrashedEarly,
    LostSsh,
    HostRebooted,
    LeaseExpired,
    HostKeyChanged,
    EmptyPortCache,
    HarnessCrash,
    ImageMismatch,
    /// The path guard refused the task (design 10.4).
    PathRefused,
    WorkerLost,
    Other,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "kebab-case")]
pub enum TaskOutcome {
    /// The task ran to its end. For a test shard this only means the runner
    /// finished: pass/fail is decided from the ledger.
    Completed,
    Infra {
        cause: InfraCause,
        detail: String,
    },
    Cancelled,
}

/// What a worker reports when a task ends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskResult {
    pub task: TaskId,
    pub machine: MachineId,
    pub outcome: TaskOutcome,
    pub rc: Option<i32>,
    pub started: Ts,
    pub finished: Ts,
    /// Per-command results of a test shard.
    #[serde(default)]
    pub commands: Vec<CommandResult>,
    /// The runner's final `overall:` and `runtests rc=` lines were both seen.
    #[serde(default)]
    pub final_lines_seen: bool,
    /// Guest boots the runner reported, and the boots the plan needed.
    #[serde(default)]
    pub boots_seen: Option<u32>,
    /// `Plan` tasks: the planned command set. Empty is an error, never a PASS.
    #[serde(default)]
    pub planned: Vec<PlannedCommand>,
    /// `Plan` and `Build` tasks: the build key computed before anything was
    /// mutated, with its input list. A build whose key differs from the
    /// plan's key for the same sha is an error; the input diff names why.
    #[serde(default)]
    pub key: Option<BuildKey>,
    #[serde(default)]
    pub key_inputs: Vec<KeyInput>,
    /// `Build` and `FetchArtifact` tasks: the artifact now present on the host.
    #[serde(default)]
    pub artifact: Option<ArtifactRecord>,
    /// `Build` tasks: `warm: copied ...`, `cold, ...` or `cached`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub how: Option<String>,
    /// `Build` tasks: why the tree of an earlier build could not be copied,
    /// though there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy_failed: Option<String>,
    /// `PerfRun` tasks: every boot with its numbers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<crate::PerfSamples>,
    /// `Plan` tasks: the quick checks the commit fails.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failed_checks: Vec<FailedCheck>,
}

/// A script of `tasks.quick_checks` that failed at the commit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FailedCheck {
    pub check: String,
    /// The last lines it wrote.
    pub lines: Vec<String>,
    /// Queue batches: it fails on the batch's base as well.
    #[serde(default)]
    pub on_base: bool,
    /// Queue batches: the lanes with which it fails when each is merged onto
    /// the base alone. Normally all of them if the base fails.
    #[serde(default)]
    pub lanes: Vec<Sha>,
}

/// One pinned input of a build key (design 8.1).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct KeyInput {
    /// e.g. `tree`, `toolchain.lock`, `srchash:ports/foo`, `sibling:<name>`.
    pub name: String,
    pub digest: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ArtifactKind {
    ImageSet,
    Kernel,
    Manifest,
    TreeSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactFile {
    /// Path relative to the artifact root.
    pub path: String,
    pub size: u64,
    pub sha256: String,
    /// Its place in the order in which the build wrote the files, the oldest
    /// first; files of the same time share one. Tests and scripts compare file
    /// times to see whether an image is older than what it was made from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub written: Option<u32>,
}

/// A content-addressed build output (design 6, 8.2). The rpi5 board image is
/// a different artifact (`board = Some("rpi5")`) and never goes to a QEMU test.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub key: BuildKey,
    pub arch: Arch,
    #[serde(default)]
    pub board: Option<String>,
    pub kind: ArtifactKind,
    pub built_on: MachineId,
    pub files: Vec<ArtifactFile>,
    /// The kernel build tag / uname string a booted guest must report.
    #[serde(default)]
    pub kernel_tag: Option<String>,
}

/// The server's view of a task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TaskView {
    pub spec: TaskSpec,
    pub state: TaskState,
    pub machine: Option<MachineId>,
    pub lease_expires: Option<Ts>,
    pub result: Option<TaskResult>,
    #[serde(default)]
    pub started: Option<Ts>,
    #[serde(default)]
    pub finished: Option<Ts>,
    /// Open tasks: what the whole task should take, from recorded runs.
    #[serde(default)]
    pub estimate_s: Option<i64>,
    /// Open tasks: what is left of it. Absent when nothing backs a number.
    #[serde(default)]
    pub remaining_s: Option<i64>,
    /// It runs longer than expected.
    #[serde(default)]
    pub late: bool,
    /// Commands of a running test shard that have ended.
    #[serde(default)]
    pub commands_done: u32,
    /// Waiting tasks: what they wait for, one line per reason, with the
    /// machines it holds for.
    #[serde(default)]
    pub waits: Vec<String>,
}
