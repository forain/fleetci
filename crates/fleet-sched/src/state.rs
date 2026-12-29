//! The snapshot the scheduler works on. The server builds one per tick from
//! its database and the latest worker heartbeats; the scheduler never
//! changes it.

use crate::config::SchedConfig;
use crate::estimate::{DurationHistory, Estimator, SpeedFactors};
use crate::skip::{HostClass, SkipLists};
use fleet_proto::{
    Accel, Arch, BuildKey, Exclusive, MachineId, MachineTag, MachineView, PriorityClass,
    Requirements, TaskId, TaskSpec, TaskState, Ts,
};
use serde::{Deserialize, Serialize};

/// A task that holds resources on a machine: leased to it or running there.
/// Such a task is never moved (7.2.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActiveTask {
    pub spec: TaskSpec,
    /// `Leased` or `Running`.
    pub state: TaskState,
    pub class: PriorityClass,
    /// When it started running; `None` while only leased.
    pub started: Option<Ts>,
    pub lease_expires: Option<Ts>,
    /// Work of a lane run that may be stopped and queued again for a queue
    /// batch: no batch needs it, and it was not stopped too often already.
    #[serde(default)]
    pub may_stop: bool,
    /// A shard beyond the limit of its lane, on a machine that nobody else
    /// wanted: the first to be stopped when somebody does.
    #[serde(default)]
    pub extra: bool,
    /// Soak work that was stopped often enough: it keeps its place until it
    /// ends.
    #[serde(default)]
    pub kept: bool,
}

/// An exclusive lease on a machine (quiet or device).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldLease {
    pub kind: Exclusive,
    pub holder: TaskId,
    pub expires: Ts,
    /// Since when the machine is held.
    #[serde(default)]
    pub since: Ts,
    /// Held for test shards that run alone: any of them may use it, one
    /// after the other, and `holder` is only the next in line.
    #[serde(default)]
    pub shards: bool,
    /// The class of the holder's job.
    #[serde(default)]
    pub class: Option<PriorityClass>,
    /// Held for a speed test.
    #[serde(default)]
    pub measures: bool,
}

/// A test shard, or a speed test, that has to run while nothing else runs on
/// its machine.
pub fn is_quiet_shard(spec: &TaskSpec) -> bool {
    use fleet_proto::TaskKind::{PerfRun, TestShard};
    matches!(spec.kind, TestShard | PerfRun) && spec.requirements.exclusive == Exclusive::Quiet
}

/// A speed test.
pub fn is_measurement(spec: &TaskSpec) -> bool {
    spec.kind == fleet_proto::TaskKind::PerfRun
}

/// An image set that is complete on a machine's own disk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalArtifact {
    pub key: BuildKey,
    pub arch: Arch,
    #[serde(default)]
    pub board: Option<String>,
}

/// One machine as the scheduler sees it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HostState {
    pub view: MachineView,
    pub class: HostClass,
    /// Tasks leased to or running on the machine.
    #[serde(default)]
    pub active: Vec<ActiveTask>,
    /// Exclusive leases held on the machine.
    #[serde(default)]
    pub leases: Vec<HeldLease>,
    /// Image sets already complete on the machine (built or received).
    #[serde(default)]
    pub local_artifacts: Vec<LocalArtifact>,
    /// Measured seconds to send an image set to this machine, if known.
    #[serde(default)]
    pub transfer_s: Option<f64>,
    /// When the machine was last opened again after it had been emptied for
    /// shards that run alone.
    #[serde(default)]
    pub last_drain: Option<Ts>,
    /// When the last speed test on the machine ended.
    #[serde(default)]
    pub last_measured: Option<Ts>,
    /// Speed tests are planned for the machine that do not run yet.
    #[serde(default)]
    pub measures_planned: bool,
    /// Since when a speed test that has all it needs waits for the machine,
    /// or since the last one ended there, if that was later.
    #[serde(default)]
    pub measure_waits: Option<Ts>,
    /// Builds that wait for this machine and may go to no other.
    #[serde(default)]
    pub waiting_builds: Vec<WaitingBuild>,
}

/// See [`HostState::waiting_builds`]. The order is that of
/// [`queue_order`](crate::placement::queue_order).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitingBuild {
    pub spec: TaskSpec,
    pub class: PriorityClass,
    pub priority: i32,
    /// When its job was created.
    pub created: Ts,
}

impl HostState {
    /// The image set of `spec` is complete on the machine.
    pub fn has_artifact_of(&self, spec: &fleet_proto::TaskSpec) -> bool {
        spec.key
            .as_ref()
            .is_some_and(|k| self.has_artifact(k, spec.requirements.arch, spec.board.as_deref()))
    }

    pub fn id(&self) -> &MachineId {
        &self.view.id
    }

    pub fn has_tag(&self, tag: MachineTag) -> bool {
        self.view.tags.contains(&tag)
    }

    /// The acceleration a task would get here: the first of its acceptable
    /// values the machine offers for the guest arch. `None` when the task
    /// boots no guest or the machine offers none of them.
    pub fn accel_for(&self, req: &Requirements) -> Option<Accel> {
        let caps = &self.view.info.as_ref()?.guest_caps;
        req.accel
            .iter()
            .copied()
            .find(|a| caps.iter().any(|c| c.arch == req.arch && c.accel == *a))
    }

    pub fn has_artifact(&self, key: &BuildKey, arch: Arch, board: Option<&str>) -> bool {
        self.local_artifacts
            .iter()
            .any(|a| &a.key == key && a.arch == arch && a.board.as_deref() == board)
    }

    /// A speed test runs on the machine, or is about to.
    pub fn measures(&self) -> bool {
        self.active.iter().any(|t| is_measurement(&t.spec))
    }

    /// The machine is held for shards that run alone.
    pub fn shard_lease(&self, now: Ts) -> Option<&HeldLease> {
        self.live_leases(now).find(|l| l.shards)
    }

    /// Leases that have not expired at `now`.
    pub fn live_leases(&self, now: Ts) -> impl Iterator<Item = &HeldLease> {
        self.leases.iter().filter(move |l| l.expires > now)
    }
}

/// A ready task waiting for a host. It is re-evaluated on every tick (7.2.5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueuedTask {
    pub spec: TaskSpec,
    /// The job's priority class (7.2.4).
    pub class: PriorityClass,
    /// The job's priority within the class; higher first.
    pub priority: i32,
    /// When the job was created; older first.
    pub created: Ts,
    /// Hosts this task must not go to again (8.5: two infra failures there).
    #[serde(default)]
    pub excluded_hosts: Vec<MachineId>,
    /// Hosts to use only when nothing else can take the task (8.5: the host
    /// of the last infra failure).
    #[serde(default)]
    pub avoid_hosts: Vec<MachineId>,
    /// Queue batches: since when nothing is left of the job but shards that
    /// run alone.
    #[serde(default)]
    pub only_quiet_since: Option<Ts>,
    /// Since when this task itself waits.
    #[serde(default)]
    pub waiting_since: Option<Ts>,
    /// A build or a transfer: since when the oldest task waits that needs it.
    #[serde(default)]
    pub needed_since: Option<Ts>,
    /// The lane the job is for, and how many more of its shards may start.
    #[serde(default)]
    pub lane: Option<LaneRoom>,
}

/// See [`QueuedTask::lane`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaneRoom {
    pub name: String,
    pub shards: u32,
    /// How many of its shards run.
    #[serde(default)]
    pub running: u32,
    /// How many of them run beyond the limit.
    #[serde(default)]
    pub extra: u32,
}

/// Everything one scheduler tick needs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SchedState {
    pub now: Ts,
    pub hosts: Vec<HostState>,
    pub queued: Vec<QueuedTask>,
    #[serde(default)]
    pub history: DurationHistory,
    #[serde(default)]
    pub speeds: SpeedFactors,
    #[serde(default)]
    pub skips: SkipLists,
    #[serde(default)]
    pub config: SchedConfig,
    /// What a build of a key would be on a host that keeps its build tree.
    /// A pair that is not listed is a cold build.
    #[serde(default)]
    pub build_kinds: Vec<BuildKindOf>,
    /// Disk the task needs that gets a shard its images.
    #[serde(default)]
    pub prep: PrepNeeds,
}

/// Free disk, above the host's floor, that a build or a transfer needs
/// before it may start. A shard only goes to a host where the task that
/// gets it its images can start as well: else it would wait there for ever.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct PrepNeeds {
    pub build_disk_mb: u64,
    /// A whole image set.
    pub fetch_disk_mb: u64,
    /// A transfer to a host that has an image set of the arch already: only
    /// the blocks it lacks are written.
    pub fetch_delta_disk_mb: u64,
}

impl PrepNeeds {
    /// What a transfer of an image set to `host` needs.
    pub fn fetch_mb(&self, host: &HostState, arch: Arch) -> u64 {
        let base = host
            .local_artifacts
            .iter()
            .any(|a| a.arch == arch && a.board.is_none());
        if base {
            self.fetch_delta_disk_mb.min(self.fetch_disk_mb)
        } else {
            self.fetch_disk_mb
        }
    }
}

/// The kind of build `key` is on `machine`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildKindOf {
    pub key: fleet_proto::BuildKey,
    pub machine: MachineId,
    pub kind: crate::BuildKind,
}

impl SchedState {
    pub fn estimator(&self) -> Estimator<'_> {
        Estimator::new(&self.history, &self.speeds, &self.config)
    }

    pub fn build_kind(
        &self,
        key: Option<&fleet_proto::BuildKey>,
        machine: &MachineId,
    ) -> crate::BuildKind {
        key.and_then(|k| {
            self.build_kinds
                .iter()
                .find(|b| &b.key == k && &b.machine == machine)
        })
        .map_or(crate::BuildKind::Cold, |b| b.kind)
    }

    pub fn host(&self, id: &MachineId) -> Option<&HostState> {
        self.hosts.iter().find(|h| h.id() == id)
    }
}
