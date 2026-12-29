//! The placement tick (design 7.2.3 to 7.2.6).
//!
//! [`plan`] looks at one [`SchedState`] and returns what the server should
//! do now. It is called on every event and at least every 10 s; every
//! queued task is evaluated afresh each time, so a task that waits for a
//! busy host moves the moment a better one frees up. Tasks that are leased
//! or running are never moved. Only soak tasks are ever preempted, and lane
//! work that keeps a machine from a queue batch which waits for nothing else.

use crate::admission::{admit, free_mem_mb, guest_limit, guests_in_use, Adjust, Inadmissible};
use crate::eligibility::{
    check_image_transfer, eligible, eligible_beside_drain, eligible_once_free, ImageSource,
    Ineligible,
};
use crate::state::{
    is_measurement, is_quiet_shard, ActiveTask, HostState, LaneRoom, QueuedTask, SchedState,
    WaitingBuild,
};
use crate::SchedError;
use fleet_proto::{
    Accel, Exclusive, MachineId, MachineState, PriorityClass, TaskId, TaskKind, TaskSpec, TaskState,
};
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet};

/// Why a task was placed where it was.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "kebab-case")]
pub enum PlaceReason {
    /// The only host that could take the task.
    OnlyCandidate,
    /// The lowest estimated finish of all candidates (ties: most free capacity).
    LowestFinish,
    /// `preferred` has the lowest estimated finish but is busy; this host
    /// can start now and finishes within the backfill tolerance of it
    /// (7.2.6: no idle host while work waits).
    StartsNow { preferred: MachineId },
    /// A build on an overflow builder: the regular builder with the lowest
    /// estimated finish (`regular`, none when no regular builder can take
    /// the build at all) cannot start it for `regular_wait_s`, and would be
    /// done in `regular_finish_s`; this host is done sooner.
    Overflow {
        regular: Option<MachineId>,
        regular_wait_s: u64,
        regular_finish_s: u64,
    },
}

/// Why an active task is taken back.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReclaimReason {
    /// Its lease ran out on an offline machine (section 9).
    HostOffline,
    /// It was offered to a worker that never started it.
    LeaseExpiredBeforeStart,
    /// A running task whose lease was not renewed.
    LeaseExpired,
}

/// One thing the server should do after a tick.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "kebab-case")]
pub enum Decision {
    /// Lease the task to the machine now.
    Place {
        task: TaskId,
        machine: MachineId,
        /// The acceleration its guests get there.
        accel: Option<Accel>,
        /// Where its images come from. `BuildHere` and `Transfer` tell the
        /// server which preparing task the placement needs.
        image: ImageSource,
        reason: PlaceReason,
        /// Estimated run time on the machine, seconds.
        est_run_s: f64,
        /// Estimated seconds from now until the task is done.
        est_finish_s: f64,
        /// It is over the limit of its lane; nobody else wanted the machine.
        #[serde(default)]
        extra: bool,
    },
    /// Stop a running task to make room for `for_task`: a soak task, or lane
    /// work ([`ActiveTask::may_stop`]) that keeps a machine from a shard of
    /// a queue batch that has to run alone. It is queued again.
    Preempt {
        task: TaskId,
        machine: MachineId,
        for_task: TaskId,
    },
    /// Give `task` an exclusive lease on the machine: nothing else starts
    /// there while what runs drains (policy 4.5).
    Lease {
        task: TaskId,
        machine: MachineId,
        kind: Exclusive,
    },
    /// Take an active task back from its machine and queue it again.
    Reclaim {
        task: TaskId,
        machine: MachineId,
        reason: ReclaimReason,
    },
    /// The task asks for something that is forbidden. It is not placed.
    Error { task: TaskId, error: SchedError },
}

/// Why a waiting task did not start on one machine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum WhyNot {
    Ineligible {
        reason: Ineligible,
    },
    Inadmissible {
        reason: Inadmissible,
    },
    /// The task waits for this machine, which is full for about `free_in_s`.
    Busy {
        free_in_s: f64,
    },
    /// The task holds or was just given the exclusive lease and waits for
    /// the machine to drain.
    Draining {
        free_in_s: f64,
        /// The task there that takes longest.
        #[serde(default)]
        behind: Option<TaskId>,
    },
    /// Soak tasks on the machine were asked to stop for this task.
    AwaitingPreemption,
    /// The machine could take the task later, but another finishes sooner.
    LaterFinish {
        finish_s: f64,
    },
    /// The machine could start the task now, but the task would finish
    /// there later than by waiting for its best host (beyond the backfill
    /// tolerance), so it waits.
    TooSlow {
        finish_s: f64,
        best_finish_s: f64,
    },
    /// The task gave no result there, and another host can start it soon
    /// ([`SchedConfig::avoid_wait_s`](crate::SchedConfig)).
    Avoided,
    /// The machine is kept for speed tests
    /// ([`speed_first`](fleet_proto::MachinePolicy)), and another one can
    /// take the task now or once it has room.
    SpeedFirst,
    /// An overflow builder with no measured or configured duration for
    /// this kind of build: it gets no build on a guess.
    NoBuildEstimate {
        build: crate::BuildKind,
    },
    /// An overflow builder that is not needed: a regular builder can start
    /// the build now, or is done no later (`regular_finish_s`).
    OverflowNotNeeded {
        finish_s: f64,
        regular_finish_s: f64,
    },
    /// Its guests would be emulated here, and a machine that need not do that
    /// can take the task as soon as it is less busy.
    Emulated,
    /// As many shards of its lane run as may at once.
    LaneLimit {
        lane: String,
    },
    /// An exclusive task was placed or leased here earlier in this tick.
    Reserved {
        by: TaskId,
    },
}

impl std::fmt::Display for WhyNot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let min = |s: &f64| (s / 60.0).ceil().max(1.0);
        match self {
            WhyNot::Ineligible { reason } => reason.fmt(f),
            WhyNot::Inadmissible { reason } => reason.fmt(f),
            WhyNot::Busy { free_in_s } => {
                write!(f, "is busy, free in about {} min", min(free_in_s))
            }
            WhyNot::Draining { free_in_s, behind } => {
                write!(f, "is being emptied for it")?;
                if let Some(t) = behind {
                    write!(f, ", waits for {t}")?;
                }
                write!(f, ", about {} min", min(free_in_s))
            }
            WhyNot::AwaitingPreemption => write!(f, "is stopping background work for it"),
            WhyNot::LaterFinish { finish_s } => {
                write!(f, "would be done later, in {} min", min(finish_s))
            }
            WhyNot::TooSlow {
                finish_s,
                best_finish_s,
            } => write!(
                f,
                "is free but slow: done in {} min, elsewhere in {} min",
                min(finish_s),
                min(best_finish_s)
            ),
            WhyNot::Avoided => {
                write!(f, "gave no result last time, another can start it soon")
            }
            WhyNot::SpeedFirst => {
                write!(f, "is kept for speed tests, another can take it")
            }
            WhyNot::NoBuildEstimate { .. } => write!(f, "has no known time for this build"),
            WhyNot::OverflowNotNeeded { .. } => write!(f, "is not needed for the build"),
            WhyNot::Emulated => {
                write!(f, "would emulate the guest, another machine is only busy")
            }
            WhyNot::LaneLimit { lane } => {
                write!(f, "lane limit: enough shards of {lane} run already")
            }
            WhyNot::Reserved { by } => write!(f, "is kept for {by}"),
        }
    }
}

/// A queued task that stays queued after this tick, with the reason per machine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Waiting {
    pub task: TaskId,
    /// The machine the task currently waits for, if any can ever take it.
    pub intended: Option<MachineId>,
    /// Estimated seconds until it can start there.
    pub est_start_s: Option<f64>,
    /// One entry per machine, in snapshot order.
    pub why: Vec<(MachineId, WhyNot)>,
}

/// The result of one tick.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub decisions: Vec<Decision>,
    pub waiting: Vec<Waiting>,
    /// The balance metric (7.2.6), which should stay empty. A machine is
    /// listed when it got nothing in this tick although it is eligible and
    /// admissible for a task that still waits **and** starting that task
    /// there now would finish it no later than waiting for its best host
    /// (within the configured backfill tolerance). A slow machine that would
    /// only delay the waiting work is not idle in this sense: holding the
    /// task back for a faster host is the better plan, and the reason shows
    /// up as [`WhyNot::TooSlow`] instead.
    pub idle_while_work_waits: Vec<MachineId>,
    /// Tasks that no machine can take now, with the machine that should: an
    /// empty one with something about itself in the way (its disk, its
    /// health), or the one the task is pinned to, which may not run it.
    /// Nothing the scheduler does ends this: a person has to see it.
    #[serde(default)]
    pub stalled: Vec<Stalled>,
}

/// One entry of [`Plan::stalled`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Stalled {
    pub task: TaskId,
    pub machine: MachineId,
    pub why: WhyNot,
}

impl Plan {
    /// The machine a task was placed on in this tick.
    pub fn placed_on(&self, task: &str) -> Option<&MachineId> {
        self.decisions.iter().find_map(|d| match d {
            Decision::Place {
                task: t, machine, ..
            } if t.as_str() == task => Some(machine),
            _ => None,
        })
    }

    /// Soak tasks to stop, in decision order.
    pub fn preempted(&self) -> Vec<&TaskId> {
        self.decisions
            .iter()
            .filter_map(|d| match d {
                Decision::Preempt { task, .. } => Some(task),
                _ => None,
            })
            .collect()
    }

    pub fn waiting_for(&self, task: &str) -> Option<&Waiting> {
        self.waiting.iter().find(|w| w.task.as_str() == task)
    }
}

/// Scheduling order (7.2.4): priority class, then priority, then age, then id.
pub fn queue_order(a: &QueuedTask, b: &QueuedTask) -> Ordering {
    b.class
        .cmp(&a.class)
        .then(b.priority.cmp(&a.priority))
        .then(a.created.cmp(&b.created))
        .then(a.spec.id.cmp(&b.spec.id))
}

/// Per-host bookkeeping within one tick.
struct Work<'a> {
    host: &'a HostState,
    /// Resources taken by tasks placed in this tick, and kept back for
    /// tasks that wait for this host.
    adjust: Adjust,
    /// Tasks placed in this tick, with their estimated run time.
    placed: Vec<(f64, &'a TaskSpec)>,
    /// An exclusive task claimed the host in this tick.
    reserved_by: Option<TaskId>,
    /// The host is being emptied, or kept, for a shard that runs alone.
    draining: Option<TaskId>,
    /// ... that belongs to a queue batch.
    queue_drain: bool,
    /// ... and one was placed on it in this tick.
    quiet_placed: bool,
    /// Run time of such shards that already wait for the host in this tick.
    quiet_ahead_s: f64,
    /// Extra wait from tasks that already queue for this host in this tick.
    backlog_s: f64,
    /// Soak tasks already asked to stop in this tick.
    preempting: BTreeSet<TaskId>,
}

/// A host that can take the task now or later.
struct Candidate {
    idx: usize,
    accel: Option<Accel>,
    image: ImageSource,
    run_s: f64,
    /// Seconds until the task can start.
    delay_s: f64,
    finish_s: f64,
    /// The host can take the task in this very tick.
    now: bool,
    /// Soak tasks that have to stop first.
    preempt: Vec<TaskId>,
    /// The task needs the host drained under an exclusive lease first.
    drain: bool,
    avoided: bool,
    /// A build on an overflow builder.
    overflow: bool,
    /// The task waits for the host without keeping room there: a shard that
    /// runs alone for which the host is not emptied, or another task while
    /// the host is kept for such shards.
    far: bool,
    /// The host is already held for shards that run alone.
    window: bool,
}

/// Estimated seconds until an active task is done and frees its resources.
fn remaining_s(state: &SchedState, host: &HostState, t: &ActiveTask) -> f64 {
    let accel = host.accel_for(&t.spec.requirements);
    let est = state
        .estimator()
        .task(&t.spec, host.id(), &host.class, accel)
        .seconds;
    let elapsed = match (t.state, t.started) {
        (TaskState::Running, Some(s)) => (state.now - s).max(0) as f64,
        _ => 0.0,
    };
    // A task that is over its estimate is not "nearly done": the longer it
    // is late, the longer it may still take.
    (est - elapsed)
        .max(elapsed - est)
        .max(state.config.min_remaining_s)
}

/// The same image set: key, arch and board.
fn same_artifact(a: &TaskSpec, b: &TaskSpec) -> bool {
    a.key.is_some()
        && a.key == b.key
        && a.requirements.arch == b.requirements.arch
        && a.board == b.board
}

/// Seconds a build of `spec` runs on `host`. With a known kind of build
/// for the host (its own history or a configured seed) that number; else,
/// for a regular builder, the general build estimate. `None` for an
/// overflow builder without such a number.
fn build_run_s(state: &SchedState, host: &HostState, spec: &TaskSpec) -> Option<f64> {
    let arch = spec.requirements.arch;
    let kind = state.build_kind(spec.key.as_ref(), host.id());
    let est = state.estimator();
    let regular = host.has_tag(match arch {
        fleet_proto::Arch::X86_64 => fleet_proto::MachineTag::BuilderX86,
        fleet_proto::Arch::Aarch64 => fleet_proto::MachineTag::BuilderA64,
    });
    match est.build_of_kind(arch, host.id(), kind) {
        Some(s) => Some(s),
        None if regular => Some(est.build(arch, host.id(), &host.class).seconds),
        None => None,
    }
}

/// Seconds until `host` holds the image set of `task` by building it
/// itself (7.5: one build per host and key):
/// - the remaining time of that build if it is already leased or running
///   on the host;
/// - otherwise the build estimate for the host, after the wait for one of its
///   `max_parallel_builds` slots: behind the builds that run there and those
///   that wait for the host and go first.
fn own_build_s(state: &SchedState, host: &HostState, task: &QueuedTask) -> f64 {
    let spec = &task.spec;
    let builds = || {
        host.active
            .iter()
            .filter(|t| t.spec.kind == TaskKind::Build)
    };
    let left = |t: &ActiveTask| remaining_s(state, host, t);
    if let Some(running) = builds()
        .filter(|t| same_artifact(&t.spec, spec))
        .map(left)
        .min_by(f64::total_cmp)
    {
        return running;
    }
    let slots = host.view.policy.max_parallel_builds.max(1) as usize;
    // When each slot is free. If more builds run than there are slots, the
    // first ones to end make no room for another.
    let mut free: Vec<f64> = builds().map(left).collect();
    free.sort_by(|a, b| b.total_cmp(a));
    free.truncate(slots);
    free.resize(slots, 0.0);
    let mut queue = |s: f64| {
        if let Some(first) = free.iter_mut().min_by(|a, b| a.total_cmp(b)) {
            *first += s;
        }
    };
    let takes_s =
        |b: &TaskSpec| build_run_s(state, host, b).unwrap_or(state.config.default_build_s);
    // The build may wait already, for a more important job even.
    let rank = |b: &WaitingBuild| (b.class, b.priority, Reverse(b.created));
    let mine = host
        .waiting_builds
        .iter()
        .filter(|b| same_artifact(&b.spec, spec))
        .map(rank)
        .max();
    let me = mine.max(Some((task.class, task.priority, Reverse(task.created))));
    host.waiting_builds
        .iter()
        .filter(|b| !same_artifact(&b.spec, spec) && Some(rank(b)) >= me)
        .for_each(|b| queue(takes_s(&b.spec)));
    let slot_wait_s = free.into_iter().fold(f64::INFINITY, f64::min);
    slot_wait_s + build_run_s(state, host, spec).unwrap_or(f64::INFINITY)
}

/// Seconds until the image set of `spec` exists somewhere, so that a
/// receiving host can fetch it:
/// - zero when any machine holds it complete (a builder puts what it built
///   into the store);
/// - otherwise the soonest a builder of the arch can have it: the rest of a
///   build of the key that already runs, or a whole build (7.5: the
///   scheduler picks a builder for the Pis);
/// - the default build estimate when no builder is online.
///
/// All of it is read from the snapshot: `local_artifacts` and the active
/// build tasks of every host.
fn artifact_ready_s(state: &SchedState, task: &QueuedTask) -> f64 {
    artifact_ready(state, task).0
}

/// [`artifact_ready_s`] with the machine that has or makes the image set
/// soonest. An overflow builder counts only when it is the soonest of all
/// and no regular builder is free of builds (the rule of its placement,
/// read from the snapshot); it may build for itself and for the receivers.
fn artifact_ready<'a>(state: &'a SchedState, task: &QueuedTask) -> (f64, Option<&'a MachineId>) {
    let spec = &task.spec;
    let Some(key) = &spec.key else {
        return (0.0, None);
    };
    let (arch, board) = (spec.requirements.arch, spec.board.as_deref());
    if let Some(h) = state
        .hosts
        .iter()
        .find(|h| h.has_artifact(key, arch, board))
    {
        return (0.0, Some(h.id()));
    }
    let builder = match arch {
        fleet_proto::Arch::X86_64 => fleet_proto::MachineTag::BuilderX86,
        fleet_proto::Arch::Aarch64 => fleet_proto::MachineTag::BuilderA64,
    };
    let building = |h: &HostState| {
        h.active
            .iter()
            .any(|t| t.spec.kind == TaskKind::Build && same_artifact(&t.spec, spec))
    };
    let up = |h: &HostState| h.view.state == MachineState::Online && h.view.info.is_some();
    let regular = state
        .hosts
        .iter()
        .filter(|h| building(h) || (up(h) && h.has_tag(builder)))
        .map(|h| {
            let wait_s = if building(h) {
                0.0
            } else {
                measure_left_s(state, h)
            };
            (wait_s + own_build_s(state, h, task), h)
        })
        .min_by(|a, b| a.0.total_cmp(&b.0));
    let regular_idle = state.hosts.iter().any(|h| {
        up(h) && h.has_tag(builder) && !h.active.iter().any(|t| t.spec.kind == TaskKind::Build)
    });
    let overflow = (arch == fleet_proto::Arch::Aarch64 && board.is_none() && !regular_idle)
        .then(|| {
            state
                .hosts
                .iter()
                .filter(|h| {
                    !building(h)
                        && up(h)
                        && !h.has_tag(builder)
                        && h.has_tag(fleet_proto::MachineTag::OverflowBuilderA64)
                        && h.live_leases(state.now).next().is_none()
                })
                .map(|h| (own_build_s(state, h, task), h))
                .filter(|(s, _)| s.is_finite())
                .min_by(|a, b| a.0.total_cmp(&b.0))
        })
        .flatten();
    match (regular, overflow) {
        (Some((r, _)), Some((o, h))) if o < r => (o, Some(h.id())),
        (Some((r, h)), _) if r.is_finite() => (r, Some(h.id())),
        (None, Some((o, h))) => (o, Some(h.id())),
        _ => (state.config.default_build_s, None),
    }
}

/// Seconds a task has to spend before it runs because of its images:
/// everything that still has to happen before its first command starts.
/// - `Local` or no images: nothing.
/// - `BuildHere`: the host's own build of the key ([`own_build_s`]).
/// - `Transfer`: the time until the image set exists anywhere
///   ([`artifact_ready_s`]) plus the transfer to the host. A fetch task is
///   the transfer itself, so only the wait for the image set counts.
fn prepare_s(state: &SchedState, task: &QueuedTask, host: &HostState, image: ImageSource) -> f64 {
    match image {
        ImageSource::None | ImageSource::Local => 0.0,
        ImageSource::BuildHere => own_build_s(state, host, task),
        ImageSource::Transfer if task.spec.kind == TaskKind::FetchArtifact => {
            artifact_ready_s(state, task)
        }
        ImageSource::Transfer => {
            // What the host builds itself needs no transfer; what another
            // receiver builds is uploaded and then fetched.
            let (ready_s, from) = artifact_ready(state, task);
            let transfer_s = host.transfer_s.unwrap_or(state.config.default_transfer_s);
            match from.and_then(|m| state.host(m)) {
                Some(src) if src.id() == host.id() => ready_s,
                Some(src)
                    if src.view.policy.receives_images && !src.has_artifact_of(&task.spec) =>
                {
                    ready_s + src.transfer_s.unwrap_or(state.config.default_transfer_s) + transfer_s
                }
                _ => ready_s + transfer_s,
            }
        }
    }
}

/// The backfill rule (7.2.3 with 7.2.6): a host that can start a task now
/// takes it only if the task's estimated finish there is at most
/// `tolerance` times its best estimated finish, the wait for the best host
/// included.
fn finishes_soon_enough(finish_s: f64, best_finish_s: f64, tolerance: f64) -> bool {
    tolerance == f64::INFINITY || finish_s <= best_finish_s * tolerance
}

/// Whether the task starts only on an empty host. A shard whose images are
/// not there yet does not: what starts first is their build or transfer,
/// and that needs no quiet (and could not run on a host held for the shard).
fn runs_alone(spec: &TaskSpec, image: ImageSource) -> bool {
    let prepares = spec.kind == TaskKind::TestShard
        && matches!(image, ImageSource::BuildHere | ImageSource::Transfer);
    spec.requirements.exclusive != Exclusive::None && !prepares
}

/// Seconds until a host that empties is empty. `None` when it is empty, or
/// a shard already runs alone on it.
fn drain_left_s(state: &SchedState, host: &HostState) -> Option<f64> {
    if host.active.iter().any(|t| is_quiet_shard(&t.spec)) {
        return None;
    }
    host.active
        .iter()
        .map(|t| remaining_s(state, host, t))
        .max_by(f64::total_cmp)
}

/// The longest `spec` can take on `host`: its time limits. `None` when a
/// command of it has no recorded run, or when it has no commands: then
/// nothing is known that could be relied on.
fn worst_case_s(
    state: &SchedState,
    host: &HostState,
    spec: &TaskSpec,
    accel: Option<Accel>,
) -> Option<f64> {
    if spec.commands.is_empty() {
        return None;
    }
    let est = state.estimator();
    let speed = crate::SpeedClass::of(spec, accel);
    let mut total = state.config.boot_overhead_s;
    for c in &spec.commands {
        let e = est.command(&c.name, host.id(), &host.class, accel, speed);
        if e.source == crate::EstimateSource::Default {
            return None;
        }
        let limit = crate::command_timeout_s(e.seconds, u64::MAX, &state.config)
            .max(crate::declared_limit_s(c, accel).unwrap_or(0));
        total += limit as f64 * f64::from(c.repeat.max(1));
    }
    Some(total)
}

/// The host is being emptied for a shard of a queue batch.
fn drains_for_queue(state: &SchedState, w: &Work<'_>) -> bool {
    state.config.quiet_queue_first
        && (w.queue_drain
            || w.host.shard_lease(state.now).is_some_and(|l| {
                // The holder is not in every snapshot.
                l.class == Some(PriorityClass::Queue)
                    || state
                        .queued
                        .iter()
                        .any(|q| q.spec.id == l.holder && q.class == PriorityClass::Queue)
            }))
}

/// A host that empties for shards that run alone, or runs one, as `task`
/// sees it. It can still take the task now if only the task's run is left
/// to do (and its images to make) and that certainly ends before the longest
/// task that runs there. Else it is a host to wait for
/// like any busy one. (Were it left out, tasks would flee to whatever slow
/// host is open, for a pause of minutes.)
fn backfill(
    state: &SchedState,
    task: &QueuedTask,
    idx: usize,
    w: &Work<'_>,
) -> Result<Candidate, WhyNot> {
    let (host, spec, cfg) = (w.host, &task.spec, &state.config);
    let el = eligible_beside_drain(task, host, &state.skips, state.now)
        .map_err(|reason| WhyNot::Ineligible { reason })?;
    let run_s = if spec.kind == TaskKind::Build {
        build_run_s(state, host, spec).ok_or(WhyNot::NoBuildEstimate {
            build: state.build_kind(spec.key.as_ref(), host.id()),
        })?
    } else {
        state
            .estimator()
            .task(spec, host.id(), &host.class, el.accel)
            .seconds
    };
    let cand = |delay_s: f64, now: bool| Candidate {
        idx,
        accel: el.accel,
        image: el.image,
        run_s,
        delay_s,
        finish_s: delay_s + prepare_s(state, task, host, el.image) + run_s,
        now,
        preempt: vec![],
        drain: false,
        avoided: task.avoid_hosts.contains(host.id()),
        overflow: el.overflow,
        far: !now,
        window: false,
    };
    let images = matches!(el.image, ImageSource::Local | ImageSource::None);
    let ready = (cfg.drain_takes_builds || (images && spec.kind != TaskKind::Build))
        && spec.requirements.exclusive == Exclusive::None
        && !w.quiet_placed;
    // The queue's own images are worth a good guess; for anything else beside
    // a drain of the queue only the worst case counts.
    let after = after_measurement(state, task, host);
    let own_build = spec.kind == TaskKind::Build && task.class == PriorityClass::Queue && !after;
    let prep_s = prepare_s(state, task, host, el.image);
    let longest_s = if (after || drains_for_queue(state, w)) && !own_build {
        if images && spec.kind != TaskKind::Build {
            worst_case_s(state, host, spec, el.accel).unwrap_or(f64::INFINITY)
        } else {
            f64::INFINITY
        }
    } else {
        (prep_s + run_s) * BACKFILL_MARGIN
    };
    let fits =
        drain_left_s(state, host).is_some_and(|left_s| longest_s + cfg.min_remaining_s <= left_s);
    if ready && fits && admit_ready(state, task, host, el.image, &w.adjust).is_ok() {
        return Ok(cand(0.0, true));
    }
    let mut empty = Adjust {
        ignore_load: true,
        ..Default::default()
    };
    for t in &host.active {
        empty.release(&t.spec);
    }
    admit(spec, host, &empty, cfg, state.now).map_err(|reason| WhyNot::Inadmissible { reason })?;
    let running = host.active.iter().map(|t| remaining_s(state, host, t));
    let open_s = running
        .chain(w.placed.iter().map(|(s, _)| *s))
        .fold(0.0, f64::max)
        + w.quiet_ahead_s.max(if after {
            let est = state.estimator();
            est.measurement(spec.requirements.arch, host.id(), &host.class)
                .seconds
        } else {
            0.0
        });
    Ok(cand(open_s + w.backlog_s, false))
}

/// Estimates are not exact: a task counts as this much longer when it has
/// to end before a host is empty.
const BACKFILL_MARGIN: f64 = 1.25;

/// A drain is given up for another host only if that is empty this many
/// seconds sooner.
const CHANGE_OVER_S: f64 = 120.0;
/// Lane work that ends within this many seconds anyway is not stopped.
const STOP_MIN_LEFT_S: f64 = 60.0;

/// A shard that runs alone and that the merge queue waits for.
fn is_urgent(state: &SchedState, task: &QueuedTask) -> bool {
    state.config.quiet_queue_first
        && task.class == PriorityClass::Queue
        && is_quiet_shard(&task.spec)
}

/// After a speed test, for how long what waited meanwhile goes before the
/// next one.
const TURN_S: i64 = 900;

/// For how long the merge queue goes before a speed test that waits. After
/// that nothing starts on the machine before it.
pub const QUEUE_FIRST_S: i64 = 1800;

/// `task` comes after the speed test that waits for `host`: whatever arrives
/// while the host is emptied would keep it busy for ever. What waited while
/// the last one ran goes first, once, and so does the merge queue for
/// [`QUEUE_FIRST_S`].
fn after_measurement(state: &SchedState, task: &QueuedTask, host: &HostState) -> bool {
    host.measure_waits.is_some_and(|since| {
        let queue = task.class == PriorityClass::Queue && state.now - since < QUEUE_FIRST_S;
        !is_measurement(&task.spec) && !queue && !has_turn(state, task, host)
    })
}

/// Speed tests in a row leave their machine open in between: `task` waited
/// while the last one ran, so it is its turn now. Otherwise the next one would
/// find the machine empty and start at once, for as long as there are any.
fn has_turn(state: &SchedState, task: &QueuedTask, host: &HostState) -> bool {
    let since = [task.waiting_since, task.needed_since];
    let since = since.into_iter().flatten().min().unwrap_or(task.created);
    !is_measurement(&task.spec)
        && host
            .last_measured
            .is_some_and(|end| since <= end && state.now - end <= TURN_S)
        && host.shard_lease(state.now).is_none_or(|l| l.measures)
}

/// A speed test, or a build or transfer for one, comes after all other work
/// of this tick: one runs on its machine, or other work has its turn there.
fn yields(state: &SchedState, task: &QueuedTask) -> bool {
    let spec = &task.spec;
    let on = spec.requirements.pin.as_ref();
    (is_measurement(spec) || spec.env.contains_key(fleet_proto::ENV_PERF_SIDE))
        && on
            .and_then(|m| state.host(m))
            .is_some_and(|h| h.measures() || state.queued.iter().any(|q| has_turn(state, q, h)))
}

/// Seconds until the speed test that runs on `host` ends.
fn measure_left_s(state: &SchedState, host: &HostState) -> f64 {
    let running = host.active.iter().filter(|t| is_measurement(&t.spec));
    running
        .map(|t| remaining_s(state, host, t))
        .fold(0.0, f64::max)
}

/// Which hosts a shard that runs alone may consider, of those that could
/// take it:
/// 1. a host that is empty now, whatever the others promise: it costs
///    nothing (guests without acceleration are no place for a test that
///    depends on timing, if there is another);
/// 2. a host that is already held for such shards: they run one after the
///    other, and the fleet empties one host instead of two;
/// 3. a host that may be emptied for it, the one that is done first;
/// 4. else it waits until one of these is there.
///
/// Images are not built for it alone where another host has them.
///
/// A shard of a queue batch (`urgent`) also leaves a held host for one that
/// is empty much sooner.
fn quiet_choice(works: &[Work<'_>], spec: &TaskSpec, urgent: bool, cands: &mut Vec<Candidate>) {
    let builds_key = |c: &Candidate| {
        works[c.idx]
            .host
            .active
            .iter()
            .any(|t| t.spec.kind == TaskKind::Build && same_artifact(&t.spec, spec))
    };
    let ready = |c: &Candidate| c.image == ImageSource::Local;
    // Unless all of those measure speed, which takes long, and an empty
    // builder is done before.
    let measures = |c: &Candidate| {
        let h = works[c.idx].host;
        h.measures() || h.measure_waits.is_some() || h.leases.iter().any(|l| l.measures)
    };
    let stuck = cands.iter().any(ready) && cands.iter().filter(|c| ready(c)).all(measures);
    if stuck {
        let there_s = cands.iter().filter(|c| ready(c)).map(|c| c.finish_s);
        let there_s = there_s.fold(f64::INFINITY, f64::min);
        let free = |c: &Candidate| {
            let w = &works[c.idx];
            c.now
                && c.image == ImageSource::BuildHere
                && w.host.active.is_empty()
                && w.placed.is_empty()
                && c.finish_s + CHANGE_OVER_S < there_s
        };
        if cands.iter().any(free) && !cands.iter().any(|c| c.now && ready(c)) {
            cands.retain(free);
            return;
        }
    }
    if cands.iter().any(ready) {
        cands.retain(|c| c.image != ImageSource::BuildHere || builds_key(c));
    }
    let slow = |c: &Candidate| c.accel == Some(Accel::Tcg);
    if cands.iter().any(|c| !slow(c)) {
        cands.retain(|c| !slow(c));
    }
    let empty = |c: &Candidate| c.now && ready(c);
    if cands.iter().any(empty) {
        cands.retain(empty);
    } else if cands.iter().any(|c| c.window) {
        let held_s = cands
            .iter()
            .filter(|c| c.window)
            .map(|c| c.delay_s)
            .fold(f64::INFINITY, f64::min);
        cands.retain(|c| c.window || (urgent && !c.far && c.delay_s + CHANGE_OVER_S < held_s));
    } else if cands.iter().any(|c| !c.far) {
        cands.retain(|c| !c.far);
    }
}

/// [`admit`] for the task and for the build or transfer it needs first on
/// this host, unless that is under way there already.
fn admit_ready(
    state: &SchedState,
    task: &QueuedTask,
    host: &HostState,
    image: ImageSource,
    adjust: &Adjust,
) -> Result<(), Inadmissible> {
    let spec = &task.spec;
    let prep_mb = match image {
        _ if spec.kind != TaskKind::TestShard => 0,
        ImageSource::None | ImageSource::Local => 0,
        ImageSource::BuildHere => state.prep.build_disk_mb,
        ImageSource::Transfer => state.prep.fetch_mb(host, spec.requirements.arch),
    };
    let under_way = || {
        host.active.iter().any(|t| {
            matches!(t.spec.kind, TaskKind::Build | TaskKind::FetchArtifact)
                && same_artifact(&t.spec, spec)
        })
    };
    if prep_mb <= spec.requirements.disk_mb || under_way() {
        return admit(spec, host, adjust, &state.config, state.now);
    }
    let mut both = spec.clone();
    both.requirements.disk_mb = prep_mb;
    admit(&both, host, adjust, &state.config, state.now)
}

/// The host is being emptied for a shard that runs alone, but `task` is of a
/// higher class (a queue batch beside a lane run): it does not wait for
/// that. Once the shard has waited for `quiet_patience_s` it does, unless
/// `task` is the merge queue's ([`SchedConfig::quiet_queue_first`]
/// (crate::SchedConfig)): that never waits for a lane run.
fn outranks_drain(state: &SchedState, task: &QueuedTask, host: &HostState) -> bool {
    let queue = state.config.quiet_queue_first && task.class == PriorityClass::Queue;
    host.shard_lease(state.now).is_some_and(|l| {
        state.queued.iter().any(|q| {
            q.spec.id == l.holder
                && q.class < task.class
                && (queue || state.now - q.created < state.config.quiet_patience_s)
        })
    })
}

/// `task` is work of the merge queue, and the host empties for a batch that
/// still has other work of its own to do: emptying it keeps lane work away,
/// not what the batch waits for as well.
fn part_of_queue(state: &SchedState, task: &QueuedTask, host: &HostState) -> bool {
    state.config.quiet_queue_first
        && task.class == PriorityClass::Queue
        && host.shard_lease(state.now).is_none_or(|l| {
            state
                .queued
                .iter()
                .any(|q| q.spec.id == l.holder && q.only_quiet_since.is_none())
        })
        && !state
            .queued
            .iter()
            .any(|q| is_urgent(state, q) && q.only_quiet_since.is_some())
}

/// Lane work on `host` that may be stopped so that `task`, which belongs to
/// a queue batch, need not wait for a slot. For a shard of a lane run only
/// those are that run beyond the limit of their lane. Emulated guests are not
/// worth it.
fn queue_stops<'a>(
    state: &SchedState,
    task: &QueuedTask,
    host: &'a HostState,
    accel: Option<Accel>,
) -> BTreeSet<&'a TaskId> {
    let cfg = &state.config;
    let share = (f64::from(guest_limit(host)) * cfg.queue_share.clamp(0.0, 1.0)).ceil() as u32;
    let mine: u32 = host
        .active
        .iter()
        .filter(|t| t.class == PriorityClass::Queue)
        .map(|t| t.spec.requirements.guests)
        .sum();
    let due = task
        .waiting_since
        .is_some_and(|t| state.now - t >= cfg.queue_stop_after_s);
    let queue = task.class == PriorityClass::Queue;
    let lane = task.class == PriorityClass::Lane && task.spec.kind == TaskKind::TestShard;
    if !(queue || lane) || !due || accel == Some(Accel::Tcg) {
        return BTreeSet::new();
    }
    let builds = task.spec.kind == TaskKind::Build;
    host.active
        .iter()
        .filter(|t| {
            let left = || remaining_s(state, host, t);
            t.may_stop
                && (t.extra || (queue && mine < share))
                && match t.spec.kind {
                    TaskKind::TestShard => !builds && left() > STOP_MIN_LEFT_S,
                    TaskKind::Build => builds && left() > cfg.quiet_preempt_build_left_s,
                    _ => false,
                }
        })
        .map(|t| &t.spec.id)
        .collect()
}

fn evaluate(
    state: &SchedState,
    task: &QueuedTask,
    idx: usize,
    w: &Work<'_>,
) -> Result<Candidate, WhyNot> {
    let host = w.host;
    let spec = &task.spec;
    let cfg = &state.config;
    let quiet = is_quiet_shard(spec);
    // On a host that empties for a shard that runs alone, other work may
    // still start if it ends before the host is empty anyway.
    let turn = w.draining.is_none() && has_turn(state, task, host);
    let own = turn || part_of_queue(state, task, host);
    let closing = !quiet
        && (w.quiet_placed
            || (w.draining.is_some() && !own)
            || (!own
                && host.shard_lease(state.now).is_some()
                && !outranks_drain(state, task, host))
            || host.active.iter().any(|t| is_quiet_shard(&t.spec)));
    if closing || after_measurement(state, task, host) {
        return backfill(state, task, idx, w);
    }
    let judge = if quiet {
        eligible
    } else {
        eligible_beside_drain
    };
    let el = judge(task, host, &state.skips, state.now)
        .map_err(|reason| WhyNot::Ineligible { reason })?;
    // One shard that runs alone may queue behind another.
    if let Some(by) = w.reserved_by.as_ref().filter(|_| !quiet) {
        return Err(WhyNot::Reserved { by: by.clone() });
    }
    let run_s = if spec.kind == TaskKind::Build {
        build_run_s(state, host, spec).ok_or(WhyNot::NoBuildEstimate {
            build: state.build_kind(spec.key.as_ref(), host.id()),
        })?
    } else {
        state
            .estimator()
            .task(spec, host.id(), &host.class, el.accel)
            .seconds
    };
    let mut prep_s = prepare_s(state, task, host, el.image);
    if host.measures_planned
        && !turn
        && spec.kind == TaskKind::TestShard
        && matches!(el.image, ImageSource::BuildHere | ImageSource::Transfer)
    {
        // The speed test starts as soon as nothing else runs: before the
        // shard gets its images.
        let arch = spec.requirements.arch;
        prep_s += state
            .estimator()
            .measurement(arch, host.id(), &host.class)
            .seconds;
    }
    let avoided = task.avoid_hosts.contains(host.id());
    let cand = |delay_s: f64, now: bool, preempt: Vec<TaskId>, drain: bool| Candidate {
        idx,
        accel: el.accel,
        image: el.image,
        run_s,
        delay_s,
        finish_s: delay_s + prep_s + run_s,
        now,
        preempt,
        drain,
        avoided,
        overflow: el.overflow,
        far: false,
        window: false,
    };
    let mut admitted = admit_ready(state, task, host, el.image, &w.adjust);
    // The images of a queue batch are made while its shard still waits for a
    // guest slot; it takes none before they are there.
    let prepares = matches!(el.image, ImageSource::BuildHere | ImageSource::Transfer);
    if cfg.quiet_queue_first
        && task.class == PriorityClass::Queue
        && spec.kind == TaskKind::TestShard
        && prepares
        && matches!(admitted, Err(Inadmissible::MaxGuests { .. }))
    {
        let mut no_guest = task.clone();
        no_guest.spec.requirements.guests = 0;
        no_guest.spec.requirements.mem_mb = 0;
        admitted = admit_ready(state, &no_guest, host, el.image, &w.adjust);
    }
    let lease = host.shard_lease(state.now);
    // The host was warm from the work that just ended on it: it cools while
    // it is kept, instead of filling up again. Not for long, though.
    let cooling = quiet
        && matches!(admitted, Err(Inadmissible::ThermalNoPerf))
        && lease.is_some_and(|l| ((state.now - l.since) as f64) < cfg.quiet_drain_max_s);
    if let Err(reason) = &admitted {
        if !reason.is_capacity() && !cooling {
            return Err(WhyNot::Inadmissible {
                reason: reason.clone(),
            });
        }
    }
    let preemptible = |t: &ActiveTask| {
        t.class == PriorityClass::Soak && !t.kept && task.class > PriorityClass::Soak
    };

    if runs_alone(spec, el.image) {
        // The host must be empty: what runs drains first, soak is stopped.
        let busy = !host.active.is_empty() || !w.placed.is_empty();
        if !busy && admitted.is_ok() {
            return Ok(cand(0.0, true, vec![], false));
        }
        let mut delay = w.placed.iter().map(|(s, _)| *s).fold(0.0, f64::max);
        let mut preempt = Vec::new();
        // Seconds until lane work may be stopped for it, if it ever may.
        let after_s = cfg.quiet_preempt_after_s;
        let stop_in_s = task
            .only_quiet_since
            .filter(|_| after_s >= 0 && is_urgent(state, task))
            .map(|t| (t + after_s - state.now).max(0) as f64);
        let mut stoppable: Vec<(&TaskId, f64)> = Vec::new();
        let mut extras: Vec<(&TaskId, f64)> = Vec::new();
        // An emulated guest is slow, and holds up everything else that has to
        // run alone here. Stopping it must cost less than waiting for it.
        let gives_way = |t: &ActiveTask, left: f64| {
            let ran_s = t.started.map_or(0, |s| state.now - s) as f64;
            cfg.emulated_gives_way
                && quiet
                && el.accel != Some(Accel::Tcg)
                && t.may_stop
                && t.spec.kind == TaskKind::TestShard
                && host.accel_for(&t.spec.requirements) == Some(Accel::Tcg)
                && left > run_s.max(ran_s).max(STOP_MIN_LEFT_S)
        };
        for t in &host.active {
            let left = remaining_s(state, host, t);
            let worth_it = match t.spec.kind {
                TaskKind::TestShard => !is_quiet_shard(&t.spec) && left > STOP_MIN_LEFT_S,
                TaskKind::Build => left > cfg.quiet_preempt_build_left_s,
                _ => false,
            };
            if preemptible(t) {
                preempt.push(t.spec.id.clone());
            } else if (t.may_stop && t.extra && worth_it) || gives_way(t, left) {
                extras.push((&t.spec.id, left));
            } else if t.may_stop && worth_it && stop_in_s.is_some() {
                stoppable.push((&t.spec.id, left));
            } else {
                delay = delay.max(left);
            }
        }
        // Not before the rest is about to end: until then it does no harm.
        if stop_in_s == Some(0.0) && delay <= CHANGE_OVER_S {
            preempt.extend(stoppable.iter().map(|(id, _)| (*id).clone()));
        } else {
            for (_, left) in &stoppable {
                delay = delay.max(left.min(stop_in_s.unwrap_or(f64::INFINITY)));
            }
        }
        // Shards over the limit of their lane, and emulated ones, go at any
        // time, but not before that helps either.
        if delay <= CHANGE_OVER_S {
            preempt.extend(extras.iter().map(|(id, _)| (*id).clone()));
        }
        preempt.sort();
        if !quiet {
            return Ok(cand(delay, false, preempt, true));
        }
        delay = delay.max(if cooling { cfg.min_remaining_s } else { 0.0 }) + w.quiet_ahead_s;
        let window = lease.is_some()
            || w.draining.is_some()
            || w.reserved_by.is_some()
            || host.active.iter().any(|t| is_quiet_shard(&t.spec));
        if !window && !is_urgent(state, task) {
            // Emptying a host costs the fleet much more than the shard
            // itself: not again soon after the last time, and not while the
            // host still has long work, unless the job has waited long.
            let pause = host
                .last_drain
                .map_or(0, |t| t + cfg.quiet_pause_s - state.now)
                .max(0);
            let patient = state.now - task.created < cfg.quiet_patience_s;
            // Work of a higher class wants the host as well.
            let outranked = state.queued.iter().any(|q| {
                q.class > task.class && q.spec.requirements.arch == spec.requirements.arch
            });
            let not_now = patient && (outranked || delay > cfg.quiet_drain_max_s);
            if pause > 0 || not_now {
                return Ok(Candidate {
                    far: true,
                    ..cand(delay.max(pause as f64), false, vec![], false)
                });
            }
        }
        return Ok(Candidate {
            window,
            ..cand(delay, false, preempt, true)
        });
    }

    let Err(reason) = admitted else {
        return Ok(cand(0.0, true, vec![], false));
    };
    // Not while its images are on their way: the room would stand empty.
    let ready = matches!(el.image, ImageSource::Local | ImageSource::None);
    let stops = if ready {
        queue_stops(state, task, host, el.accel)
    } else {
        BTreeSet::new()
    };
    // Full for now. Look ahead: release what runs (and what this tick
    // placed), soonest first, until the task fits. Soak tasks can be stopped
    // at once for anything above soak.
    let mut ending: Vec<(f64, &TaskSpec, bool, (u8, i64))> = host
        .active
        .iter()
        .map(|t| {
            let stop = preemptible(t) || stops.contains(&t.spec.id);
            let left = if stop {
                0.0
            } else {
                remaining_s(state, host, t)
            };
            // Soak work goes first, then what is over the limit of its lane,
            // then where stopping it throws away the least.
            let rank = match t {
                t if preemptible(t) => 0,
                t if t.extra => 1,
                _ => 2,
            };
            let lost = (rank, t.started.map_or(0, |s| state.now - s));
            (left, &t.spec, stop, lost)
        })
        .chain(w.placed.iter().map(|(s, spec)| (*s, *spec, false, (0, 0))))
        .collect();
    ending.sort_by(|a, b| {
        a.0.total_cmp(&b.0)
            .then(b.2.cmp(&a.2))
            .then(a.3.cmp(&b.3))
            .then(a.1.id.cmp(&b.1.id))
    });
    let mut ahead = w.adjust;
    ahead.ignore_load = true;
    let mut preempt = Vec::new();
    for (left, spec_, soak, _) in &ending {
        ahead.release(spec_);
        if *soak {
            preempt.push(spec_.id.clone());
        }
        if admit(spec, host, &ahead, cfg, state.now).is_ok() {
            return Ok(cand(left + w.backlog_s, false, preempt, false));
        }
    }
    if ending.is_empty() && admit(spec, host, &ahead, cfg, state.now).is_ok() {
        // Only the load is in the way, with nothing of ours running: it is
        // someone else's load and should pass soon.
        return Ok(cand(
            cfg.min_remaining_s + w.backlog_s,
            false,
            vec![],
            false,
        ));
    }
    // The room that frees up is already spoken for by tasks that wait for
    // this host. Queue behind them, if the task fits the host at all.
    let mut empty = Adjust {
        ignore_load: true,
        ..Default::default()
    };
    for t in &host.active {
        empty.release(&t.spec);
    }
    if admit(spec, host, &empty, cfg, state.now).is_ok() {
        let last = ending.last().map_or(cfg.min_remaining_s, |e| e.0);
        return Ok(cand(last + w.backlog_s, false, preempt, false));
    }
    Err(WhyNot::Inadmissible { reason })
}

/// Nobody else wants the host: a shard over the limit of its lane may have
/// what is free there.
fn spare(state: &SchedState, w: &Work<'_>) -> bool {
    !w.host.measures_planned
        && w.host.measure_waits.is_none()
        && w.reserved_by.is_none()
        && w.draining.is_none()
        && w.host.live_leases(state.now).next().is_none()
}

/// For how long a shard waits for a machine that something passing keeps
/// from it (pressure, a late heartbeat, load that is not the farm's) before
/// it may go to one that is kept for speed tests.
const SPEED_FIRST_WAIT_S: i64 = 600;

/// `host` is kept for speed tests ([`fleet_proto::MachinePolicy`],
/// `speed_first`) and `task` is an ordinary shard that a machine without that
/// setting can take, now or once it has room. Whatever stops all of those for
/// longer (offline, drained, no disk, a skipped command, failed there twice)
/// opens the host again, so nothing starves.
///
/// Not ordinary: the merge queue and what was asked for on this machine.
fn kept_for_speed(state: &SchedState, task: &QueuedTask, host: &HostState) -> bool {
    let spec = &task.spec;
    if !host.view.policy.speed_first
        || spec.kind != TaskKind::TestShard
        || task.class >= PriorityClass::Queue
        || spec.requirements.pin.is_some()
    {
        return false;
    }
    // Emulation is no place for a test that depends on timing.
    let accelerated = is_quiet_shard(spec)
        && host
            .accel_for(&spec.requirements)
            .is_some_and(|a| a != Accel::Tcg);
    let waited_s = state.now - task.waiting_since.unwrap_or(task.created);
    state.hosts.iter().any(|h| {
        if h.view.policy.speed_first {
            return false;
        }
        let Ok(el) = eligible_once_free(task, h, &state.skips, state.now) else {
            return false;
        };
        if accelerated && el.accel == Some(Accel::Tcg) {
            return false;
        }
        let mut empty = Adjust {
            ignore_load: !h.active.is_empty(),
            ..Default::default()
        };
        for t in &h.active {
            empty.release(&t.spec);
        }
        match admit_ready(state, task, h, el.image, &empty) {
            Ok(()) => true,
            Err(Inadmissible::MaxGuests { .. } | Inadmissible::MaxBuilds { .. }) => false,
            Err(reason) => reason.passes() && waited_s < SPEED_FIRST_WAIT_S,
        }
    })
}

/// Lowest finish first; ties go to the host with the most free capacity
/// (free guest slots, then free memory), then to the lower machine id.
fn better(works: &[Work<'_>], a: &Candidate, b: &Candidate) -> Ordering {
    let free = |c: &Candidate| {
        let w = &works[c.idx];
        (
            i64::from(guest_limit(w.host)) - guests_in_use(w.host, &w.adjust),
            free_mem_mb(w.host, &w.adjust),
        )
    };
    a.finish_s
        .total_cmp(&b.finish_s)
        .then_with(|| free(b).cmp(&free(a)))
        .then_with(|| works[a.idx].host.id().cmp(works[b.idx].host.id()))
}

/// One scheduler tick: decides, for every queued task in priority order,
/// whether it starts now and where.
///
/// For each task:
/// 1. every host is checked for eligibility (7.2.1) and admission (7.2.2);
/// 2. each host that can take it now or later gets a cost: the wait for the
///    host + the image preparation + the estimated run time there (7.2.3).
///    The preparation is everything that still has to happen first: the
///    host's own build for a host that builds, the wait for the image set
///    to exist plus the transfer for a host that receives;
/// 3. the lowest finish wins. If that host is busy and another can start the
///    task now, the task starts there instead (7.2.6), provided it finishes
///    there within `backfill_tolerance` times the lowest finish; otherwise
///    it waits for the better host;
/// 4. a task above soak that only waits for soak tasks has them preempted;
///    a quiet or device task gets its lease and waits for the host to drain.
///
/// Test shards that run alone (quiet shards) go before everything else of
/// their class and follow [`quiet_choice`]. A host that is emptied for one is held for all
/// of them, of any job, and they run back to back; meanwhile other work
/// still starts there if it ends before the host is empty ([`backfill`]).
/// Afterwards the host is not emptied again for `quiet_pause_s`.
///
/// Shards over the limit of their lane come last of all and only get what is
/// free on a machine that no exclusive task wants ([`spare`]). They are the
/// first to be stopped: for the merge queue, for a shard of a lane that is
/// within its limit, and for whatever has to run alone.
///
/// A host where the task gave no result before is used when no other can
/// start it soon ([`SchedConfig::avoid_wait_s`](crate::SchedConfig)).
///
/// A machine with the policy `speed_first` gets an ordinary shard only when
/// no other machine can take it, now or later ([`kept_for_speed`]).
///
/// Speed tests run alone as well, and for long. When one ends, the work that
/// waited for its machine meanwhile goes before the next one ([`has_turn`]);
/// nothing else does, but the merge queue for a while
/// ([`after_measurement`]).
///
/// Work of a higher class is not held up by a drain, and no drain begins
/// while it waits, until the shard's job is `quiet_patience_s` old. The
/// merge queue is never held up by a drain for a lane run.
///
/// A quiet shard of a queue batch waits for neither patience nor pause
/// ([`SchedConfig::quiet_queue_first`](crate::SchedConfig)): its host starts
/// to empty at once, only what ends in time by its limits starts beside
/// that, and when the batch waits for nothing else, lane work is stopped.
///
/// With [`SchedConfig::emulated_gives_way`](crate::SchedConfig) lane shards
/// whose guests are emulated do not keep a machine from quiet shards that are
/// shorter: they are stopped and queued again. A quiet shard itself waits up
/// to `quiet_patience_s` for a machine with acceleration.
///
/// Bound: once a quiet shard's job is `quiet_patience_s` old and the pause
/// of a host with its images is over, that host is emptied for it, however
/// long its tasks still run, and nothing starts there that would make that
/// longer. So the shard starts at the latest after the longer of patience
/// and pause, plus the longest task that then runs on the host, plus the
/// quiet shards before it.
pub fn plan(state: &SchedState) -> Plan {
    let mut out = Plan::default();
    let mut works: Vec<Work<'_>> = state
        .hosts
        .iter()
        .map(|host| Work {
            host,
            adjust: Adjust::default(),
            placed: Vec::new(),
            reserved_by: None,
            draining: None,
            queue_drain: false,
            quiet_placed: false,
            quiet_ahead_s: 0.0,
            backlog_s: 0.0,
            preempting: BTreeSet::new(),
        })
        .collect();

    // Leases that ran out (section 9).
    for host in &state.hosts {
        for t in &host.active {
            if t.lease_expires.is_some_and(|e| e <= state.now) {
                let reason = if host.view.state == MachineState::Offline {
                    ReclaimReason::HostOffline
                } else if t.state == TaskState::Leased {
                    ReclaimReason::LeaseExpiredBeforeStart
                } else {
                    ReclaimReason::LeaseExpired
                };
                out.decisions.push(Decision::Reclaim {
                    task: t.spec.id.clone(),
                    machine: host.id().clone(),
                    reason,
                });
            }
        }
    }

    let mut queue: Vec<&QueuedTask> = state.queued.iter().collect();
    // Within a class, shards that run alone come first: they are short, they
    // start only on an empty host, and whatever starts there before them
    // makes them wait. A speed test is long: see [`yields`].
    let last: BTreeSet<&TaskId> = queue
        .iter()
        .filter(|t| yields(state, t))
        .map(|t| &t.spec.id)
        .collect();
    queue.sort_by(|a, b| {
        last.contains(&a.spec.id)
            .cmp(&last.contains(&b.spec.id))
            .then_with(|| b.class.cmp(&a.class))
            .then_with(|| is_quiet_shard(&b.spec).cmp(&is_quiet_shard(&a.spec)))
            .then_with(|| queue_order(a, b))
    });
    // Waiting tasks with their best estimated finish, if any host can take them.
    let mut still_waiting: Vec<(&QueuedTask, Option<f64>)> = Vec::new();
    let tolerance = state.config.effective_backfill_tolerance();
    let mut started: BTreeMap<&str, u32> = BTreeMap::new();
    // Shards over the limit of their lane: once everything else has its
    // place, they may have what is still free.
    let mut over: Vec<&QueuedTask> = Vec::new();
    let mut queue = queue.into_iter();

    loop {
        let (task, extra) = match queue.next() {
            Some(t) => (t, false),
            None => {
                let running = |t: &QueuedTask| {
                    let l = t.lane.as_ref().expect("over the limit of a lane");
                    l.running + started.get(l.name.as_str()).copied().unwrap_or(0)
                };
                // The lane with the fewest first; the order stays otherwise.
                let next = (0..over.len()).min_by_key(|&i| running(over[i]));
                match next {
                    Some(i) => (over.remove(i), true),
                    None => break,
                }
            }
        };
        let spec = &task.spec;
        if let Some(pin) = &spec.requirements.pin {
            let error = match state.host(pin) {
                None => Some(SchedError::PinnedToUnknownMachine {
                    task: spec.id.clone(),
                    machine: pin.clone(),
                }),
                Some(host) => check_image_transfer(spec, host).err(),
            };
            if let Some(error) = error {
                out.decisions.push(Decision::Error {
                    task: spec.id.clone(),
                    error,
                });
                continue;
            }
        }

        let lane = task
            .lane
            .as_ref()
            .filter(|_| spec.kind == TaskKind::TestShard);
        // The reason of a shard that has to wait for its lane.
        let limit = |l: &LaneRoom, works: &[Work<'_>]| Waiting {
            task: spec.id.clone(),
            intended: None,
            est_start_s: None,
            why: works
                .iter()
                .map(|w| {
                    let lane = l.name.clone();
                    (w.host.id().clone(), WhyNot::LaneLimit { lane })
                })
                .collect(),
        };
        if let (Some(l), false) = (lane, extra) {
            // What runs beyond the limit does not hold up a shard that has to
            // run alone: such a shard is never one of those.
            let alone = is_quiet_shard(spec);
            let room = l.shards + if alone { l.extra } else { 0 };
            if started.get(l.name.as_str()).copied().unwrap_or(0) >= room {
                if state.config.lane_extras && !alone {
                    over.push(task);
                } else {
                    out.waiting.push(limit(l, &works));
                }
                continue;
            }
        }
        let mut why: Vec<(MachineId, WhyNot)> = Vec::new();
        let mut cands: Vec<Candidate> = Vec::new();
        for (idx, w) in works.iter().enumerate() {
            if extra && !spare(state, w) {
                continue;
            }
            if kept_for_speed(state, task, w.host) {
                why.push((w.host.id().clone(), WhyNot::SpeedFirst));
                continue;
            }
            match evaluate(state, task, idx, w) {
                Ok(c) => cands.push(c),
                Err(e) => why.push((w.host.id().clone(), e)),
            }
        }
        // A host to avoid is used only when no other host can start the task
        // soon.
        let start_s = |c: &Candidate| c.finish_s - c.run_s;
        let here_s = cands
            .iter()
            .filter(|c| c.avoided)
            .map(start_s)
            .fold(f64::INFINITY, f64::min);
        let waited_s = task.waiting_since.map_or(0, |t| (state.now - t).max(0)) as f64;
        let soon = |c: &Candidate| {
            let later_s = start_s(c) - here_s + if c.now { 0.0 } else { waited_s };
            !c.avoided && later_s <= state.config.avoid_wait_s.max(c.run_s)
        };
        if cands.iter().any(soon) {
            for c in cands.iter().filter(|c| c.avoided) {
                why.push((works[c.idx].host.id().clone(), WhyNot::Avoided));
            }
            cands.retain(|c| !c.avoided);
        }
        // Lane work leaves a machine alone that a speed test waits for, if
        // another one can start it now.
        let wanted = |c: &Candidate| works[c.idx].host.measure_waits.is_some();
        if task.class < PriorityClass::Queue
            && !is_measurement(spec)
            && cands
                .iter()
                .any(|c| c.now && !wanted(c) && c.accel != Some(Accel::Tcg))
        {
            for c in cands.iter().filter(|c| wanted(c)) {
                let finish_s = c.finish_s;
                let machine = works[c.idx].host.id().clone();
                why.push((machine, WhyNot::LaterFinish { finish_s }));
            }
            cands.retain(|c| !wanted(c));
        }
        // A shard that runs alone keeps its machine from everything else, and
        // without acceleration for long: it waits a while for a machine that
        // has it and is only too busy to take anything now.
        if state.config.emulated_gives_way
            && is_quiet_shard(spec)
            && task.class < PriorityClass::Queue
            && state.now - task.created < state.config.quiet_patience_s
            && cands.iter().all(|c| c.accel == Some(Accel::Tcg))
            && why.iter().any(|(m, w)| {
                let fast = |h: &HostState| {
                    h.accel_for(&spec.requirements)
                        .is_some_and(|a| a != Accel::Tcg)
                };
                matches!(w, WhyNot::Inadmissible { reason } if reason.passes())
                    && state.host(m).is_some_and(fast)
            })
        {
            for c in cands.drain(..) {
                why.push((works[c.idx].host.id().clone(), WhyNot::Emulated));
            }
        }
        if is_quiet_shard(spec) {
            let before: Vec<(usize, f64)> = cands.iter().map(|c| (c.idx, c.finish_s)).collect();
            quiet_choice(&works, spec, is_urgent(state, task), &mut cands);
            for (idx, finish_s) in before {
                if !cands.iter().any(|c| c.idx == idx) {
                    let machine = works[idx].host.id().clone();
                    why.push((machine, WhyNot::LaterFinish { finish_s }));
                }
            }
        }
        // A host that is already draining for the task stays its host, unless
        // another one can start it now: changing over would waste the drain.
        let holds = |c: &Candidate| {
            works[c.idx]
                .host
                .live_leases(state.now)
                .any(|l| l.holder == spec.id)
        };
        if cands.iter().any(holds) {
            let held_s = cands
                .iter()
                .filter(|c| holds(c))
                .map(|c| c.delay_s)
                .fold(f64::INFINITY, f64::min);
            let sooner = |c: &Candidate| {
                is_urgent(state, task) && !c.far && c.delay_s + CHANGE_OVER_S < held_s
            };
            for c in cands.iter().filter(|c| !c.now && !holds(c) && !sooner(c)) {
                let finish_s = c.finish_s;
                why.push((
                    works[c.idx].host.id().clone(),
                    WhyNot::LaterFinish { finish_s },
                ));
            }
            cands.retain(|c| c.now || holds(c) || sooner(c));
        }
        // An overflow builder takes a build only when the regular builder
        // that would be done first cannot start it now, and the overflow
        // builder is done before every regular one, their wait included.
        let mut overflow_note = None;
        if cands.iter().any(|c| c.overflow) {
            let regular = cands
                .iter()
                .filter(|c| !c.overflow)
                .min_by(|a, b| better(&works, a, b))
                .map(|c| (works[c.idx].host.id().clone(), c.now, c.delay_s, c.finish_s));
            let needed = |c: &Candidate| match &regular {
                None => true,
                Some((_, now, _, finish_s)) => !now && c.finish_s < *finish_s,
            };
            for c in cands.iter().filter(|c| c.overflow && !needed(c)) {
                why.push((
                    works[c.idx].host.id().clone(),
                    WhyNot::OverflowNotNeeded {
                        finish_s: c.finish_s,
                        regular_finish_s: regular.as_ref().map_or(0.0, |r| r.3),
                    },
                ));
            }
            cands.retain(|c| !c.overflow || needed(c));
            overflow_note = Some(PlaceReason::Overflow {
                regular: regular.as_ref().map(|r| r.0.clone()),
                regular_wait_s: regular.as_ref().map_or(0, |r| r.2.round() as u64),
                regular_finish_s: regular.as_ref().map_or(0, |r| r.3.round() as u64),
            });
        }
        cands.sort_by(|a, b| better(&works, a, b));

        let best_finish_s = cands.first().map(|c| c.finish_s);
        let chosen = match cands.first() {
            None => None,
            Some(best) if best.now => Some(0),
            Some(best) => cands
                .iter()
                .position(|c| c.now && finishes_soon_enough(c.finish_s, best.finish_s, tolerance)),
        };

        if let Some(i) = chosen {
            let c = &cands[i];
            let reason = if let (true, Some(note)) = (c.overflow, overflow_note.clone()) {
                note
            } else if cands.len() == 1 {
                PlaceReason::OnlyCandidate
            } else if i == 0 {
                PlaceReason::LowestFinish
            } else {
                PlaceReason::StartsNow {
                    preferred: works[cands[0].idx].host.id().clone(),
                }
            };
            let w = &mut works[c.idx];
            w.adjust.take(spec);
            w.placed.push((c.run_s, spec));
            if c.image == ImageSource::BuildHere && has_turn(state, task, w.host) {
                // Its build goes before that of the next speed test.
                w.adjust.builds += 1;
            }
            if let Some(l) = lane {
                *started.entry(l.name.as_str()).or_default() += 1;
            }
            if runs_alone(spec, c.image) {
                w.reserved_by = Some(spec.id.clone());
                w.quiet_placed = is_quiet_shard(spec);
            }
            out.decisions.push(Decision::Place {
                task: spec.id.clone(),
                machine: w.host.id().clone(),
                accel: c.accel,
                image: c.image,
                reason,
                est_run_s: c.run_s,
                est_finish_s: c.finish_s,
                extra,
            });
            continue;
        }
        if let (Some(l), true) = (lane, extra) {
            // It keeps no machine for itself.
            out.waiting.push(limit(l, &works));
            continue;
        }

        // The task waits. Say for what, and prepare its host.
        let mut waiting = Waiting {
            task: spec.id.clone(),
            intended: None,
            est_start_s: None,
            why: Vec::new(),
        };
        for (i, c) in cands.iter().enumerate() {
            let machine = works[c.idx].host.id().clone();
            if i > 0 {
                let finish_s = c.finish_s;
                let best_finish_s = best_finish_s.unwrap_or(finish_s);
                let reason = if c.now {
                    WhyNot::TooSlow {
                        finish_s,
                        best_finish_s,
                    }
                } else {
                    WhyNot::LaterFinish { finish_s }
                };
                why.push((machine, reason));
                continue;
            }
            waiting.intended = Some(machine.clone());
            waiting.est_start_s = Some(c.delay_s);
            let w = &mut works[c.idx];
            for soak in &c.preempt {
                if w.preempting.insert(soak.clone()) {
                    out.decisions.push(Decision::Preempt {
                        task: soak.clone(),
                        machine: machine.clone(),
                        for_task: spec.id.clone(),
                    });
                }
            }
            let reason = if c.drain {
                let kind = spec.requirements.exclusive;
                let quiet = is_quiet_shard(spec);
                // The first shard that waits for the host holds the lease
                // for all of them.
                let first = !quiet || w.draining.is_none();
                if first && !w.host.live_leases(state.now).any(|l| l.holder == spec.id) {
                    out.decisions.push(Decision::Lease {
                        task: spec.id.clone(),
                        machine: machine.clone(),
                        kind,
                    });
                }
                if quiet {
                    w.draining.get_or_insert_with(|| spec.id.clone());
                    w.queue_drain |= is_urgent(state, task);
                    w.quiet_ahead_s += c.run_s;
                } else {
                    w.reserved_by = Some(spec.id.clone());
                }
                let behind = w
                    .host
                    .active
                    .iter()
                    .filter(|t| !c.preempt.contains(&t.spec.id))
                    .map(|t| (remaining_s(state, w.host, t), &t.spec.id))
                    .max_by(|a, b| a.0.total_cmp(&b.0))
                    .map(|(_, id)| id.clone());
                WhyNot::Draining {
                    free_in_s: c.delay_s,
                    behind,
                }
            } else if c.far {
                if !is_quiet_shard(spec) {
                    let slots = guest_limit(w.host).max(1);
                    w.backlog_s += c.run_s / f64::from(slots);
                }
                WhyNot::Busy {
                    free_in_s: c.delay_s,
                }
            } else {
                // Keep the room this task waits for out of reach of the
                // tasks after it, and make them queue behind it.
                w.adjust.keep_for(spec, state.config.waiting_adds_up);
                let slots = match spec.kind {
                    TaskKind::Build => w.host.view.policy.max_parallel_builds,
                    _ => guest_limit(w.host),
                };
                let share =
                    (f64::from(spec.requirements.guests.max(1)) / f64::from(slots.max(1))).min(1.0);
                w.backlog_s += c.run_s * share;
                if c.preempt.is_empty() {
                    WhyNot::Busy {
                        free_in_s: c.delay_s,
                    }
                } else {
                    WhyNot::AwaitingPreemption
                }
            };
            why.push((machine, reason));
        }
        // Report in snapshot order.
        let pos = |m: &MachineId| state.hosts.iter().position(|h| h.id() == m);
        why.sort_by_key(|(m, _)| pos(m));
        waiting.why = why;
        out.waiting.push(waiting);
        still_waiting.push((task, best_finish_s));
    }

    // Tasks nobody can take beside empty hosts that are in the way
    // themselves.
    for w in &out.waiting {
        if w.intended.is_some() {
            continue;
        }
        let Some(task) = state.queued.iter().find(|q| q.spec.id == w.task) else {
            continue;
        };
        for (machine, why) in &w.why {
            let empty = works
                .iter()
                .any(|x| x.host.id() == machine && x.host.active.is_empty() && x.placed.is_empty());
            let pinned = task.spec.requirements.pin.as_ref() == Some(machine);
            let named = match why {
                WhyNot::Inadmissible { .. } => empty,
                WhyNot::Ineligible { reason } => {
                    pinned
                        && !matches!(
                            reason,
                            Ineligible::NotOnline { .. }
                                | Ineligible::LeaseHeld { .. }
                                | Ineligible::RetryExcluded
                        )
                }
                _ => false,
            };
            if named {
                out.stalled.push(Stalled {
                    task: w.task.clone(),
                    machine: machine.clone(),
                    why: why.clone(),
                });
            }
        }
    }

    // The balance metric: a host that got nothing although starting a task
    // that still waits there would not finish it later than waiting does.
    for w in &works {
        if !w.placed.is_empty() || w.reserved_by.is_some() || w.draining.is_some() {
            continue;
        }
        let would_help = |(t, best): &(&QueuedTask, Option<f64>)| {
            if kept_for_speed(state, t, w.host) {
                return false;
            }
            let Ok(el) = eligible(t, w.host, &state.skips, state.now) else {
                return false;
            };
            if admit(
                &t.spec,
                w.host,
                &Adjust::default(),
                &state.config,
                state.now,
            )
            .is_err()
                || (t.spec.requirements.exclusive != Exclusive::None && !w.host.active.is_empty())
            {
                return false;
            }
            let finish_s = prepare_s(state, t, w.host, el.image)
                + state
                    .estimator()
                    .task(&t.spec, w.host.id(), &w.host.class, el.accel)
                    .seconds;
            best.is_none_or(|best| finishes_soon_enough(finish_s, best, tolerance))
        };
        if still_waiting.iter().any(would_help) {
            out.idle_while_work_waits.push(w.host.id().clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::HeldLease;
    use crate::testkit::*;
    use crate::SchedConfig;
    use fleet_proto::{Arch, HealthFlag};

    /// Names of `n` commands; with no history each is estimated at 60 s.
    fn cmds(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("c{i:02}")).collect()
    }

    /// A task with `n` commands (n x 60 s where the speed factor is 1).
    fn task(id: &str, arch: Arch, n: usize) -> QueuedTask {
        let names = cmds(n);
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        shard(id, arch, &refs)
    }

    /// A task that only accepts hardware acceleration (no TCG).
    fn hw(id: &str, arch: Arch, n: usize) -> QueuedTask {
        let mut t = task(id, arch, n);
        t.spec.requirements.accel = vec![Accel::Hvf, Accel::Kvm];
        t
    }

    fn with_class(mut t: QueuedTask, class: PriorityClass) -> QueuedTask {
        t.class = class;
        t
    }

    /// Fills every guest slot of the host with running lane tasks of `n` commands.
    fn fill(h: &mut HostState, n: usize) {
        let arch = h.view.info.as_ref().unwrap().arch;
        for i in 0..h.view.policy.max_guests {
            let t = task(&format!("run-{}-{i}", h.id()), arch, n);
            run_on(h, &t, 0);
        }
    }

    /// All hosts hold the image set of `t`, so image preparation costs nothing.
    fn all_have_key(hosts: &mut [HostState], t: &QueuedTask) {
        for h in hosts {
            have_key(h, t);
        }
    }

    fn places(p: &Plan) -> Vec<(&str, &str)> {
        p.decisions
            .iter()
            .filter_map(|d| match d {
                Decision::Place { task, machine, .. } => Some((task.as_str(), machine.as_str())),
                _ => None,
            })
            .collect()
    }

    fn why<'a>(p: &'a Plan, task: &str, machine: &str) -> &'a WhyNot {
        let w = p
            .waiting_for(task)
            .unwrap_or_else(|| panic!("{task} does not wait"));
        &w.why
            .iter()
            .find(|(m, _)| m.as_str() == machine)
            .unwrap_or_else(|| panic!("no entry for {machine}"))
            .1
    }

    #[test]
    fn lane_waiting_for_the_mac_moves_to_an_idle_pi() {
        // Tick 1: the mac and both Pis are full. The lane's shard waits for
        // the mac, which frees up first.
        let t = hw("lane", Arch::Aarch64, 1);
        let (mut m, mut p1, mut p2) = (mac(), pi1(), pi2());
        have_key(&mut m, &t);
        fill(&mut m, 10); // 600 s left
        fill(&mut p1, 20); // 1200 s left
        fill(&mut p2, 20);
        let tick1 = plan(&state(
            vec![desktop(), m.clone(), p1.clone(), p2.clone()],
            vec![t.clone()],
        ));
        assert!(places(&tick1).is_empty());
        let w = tick1.waiting_for("lane").unwrap();
        assert_eq!(w.intended, Some("mac".into()));
        assert_eq!(w.est_start_s, Some(600.0));
        assert!(matches!(
            why(&tick1, "lane", "pi1"),
            WhyNot::LaterFinish { .. }
        ));
        assert!(tick1.idle_while_work_waits.is_empty());

        // Tick 2: a Pi slot frees up while the mac is still full. The shard
        // is still only queued, so it moves at once.
        let mut p1_free = pi1();
        run_on(&mut p1_free, &task("run-pi1-0", Arch::Aarch64, 20), 0);
        let tick2 = plan(&state(vec![desktop(), m, p1_free, p2], vec![t]));
        assert_eq!(places(&tick2), [("lane", "pi1")]);
        match &tick2.decisions[0] {
            Decision::Place {
                image,
                accel,
                reason,
                ..
            } => {
                assert_eq!(*image, ImageSource::Transfer);
                assert_eq!(*accel, Some(Accel::Kvm));
                assert_eq!(*reason, PlaceReason::LowestFinish);
            }
            d => panic!("{d:?}"),
        }
        assert!(tick2.waiting.is_empty());
    }

    /// A lane shard of ten commands (600 s) with the mac full for `mac_left` s.
    fn mac_or_pi(mac_left: i64, cfg: impl Fn(&mut SchedState)) -> Plan {
        let t = hw("lane", Arch::Aarch64, 10);
        let mut m = mac();
        have_key(&mut m, &t);
        m.view.policy.max_guests = 1;
        run_on(&mut m, &task("busy", Arch::Aarch64, 5), 300 - mac_left);
        let mut s = state(vec![m, pi1()], vec![t]);
        cfg(&mut s);
        plan(&s)
    }

    #[test]
    fn backfill_compares_finish_times() {
        // The mac holds the images and finishes the shard 600 s after it
        // frees up; the idle Pi needs 60 s for the transfer first: 660 s.
        // The mac is free in 300 s: the Pi simply has the lowest finish.
        let p = mac_or_pi(300, |_| {});
        assert_eq!(places(&p), [("lane", "pi1")]);
        assert!(matches!(
            &p.decisions[0],
            Decision::Place { reason: PlaceReason::LowestFinish, est_finish_s, .. } if *est_finish_s == 660.0
        ));

        // The mac is free in 60 s (finish 660 s there too): a tie, and the
        // host that starts now is as good as the one to wait for.
        let p = mac_or_pi(60, |_| {});
        assert_eq!(places(&p), [("lane", "pi1")]);

        // (tolerance, slowdown override, starts on the Pi) with the mac free
        // in 30 s, so waiting for it ends at 630 s and the Pi at 660 s.
        let cases = [
            (1.0, None, false), // the default: lowest finish wins, it waits
            (1.04, None, false),
            (1.05, None, true), // 660 <= 630 x 1.05
            (2.0, None, true),
            (f64::INFINITY, None, true), // always start where there is room
            (1.0, Some(1.05), true),     // the old knob overrides the tolerance
            (2.0, Some(1.0), false),
            (0.5, None, false), // below 1 counts as 1
            (f64::NAN, None, false),
        ];
        for (tolerance, slowdown, starts) in cases {
            let p = mac_or_pi(30, |s| {
                s.config.backfill_tolerance = tolerance;
                s.config.backfill_max_slowdown = slowdown;
            });
            let what = format!("tolerance {tolerance} slowdown {slowdown:?}");
            if starts {
                assert_eq!(places(&p), [("lane", "pi1")], "{what}");
                assert!(
                    matches!(
                        &p.decisions[0],
                        Decision::Place { reason: PlaceReason::StartsNow { preferred }, .. } if preferred.as_str() == "mac"
                    ),
                    "{what}"
                );
            } else {
                assert!(places(&p).is_empty(), "{what}");
                assert_eq!(
                    p.waiting_for("lane").unwrap().intended,
                    Some("mac".into()),
                    "{what}"
                );
                assert_eq!(
                    why(&p, "lane", "pi1"),
                    &WhyNot::TooSlow {
                        finish_s: 660.0,
                        best_finish_s: 630.0
                    },
                    "{what}"
                );
            }
            // Either way the Pi is not "idle while work waits": where it
            // does not get the shard it would only finish it later.
            assert!(p.idle_while_work_waits.is_empty(), "{what}");
        }
    }

    /// A running build of the image set of `t` (or of another key).
    fn build_task(id: &str, t: &QueuedTask, key: &str) -> QueuedTask {
        let mut b = task(id, t.spec.requirements.arch, 0);
        b.spec.kind = TaskKind::Build;
        b.spec.key = Some(fleet_proto::BuildKey::new(key));
        b.spec.requirements.accel.clear();
        b.spec.requirements.guests = 0;
        b.spec.requirements.image_policy = fleet_proto::ImagePolicy::NoImages;
        b
    }

    #[test]
    fn image_preparation_counts_what_still_has_to_happen() {
        // A shard of ten commands (600 s on the mac and on a Pi), pinned to
        // `on`. A build takes 450 s on the mac and the desktop; a transfer
        // to a Pi 60 s. `building` is (host, key, seconds the build already
        // runs); `keyed` are the hosts that hold the image set.
        type Case = (
            &'static str,
            &'static [&'static str],
            &'static [(&'static str, &'static str, i64)],
            &'static [&'static str],
            ImageSource,
            f64,
        );
        use ImageSource::*;
        let cases: &[Case] = &[
            // Receiving host: wait for the image set to exist, then transfer.
            ("pi1", &["pi1"], &[], &[], Transfer, 450.0 + 60.0 + 600.0), // no builder online: the default build
            (
                "pi1",
                &["pi1", "mac"],
                &[],
                &[],
                Transfer,
                450.0 + 60.0 + 600.0,
            ), // the mac would build it
            (
                "pi1",
                &["pi1", "mac"],
                &[],
                &["mac"],
                Transfer,
                60.0 + 600.0,
            ), // it exists already
            (
                "pi1",
                &["pi1", "mac"],
                &[],
                &["pi2"],
                Transfer,
                60.0 + 600.0,
            ), // wherever it is
            (
                "pi1",
                &["pi1", "mac"],
                &[("mac", "k1", 300)],
                &[],
                Transfer,
                150.0 + 60.0 + 600.0,
            ), // being built
            (
                "pi1",
                &["pi1", "mac"],
                &[("mac", "k1", 449)],
                &[],
                Transfer,
                30.0 + 60.0 + 600.0,
            ), // at least min_remaining_s
            // The mac's only build slot is taken by another key for 150 s more.
            (
                "pi1",
                &["pi1", "mac"],
                &[("mac", "other", 300)],
                &[],
                Transfer,
                150.0 + 450.0 + 60.0 + 600.0,
            ),
            // ... but the idle desktop can build it at once.
            (
                "pi1",
                &["pi1", "mac", "desktop"],
                &[("mac", "other", 300)],
                &[],
                Transfer,
                450.0 + 60.0 + 600.0,
            ),
            ("pi1", &["pi1", "mac"], &[], &["pi1"], Local, 600.0),
            // Build-here host: its own build first.
            ("mac", &["mac"], &[], &[], BuildHere, 450.0 + 600.0),
            (
                "mac",
                &["mac", "desktop"],
                &[],
                &["desktop"],
                BuildHere,
                450.0 + 600.0,
            ), // another host's build does not count (4.3)
            (
                "mac",
                &["mac"],
                &[("mac", "k1", 300)],
                &[],
                BuildHere,
                150.0 + 600.0,
            ), // already running: the rest
            (
                "mac",
                &["mac"],
                &[("mac", "other", 300)],
                &[],
                BuildHere,
                150.0 + 450.0 + 600.0,
            ), // behind another build
            ("mac", &["mac"], &[], &["mac"], Local, 600.0),
        ];
        for (on, hosts, building, keyed, image, finish) in cases {
            let mut t = hw("t", Arch::Aarch64, 10);
            t.spec.requirements.pin = Some((*on).into());
            let mut fleet: Vec<HostState> = fleet()
                .into_iter()
                .chain([pi2()])
                .filter(|h| hosts.contains(&h.id().as_str()) || keyed.contains(&h.id().as_str()))
                .collect();
            fleet.dedup_by(|a, b| a.id() == b.id());
            for h in &mut fleet {
                if keyed.contains(&h.id().as_str()) {
                    have_key(h, &t);
                }
                for (host, key, elapsed) in *building {
                    if h.id().as_str() == *host {
                        run_on(h, &build_task("build", &t, key), *elapsed);
                    }
                }
            }
            let what = format!("on {on} of {hosts:?}, building {building:?}, keyed {keyed:?}");
            let p = plan(&state(fleet, vec![t]));
            match &p.decisions[..] {
                [Decision::Place {
                    machine,
                    image: got,
                    est_run_s,
                    est_finish_s,
                    ..
                }] => {
                    assert_eq!(machine.as_str(), *on, "{what}");
                    assert_eq!(
                        (*got, *est_run_s, *est_finish_s),
                        (*image, 600.0, *finish),
                        "{what}"
                    );
                }
                d => panic!("{what}: {d:?}"),
            }
        }

        // The reproducer: nobody has built the key. The Pis cannot have it
        // before a builder is done (450 s) and then need the transfer, so
        // the idle mac, which builds it anyway, also runs the shards.
        let shards: Vec<QueuedTask> = (0..2)
            .map(|i| task(&format!("s{i}"), Arch::Aarch64, 10))
            .collect();
        let p = plan(&state(fleet(), shards.clone()));
        assert_eq!(places(&p), [("s0", "mac"), ("s1", "mac")]);
        // Once the key exists (here: on the busy mac) the Pis are the way out.
        let mut m = mac();
        have_key(&mut m, &shards[0]);
        fill(&mut m, 100);
        let p = plan(&state(vec![desktop(), m, pi1(), pi2()], shards));
        assert_eq!(places(&p), [("s0", "pi1"), ("s1", "pi2")]);
    }

    /// `b` waits for `h` and may go to no other machine.
    fn waits_for(h: &mut HostState, b: &QueuedTask) {
        h.waiting_builds.push(WaitingBuild {
            spec: b.spec.clone(),
            class: b.class,
            priority: b.priority,
            created: b.created,
        });
    }

    #[test]
    fn builds_that_wait_for_a_machine_go_before_a_new_one() {
        // A build takes 450 s on the desktop, which makes one at a time.
        let t = task("t", Arch::X86_64, 1);
        let other = |id: &str, key: &str| build_task(id, &t, key);
        let own = |h: HostState, t: &QueuedTask| {
            let s = state(vec![h], vec![]);
            own_build_s(&s, &s.hosts[0], t)
        };
        let host = |waiting: &[&QueuedTask], slots: u32| {
            let mut h = desktop();
            h.view.policy.max_parallel_builds = slots;
            waiting.iter().for_each(|b| waits_for(&mut h, b));
            h
        };
        let (a, b, c) = (other("a", "ka"), other("b", "kb"), other("c", "kc"));
        assert_eq!(own(host(&[], 1), &t), 450.0);
        assert_eq!(own(host(&[&a], 1), &t), 2.0 * 450.0);
        assert_eq!(own(host(&[&a, &b], 1), &t), 3.0 * 450.0);
        // Two at a time: the third waits for the first two, the fourth too.
        assert_eq!(own(host(&[&a], 2), &t), 450.0);
        assert_eq!(own(host(&[&a, &b], 2), &t), 2.0 * 450.0);
        assert_eq!(own(host(&[&a, &b, &c], 2), &t), 2.0 * 450.0);
        // Behind what runs there as well.
        let mut h = host(&[&a], 1);
        run_on(&mut h, &b, 300);
        assert_eq!(own(h, &t), 150.0 + 2.0 * 450.0);
        // What is less important or came later waits behind this one.
        let mut later = a.clone();
        later.created = t.created + 1;
        assert_eq!(own(host(&[&later], 1), &t), 450.0);
        let mut queue = t.clone();
        queue.class = PriorityClass::Queue;
        assert_eq!(own(host(&[&a, &b], 1), &queue), 450.0);
        // Its own build keeps its place when a batch waits for it too, and
        // is not counted twice.
        let mut mine = other("mine", "k1");
        assert_eq!(own(host(&[&mine], 1), &t), 450.0);
        mine.class = PriorityClass::Queue;
        assert_eq!(own(host(&[&a, &mine], 1), &t), 450.0);
    }

    #[test]
    fn a_shard_waits_for_the_machine_with_its_images_not_behind_other_builds() {
        // The mac has the images, but its only place is taken for 1800 s. The
        // desktop is free and would have to build them (450 s) and run the
        // shard without acceleration, which is sooner still.
        let mut t = task("t", Arch::Aarch64, 1);
        t.created = NOW - 10;
        let mut m = mac();
        m.view.policy.max_guests = 1;
        have_key(&mut m, &t);
        run_on(&mut m, &hw("long", Arch::Aarch64, 30), 0);
        let p = plan(&state(vec![desktop(), m.clone()], vec![t.clone()]));
        assert_eq!(places(&p), [("t", "desktop")]);
        // Not when four more builds wait there already.
        let mut busy = desktop();
        for i in 0..4 {
            waits_for(
                &mut busy,
                &build_task(&format!("b{i}"), &t, &format!("k-b{i}")),
            );
        }
        let p = plan(&state(vec![busy, m], vec![t]));
        assert!(places(&p).is_empty(), "{:?}", p.decisions);
        assert_eq!(p.waiting_for("t").unwrap().intended, Some("mac".into()));
    }

    #[test]
    fn lowest_estimated_finish_wins() {
        // (hosts that hold the key, a64 task, expected host, why)
        let t = task("t", Arch::Aarch64, 10);
        let cases: Vec<(Vec<HostState>, &[&str], &str)> = vec![
            // Same run time on mac and Pi (speed 1): the mac has no transfer to wait for.
            (vec![desktop(), mac(), pi1()], &["mac", "desktop"], "mac"),
            // Nobody holds the key: the mac builds (450 s) and runs; the Pi
            // would wait for that same build and then for the transfer.
            (vec![desktop(), mac(), pi1()], &[], "mac"),
            // Desktop TCG is about six times slower than anything else.
            (vec![desktop(), pi1()], &["desktop"], "pi1"),
            // But it is the fallback when it is all there is.
            (vec![desktop(), laptop()], &["desktop"], "desktop"),
        ];
        for (mut hosts, keyed, want) in cases {
            for h in hosts
                .iter_mut()
                .filter(|h| keyed.contains(&h.id().as_str()))
            {
                have_key(h, &t);
            }
            let p = plan(&state(hosts, vec![t.clone()]));
            assert_eq!(places(&p), [("t", want)], "keys on {keyed:?}");
        }
    }

    #[test]
    fn cost_is_queue_time_plus_run_time_over_speed_plus_transfer() {
        let t = task("t", Arch::Aarch64, 10);
        let find = |p: &Plan| match &p.decisions[0] {
            Decision::Place {
                est_run_s,
                est_finish_s,
                image,
                ..
            } => (*est_run_s, *est_finish_s, *image),
            d => panic!("{d:?}"),
        };
        // Pi: 600 s run, 60 s default transfer, once the image set exists
        // (here it is on the other Pi).
        let mut holder = pi2();
        have_key(&mut holder, &t);
        holder.view.state = MachineState::Draining;
        assert_eq!(
            find(&plan(&state(vec![pi1(), holder.clone()], vec![t.clone()]))),
            (600.0, 660.0, ImageSource::Transfer)
        );
        // A measured transfer time replaces the default.
        let mut p = pi1();
        p.transfer_s = Some(200.0);
        assert_eq!(
            find(&plan(&state(vec![p, holder], vec![t.clone()]))).1,
            800.0
        );
        // Mac building itself: no transfer, but the build comes first.
        assert_eq!(
            find(&plan(&state(vec![mac()], vec![t.clone()]))),
            (600.0, 1050.0, ImageSource::BuildHere)
        );
        // Desktop TCG: run time divided by the seeded speed factor 0.16.
        let mut d = desktop();
        have_key(&mut d, &t);
        let (run, finish, image) = find(&plan(&state(vec![d], vec![t.clone()])));
        assert!(
            (run - 3750.0).abs() < 1e-6 && (finish - 3750.0).abs() < 1e-6,
            "{run} {finish}"
        );
        assert_eq!(image, ImageSource::Local);
        // History on the host class replaces the scaled estimate.
        let mut d = desktop();
        have_key(&mut d, &t);
        let mut s = state(vec![d], vec![t.clone()]);
        for c in &t.spec.commands {
            s.history.record(
                &c.name,
                &crate::HostClass::new("desktop"),
                Some(Accel::Tcg),
                100.0,
            );
        }
        assert_eq!(find(&plan(&s)).0, 1000.0);
    }

    #[test]
    fn ties_go_to_the_host_with_most_free_capacity() {
        let t = hw("t", Arch::Aarch64, 1);
        // Both Pis idle: equal in everything, the lower id wins.
        let p = plan(&state(vec![pi2(), pi1()], vec![t.clone()]));
        assert_eq!(places(&p), [("t", "pi1")]);
        // pi1 already runs a guest: pi2 has more free slots.
        let mut busy = pi1();
        run_on(&mut busy, &task("r", Arch::Aarch64, 5), 0);
        let p = plan(&state(vec![busy, pi2()], vec![t.clone()]));
        assert_eq!(places(&p), [("t", "pi2")]);
        // Same slots, less free memory on pi1.
        let mut tight = pi1();
        snap(&mut tight).mem_free_mb -= 1024;
        let p = plan(&state(vec![tight, pi2()], vec![t]));
        assert_eq!(places(&p), [("t", "pi2")]);
    }

    #[test]
    fn tasks_spread_over_hosts_within_one_tick() {
        // Four tasks, two Pis with two slots each: all start, two per Pi.
        let tasks: Vec<QueuedTask> = (0..4)
            .map(|i| hw(&format!("t{i}"), Arch::Aarch64, 1))
            .collect();
        let p = plan(&state(vec![pi1(), pi2()], tasks.clone()));
        assert_eq!(
            places(&p),
            [("t0", "pi1"), ("t1", "pi2"), ("t2", "pi1"), ("t3", "pi2")]
        );
        // A fifth does not fit: admission counts what this tick already placed.
        let mut five = tasks;
        five.push(hw("t4", Arch::Aarch64, 1));
        let p = plan(&state(vec![pi1(), pi2()], five));
        assert_eq!(places(&p).len(), 4);
        assert_eq!(why(&p, "t4", "pi1"), &WhyNot::Busy { free_in_s: 60.0 });
        assert!(matches!(why(&p, "t4", "pi2"), WhyNot::LaterFinish { .. }));
        assert!(p.idle_while_work_waits.is_empty());
    }

    #[test]
    fn priority_order_is_class_then_priority_then_age() {
        use PriorityClass::*;
        // One slot. (id, class, priority, created): the first of each pair must win.
        let mk = |id: &str, class, priority, created| {
            let mut t = with_class(hw(id, Arch::Aarch64, 1), class);
            t.priority = priority;
            t.created = created;
            t
        };
        let cases = [
            (
                mk("queue", Queue, 0, NOW),
                mk("device", Device, 9, NOW - 900),
            ),
            (mk("device", Device, 0, NOW), mk("lane", Lane, 9, NOW - 900)),
            (mk("lane", Lane, 0, NOW), mk("soak", Soak, 9, NOW - 900)),
            (mk("high", Lane, 5, NOW), mk("low", Lane, 4, NOW - 900)),
            (mk("old", Lane, 5, NOW - 10), mk("new", Lane, 5, NOW - 9)),
            (mk("a", Lane, 5, NOW), mk("b", Lane, 5, NOW)),
        ];
        for (first, second) in cases {
            let mut one_slot = pi1();
            one_slot.view.policy.max_guests = 1;
            for order in [
                vec![first.clone(), second.clone()],
                vec![second.clone(), first.clone()],
            ] {
                let p = plan(&state(vec![one_slot.clone()], order));
                assert_eq!(places(&p), [(first.spec.id.as_str(), "pi1")]);
                assert_eq!(p.waiting.len(), 1);
                assert_eq!(p.waiting[0].task, second.spec.id);
            }
        }
    }

    #[test]
    fn higher_priority_takes_the_better_host_from_queued_tasks() {
        // A lane shard would get the idle mac; a queue leg arriving in the
        // same tick takes it and the lane shard moves to the Pi.
        let lane = hw("lane", Arch::Aarch64, 5);
        let queue = with_class(hw("queue", Arch::Aarch64, 5), PriorityClass::Queue);
        let (mut m, mut p) = (mac(), pi1());
        m.view.policy.max_guests = 1;
        p.view.policy.max_guests = 1;
        have_key(&mut m, &lane);
        let alone = plan(&state(vec![m.clone(), p.clone()], vec![lane.clone()]));
        assert_eq!(places(&alone), [("lane", "mac")]);
        let both = plan(&state(vec![m, p], vec![lane, queue]));
        assert_eq!(places(&both), [("queue", "mac"), ("lane", "pi1")]);
    }

    #[test]
    fn started_tasks_are_never_migrated_or_killed() {
        // Lane tasks run on the slow desktop TCG while the mac sits idle,
        // and a queue leg waits for the desktop: nothing running is touched.
        let mut d = desktop();
        d.view.policy.max_guests = 2;
        fill(&mut d, 10);
        let mut pinned = with_class(task("leg", Arch::Aarch64, 1), PriorityClass::Queue);
        pinned.spec.requirements.pin = Some("desktop".into());
        // Its images are made meanwhile: that needs no guest slot.
        let p = plan(&state(vec![d.clone(), mac()], vec![pinned.clone()]));
        assert!(matches!(
            &p.decisions[..],
            [Decision::Place {
                image: ImageSource::BuildHere,
                ..
            }]
        ));
        have_key(&mut d, &pinned);
        let p = plan(&state(vec![d.clone(), mac()], vec![pinned]));
        assert!(places(&p).is_empty());
        assert!(p.preempted().is_empty());
        assert!(matches!(why(&p, "leg", "desktop"), WhyNot::Busy { .. }));
        for d in &p.decisions {
            assert!(
                !matches!(d, Decision::Preempt { .. } | Decision::Reclaim { .. }),
                "{d:?}"
            );
        }
        // With an empty queue there is nothing to decide at all.
        assert_eq!(plan(&state(vec![d, mac()], vec![])), Plan::default());
    }

    #[test]
    fn soak_tasks_are_preempted_and_nothing_else() {
        let soak = |id: &str| with_class(hw(id, Arch::Aarch64, 50), PriorityClass::Soak);
        let mut p = pi1();
        run_on(&mut p, &soak("soak-b"), 100);
        run_on(&mut p, &soak("soak-a"), 100);

        // A lane task needs one slot: exactly one soak task is stopped.
        let lane = hw("lane", Arch::Aarch64, 1);
        let out = plan(&state(vec![p.clone()], vec![lane.clone()]));
        assert_eq!(
            out.decisions,
            vec![Decision::Preempt {
                task: "soak-a".into(),
                machine: "pi1".into(),
                for_task: "lane".into()
            }]
        );
        assert_eq!(why(&out, "lane", "pi1"), &WhyNot::AwaitingPreemption);

        // Two lane tasks: both soak tasks go, each stopped once.
        let lane2 = hw("lane2", Arch::Aarch64, 1);
        let out = plan(&state(vec![p.clone()], vec![lane.clone(), lane2]));
        let stopped: Vec<&str> = out.preempted().iter().map(|t| t.as_str()).collect();
        assert_eq!(stopped, ["soak-a", "soak-b"]);

        // A queued soak task never preempts a running one.
        let out = plan(&state(vec![p.clone()], vec![soak("soak-c")]));
        assert!(out.decisions.is_empty());
        assert!(matches!(why(&out, "soak-c", "pi1"), WhyNot::Busy { .. }));

        // No preemption when another host can simply start the task.
        let out = plan(&state(vec![p.clone(), pi2()], vec![lane.clone()]));
        assert_eq!(places(&out), [("lane", "pi2")]);
        assert!(out.preempted().is_empty());

        // Stopped often enough: it keeps its place, and the other one goes.
        let mut kept = p.clone();
        kept.active[1].kept = true;
        let out = plan(&state(vec![kept.clone()], vec![lane.clone()]));
        let stopped: Vec<&str> = out.preempted().iter().map(|t| t.as_str()).collect();
        assert_eq!(stopped, ["soak-b"]);
        kept.active[0].kept = true;
        let out = plan(&state(vec![kept], vec![lane.clone()]));
        assert!(out.decisions.is_empty());

        // Mixed host: only the soak task is stopped, never the lane task.
        let mut mixed = pi1();
        run_on(&mut mixed, &hw("other-lane", Arch::Aarch64, 50), 0);
        run_on(&mut mixed, &soak("soak-a"), 0);
        let leg = with_class(hw("leg", Arch::Aarch64, 1), PriorityClass::Queue);
        have_key(&mut mixed, &leg);
        let out = plan(&state(vec![mixed], vec![leg.clone()]));
        assert_eq!(out.preempted(), [&TaskId::new("soak-a")]);

        // Every class above soak may preempt; a host full of lane tasks is never touched.
        let mut lanes = pi1();
        fill(&mut lanes, 50);
        have_key(&mut lanes, &leg);
        let out = plan(&state(vec![lanes], vec![leg]));
        assert!(out.decisions.is_empty());
        assert!(matches!(why(&out, "leg", "pi1"), WhyNot::Busy { .. }));
    }

    /// A shard that has to run alone.
    fn quiet(id: &str, arch: Arch) -> QueuedTask {
        let mut t = task(id, arch, 1);
        t.spec.requirements.exclusive = Exclusive::Quiet;
        t
    }

    #[test]
    fn a_quiet_shard_drains_one_host_and_the_others_go_on() {
        let q = quiet("lat", Arch::X86_64);
        let other = task("other", Arch::X86_64, 60);
        let (mut d, mut l) = (desktop(), laptop());
        for h in [&mut d, &mut l] {
            have_key(h, &q);
        }
        run_on(&mut d, &task("r1", Arch::X86_64, 5), 0);
        run_on(&mut l, &task("r2", Arch::X86_64, 10), 0);
        // Both hosts are busy: one of them drains, the other takes the rest.
        let p = plan(&state(
            vec![d.clone(), l.clone()],
            vec![q.clone(), other.clone()],
        ));
        assert!(p.decisions.contains(&Decision::Lease {
            task: "lat".into(),
            machine: "desktop".into(),
            kind: Exclusive::Quiet
        }));
        assert_eq!(places(&p), [("other", "laptop")]);

        // It stays with the host that drains for it, even if another would
        // be empty sooner now, but not if another can start it at once.
        d.leases.push(HeldLease {
            kind: Exclusive::Quiet,
            holder: "lat".into(),
            expires: NOW + 600,
            since: NOW - 60,
            shards: true,
            class: None,
            measures: false,
        });
        let mut soon = laptop();
        have_key(&mut soon, &q);
        run_on(&mut soon, &task("r3", Arch::X86_64, 1), 0);
        let p = plan(&state(vec![d.clone(), soon], vec![q.clone()]));
        assert!(p.decisions.is_empty(), "{:?}", p.decisions);
        assert_eq!(
            p.waiting_for("lat").unwrap().intended,
            Some("desktop".into())
        );
        let mut idle = laptop();
        have_key(&mut idle, &q);
        let p = plan(&state(vec![d, idle], vec![q]));
        assert_eq!(places(&p), [("lat", "laptop")]);
    }

    #[test]
    fn an_emulated_shard_gives_way_to_a_short_one_that_runs_alone() {
        let q = quiet("lat", Arch::X86_64);
        let slow = |id: &str, elapsed: i64, alone: bool| {
            let mut t = task(id, Arch::Aarch64, 10);
            if alone {
                t.spec.requirements.exclusive = Exclusive::Quiet;
            }
            let mut d = desktop();
            have_key(&mut d, &q);
            run_on(&mut d, &t, elapsed);
            d
        };
        let go = |d: HostState, on: bool| {
            let mut s = state(vec![d], vec![q.clone()]);
            s.config.emulated_gives_way = on;
            plan(&s)
        };
        // 10 commands take 600 / 0.16 = 3750 s there.
        for alone in [false, true] {
            let p = go(slow("emu", 60, alone), true);
            assert_eq!(p.preempted(), [&TaskId::new("emu")], "alone: {alone}");
            assert_eq!(p.waiting_for("lat").unwrap().est_start_s, Some(0.0));
            // Off, and when more than half of it is done, it is waited for.
            assert!(go(slow("emu", 60, alone), false).preempted().is_empty());
            assert!(go(slow("emu", 2000, alone), true).preempted().is_empty());
        }
        // It was stopped often enough, or belongs to the merge queue.
        let mut d = slow("emu", 60, false);
        d.active[0].may_stop = false;
        assert!(go(d, true).preempted().is_empty());
        // A guest with acceleration goes on.
        let mut d = desktop();
        have_key(&mut d, &q);
        run_on(&mut d, &task("kvm", Arch::X86_64, 10), 60);
        assert!(go(d, true).preempted().is_empty());
        // Not while other work keeps the machine busy for longer anyway.
        let mut d = slow("emu", 60, false);
        run_on(&mut d, &task("kvm", Arch::X86_64, 10), 60);
        let p = go(d, true);
        assert!(p.preempted().is_empty());
        assert_eq!(p.waiting_for("lat").unwrap().est_start_s, Some(540.0));
    }

    #[test]
    fn a_shard_that_runs_alone_is_emulated_only_when_no_other_way_is_near() {
        let q = quiet("lat", Arch::Aarch64);
        let mut d = desktop();
        have_key(&mut d, &q);
        let mut m = mac();
        have_key(&mut m, &q);
        // The mac is so busy that its heartbeat is late.
        snap(&mut m).ts = NOW - 100;
        let go = |m: &HostState, q: &QueuedTask, on: bool| {
            let mut s = state(vec![d.clone(), m.clone()], vec![q.clone()]);
            s.config.emulated_gives_way = on;
            plan(&s)
        };
        assert_eq!(places(&go(&m, &q, false)), [("lat", "desktop")]);
        let p = go(&m, &q, true);
        assert!(places(&p).is_empty(), "{:?}", p.decisions);
        assert_eq!(why(&p, "lat", "desktop"), &WhyNot::Emulated);
        // Not for ever, and not for a machine that is away.
        let mut old = q.clone();
        old.created = NOW - 3600;
        assert_eq!(places(&go(&m, &old, true)), [("lat", "desktop")]);
        m.view.state = MachineState::Offline;
        assert_eq!(places(&go(&m, &q, true)), [("lat", "desktop")]);
    }

    #[test]
    fn nothing_joins_a_running_quiet_shard() {
        let q = quiet("lat", Arch::X86_64);
        let other = task("other", Arch::X86_64, 60);
        let mut d = desktop();
        have_key(&mut d, &other);
        // Started at once on an idle host, so no lease was ever asked for.
        run_on(&mut d, &q, 0);
        let p = plan(&state(
            vec![d],
            vec![other.clone(), quiet("lat2", Arch::X86_64)],
        ));
        assert!(places(&p).is_empty());
        // It is a host to wait for, not one that is out of the question.
        assert!(matches!(why(&p, "other", "desktop"), WhyNot::Busy { .. }));
    }

    #[test]
    fn a_quiet_shard_does_not_empty_a_host_with_long_work() {
        let mut q = quiet("lat", Arch::X86_64);
        let other = task("other", Arch::X86_64, 60);
        let mut d = desktop();
        have_key(&mut d, &q);
        run_on(&mut d, &task("long", Arch::X86_64, 60), 0); // an hour
        q.created = NOW - 60;
        let p = plan(&state(vec![d.clone()], vec![q.clone(), other.clone()]));
        assert_eq!(places(&p), [("other", "desktop")], "the host goes on");
        assert_eq!(p.decisions.len(), 1, "no lease yet: {:?}", p.decisions);
        assert!(matches!(why(&p, "lat", "desktop"), WhyNot::Busy { .. }));
        // It has waited long enough: now the host is kept for it.
        q.created = NOW - 2 * 3600;
        let p = plan(&state(vec![d], vec![q, other]));
        assert!(places(&p).is_empty());
        assert!(matches!(&p.decisions[..], [Decision::Lease { .. }]));
    }

    fn window(holder: &str) -> HeldLease {
        HeldLease {
            kind: Exclusive::Quiet,
            holder: holder.into(),
            expires: NOW + 600,
            since: NOW - 60,
            shards: true,
            class: None,
            measures: false,
        }
    }

    #[test]
    fn quiet_shards_of_all_jobs_share_one_drain() {
        let quiets: Vec<QueuedTask> = (1..=3)
            .map(|i| quiet(&format!("lat{i}"), Arch::X86_64))
            .collect();
        let (mut d, mut l) = (desktop(), laptop());
        for q in &quiets {
            have_key(&mut d, q);
            have_key(&mut l, q);
        }
        run_on(&mut d, &task("r1", Arch::X86_64, 5), 0);
        run_on(&mut l, &task("r2", Arch::X86_64, 5), 0);
        // One host drains for all three, not one host each.
        let p = plan(&state(vec![d.clone(), l.clone()], quiets.clone()));
        assert_eq!(p.decisions.len(), 1, "{:?}", p.decisions);
        let host = p.waiting_for("lat1").unwrap().intended.clone();
        for q in ["lat2", "lat3"] {
            assert_eq!(p.waiting_for(q).unwrap().intended, host);
        }
        // It is empty: the first starts, the next keeps the host for itself.
        let mut empty = desktop();
        empty.local_artifacts = d.local_artifacts.clone();
        empty.leases.push(window("lat1"));
        let other = task("other", Arch::X86_64, 1);
        have_key(&mut empty, &other);
        let mut queue = quiets.clone();
        queue.push(other.clone());
        let p = plan(&state(vec![empty.clone(), l.clone()], queue));
        assert!(places(&p).contains(&("lat1", "desktop")));
        assert!(!places(&p).contains(&("other", "desktop")));
        assert!(p.decisions.contains(&Decision::Lease {
            task: "lat2".into(),
            machine: "desktop".into(),
            kind: Exclusive::Quiet
        }));
        // While it runs, the others queue behind it, and nothing else starts.
        let mut running = empty.clone();
        running.leases = vec![window("lat2")];
        run_on(&mut running, &quiets[0], 0);
        let p = plan(&state(
            vec![running, l],
            vec![quiets[1].clone(), quiets[2].clone()],
        ));
        assert!(p.decisions.is_empty(), "{:?}", p.decisions);
        assert_eq!(
            p.waiting_for("lat3").unwrap().intended,
            Some("desktop".into())
        );
        // All done but one, and the lease still names one that is gone.
        empty.leases = vec![window("lat2")];
        let p = plan(&state(vec![empty], vec![other, quiets[2].clone()]));
        assert_eq!(places(&p), [("lat3", "desktop")]);
    }

    #[test]
    fn a_host_is_not_drained_again_soon_but_an_empty_one_is_used() {
        let mut q = quiet("lat", Arch::X86_64);
        q.created = NOW - 2 * 3600; // patience is over: the pause still holds
        let (mut d, mut l) = (desktop(), laptop());
        have_key(&mut d, &q);
        have_key(&mut l, &q);
        run_on(&mut d, &task("r1", Arch::X86_64, 5), 0);
        run_on(&mut l, &task("r2", Arch::X86_64, 5), 0);
        d.last_drain = Some(NOW - 600);
        l.last_drain = Some(NOW - 60);
        let p = plan(&state(vec![d.clone(), l.clone()], vec![q.clone()]));
        assert!(p.decisions.is_empty(), "{:?}", p.decisions);
        // It is shown to wait for the end of the shorter pause.
        let w = p.waiting_for("lat").unwrap();
        assert_eq!(
            (w.intended.clone(), w.est_start_s),
            (Some("desktop".into()), Some(1200.0))
        );
        // An empty host takes it at any time.
        let mut idle = laptop();
        have_key(&mut idle, &q);
        idle.last_drain = Some(NOW - 60);
        let p = plan(&state(vec![d.clone(), idle], vec![q.clone()]));
        assert_eq!(places(&p), [("lat", "laptop")]);
        // The pause is over.
        d.last_drain = Some(NOW - 1800);
        let p = plan(&state(vec![d, l], vec![q]));
        assert!(
            matches!(&p.decisions[..], [Decision::Lease { machine, .. }] if machine.as_str() == "desktop")
        );
    }

    #[test]
    fn a_draining_host_takes_what_ends_in_time() {
        let q = quiet("lat", Arch::X86_64);
        let mut d = desktop();
        have_key(&mut d, &q);
        run_on(&mut d, &task("r1", Arch::X86_64, 10), 0); // 600 s left
        let fits = task("fits", Arch::X86_64, 7); // 420 s, with the margin 555 s
        let long = task("long", Arch::X86_64, 9);
        have_key(&mut d, &fits);
        have_key(&mut d, &long);
        // In the tick that starts the drain, and in the later ones.
        for leases in [vec![], vec![window("lat")]] {
            d.leases = leases;
            let p = plan(&state(
                vec![d.clone()],
                vec![q.clone(), fits.clone(), long.clone()],
            ));
            assert_eq!(places(&p), [("fits", "desktop")]);
        }
        // Not once the host is empty or the shard runs.
        let mut empty = desktop();
        have_key(&mut empty, &fits);
        empty.leases = vec![window("lat")];
        let p = plan(&state(vec![empty], vec![fits]));
        assert!(places(&p).is_empty());
    }

    /// The Mac is closed for minutes: tasks wait for it instead of starting
    /// on a host that would take hours.
    #[test]
    fn a_closed_host_is_waited_for() {
        let q = quiet("lat", Arch::Aarch64);
        let other = task("other", Arch::Aarch64, 10);
        let (mut m, mut d) = (mac(), desktop());
        for h in [&mut m, &mut d] {
            have_key(h, &q);
            have_key(h, &other);
        }
        run_on(&mut m, &task("r1", Arch::Aarch64, 2), 0);
        m.leases = vec![window("lat")];
        let p = plan(&state(vec![d, m], vec![other]));
        assert!(places(&p).is_empty(), "{:?}", p.decisions);
        assert_eq!(p.waiting_for("other").unwrap().intended, Some("mac".into()));
    }

    #[test]
    fn an_overdue_task_does_not_make_a_host_look_almost_empty() {
        let q = quiet("lat", Arch::X86_64);
        let (mut d, mut l) = (desktop(), laptop());
        have_key(&mut d, &q);
        have_key(&mut l, &q);
        // Estimated at 60 s, running for 20 minutes: nobody knows its end.
        run_on(&mut d, &task("late", Arch::X86_64, 1), 1200);
        run_on(&mut l, &task("r2", Arch::X86_64, 5), 0);
        let p = plan(&state(vec![d, l], vec![q]));
        assert_eq!(
            p.waiting_for("lat").unwrap().intended,
            Some("laptop".into())
        );
    }

    #[test]
    fn images_are_not_built_only_for_a_quiet_shard() {
        let q = quiet("lat", Arch::X86_64);
        let mut d = desktop();
        have_key(&mut d, &q);
        run_on(&mut d, &task("r1", Arch::X86_64, 60), 0);
        // The laptop is idle but would have to build first: it does not.
        let p = plan(&state(vec![d.clone(), laptop()], vec![q.clone()]));
        assert!(p.decisions.is_empty(), "{:?}", p.decisions);
        // With the images there it takes the shard.
        let mut l = laptop();
        have_key(&mut l, &q);
        let p = plan(&state(vec![d, l], vec![q]));
        assert_eq!(places(&p), [("lat", "laptop")]);
    }

    #[test]
    fn images_are_prepared_before_a_host_is_kept_quiet() {
        let q = quiet("lat", Arch::X86_64);
        let other = task("other", Arch::X86_64, 60);
        let mut d = desktop();
        run_on(&mut d, &task("r1", Arch::X86_64, 5), 0);
        let p = plan(&state(vec![d], vec![q, other]));
        // Placing it starts the build of its images; the host stays open.
        assert_eq!(places(&p), [("lat", "desktop"), ("other", "desktop")]);
        assert_eq!(p.decisions.len(), 2);
    }

    #[test]
    fn quiet_lease_excludes_host() {
        // A task that wants the desktop for itself and is no shard; the desktop
        // runs a lane task and a soak task.
        let mut perf = with_class(task("perf", Arch::X86_64, 1), PriorityClass::Device);
        perf.spec.kind = TaskKind::HostTest;
        perf.spec.requirements.exclusive = Exclusive::Quiet;
        perf.spec.requirements.pin = Some("desktop".into());
        let other = task("other", Arch::X86_64, 1);
        let soak = with_class(task("soak", Arch::X86_64, 50), PriorityClass::Soak);
        let running = task("running", Arch::X86_64, 5);
        let mut d = desktop();
        have_key(&mut d, &perf);
        run_on(&mut d, &running, 0);
        run_on(&mut d, &soak, 0);

        // Tick 1: perf gets the lease, soak is stopped, the running lane task drains.
        // Nothing else starts on the desktop, although it has room.
        let t1 = plan(&state(vec![d.clone()], vec![other.clone(), perf.clone()]));
        assert_eq!(
            t1.decisions,
            vec![
                Decision::Preempt {
                    task: "soak".into(),
                    machine: "desktop".into(),
                    for_task: "perf".into()
                },
                Decision::Lease {
                    task: "perf".into(),
                    machine: "desktop".into(),
                    kind: Exclusive::Quiet
                },
            ]
        );
        assert_eq!(
            why(&t1, "perf", "desktop"),
            &WhyNot::Draining {
                free_in_s: 300.0,
                behind: Some("running".into())
            }
        );
        assert_eq!(
            why(&t1, "other", "desktop"),
            &WhyNot::Reserved { by: "perf".into() }
        );
        assert!(t1.idle_while_work_waits.is_empty());

        // Tick 2: lease held, the lane task still drains. Perf waits; others stay out
        // even with a higher priority class; the lease is not granted twice.
        let mut draining = desktop();
        have_key(&mut draining, &perf);
        run_on(&mut draining, &running, 100);
        draining.leases.push(HeldLease {
            kind: Exclusive::Quiet,
            holder: "perf".into(),
            expires: NOW + 600,
            since: 0,
            shards: false,
            class: None,
            measures: false,
        });
        let leg = with_class(task("leg", Arch::X86_64, 1), PriorityClass::Queue);
        let t2 = plan(&state(
            vec![draining.clone()],
            vec![leg.clone(), other.clone(), perf.clone()],
        ));
        assert!(t2.decisions.is_empty(), "{:?}", t2.decisions);
        for waiting in ["leg", "other"] {
            assert_eq!(
                why(&t2, waiting, "desktop"),
                &WhyNot::Ineligible {
                    reason: Ineligible::LeaseHeld {
                        kind: Exclusive::Quiet,
                        holder: "perf".into()
                    }
                }
            );
        }
        assert!(matches!(
            why(&t2, "perf", "desktop"),
            WhyNot::Draining { .. }
        ));

        // Tick 3: drained. Perf starts alone.
        let mut quiet = desktop();
        have_key(&mut quiet, &perf);
        quiet.leases = draining.leases.clone();
        let t3 = plan(&state(vec![quiet], vec![leg, other.clone(), perf.clone()]));
        assert_eq!(places(&t3), [("perf", "desktop")]);
        assert_eq!(t3.waiting.len(), 2);

        // An idle host: perf starts at once and shuts the host for the rest of the tick.
        let mut idle = desktop();
        have_key(&mut idle, &perf);
        let t = plan(&state(
            vec![idle.clone()],
            vec![perf.clone(), other.clone()],
        ));
        assert_eq!(places(&t), [("perf", "desktop")]);
        assert_eq!(
            why(&t, "other", "desktop"),
            &WhyNot::Reserved { by: "perf".into() }
        );

        // A throttled host runs no perf, and no lease is taken for it.
        snap(&mut idle).flags = vec![HealthFlag::Thermal];
        let t = plan(&state(vec![idle], vec![perf]));
        assert!(t.decisions.is_empty());
        assert_eq!(
            why(&t, "perf", "desktop"),
            &WhyNot::Inadmissible {
                reason: Inadmissible::ThermalNoPerf
            }
        );
    }

    #[test]
    fn a_speed_test_empties_its_machine_and_lets_the_queue_go_first() {
        let mut perf = with_class(task("perf", Arch::X86_64, 1), PriorityClass::Device);
        perf.spec.kind = TaskKind::PerfRun;
        perf.spec.requirements.exclusive = Exclusive::Quiet;
        perf.spec.requirements.image_policy = fleet_proto::ImagePolicy::NoImages;
        perf.spec.requirements.pin = Some("desktop".into());
        perf.spec.commands.clear();
        let lane = task("lane", Arch::X86_64, 50);
        let mut leg = with_class(task("leg", Arch::X86_64, 50), PriorityClass::Queue);
        leg.spec.key = Some("e".repeat(64).as_str().into());
        let mut d = desktop();
        have_key(&mut d, &lane);
        have_key(&mut d, &leg);
        // Busy: the machine is held, and lane work that takes long stays out.
        let mut busy = d.clone();
        run_on(&mut busy, &task("running", Arch::X86_64, 5), 0);
        let p = plan(&state(vec![busy.clone()], vec![perf.clone(), lane.clone()]));
        assert!(
            matches!(&p.decisions[..], [Decision::Lease { task, .. }] if task.as_str() == "perf"),
            "{:?}",
            p.decisions
        );
        // The merge queue does not wait for that, held or not.
        busy.leases.push(window("perf"));
        let p = plan(&state(
            vec![busy],
            vec![perf.clone(), lane.clone(), leg.clone()],
        ));
        assert_eq!(places(&p), [("leg", "desktop")]);
        // Empty: it starts, and then nothing does beside it.
        let p = plan(&state(vec![d.clone()], vec![perf.clone(), lane.clone()]));
        assert_eq!(places(&p), [("perf", "desktop")]);
        run_on(&mut d, &perf, 10);
        let p = plan(&state(vec![d], vec![lane, leg]));
        assert!(p.decisions.is_empty(), "{:?}", p.decisions);
    }

    fn measurement(id: &str, on: &str) -> QueuedTask {
        let mut t = with_class(quiet(id, Arch::X86_64), PriorityClass::Device);
        t.spec.kind = TaskKind::PerfRun;
        t.spec.requirements.image_policy = fleet_proto::ImagePolicy::NoImages;
        t.spec.requirements.pin = Some(on.into());
        t.spec.commands.clear();
        t
    }

    fn perf_laptop() -> HostState {
        let mut l = laptop();
        l.view.tags.push(fleet_proto::MachineTag::PerfHost);
        l
    }

    #[test]
    fn a_shard_goes_to_a_free_builder_instead_of_the_machine_that_measures() {
        let on = |s: &SchedState| {
            let p = plan(s);
            places(&p)
                .into_iter()
                .map(|(t, m)| (t.to_string(), m.to_string()))
                .collect::<Vec<_>>()
        };
        let mut alone = quiet("s", Arch::X86_64);
        alone.spec.requirements.accel = vec![Accel::Kvm];
        for t in [task("s", Arch::X86_64, 1), alone] {
            let mut l = perf_laptop();
            have_key(&mut l, &t);
            run_on(&mut l, &measurement("perf", "laptop"), 60);
            let mut s = state(vec![desktop(), l], vec![t.clone()]);
            s.history
                .record("task:build:x86_64", &desktop().class, None, 90.0);
            // Nobody knows how long that takes, so it takes long.
            assert_eq!(on(&s), [("s".to_string(), "desktop".to_string())]);
            // It is nearly over: that is sooner than a build.
            s.history
                .record("task:perf-run:x86_64", &laptop().class, None, 80.0);
            assert_eq!(on(&s), [], "{:?}", t.spec.requirements.exclusive);
            assert_eq!(plan(&s).waiting[0].intended, Some("laptop".into()));
            // It takes longer than it was thought: look again.
            s.hosts[1].active[0].started = Some(NOW - 600);
            assert_eq!(on(&s), [("s".to_string(), "desktop".to_string())]);
        }
    }

    #[test]
    fn a_build_behind_a_planned_speed_test_is_a_long_way_off() {
        // The desktop is full for ten minutes; the laptop only seems free.
        let mut d = desktop();
        fill(&mut d, 10);
        let t = task("s", Arch::X86_64, 1);
        have_key(&mut d, &t);
        let mut l = perf_laptop();
        let mut s = state(vec![d, l.clone()], vec![t.clone()]);
        s.history
            .record("task:build:x86_64", &laptop().class, None, 90.0);
        assert_eq!(places(&plan(&s)), [("s", "laptop")]);
        l.measures_planned = true;
        s.hosts[1] = l;
        assert!(places(&plan(&s)).is_empty());
    }

    #[test]
    fn work_that_waited_for_a_speed_test_goes_before_the_next_one() {
        let next = measurement("next", "laptop");
        let mut old = task("old", Arch::X86_64, 1);
        old.waiting_since = Some(NOW - 500);
        let mut new = task("new", Arch::X86_64, 1);
        new.waiting_since = Some(NOW - 5);
        let mut l = perf_laptop();
        have_key(&mut l, &old);
        let queue = vec![next.clone(), new, old];
        let run = |l: &HostState| plan(&state(vec![l.clone()], queue.clone()));
        assert_eq!(places(&run(&l)), [("next", "laptop")], "none ran before");
        l.last_measured = Some(NOW - 10);
        assert!(places(&run(&l)).contains(&("old", "laptop")));
        assert!(!places(&run(&l)).contains(&("next", "laptop")));
        // Also when the machine is kept for the next one.
        l.leases.push(HeldLease {
            measures: true,
            ..window("next")
        });
        assert_eq!(places(&run(&l)), [("old", "laptop")]);
        // Not for ever.
        l.last_measured = Some(NOW - 2 * TURN_S);
        assert_eq!(places(&run(&l)), [("next", "laptop")]);
        // Its build goes before the next one's as well.
        let mut l = perf_laptop();
        l.last_measured = Some(NOW - 10);
        let mut theirs = task("theirs", Arch::X86_64, 1);
        theirs.spec.kind = TaskKind::Build;
        theirs.class = PriorityClass::Device;
        theirs.spec.requirements.pin = Some("laptop".into());
        let side = fleet_proto::ENV_PERF_SIDE;
        theirs.spec.env.insert(side.into(), "base".into());
        let mut old = task("old", Arch::X86_64, 1);
        old.waiting_since = Some(NOW - 500);
        let p = plan(&state(vec![l], vec![theirs, old]));
        assert_eq!(places(&p), [("old", "laptop")]);
    }

    #[test]
    fn a_drain_for_the_queue_is_seen_without_its_shard() {
        // Shards that wait for a build are looked at in a pass of their own.
        let t = task("bound", Arch::X86_64, 1);
        let mut d = desktop();
        run_on(&mut d, &task("long", Arch::X86_64, 60), 0);
        d.leases.push(HeldLease {
            class: Some(PriorityClass::Queue),
            ..window("elsewhere")
        });
        let p = plan(&state(vec![d], vec![t]));
        assert!(p.decisions.is_empty(), "{:?}", p.decisions);
    }

    #[test]
    fn idle_while_work_waits_metric() {
        // The mac is free in 60 s and then runs the task in 120 s (finish
        // 180 s); the idle desktop would need 750 s under TCG. Waiting is
        // the better plan, so the desktop is not "idle while work waits".
        let t = task("t", Arch::Aarch64, 2);
        let mut m = mac();
        m.view.policy.max_guests = 1;
        run_on(&mut m, &task("busy", Arch::Aarch64, 1), 0);
        let mut hosts = vec![desktop(), m];
        all_have_key(&mut hosts, &t);
        let s = state(hosts, vec![t]);
        let p = plan(&s);
        assert!(places(&p).is_empty());
        assert_eq!(p.waiting_for("t").unwrap().intended, Some("mac".into()));
        assert_eq!(
            why(&p, "t", "desktop"),
            &WhyNot::TooSlow {
                finish_s: 750.0,
                best_finish_s: 180.0
            }
        );
        assert!(p.idle_while_work_waits.is_empty());

        // A tolerance that covers the slowdown lets it start there.
        let mut loose = s.clone();
        loose.config.backfill_tolerance = 5.0;
        let p = plan(&loose);
        assert_eq!(places(&p), [("t", "desktop")]);
        assert!(p.idle_while_work_waits.is_empty());

        // The metric fires when an idle host would finish a waiting task
        // sooner and still does not get it: here the task avoids pi1 after
        // an infra failure and waits 300 s for the full pi2.
        let mut avoiding = hw("t", Arch::Aarch64, 1);
        avoiding.avoid_hosts = vec!["pi1".into()];
        let mut full = pi2();
        fill(&mut full, 5);
        let p = plan(&state(vec![pi1(), full.clone()], vec![avoiding.clone()]));
        assert!(places(&p).is_empty());
        assert_eq!(why(&p, "t", "pi1"), &WhyNot::Avoided);
        assert_eq!(p.idle_while_work_waits, [MachineId::new("pi1")]);
        // Not when the avoided host would be the slower way anyway.
        let mut far = pi1();
        far.transfer_s = Some(1000.0);
        let p = plan(&state(vec![far, full], vec![avoiding]));
        assert!(places(&p).is_empty());
        assert!(p.idle_while_work_waits.is_empty());

        // Hosts that cannot take the waiting work are not "idle while work waits":
        // an x86 laptop next to a waiting aarch64 task, a host on battery, an unhealthy host.
        let hwt = hw("t", Arch::Aarch64, 2);
        let mut full = pi1();
        fill(&mut full, 5);
        let mut sick = pi2();
        snap(&mut sick).flags = vec![HealthFlag::Unhealthy];
        let p = plan(&state(vec![laptop(), full, sick], vec![hwt]));
        assert!(places(&p).is_empty());
        assert!(p.idle_while_work_waits.is_empty());
        assert_eq!(
            why(&p, "t", "pi2"),
            &WhyNot::Inadmissible {
                reason: Inadmissible::Health {
                    flag: HealthFlag::Unhealthy
                }
            }
        );
        assert_eq!(
            why(&p, "t", "laptop"),
            &WhyNot::Ineligible {
                reason: Ineligible::ArchAccel
            }
        );
    }

    #[test]
    fn every_idle_admissible_host_gets_work_while_work_waits() {
        // Sixteen aarch64 and 24 x86 tasks on the idle fleet (more than it can start): after the tick no
        // host that could still take a waiting task is left without one. The mac takes twelve
        // aarch64 tasks; the Pis the other four, which beats queueing behind the mac.
        let mut queued = Vec::new();
        for i in 0..24 {
            if i < 16 {
                queued.push(task(&format!("a{i}"), Arch::Aarch64, 3));
            }
            queued.push(task(&format!("x{i:02}"), Arch::X86_64, 3));
        }
        let p = plan(&state(fleet(), queued));
        assert!(p.idle_while_work_waits.is_empty());
        assert_eq!(p.waiting.len(), 4);
        let used: BTreeSet<&str> = places(&p).iter().map(|(_, m)| *m).collect();
        assert_eq!(
            used.into_iter().collect::<Vec<_>>(),
            ["desktop", "laptop", "mac", "pi1", "pi2"]
        );
    }

    fn speed_first(mut h: HostState) -> HostState {
        h.view.policy.speed_first = true;
        h
    }

    #[test]
    fn a_machine_kept_for_speed_tests_gets_only_what_no_other_can_take() {
        // More than the desktop can start: the rest waits for it, and the
        // laptop is not reported as idle.
        let many = |class: PriorityClass| -> Vec<QueuedTask> {
            let one = |i| {
                let mut t = task(&format!("x{i:02}"), Arch::X86_64, 3);
                t.class = class;
                t
            };
            (0..30).map(one).collect()
        };
        let hosts = || vec![desktop(), speed_first(laptop())];
        let p = plan(&state(hosts(), many(PriorityClass::Lane)));
        assert!(!places(&p).is_empty() && !p.waiting.is_empty());
        assert!(places(&p).iter().all(|(_, m)| *m == "desktop"));
        for w in &p.waiting {
            assert_eq!(why(&p, w.task.as_str(), "laptop"), &WhyNot::SpeedFirst);
            assert_eq!(w.intended, Some("desktop".into()));
        }
        assert!(p.idle_while_work_waits.is_empty());
        // The merge queue uses it.
        let p = plan(&state(hosts(), many(PriorityClass::Queue)));
        assert!(places(&p).iter().any(|(_, m)| *m == "laptop"));

        let one = || task("t", Arch::X86_64, 3);
        let on = |hosts: Vec<HostState>, t: QueuedTask| -> Option<String> {
            let p = plan(&state(hosts, vec![t]));
            p.placed_on("t").map(|m| m.to_string())
        };
        let laptop_takes = |other: HostState, t: QueuedTask| {
            on(vec![other, speed_first(laptop())], t).as_deref() == Some("laptop")
        };
        assert!(!laptop_takes(desktop(), one()));
        // Asked for there.
        let mut pinned = one();
        pinned.spec.requirements.pin = Some("laptop".into());
        assert!(laptop_takes(desktop(), pinned));
        // Nobody else can.
        for s in [MachineState::Offline, MachineState::Draining] {
            let mut d = desktop();
            d.view.state = s;
            assert!(laptop_takes(d, one()), "{s:?}");
        }
        assert!(laptop_takes(mac(), one()));
        let mut failed = one();
        failed.excluded_hosts.push("desktop".into());
        assert!(laptop_takes(desktop(), failed));
        let mut full = desktop();
        snap(&mut full).disks[0].free_mb = 21 * 1024;
        assert!(laptop_takes(full, one()));
        // Two such machines do not wait for each other.
        assert!(on(vec![speed_first(desktop()), speed_first(laptop())], one()).is_some());
        // Held for another task: soon free again.
        let mut held = desktop();
        held.leases.push(HeldLease {
            kind: Exclusive::Device,
            holder: "other".into(),
            expires: NOW + 60,
            since: NOW,
            shards: false,
            class: None,
            measures: false,
        });
        assert!(!laptop_takes(held, one()));
        // Something that passes is waited for, but not for ever.
        for (waited, takes) in [(60, false), (SPEED_FIRST_WAIT_S, true)] {
            let mut d = desktop();
            snap(&mut d).ts = NOW - 3600;
            let mut t = one();
            t.waiting_since = Some(NOW - waited);
            assert_eq!(laptop_takes(d, t), takes, "{waited}");
        }
    }

    #[test]
    fn quiet_and_extra_shards_leave_a_speed_machine_alone_too() {
        let quiet = |arch| {
            let mut t = task("t", arch, 1);
            t.spec.requirements.exclusive = Exclusive::Quiet;
            t
        };
        // The other one is busy: the shard waits for it to be emptied.
        let mut busy = mac();
        fill(&mut busy, 5);
        let p = plan(&state(
            vec![busy, speed_first(pi1())],
            vec![quiet(Arch::Aarch64)],
        ));
        assert_eq!(p.placed_on("t"), None);
        assert_eq!(why(&p, "t", "pi1"), &WhyNot::SpeedFirst);
        // Emulation is no alternative for it, but is for other shards.
        let hosts = || vec![desktop(), speed_first(pi1())];
        let p = plan(&state(hosts(), vec![quiet(Arch::Aarch64)]));
        assert_eq!(p.placed_on("t"), Some(&"pi1".into()));
        let p = plan(&state(hosts(), vec![task("t", Arch::Aarch64, 1)]));
        assert_eq!(p.placed_on("t"), Some(&"desktop".into()));

        // Over the limit of its lane.
        let mut s = state(vec![desktop(), speed_first(laptop())], vec![]);
        s.config.lane_extras = true;
        for i in 0..40 {
            let mut t = task(&format!("x{i:02}"), Arch::X86_64, 3);
            t.lane = Some(LaneRoom {
                name: "a".into(),
                running: 0,
                shards: 1,
                extra: 0,
            });
            s.queued.push(t);
        }
        let p = plan(&s);
        assert!(places(&p).len() > 1);
        assert!(places(&p).iter().all(|(_, m)| *m == "desktop"));
    }

    #[test]
    fn image_never_sent_to_a_machine_that_receives_none() {
        // Whatever is queued, a transfer only ever targets a host that receives images.
        let mut queued = Vec::new();
        for i in 0..20 {
            let mut t = task(&format!("a{i}"), Arch::Aarch64, 2);
            t.spec.key = Some(fleet_proto::BuildKey::new(format!("k{}", i % 3)));
            if i % 4 == 0 {
                t.spec.requirements.image_policy = fleet_proto::ImagePolicy::BuildHere;
            }
            queued.push(t);
            queued.push(task(&format!("x{i}"), Arch::X86_64, 2));
        }
        let hosts = fleet();
        let p = plan(&state(hosts.clone(), queued));
        let mut transfers = 0;
        for d in &p.decisions {
            if let Decision::Place {
                machine,
                image,
                task,
                ..
            } = d
            {
                let host = hosts.iter().find(|h| h.id() == machine).unwrap();
                match image {
                    ImageSource::Transfer => {
                        transfers += 1;
                        assert!(host.view.policy.receives_images, "{task} sent to {machine}");
                        assert!(matches!(machine.as_str(), "pi1" | "pi2"));
                    }
                    ImageSource::BuildHere => assert!(!host.view.policy.receives_images),
                    _ => {}
                }
            }
        }
        assert!(transfers > 0);

        // An explicit transfer to a non-Pi is an error decision, not a fallback to another host.
        let mut fetch = task("fetch", Arch::Aarch64, 0);
        fetch.spec.kind = TaskKind::FetchArtifact;
        fetch.spec.requirements.accel.clear();
        for target in ["mac", "desktop", "laptop"] {
            fetch.spec.requirements.pin = Some(target.into());
            let p = plan(&state(fleet(), vec![fetch.clone()]));
            assert_eq!(
                p.decisions,
                vec![Decision::Error {
                    task: "fetch".into(),
                    error: SchedError::ImageTransferToNonReceiver {
                        task: "fetch".into(),
                        machine: target.into()
                    },
                }]
            );
            assert!(p.waiting.is_empty());
        }
        // Pinned to a Pi it is placed; unpinned it can only land on a Pi.
        fetch.spec.requirements.pin = Some("pi2".into());
        assert_eq!(
            places(&plan(&state(fleet(), vec![fetch.clone()]))),
            [("fetch", "pi2")]
        );
        fetch.spec.requirements.pin = None;
        assert_eq!(
            places(&plan(&state(fleet(), vec![fetch.clone()]))),
            [("fetch", "pi1")]
        );
        // With no Pi online it waits; it is never redirected.
        let no_pis: Vec<HostState> = fleet()
            .into_iter()
            .filter(|h| !h.view.policy.receives_images)
            .collect();
        let p = plan(&state(no_pis, vec![fetch]));
        assert!(p.decisions.is_empty());
        assert_eq!(
            why(&p, "fetch", "mac"),
            &WhyNot::Ineligible {
                reason: Ineligible::ImageTransferForbidden
            }
        );
    }

    #[test]
    fn pin_to_an_unknown_machine_is_an_error() {
        let mut t = task("t", Arch::Aarch64, 1);
        t.spec.requirements.pin = Some("pi9".into());
        let p = plan(&state(fleet(), vec![t]));
        assert_eq!(
            p.decisions,
            vec![Decision::Error {
                task: "t".into(),
                error: SchedError::PinnedToUnknownMachine {
                    task: "t".into(),
                    machine: "pi9".into()
                },
            }]
        );
    }

    #[test]
    fn retry_hints_steer_placement() {
        let mut t = hw("t", Arch::Aarch64, 1);
        // Avoided host: used only when nothing else can take the task.
        t.avoid_hosts = vec!["pi1".into()];
        assert_eq!(
            places(&plan(&state(vec![pi1(), pi2()], vec![t.clone()]))),
            [("t", "pi2")]
        );
        assert_eq!(
            places(&plan(&state(vec![pi1()], vec![t.clone()]))),
            [("t", "pi1")]
        );
        // Even a busy other host beats the avoided one.
        let mut busy = pi2();
        fill(&mut busy, 5);
        let p = plan(&state(vec![pi1(), busy], vec![t.clone()]));
        assert!(places(&p).is_empty());
        assert_eq!(why(&p, "t", "pi1"), &WhyNot::Avoided);
        // Excluded host: never.
        t.avoid_hosts.clear();
        t.excluded_hosts = vec!["pi1".into()];
        let p = plan(&state(vec![pi1()], vec![t]));
        assert!(places(&p).is_empty());
        assert_eq!(
            why(&p, "t", "pi1"),
            &WhyNot::Ineligible {
                reason: Ineligible::RetryExcluded
            }
        );
        assert_eq!(p.waiting[0].intended, None);
    }

    #[test]
    fn expired_leases_are_reclaimed() {
        let t = hw("t", Arch::Aarch64, 1);
        let mk = |state: MachineState, task_state: TaskState, expires: Ts| {
            let mut h = pi1();
            h.view.state = state;
            run_on(&mut h, &t, 10);
            h.active[0].state = task_state;
            h.active[0].lease_expires = Some(expires);
            h
        };
        use fleet_proto::Ts;
        let cases = [
            (MachineState::Online, TaskState::Running, NOW + 1, None),
            (MachineState::Offline, TaskState::Running, NOW + 1, None), // within the 5 min grace
            (
                MachineState::Offline,
                TaskState::Running,
                NOW,
                Some(ReclaimReason::HostOffline),
            ),
            (
                MachineState::Online,
                TaskState::Leased,
                NOW - 1,
                Some(ReclaimReason::LeaseExpiredBeforeStart),
            ),
            (
                MachineState::Online,
                TaskState::Running,
                NOW - 1,
                Some(ReclaimReason::LeaseExpired),
            ),
        ];
        for (state_, task_state, expires, want) in cases {
            let p = plan(&state(vec![mk(state_, task_state, expires)], vec![]));
            let want: Vec<Decision> = want
                .into_iter()
                .map(|reason| Decision::Reclaim {
                    task: "t".into(),
                    machine: "pi1".into(),
                    reason,
                })
                .collect();
            assert_eq!(p.decisions, want, "{state_:?} {task_state:?} {expires}");
        }
    }

    #[test]
    fn waiting_reasons_cover_every_machine() {
        let t = hw("t", Arch::X86_64, 1);
        let mut lap = laptop();
        snap(&mut lap).on_ac = Some(false);
        let mut d = desktop();
        d.view.state = MachineState::Quarantined;
        let p = plan(&state(vec![d, mac(), lap, pi1(), pi2()], vec![t]));
        let w = p.waiting_for("t").unwrap();
        let machines: Vec<&str> = w.why.iter().map(|(m, _)| m.as_str()).collect();
        assert_eq!(machines, ["desktop", "mac", "laptop", "pi1", "pi2"]);
        assert_eq!(
            why(&p, "t", "desktop"),
            &WhyNot::Ineligible {
                reason: Ineligible::NotOnline {
                    state: MachineState::Quarantined
                }
            }
        );
        assert_eq!(
            why(&p, "t", "laptop"),
            &WhyNot::Inadmissible {
                reason: Inadmissible::OnBattery
            }
        );
        assert_eq!(
            why(&p, "t", "mac"),
            &WhyNot::Ineligible {
                reason: Ineligible::ArchAccel
            }
        );
        assert_eq!(w.intended, None);
        // The reasons survive a trip through JSON for the UI.
        let json = serde_json::to_string(&p).unwrap();
        assert_eq!(serde_json::from_str::<Plan>(&json).unwrap(), p);
    }

    #[test]
    fn same_input_same_plan_whatever_the_input_order() {
        let mut queued = Vec::new();
        for i in 0..8 {
            let mut t = task(&format!("a{i}"), Arch::Aarch64, 1 + i % 4);
            t.priority = (i % 3) as i32;
            t.class = if i % 5 == 0 {
                PriorityClass::Queue
            } else {
                PriorityClass::Lane
            };
            queued.push(t);
            queued.push(task(&format!("x{i}"), Arch::X86_64, 2));
        }
        let mut hosts = fleet();
        fill(&mut hosts[3], 7);
        let s = state(hosts, queued);
        let first = plan(&s);
        assert_eq!(plan(&s), first);
        let mut shuffled = s.clone();
        shuffled.queued.reverse();
        shuffled.queued.rotate_left(5);
        assert_eq!(plan(&shuffled), first);
        // The whole snapshot is plain data: it survives JSON and plans the same.
        let back: SchedState = serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        assert_eq!(plan(&back), first);
    }

    // ---- overflow builders

    const KEY: &str = "kkkk";

    /// pi1 as an overflow builder (with cargo and a kept build tree).
    fn pi1_overflow() -> HostState {
        let mut h = pi1();
        h.view
            .tags
            .push(fleet_proto::MachineTag::OverflowBuilderA64);
        h.view.info.as_mut().unwrap().has_cargo = true;
        h
    }

    /// The store's build of `KEY`: for the image receivers, on no fixed host.
    fn store_build(arch: Arch) -> QueuedTask {
        build_task("b", &task("x", arch, 1), KEY)
    }

    /// A state whose pi1 build of `KEY` is of `kind`, with seeds for the Pi:
    /// warm 372 s, large 1602 s, cold 6535 s.
    fn overflow_state(
        hosts: Vec<HostState>,
        queued: Vec<QueuedTask>,
        kind: Option<crate::BuildKind>,
    ) -> SchedState {
        use crate::BuildKind::*;
        let mut s = state(hosts, queued);
        let pi = MachineId::new("pi1");
        s.config.build_seeds = [(Warm, 372.0), (Large, 1602.0), (Cold, 6535.0)]
            .into_iter()
            .map(|(kind, seconds)| crate::BuildSeed {
                machine: pi.clone(),
                kind,
                seconds,
            })
            .collect();
        if let Some(kind) = kind {
            s.build_kinds.push(crate::state::BuildKindOf {
                key: fleet_proto::BuildKey::new(KEY),
                machine: pi,
                kind,
            });
        }
        s
    }

    /// A host that is building another key since `elapsed` seconds.
    fn building(mut h: HostState, elapsed: i64) -> HostState {
        let other = build_task("other", &task("y", Arch::Aarch64, 1), "other-key");
        run_on(&mut h, &other, elapsed);
        h
    }

    fn why_of<'a>(p: &'a Plan, task: &str, machine: &str) -> Option<&'a WhyNot> {
        p.waiting_for(task)?
            .why
            .iter()
            .find(|(m, _)| m.as_str() == machine)
            .map(|(_, w)| w)
    }

    #[test]
    fn an_overflow_builder_builds_only_when_it_is_needed_and_sooner() {
        use crate::BuildKind::*;
        let b = || vec![store_build(Arch::Aarch64)];
        // (what, hosts, kind of the Pi build, where the build goes: None = it waits)
        type Case = (
            &'static str,
            Vec<HostState>,
            Option<crate::BuildKind>,
            Option<&'static str>,
        );
        let offline = |mut h: HostState| {
            h.view.state = MachineState::Offline;
            h
        };
        let leased = |mut h: HostState| {
            h.leases.push(HeldLease {
                kind: Exclusive::Quiet,
                holder: TaskId::new("perf"),
                expires: NOW + 600,
                since: 0,
                shards: false,
                class: None,
                measures: false,
            });
            h
        };
        let cases: Vec<Case> = vec![
            (
                "the mac is idle: never the Pi, however warm",
                vec![mac(), pi1_overflow()],
                Some(Warm),
                Some("mac"),
            ),
            (
                "the mac builds (free in 450 s, done in 900 s), the Pi is warm (372 s)",
                vec![building(mac(), 0), pi1_overflow()],
                Some(Warm),
                Some("pi1"),
            ),
            (
                "the mac builds, the Pi would build large (1602 s): wait for the mac",
                vec![building(mac(), 0), pi1_overflow()],
                Some(Large),
                None,
            ),
            (
                "the mac builds, the Pi is cold (6535 s): wait",
                vec![building(mac(), 0), pi1_overflow()],
                Some(Cold),
                None,
            ),
            (
                "the mac builds, the Pi's tree is unknown: cold, wait",
                vec![building(mac(), 0), pi1_overflow()],
                None,
                None,
            ),
            (
                "the mac builds, the desktop is free and no slower: the desktop",
                vec![building(mac(), 0), desktop(), pi1_overflow()],
                Some(Large),
                Some("desktop"),
            ),
            (
                "the mac is offline: the Pi is the only one, even cold",
                vec![offline(mac()), pi1_overflow()],
                Some(Cold),
                Some("pi1"),
            ),
            (
                "the mac builds, the Pi holds a perf lease: no build beside it",
                vec![building(mac(), 0), leased(pi1_overflow())],
                Some(Warm),
                None,
            ),
            (
                "a Pi without the role never builds",
                vec![building(mac(), 0), pi1()],
                Some(Warm),
                None,
            ),
            (
                "one build at a time on the Pi",
                vec![building(mac(), 0), building(pi1_overflow(), 0)],
                Some(Warm),
                None,
            ),
        ];
        for (what, hosts, kind, want) in cases {
            let p = plan(&overflow_state(hosts, b(), kind));
            let got = places(&p).first().map(|x| x.1);
            assert_eq!(got, want, "{what}: {:?}", p.waiting);
        }

        // The decision carries its reason: who was waited for, and both estimates.
        let p = plan(&overflow_state(
            vec![building(mac(), 0), pi1_overflow()],
            b(),
            Some(Warm),
        ));
        match &p.decisions[0] {
            Decision::Place {
                reason:
                    PlaceReason::Overflow {
                        regular,
                        regular_wait_s,
                        regular_finish_s,
                    },
                est_finish_s,
                ..
            } => {
                assert_eq!(regular.as_ref().map(|m| m.as_str()), Some("mac"));
                assert_eq!(
                    (*regular_wait_s, *regular_finish_s, *est_finish_s),
                    (450, 900, 372.0)
                );
            }
            d => panic!("{d:?}"),
        }
        // Waiting says why the Pi was not taken.
        let p = plan(&overflow_state(
            vec![building(mac(), 0), pi1_overflow()],
            b(),
            Some(Cold),
        ));
        assert_eq!(
            p.waiting_for("b")
                .unwrap()
                .intended
                .as_ref()
                .map(|m| m.as_str()),
            Some("mac")
        );
        assert!(
            matches!(
                why_of(&p, "b", "pi1"),
                Some(WhyNot::OverflowNotNeeded { .. })
            ),
            "{:?}",
            p.waiting
        );
    }

    #[test]
    fn an_overflow_builder_without_a_measured_duration_gets_no_build() {
        // No seed and no history: the default build estimate is not used
        // for it, not even when it is the only host.
        let mut s = overflow_state(
            vec![building(mac(), 0), pi1_overflow()],
            vec![store_build(Arch::Aarch64)],
            Some(crate::BuildKind::Warm),
        );
        s.config.build_seeds.clear();
        let p = plan(&s);
        assert!(places(&p).is_empty());
        assert!(
            matches!(
                why_of(&p, "b", "pi1"),
                Some(WhyNot::NoBuildEstimate {
                    build: crate::BuildKind::Warm
                })
            ),
            "{:?}",
            p.waiting
        );
        // Its own history then counts, per kind: three warm builds of 300 s.
        let name = crate::estimate::build_kind_history_name(
            Arch::Aarch64,
            crate::BuildKind::Warm,
            &MachineId::new("pi1"),
        );
        for _ in 0..3 {
            s.history
                .record(&name, &s.hosts[1].class.clone(), None, 300.0);
        }
        let p = plan(&s);
        assert_eq!(places(&p), [("b", "pi1")]);
        // ... and says nothing about the regular builders' estimate.
        assert_eq!(
            s.estimator()
                .build(Arch::Aarch64, &MachineId::new("mac"), &s.hosts[0].class)
                .seconds,
            450.0
        );
    }

    #[test]
    fn overflow_is_for_aarch64_image_sets_only() {
        use crate::BuildKind::Warm;
        // x86_64: the laptop builds, a Pi is never asked.
        let p = plan(&overflow_state(
            vec![building(laptop(), 0), pi1_overflow()],
            vec![store_build(Arch::X86_64)],
            Some(Warm),
        ));
        assert!(places(&p).is_empty());
        assert!(matches!(
            why_of(&p, "b", "pi1"),
            Some(WhyNot::Ineligible { .. })
        ));
        // A board artifact: regular builders only.
        let mut board = store_build(Arch::Aarch64);
        board.spec.board = Some("rpi5".into());
        let p = plan(&overflow_state(
            vec![building(mac(), 0), pi1_overflow()],
            vec![board],
            Some(Warm),
        ));
        assert!(places(&p).is_empty());
        assert!(matches!(
            why_of(&p, "b", "pi1"),
            Some(WhyNot::Ineligible {
                reason: Ineligible::MissingTag { .. }
            })
        ));
        // A build that failed on the Pi is excluded there: the mac gets it.
        let mut again = store_build(Arch::Aarch64);
        again.excluded_hosts = vec![MachineId::new("pi1")];
        let p = plan(&overflow_state(
            vec![building(mac(), 0), pi1_overflow()],
            vec![again],
            Some(Warm),
        ));
        assert!(places(&p).is_empty());
        assert_eq!(
            p.waiting_for("b")
                .unwrap()
                .intended
                .as_ref()
                .map(|m| m.as_str()),
            Some("mac")
        );
    }

    #[test]
    fn a_pi_build_costs_no_transfer_to_itself_and_two_to_the_other_pi() {
        use crate::BuildKind::Warm;
        // A shard of one command (60 s) for the receivers; the mac builds another key.
        let mut t = hw("t", Arch::Aarch64, 1);
        t.spec.key = Some(fleet_proto::BuildKey::new(KEY));
        t.spec.requirements.image_policy = fleet_proto::ImagePolicy::MayReceive;
        let s = overflow_state(
            vec![building(mac(), 0), pi1_overflow(), pi2()],
            vec![t.clone()],
            Some(Warm),
        );
        let prep = |s: &SchedState, h: usize| prepare_s(s, &t, &s.hosts[h], ImageSource::Transfer);
        // pi1 builds for itself: the build and nothing else.
        assert_eq!(prep(&s, 1), 372.0);
        // pi2 gets it from pi1: build, upload from pi1, fetch to pi2.
        assert_eq!(prep(&s, 2), 372.0 + 60.0 + 60.0);
        // With the mac idle the Pis count on the mac, as before: build + one transfer.
        let s = overflow_state(
            vec![mac(), pi1_overflow(), pi2()],
            vec![t.clone()],
            Some(Warm),
        );
        assert_eq!(prep(&s, 1), 450.0 + 60.0);
        assert_eq!(prep(&s, 2), 450.0 + 60.0);
        // Once pi1 holds the key, pi2 fetches it (one transfer); the mac is
        // never sent an image: it builds the key itself.
        let mut p1 = pi1_overflow();
        have_key(&mut p1, &t);
        let s = overflow_state(vec![mac(), p1, pi2()], vec![t.clone()], Some(Warm));
        assert_eq!(prep(&s, 2), 60.0);
        let on_mac = eligible(&t, &s.hosts[0], &s.skips, s.now).unwrap();
        assert_eq!(on_mac.image, ImageSource::BuildHere);
    }

    #[test]
    fn the_kind_of_a_build_follows_the_inputs_that_moved() {
        use crate::BuildKind::{self, *};
        let k = |pairs: &[(&str, &str)]| -> Vec<fleet_proto::KeyInput> {
            pairs
                .iter()
                .map(|(n, d)| fleet_proto::KeyInput {
                    name: n.to_string(),
                    digest: d.to_string(),
                })
                .collect()
        };
        let base = k(&[
            ("toolchain.lock", "1"),
            ("tree:rust-toolchain.toml", "1"),
            ("tree:Cargo.lock", "1"),
            ("tree:kernel", "1"),
            ("tree:userland", "1"),
            ("srchash:ports/foo", "1"),
            ("sibling:brush", "1"),
            ("base-image", "1"),
        ]);
        let with = |name: &str| {
            let mut v = base.clone();
            v.iter_mut().find(|i| i.name == name).unwrap().digest = "2".into();
            v
        };
        assert_eq!(BuildKind::classify(None, &base), Cold, "no kept tree");
        assert_eq!(
            BuildKind::classify(Some(&[]), &base),
            Cold,
            "unknown inputs"
        );
        assert_eq!(BuildKind::classify(Some(&base), &base), Warm);
        assert_eq!(BuildKind::classify(Some(&base), &with("tree:kernel")), Warm);
        assert_eq!(
            BuildKind::classify(Some(&base), &with("srchash:ports/foo")),
            Large
        );
        assert_eq!(
            BuildKind::classify(Some(&base), &with("sibling:brush")),
            Large
        );
        for all in [
            "toolchain.lock",
            "tree:rust-toolchain.toml",
            "tree:Cargo.lock",
            "base-image",
        ] {
            assert_eq!(BuildKind::classify(Some(&base), &with(all)), Cold, "{all}");
        }
        // An input that appears or disappears has moved.
        let mut more = base.clone();
        more.extend(k(&[("env-file", "1")]));
        assert_eq!(BuildKind::classify(Some(&base), &more), Cold);
    }

    // ----- shards of a queue batch that run alone

    /// A queue batch's quiet shard with its images on `hosts`.
    fn urgent(id: &str, hosts: &mut [&mut HostState]) -> QueuedTask {
        let mut t = with_class(quiet(id, Arch::X86_64), PriorityClass::Queue);
        t.created = NOW - 10;
        for h in hosts {
            have_key(h, &t);
        }
        t
    }

    fn leased(p: &Plan) -> Vec<(&str, &str)> {
        p.decisions
            .iter()
            .filter_map(|d| match d {
                Decision::Lease { task, machine, .. } => Some((task.as_str(), machine.as_str())),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_queue_batch_empties_the_host_that_is_empty_first_at_once() {
        let (mut d, mut l) = (desktop(), laptop());
        let t = urgent("q", &mut [&mut d, &mut l]);
        run_on(&mut d, &task("long", Arch::X86_64, 40), 0); // 2400 s
        run_on(&mut l, &task("short", Arch::X86_64, 5), 0);
        // Both were emptied a minute ago: that holds up a lane run only.
        d.last_drain = Some(NOW - 60);
        l.last_drain = Some(NOW - 60);
        let out = plan(&state(vec![d.clone(), l.clone()], vec![t.clone()]));
        assert_eq!(leased(&out), [("q", "laptop")]);
        assert!(why(&out, "q", "laptop")
            .to_string()
            .contains("waits for short"));
        let lane = with_class(t.clone(), PriorityClass::Lane);
        assert!(leased(&plan(&state(vec![d.clone(), l.clone()], vec![lane]))).is_empty());
        // The rule can be turned off.
        let mut off = state(vec![d.clone(), l.clone()], vec![t.clone()]);
        off.config.quiet_queue_first = false;
        assert!(leased(&plan(&off)).is_empty());
        // Held for it already, the desktop is left for the laptop.
        d.leases.push(HeldLease {
            kind: Exclusive::Quiet,
            holder: "q".into(),
            expires: NOW + 60,
            since: NOW - 100,
            shards: true,
            class: None,
            measures: false,
        });
        let out = plan(&state(vec![d, l], vec![t]));
        assert_eq!(leased(&out), [("q", "laptop")]);
    }

    #[test]
    fn beside_a_queue_drain_only_what_must_end_in_time_starts() {
        let mut d = desktop();
        let t = urgent("q", &mut [&mut d]);
        run_on(&mut d, &task("long", Arch::X86_64, 40), 0);
        let small = shard("small", Arch::X86_64, &["solo"]);
        have_key(&mut d, &small);
        // Without a recorded run nobody knows how long it takes.
        let mut s = state(vec![d.clone()], vec![t.clone(), small.clone()]);
        let out = plan(&s);
        assert!(places(&out).is_empty(), "{:?}", places(&out));
        // 10 s, limit 3 x 10 + 900 s: ends before the 2400 s are over.
        let class = d.class.clone();
        s.history.record("solo", &class, Some(Accel::Kvm), 10.0);
        assert_eq!(places(&plan(&s)), [("small", "desktop")]);
        // 500 s is well inside, but its limit of 2400 s is not.
        s.history = Default::default();
        s.history.record("solo", &class, Some(Accel::Kvm), 500.0);
        assert!(places(&plan(&s)).is_empty());
        // Beside the drain of a lane run its estimate counts.
        s.queued[0].class = PriorityClass::Lane;
        s.queued[0].created = NOW - 4000;
        assert_eq!(places(&plan(&s)), [("small", "desktop")]);
    }

    #[test]
    fn lane_work_is_stopped_when_a_batch_waits_for_nothing_else() {
        let mut d = desktop();
        let mut t = urgent("q", &mut [&mut d]);
        run_on(&mut d, &task("lane", Arch::X86_64, 40), 0);
        run_on(&mut d, &task("ending", Arch::X86_64, 2), 90); // 30 s left
        let stopped = |d: &HostState, t: &QueuedTask, after: i64| -> Vec<String> {
            let mut s = state(vec![d.clone()], vec![t.clone()]);
            s.config.quiet_preempt_after_s = after;
            let p = plan(&s);
            p.preempted().iter().map(|t| t.to_string()).collect()
        };
        let none: [&str; 0] = [];
        // Other shards of the batch are still open.
        assert_eq!(stopped(&d, &t, 180), none);
        t.only_quiet_since = Some(NOW - 100);
        assert_eq!(stopped(&d, &t, 180), none, "not yet");
        t.only_quiet_since = Some(NOW - 200);
        assert_eq!(stopped(&d, &t, 180), ["lane"], "what ends anyway goes on");
        assert_eq!(stopped(&d, &t, -1), none, "turned off");
        // A lane run never has that.
        let lane = with_class(t.clone(), PriorityClass::Lane);
        assert_eq!(stopped(&d, &lane, 180), none);
        // One that may not be stopped (again).
        let mut kept = d.clone();
        kept.active[0].may_stop = false;
        assert_eq!(stopped(&kept, &t, 180), none);
        // A queue shard with long to go: stopping the lane would not help.
        let own = with_class(task("other", Arch::X86_64, 20), PriorityClass::Queue);
        let mut both = d.clone();
        run_on(&mut both, &own, 0);
        assert_eq!(stopped(&both, &t, 180), none);
        // A build, but not in its last minutes.
        let mut b = desktop();
        have_key(&mut b, &t);
        let mut build = task("build", Arch::X86_64, 0);
        build.spec.kind = TaskKind::Build;
        run_on(&mut b, &build, 0);
        assert_eq!(stopped(&b, &t, 180), ["build"]);
        b.active[0].started = Some(NOW - SchedConfig::default().default_build_s as i64 + 200);
        assert_eq!(stopped(&b, &t, 180), none);
    }

    // ----- the merge queue first, lane limits, disk

    #[test]
    fn waiting_tasks_do_not_add_up_their_disk() {
        let mut d = desktop();
        d.view.policy.max_guests = 1;
        run_on(&mut d, &task("run", Arch::X86_64, 5), 0);
        snap(&mut d).disks[0].free_mb = 60 * 1024;
        let mut queued = Vec::new();
        for i in 0..20 {
            let mut t = task(&format!("wait{i:02}"), Arch::X86_64, 1);
            have_key(&mut d, &t);
            t.priority = 1;
            queued.push(t);
        }
        // Needs a slot nobody else can use.
        let mut last = task("last", Arch::X86_64, 1);
        last.spec.requirements.guests = 0;
        have_key(&mut d, &last);
        queued.push(last);
        let mut s = state(vec![d], queued);
        assert_eq!(plan(&s).placed_on("last"), Some(&"desktop".into()));
        s.config.waiting_adds_up = true;
        assert_eq!(plan(&s).placed_on("last"), None, "20 x 4 GB");
    }

    #[test]
    fn lane_shards_make_room_for_a_queue_batch_the_shortest_run_first() {
        let mut d = desktop();
        d.view.policy.max_guests = 3;
        for (id, ran) in [("old", 900), ("young", 60), ("middle", 300)] {
            run_on(&mut d, &task(id, Arch::X86_64, 30), ran);
        }
        let mut q = with_class(task("q", Arch::X86_64, 5), PriorityClass::Queue);
        have_key(&mut d, &q);
        let stopped = |d: &HostState, q: &QueuedTask, share: f64| -> Vec<String> {
            let mut s = state(vec![d.clone()], vec![q.clone()]);
            s.config.queue_share = share;
            let p = plan(&s);
            p.preempted().iter().map(|t| t.to_string()).collect()
        };
        let none: [&str; 0] = [];
        q.waiting_since = Some(NOW - 30);
        assert_eq!(stopped(&d, &q, 1.0), none, "not at once");
        q.waiting_since = Some(NOW - 90);
        assert_eq!(stopped(&d, &q, 1.0), ["young"]);
        assert_eq!(stopped(&d, &q, 0.0), none);
        let lane = with_class(q.clone(), PriorityClass::Lane);
        assert_eq!(stopped(&d, &lane, 1.0), none);
        // It has its share already.
        d.active[0].class = PriorityClass::Queue;
        assert_eq!(stopped(&d, &q, 0.3), none);
        assert_eq!(stopped(&d, &q, 0.5), ["young"]);
        // Room elsewhere: nobody is stopped.
        let mut l = laptop();
        have_key(&mut l, &q);
        let p = plan(&state(vec![d, l], vec![q]));
        assert!(p.preempted().is_empty() && p.placed_on("q") == Some(&"laptop".into()));
    }

    /// A shard of the lane its id begins with; two more of them may start.
    fn of_lane(id: &str, running: u32) -> QueuedTask {
        let mut t = task(id, Arch::X86_64, 1);
        t.lane = Some(LaneRoom {
            name: id[..1].into(),
            shards: 2,
            running,
            extra: 0,
        });
        t
    }

    #[test]
    fn a_lane_gets_no_more_shards_than_its_limit() {
        let mut d = desktop();
        d.view.policy.max_guests = 3;
        let queued: Vec<QueuedTask> = ["a1", "a2", "a3", "b1"].map(|id| of_lane(id, 0)).into();
        have_key(&mut d, &queued[0]);
        let mut s = state(vec![d], queued);
        let placed = |s: &SchedState| -> Vec<String> {
            let p = plan(s);
            places(&p).iter().map(|x| x.0.to_string()).collect()
        };
        // The room is for the other lane, although that comes later.
        assert_eq!(placed(&s), ["a1", "a2", "b1"]);
        assert!(why(&plan(&s), "a3", "desktop")
            .to_string()
            .contains("lane limit"));
        s.hosts[0].view.policy.max_guests = 8;
        s.config.lane_extras = false;
        assert_eq!(placed(&s), ["a1", "a2", "b1"]);
        // Nobody else wants what is left.
        s.config.lane_extras = true;
        assert_eq!(placed(&s), ["a1", "a2", "b1", "a3"]);
        let beyond: Vec<bool> = plan(&s)
            .decisions
            .iter()
            .filter_map(|d| match d {
                Decision::Place { extra, .. } => Some(*extra),
                _ => None,
            })
            .collect();
        assert_eq!(beyond, [false, false, false, true]);
        // Not on a machine that a speed test waits for.
        for f in [
            |h: &mut HostState| h.measure_waits = Some(NOW),
            |h: &mut HostState| h.measures_planned = true,
        ] {
            let mut s = s.clone();
            f(&mut s.hosts[0]);
            assert!(!placed(&s).contains(&"a3".to_string()));
        }
    }

    #[test]
    fn spare_room_goes_to_the_lane_with_the_fewest_shards() {
        let mut d = desktop();
        d.view.policy.max_guests = 3;
        let mut queued: Vec<QueuedTask> = [("a1", 5), ("a2", 5), ("b1", 3), ("b2", 3), ("b3", 3)]
            .map(|(id, n)| of_lane(id, n))
            .into();
        for t in &mut queued {
            t.lane.as_mut().unwrap().shards = 0;
        }
        have_key(&mut d, &queued[0]);
        let p = plan(&state(vec![d], queued));
        let placed: Vec<&str> = places(&p).iter().map(|x| x.0).collect();
        assert_eq!(placed, ["b1", "b2", "a1"]);
    }

    #[test]
    fn shards_over_the_limit_are_the_first_to_go() {
        let mut d = desktop();
        d.view.policy.max_guests = 3;
        for (id, ran) in [("old", 900), ("young", 60), ("extra", 1200)] {
            run_on(&mut d, &task(id, Arch::X86_64, 60), ran);
        }
        d.active[2].extra = true;
        let mut t = task("t", Arch::X86_64, 5);
        t.waiting_since = Some(NOW - 90);
        have_key(&mut d, &t);
        let stopped = |d: &HostState, t: &QueuedTask| -> Vec<String> {
            let p = plan(&state(vec![d.clone()], vec![t.clone()]));
            p.preempted().iter().map(|t| t.to_string()).collect()
        };
        let none: [&str; 0] = [];
        // For the merge queue, even if it has its share, and for a lane that
        // is within its limit; that stops nothing else.
        let q = with_class(t.clone(), PriorityClass::Queue);
        assert_eq!(stopped(&d, &q), ["extra"]);
        assert_eq!(stopped(&d, &t), ["extra"]);
        let mut fresh = t.clone();
        fresh.waiting_since = Some(NOW - 30);
        assert_eq!(stopped(&d, &fresh), none);
        let mut within = d.clone();
        within.active[2].extra = false;
        assert_eq!(stopped(&within, &t), none);
        // What has to run alone waits for the others, not for this one.
        let mut alone = quiet("alone", Arch::X86_64);
        alone.created = NOW - 2 * 3600;
        assert_eq!(stopped(&d, &alone), none, "that would not help yet");
        d.active.retain(|t| t.extra);
        assert_eq!(stopped(&d, &alone), ["extra"]);
        let mut perf = quiet("perf", Arch::X86_64);
        perf.spec.kind = TaskKind::PerfRun;
        assert_eq!(stopped(&d, &perf), ["extra"]);
        d.active[0].extra = false;
        assert_eq!(stopped(&d, &alone), none);
        assert_eq!(stopped(&d, &perf), none);
    }

    #[test]
    fn a_shard_that_runs_alone_does_not_wait_for_those_over_the_limit() {
        let mut alone = quiet("alone", Arch::X86_64);
        let mut d = desktop();
        have_key(&mut d, &alone);
        let room = |extra| {
            Some(LaneRoom {
                name: "a".into(),
                shards: 0,
                running: 8 + extra,
                extra,
            })
        };
        alone.lane = room(0);
        let p = plan(&state(vec![d.clone()], vec![alone.clone()]));
        assert_eq!(p.placed_on("alone"), None);
        alone.lane = room(1);
        let p = plan(&state(vec![d], vec![alone]));
        assert_eq!(p.placed_on("alone"), Some(&"desktop".into()));
        assert!(matches!(
            p.decisions[0],
            Decision::Place { extra: false, .. }
        ));
    }

    #[test]
    fn the_same_machine_again_when_no_other_can_start_soon() {
        // The laptop has 20 minutes of work, the desktop is idle.
        let mut l = laptop();
        l.view.policy.max_guests = 1;
        run_on(&mut l, &task("long", Arch::X86_64, 20), 0);
        let mut t = task("t", Arch::X86_64, 1);
        t.avoid_hosts = vec!["desktop".into()];
        let mut d = desktop();
        have_key(&mut d, &t);
        have_key(&mut l, &t);
        let mut s = state(vec![d, l], vec![t]);
        assert_eq!(plan(&s).placed_on("t"), Some(&"desktop".into()));
        // Four minutes: it waits for the laptop, but not for ever.
        s.hosts[1].active[0].started = Some(NOW - 16 * 60);
        let p = plan(&s);
        assert_eq!(p.placed_on("t"), None);
        assert_eq!(why(&p, "t", "desktop"), &WhyNot::Avoided);
        s.queued[0].waiting_since = Some(NOW - 400);
        assert_eq!(plan(&s).placed_on("t"), Some(&"desktop".into()));
        // Free now is soon enough, however long it waited.
        s.hosts[1] = laptop();
        s.hosts[1].view.policy.max_guests = 1;
        have_key(&mut s.hosts[1], &s.queued[0]);
        assert_eq!(plan(&s).placed_on("t"), Some(&"laptop".into()));
        // A long shard may wait as long as it takes itself.
        let mut long = task("t", Arch::X86_64, 30);
        long.avoid_hosts = vec!["desktop".into()];
        let mut s = state(s.hosts, vec![long]);
        run_on(&mut s.hosts[1], &task("long", Arch::X86_64, 10), 0);
        assert_eq!(plan(&s).placed_on("t"), None);
    }

    #[test]
    fn one_late_task_does_not_keep_a_draining_host_from_builds() {
        let mut d = desktop();
        // Estimated at 5 min, and running for 3 h.
        run_on(&mut d, &task("late", Arch::X86_64, 5), 3 * 3600);
        let mut alone = quiet("alone", Arch::X86_64);
        alone.created = NOW - 2 * 3600;
        have_key(&mut d, &alone);
        d.leases.push(HeldLease {
            kind: Exclusive::Quiet,
            holder: "alone".into(),
            expires: NOW + 60,
            since: NOW - 7200,
            shards: true,
            class: None,
            measures: false,
        });
        let build = |class: PriorityClass| {
            let mut b = with_class(task("build", Arch::X86_64, 0), class);
            b.spec.kind = TaskKind::Build;
            b.spec.key = Some("other".into());
            b.spec.requirements.guests = 0;
            b
        };
        let mut s = state(vec![d], vec![alone, build(PriorityClass::Lane)]);
        assert_eq!(plan(&s).placed_on("build"), Some(&"desktop".into()));
        s.config.drain_takes_builds = false;
        assert_eq!(plan(&s).placed_on("build"), None);
        // The queue does not wait for a lane run in any case.
        s.queued[1] = build(PriorityClass::Queue);
        assert_eq!(plan(&s).placed_on("build"), Some(&"desktop".into()));
        s.config.quiet_queue_first = false;
        assert_eq!(plan(&s).placed_on("build"), None);
    }
}
