//! The job engine (design sections 6 to 8 and 13): jobs, legs and tasks,
//! their state machines, and the glue between the database, the pure
//! scheduler and the workers.
//!
//! - [`types`]: the engine's records.
//! - [`store`]: their database access.
//! - `flow`: what happens when a worker reports (plan, build, fetch, shard),
//!   the ledger verdict, retries and re-plans.
//! - `sched`: the scheduling pass over `fleet_sched::plan`.
//! - `views`: the API views.
//!
//! Open jobs live in memory under one mutex and are written through to the
//! database before any answer leaves; a restart reloads them.

mod alone;
pub mod base;
pub mod builders;
pub(crate) mod eta;
pub mod extra;
pub mod flow;
pub mod flow_report;
pub mod lanes;
pub mod main_tests;
mod never;
pub mod perf;
pub mod same;
pub mod sched;
pub mod shown;
pub mod store;
pub mod types;
pub mod views;
mod why;

use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    Accel, Arch, BuildKey, Exclusive, ImagePolicy, Job, JobId, JobKind, JobSpec, JobState,
    MachineId, MachineTag, Requirements, ServerMsg, Sha, TaskId, TaskKind, TaskSpec, TaskState, Ts,
    Verdict, ENV_BASE, ENV_CHECK, ENV_LANES, ENV_QUICK_CHECKS, LEASE_GRACE_S,
};
use fleet_sched::{DurationHistory, LocalArtifact, SkipLists, SpeedFactors, Waiting};
use serde_json::json;
use std::collections::BTreeMap;
use types::{JobMeta, JobRec, Leg, TaskMeta, TaskRow};

/// How long an offered or renewed lease lasts. A machine that falls silent
/// is offline after `OFFLINE_AFTER_S`; its leases then run out
/// `LEASE_GRACE_S` after the last renewal (design 9).
pub const LEASE_S: i64 = LEASE_GRACE_S as i64 + 10;
/// A host that refused an offer for a passing reason is left alone this long.
pub const REFUSAL_BACKOFF_S: i64 = 30;
/// flaky-ok results in 7 days that make a command chronic (design 8.6).
pub const CHRONIC_AT: u32 = 6;
pub const WEEK_S: i64 = 7 * 24 * 3600;

/// The extra legs a queue batch can ask for (design 12.4).
pub const LEG_KVMGATE: &str = "kvmgate";
pub const LEG_RPI5_BUILD: &str = "rpi5-build";
/// A leg `<name>-check` runs the compile check `<name>`.
pub const CHECK_LEG_SUFFIX: &str = "-check";

/// The check a leg name stands for.
pub fn check_of_leg(leg: &str) -> Option<&str> {
    leg.strip_suffix(CHECK_LEG_SUFFIX).filter(|n| {
        !n.is_empty()
            && n.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    })
}

/// The extra legs the engine knows.
pub fn is_extra_leg(leg: &str) -> bool {
    matches!(leg, LEG_KVMGATE | LEG_RPI5_BUILD) || check_of_leg(leg).is_some()
}

#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Usage(String),
    /// Refused by policy (the ownership rule, the push gate).
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    Conflict(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// The engine's memory: open jobs and what the scheduler learns.
#[derive(Default)]
pub struct Engine {
    pub(crate) jobs: BTreeMap<JobId, JobRec>,
    /// Which open job holds a task (a build can move to another job).
    pub(crate) task_job: BTreeMap<TaskId, JobId>,
    pub(crate) history: DurationHistory,
    pub(crate) speeds: SpeedFactors,
    pub(crate) skips: SkipLists,
    /// Image sets complete on each host.
    pub(crate) host_arts: Vec<(MachineId, LocalArtifact)>,
    /// Image sets the last heartbeat of a machine did not list although
    /// they should be there.
    pub(crate) not_held: BTreeMap<MachineId, Vec<LocalArtifact>>,
    /// The last tick's balance metric and waiting reasons.
    pub(crate) idle: Vec<MachineId>,
    pub(crate) waiting: BTreeMap<TaskId, Waiting>,
    /// Tasks nobody can take, beside empty machines, in the last tick.
    pub(crate) stalled: Vec<(TaskId, MachineId)>,
    /// Running tasks their machine's last heartbeat did not list, with the
    /// number of heartbeats in a row.
    pub(crate) absent: BTreeMap<TaskId, u32>,
    /// Overflow builders: the key their kept build tree was last built for.
    pub(crate) kept_trees: BTreeMap<MachineId, fleet_proto::BuildKey>,
    /// Overflow builds that failed for infrastructure reasons or ran over
    /// their limit: that host gets no build of that key again.
    pub(crate) overflow_failed: Vec<(MachineId, fleet_proto::BuildKey)>,
    /// Machines held for shards that run alone, with what the lease row does
    /// not say.
    pub(crate) quiet: BTreeMap<MachineId, QuietHold>,
    /// When each machine was last opened after such a hold had emptied it.
    pub(crate) last_drain: BTreeMap<MachineId, Ts>,
    /// What the largest image set of a worker takes on its disk.
    pub(crate) image_mb: BTreeMap<(MachineId, fleet_proto::Arch), u64>,
    /// When the last speed test on each machine ended.
    pub(crate) last_measured: BTreeMap<MachineId, Ts>,
    /// Waiting tasks an alert event has been written for: no machine that
    /// is online can run them.
    pub(crate) stuck_told: std::collections::BTreeSet<TaskId>,
    /// Why the due nightly board build does not start, when a person has to
    /// do something about it.
    pub(crate) nightly_waits: Option<String>,
    /// Builds that failed, of keys nothing else is known about yet or that
    /// turned out good elsewhere.
    pub(crate) failed_builds: Vec<builders::Failed>,
    /// Machines that could not build what others could.
    pub(crate) bad_builders: builders::BadBuilders,
    /// Machines whose last build could not copy an earlier tree, and why.
    pub(crate) copy_failed: BTreeMap<MachineId, String>,
    /// What tasks really used of their machine's disk.
    pub(crate) disk_use: lanes::DiskUse,
}

/// A machine held for shards that run alone, of any job, one after another.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct QuietHold {
    pub since: Ts,
    /// It had other work when the hold began and had to be emptied.
    pub drained: bool,
    /// Since when no machine can take the shard it is held for.
    pub lost: Option<Ts>,
}

impl Engine {
    pub(crate) fn task(&self, id: &TaskId) -> Option<&TaskRow> {
        let job = self.task_job.get(id)?;
        self.jobs.get(job)?.tasks.get(id)
    }

    pub(crate) fn task_mut(&mut self, id: &TaskId) -> Option<&mut TaskRow> {
        let job = self.task_job.get(id)?;
        self.jobs.get_mut(job)?.tasks.get_mut(id)
    }

    pub(crate) fn all_tasks(&self) -> impl Iterator<Item = &TaskRow> {
        self.jobs.values().flat_map(|j| j.tasks.values())
    }

    /// Open shards (of any job) that wait for `prep`, directly or through a
    /// fetch that depends on it.
    pub(crate) fn waiters(&self, prep: &TaskId) -> Vec<TaskId> {
        let fetches: Vec<&TaskId> = self
            .all_tasks()
            .filter(|t| {
                t.is_open()
                    && t.spec.kind == TaskKind::FetchArtifact
                    && t.spec.depends_on.contains(prep)
            })
            .map(|t| t.id())
            .collect();
        self.all_tasks()
            .filter(|t| {
                t.is_open()
                    && t.meta
                        .wait_for
                        .as_ref()
                        .is_some_and(|w| w == prep || fetches.contains(&w))
            })
            .map(|t| t.id().clone())
            .collect()
    }

    /// Both image sets of a speed test are on its machine.
    pub(crate) fn measure_ready(&self, t: &TaskRow) -> bool {
        let r = &t.spec.requirements;
        t.spec
            .perf
            .as_ref()
            .zip(r.pin.as_ref())
            .is_some_and(|(p, m)| {
                [&p.a, &p.b]
                    .iter()
                    .all(|s| self.has_artifact(m, &s.key, r.arch, None))
            })
    }

    /// See [`fleet_sched::HostState::measure_waits`].
    pub(crate) fn measure_waits(&self, m: &MachineId, now: Ts) -> Option<Ts> {
        let since = self
            .all_tasks()
            .filter(|t| {
                t.spec.kind == TaskKind::PerfRun
                    && t.state == TaskState::Queued
                    && t.spec.requirements.pin.as_ref() == Some(m)
                    && !t
                        .meta
                        .refused
                        .iter()
                        .any(|(on, until)| on == m && *until > now)
                    && self.measure_ready(t)
            })
            .map(|t| t.created)
            .min()?;
        Some(since.max(self.last_measured.get(m).copied().unwrap_or(since)))
    }

    /// Whether a speed test is to run on `m` that does not yet.
    pub(crate) fn measure_planned(&self, m: &MachineId) -> bool {
        self.jobs.values().any(|j| {
            let on = |l: &Leg| {
                l.perf
                    .as_ref()
                    .is_some_and(|p| p.machine.as_ref() == Some(m))
            };
            j.legs.values().any(on)
                && !j
                    .tasks
                    .values()
                    .any(|t| t.is_active() && t.spec.kind == TaskKind::PerfRun)
        })
    }

    pub(crate) fn has_artifact(
        &self,
        machine: &MachineId,
        key: &BuildKey,
        arch: Arch,
        board: Option<&str>,
    ) -> bool {
        self.host_arts.iter().any(|(m, a)| {
            m == machine && &a.key == key && a.arch == arch && a.board.as_deref() == board
        })
    }

    /// True while anything is waiting or running.
    pub(crate) fn has_work(&self) -> bool {
        !self.jobs.is_empty()
    }
}

pub(crate) fn builder_tag(arch: Arch) -> MachineTag {
    match arch {
        Arch::X86_64 => MachineTag::BuilderX86,
        Arch::Aarch64 => MachineTag::BuilderA64,
    }
}

pub(crate) fn tester_tag(arch: Arch) -> MachineTag {
    match arch {
        Arch::X86_64 => MachineTag::TesterX86,
        Arch::Aarch64 => MachineTag::TesterA64,
    }
}

impl Core {
    /// Loads the open jobs, the duration history and the speed factors.
    pub(crate) async fn engine_load(&self) -> Result<()> {
        let mut eng = self.engine.lock().await;
        eng.skips = self.cfg.skip_lists();
        eng.disk_use = self.load_disk_use().await?;
        eng.bad_builders = self.load_bad_builders().await?;
        eng.copy_failed = self.load_copy_failed().await?;
        for rec in self.db.load_open_jobs().await? {
            for id in rec.tasks.keys() {
                eng.task_job.insert(id.clone(), rec.job.id.clone());
            }
            eng.jobs.insert(rec.job.id.clone(), rec);
        }
        for l in self.db.leases().await? {
            let shard = eng
                .task(&l.holder)
                .is_some_and(|t| fleet_sched::state::is_quiet_shard(&t.spec));
            if shard {
                let since = self.clock.now();
                eng.quiet.insert(
                    l.machine,
                    QuietHold {
                        since,
                        drained: true,
                        lost: None,
                    },
                );
            }
        }
        for m in &self.cfg.machines {
            if let Some(t) = self.db.kv_get(&format!("last_drain:{}", m.name)).await? {
                if let Ok(t) = t.parse() {
                    eng.last_drain.insert(m.name.clone(), t);
                }
            }
            if let Some(t) = self.db.kv_get(&format!("last_measured:{}", m.name)).await? {
                if let Ok(t) = t.parse() {
                    eng.last_measured.insert(m.name.clone(), t);
                }
            }
        }
        for d in self.db.durations().await? {
            eng.history.record(
                &d.name,
                &fleet_sched::HostClass::new(d.class),
                d.accel,
                d.seconds,
            );
        }
        eng.speeds = match self.db.kv_get("speed_factors").await? {
            Some(s) => serde_json::from_str(&s).unwrap_or_else(|_| SpeedFactors::seeded()),
            None => SpeedFactors::seeded(),
        };
        for m in &self.cfg.machines {
            if m.tags.contains(&MachineTag::OverflowBuilderA64) {
                if let Some(k) = self.db.kv_get(&format!("kept_tree:{}", m.name)).await? {
                    eng.kept_trees
                        .insert(m.name.clone(), fleet_proto::BuildKey::new(k));
                }
            }
        }
        for (machine, key, arch, board, _, _) in self.db.host_artifacts(None).await? {
            eng.host_arts
                .push((machine, LocalArtifact { key, arch, board }));
        }
        Ok(())
    }

    pub(crate) async fn save_t(&self, eng: &Engine, id: &TaskId) -> Result<()> {
        if let Some(t) = eng.task(id) {
            self.db.save_task(t).await?;
        }
        Ok(())
    }

    pub(crate) async fn save_j(&self, eng: &Engine, id: &JobId) -> Result<()> {
        if let Some(j) = eng.jobs.get(id) {
            self.db.save_job(&j.job, &j.meta).await?;
        }
        Ok(())
    }

    pub(crate) async fn save_l(&self, eng: &Engine, id: &JobId, leg: &str) -> Result<()> {
        if let Some(l) = eng.jobs.get(id).and_then(|j| j.legs.get(leg)) {
            self.db.save_leg(id, l).await?;
        }
        Ok(())
    }

    /// Builds a new task of `job` for `leg`. The caller sets what is special
    /// to the kind, then calls [`Core::add_task`].
    pub(crate) fn new_task(&self, job: &mut JobRec, kind: TaskKind, leg: &str, now: Ts) -> TaskRow {
        job.meta.next_task += 1;
        let id = TaskId::new(format!("{}.t{}", job.job.id, job.meta.next_task));
        let l = job.legs.get(leg);
        let arch = l.map_or(Arch::X86_64, |l| l.arch);
        let spec = &job.job.spec;
        let td = &self.cfg.tasks;
        let suites = if spec.suites.is_empty() {
            match spec.kind {
                JobKind::QueueBatch if !self.cfg.queue.suites.is_empty() => {
                    self.cfg.queue.suites.clone()
                }
                _ => td.default_suites.clone(),
            }
        } else {
            spec.suites.clone()
        };
        let mut env = spec.env.clone();
        env.insert("FLEET_SUITES".to_string(), suites.join(" "));
        env.insert("FLEET_LEG".to_string(), leg.to_string());
        if let Some(k) = l.and_then(|l| l.kcfg.clone()) {
            // The worker hands this to the build; it is part of the key.
            env.insert("LEANDROS_KCONFIG".to_string(), k.clone());
            env.insert("FLEET_KCFG".to_string(), k);
        }
        if let Some(c) = l.and_then(|l| l.check.clone()) {
            env.insert(ENV_CHECK.to_string(), c);
        }
        // Its tree is the one later builds should start from.
        let main = self.main_now.lock().expect("not poisoned").clone();
        if kind == TaskKind::Build
            && (spec.kind == JobKind::QueueBatch || main.as_ref() == Some(&spec.sha))
        {
            env.insert("FLEET_MAIN".to_string(), "1".to_string());
        }
        if let (TaskKind::Check | TaskKind::Build, Some(b)) = (kind, &job.meta.base) {
            env.insert(ENV_BASE.to_string(), b.to_string());
        }
        // Once per architecture: the other legs have the same tree.
        if kind == TaskKind::Plan && leg == arch.as_str() && !td.quick_checks.is_empty() {
            env.insert(ENV_QUICK_CHECKS.to_string(), td.quick_checks.join(" "));
            if let Some(b) = &job.meta.base {
                let lanes: Vec<&str> = job.meta.lane_shas.values().map(|s| s.as_str()).collect();
                env.insert(ENV_BASE.to_string(), b.to_string());
                env.insert(ENV_LANES.to_string(), lanes.join(" "));
            }
        }
        if let Some(c) = &spec.cmdline {
            env.insert("FLEET_CMDLINE".to_string(), c.clone());
        }
        let (cpus, mem_mb, disk_mb, guests, accel, image_policy, needs_cargo, timeout_s) =
            match kind {
                TaskKind::Build => (
                    td.build_cpus,
                    td.build_mem_mb,
                    td.build_disk_mb,
                    0,
                    vec![],
                    ImagePolicy::NoImages,
                    true,
                    td.build_timeout_s,
                ),
                TaskKind::FetchArtifact => (
                    1,
                    256,
                    td.fetch_disk_mb,
                    0,
                    vec![],
                    ImagePolicy::MayReceive,
                    false,
                    td.fetch_timeout_s,
                ),
                TaskKind::TestShard => (
                    td.shard_cpus,
                    td.shard_mem_mb,
                    td.shard_disk_mb,
                    1,
                    vec![Accel::Kvm, Accel::Hvf, Accel::Tcg],
                    ImagePolicy::MayReceive,
                    false,
                    td.shard_timeout_max_s,
                ),
                TaskKind::Check => (
                    td.check_cpus,
                    td.check_mem_mb,
                    td.check_disk_mb,
                    0,
                    vec![],
                    ImagePolicy::NoImages,
                    true,
                    td.check_timeout_s,
                ),
                _ => (
                    1,
                    512,
                    1024,
                    0,
                    vec![],
                    ImagePolicy::NoImages,
                    true,
                    td.plan_timeout_s,
                ),
            };
        TaskRow {
            spec: TaskSpec {
                id,
                job: job.job.id.clone(),
                kind,
                sha: spec.sha.clone(),
                requirements: Requirements {
                    arch,
                    accel,
                    cpus,
                    mem_mb,
                    disk_mb,
                    guests,
                    exclusive: Exclusive::None,
                    image_policy,
                    needs_cargo,
                    pin: None,
                },
                depends_on: vec![],
                commands: vec![],
                argv: vec![],
                env,
                key: l.and_then(|l| l.key.clone()),
                board: None,
                timeout_s,
                command_timeouts: BTreeMap::new(),
                keep: spec.keep,
                keep_output: spec.keep_output && kind == TaskKind::TestShard,
                attempt: 1,
                upload: false,
                perf: None,
            },
            state: TaskState::Queued,
            machine: None,
            lease_expires: None,
            result: None,
            created: now,
            started: None,
            finished: None,
            meta: TaskMeta {
                leg: leg.to_string(),
                ..Default::default()
            },
        }
    }

    /// Stores a new task and indexes it.
    pub(crate) async fn add_task(&self, eng: &mut Engine, t: TaskRow) -> Result<TaskId> {
        let id = t.spec.id.clone();
        let job = t.spec.job.clone();
        self.db.save_task(&t).await?;
        eng.task_job.insert(id.clone(), job.clone());
        if let Some(j) = eng.jobs.get_mut(&job) {
            j.tasks.insert(id.clone(), t);
            self.db.save_job(&j.job, &j.meta).await?;
        }
        Ok(id)
    }

    /// Sends a message to a connected worker. False when it is not connected.
    pub(crate) async fn send_to(&self, machine: &MachineId, msg: ServerMsg) -> bool {
        let inner = self.inner.lock().await;
        inner
            .machines
            .get(machine)
            .and_then(|m| m.conn.as_ref())
            .is_some_and(|c| c.tx.send(msg).is_ok())
    }

    // ---------------------------------------------------------- client side

    /// Creates a job: one `Plan` task per leg. Returns at once.
    pub async fn create_job(
        &self,
        spec: JobSpec,
        actor: &str,
        meta: JobMeta,
    ) -> std::result::Result<Job, EngineError> {
        let mut meta = meta;
        self.name_lane(&spec, &mut meta).await;
        self.name_perf_lane(&spec, &mut meta).await;
        let mut eng = self.engine.lock().await;
        let job = self.create_job_locked(&mut eng, spec, actor, meta).await?;
        self.schedule_locked(&mut eng).await?;
        Ok(job)
    }

    /// [`Core::create_job`] without the scheduling pass, which the caller
    /// owes.
    pub(crate) async fn create_job_locked(
        &self,
        eng: &mut Engine,
        mut spec: JobSpec,
        actor: &str,
        meta: JobMeta,
    ) -> std::result::Result<Job, EngineError> {
        if !spec.sha.is_full() {
            return Err(EngineError::Usage(format!(
                "ref {:?}: a full 40-hex sha is needed",
                spec.sha.as_str()
            )));
        }
        match spec.kind {
            JobKind::LaneRun | JobKind::QueueBatch | JobKind::Soak => {}
            JobKind::Build if spec.board.is_some() => {}
            // The daily comparison of a warm and a cold build.
            JobKind::Build if compares(&spec) && spec.machine.is_some() => {}
            JobKind::CargoCheck if !spec.checks.is_empty() => {}
            JobKind::Perf => perf::check(self, &spec)?,
            other => {
                return Err(EngineError::Usage(format!(
                    "job kind {} is not available through this call",
                    types::wire_name(&other)
                )))
            }
        }
        if let Some(c) = spec
            .checks
            .iter()
            .find(|c| check_of_leg(&format!("{c}{CHECK_LEG_SUFFIX}")).is_none())
        {
            return Err(EngineError::Usage(format!("check name {c:?}")));
        }
        spec.arches = match (spec.kind, spec.board.as_deref()) {
            (JobKind::CargoCheck, _) => vec![],
            // The board has one architecture, whatever was asked for.
            (_, Some("rpi5")) => vec![Arch::Aarch64],
            _ => spec.effective_arches(),
        };
        if let Some(m) = &spec.machine {
            let Some(mc) = self.cfg.machine(m) else {
                return Err(EngineError::Usage(format!("no machine {m}")));
            };
            if let Some(a) = spec
                .arches
                .iter()
                .find(|a| !mc.tags.contains(&tester_tag(**a)))
            {
                return Err(EngineError::Usage(format!(
                    "{m} does not test {}: name an arch it tests",
                    a.as_str()
                )));
            }
        }
        let mut meta = meta;
        meta.rules = same::rules(&self.cfg);
        let now = self.clock.now();
        let id = self.db.next_job_id().await?;
        let mut rec = JobRec {
            job: Job {
                id: id.clone(),
                spec: spec.clone(),
                state: JobState::Queued,
                verdict: None,
                requested_by: actor.to_string(),
                created: now,
                started: None,
                finished: None,
                note: None,
            },
            meta,
            legs: BTreeMap::new(),
            tasks: BTreeMap::new(),
        };
        let mut notes = Vec::new();
        for arch in &spec.arches {
            let mut leg = Leg::new(arch.as_str(), *arch);
            leg.kcfg = spec.kcfg.clone();
            leg.board = spec.board.clone();
            // A board image is never booted in QEMU (design 8.2): build only.
            leg.build_only = spec.board.is_some() || compares(&spec);
            if spec.board.as_deref() == Some("rpi5") {
                leg.leg = LEG_RPI5_BUILD.to_string();
            }
            if spec.kind == JobKind::Perf {
                leg.leg = perf::LEG.to_string();
                leg.state = types::LegState::Building;
                leg.perf = Some(Default::default());
            }
            rec.legs.insert(leg.leg.clone(), leg);
        }
        let checks = spec.checks.iter().map(|c| format!("{c}{CHECK_LEG_SUFFIX}"));
        for extra in rec.meta.extra_legs.clone().into_iter().chain(checks) {
            let mut leg = Leg::new(&extra, Arch::Aarch64);
            match extra.as_str() {
                LEG_KVMGATE => leg.kcfg = Some("kvm".to_string()),
                LEG_RPI5_BUILD => {
                    leg.board = Some("rpi5".to_string());
                    leg.build_only = true;
                }
                other => match check_of_leg(other) {
                    Some(c) => {
                        leg.check = Some(c.to_string());
                        leg.state = types::LegState::Checking;
                    }
                    None => {
                        // Required and impossible: the job must not pass.
                        notes.push(format!("extra leg {extra:?} is not known to the engine"));
                        leg.state = types::LegState::Done;
                        leg.verdict = Some(Verdict::InfraError);
                    }
                },
            }
            rec.legs.insert(leg.leg.clone(), leg);
        }
        if !notes.is_empty() {
            rec.job.note = Some(notes.join("; "));
        }
        self.db.save_job(&rec.job, &rec.meta).await?;
        let legs: Vec<String> = rec.legs.keys().cloned().collect();
        let mut plans = Vec::new();
        for leg in &legs {
            // A speed test makes its tasks step by step.
            let own = rec.legs[leg].perf.is_some();
            if rec.legs[leg].state != types::LegState::Done && !own {
                let kind = match rec.legs[leg].check {
                    Some(_) => TaskKind::Check,
                    None => TaskKind::Plan,
                };
                let mut t = self.new_task(&mut rec, kind, leg, now);
                t.spec.board = rec.legs[leg].board.clone();
                if kind == TaskKind::Check {
                    t.spec.requirements.pin = spec.machine.clone();
                    if let Some(l) = rec.legs.get_mut(leg) {
                        l.build_task = Some(t.spec.id.clone());
                    }
                }
                plans.push(t);
            }
            self.db.save_leg(&id, &rec.legs[leg]).await?;
        }
        let job = rec.job.clone();
        eng.jobs.insert(id.clone(), rec);
        for t in plans {
            self.add_task(eng, t).await?;
        }
        self.emit_full(
            "job.created",
            None,
            Some(&id),
            None,
            actor,
            json!({"kind": spec.kind, "sha": spec.sha, "suites": spec.suites, "arches": spec.arches,
                   "legs": legs, "card_key": spec.card_key}),
        )
        .await?;
        Ok(job)
    }

    /// Cancels a job. A job another user asked for needs `force` (the
    /// ownership rule); either way the actor is recorded.
    pub async fn cancel_job(
        &self,
        id: &JobId,
        actor: &str,
        force: bool,
        reason: &str,
    ) -> std::result::Result<Job, EngineError> {
        let mut eng = self.engine.lock().await;
        let Some(rec) = eng.jobs.get(id) else {
            return match self.db.load_job(id).await? {
                Some(rec) => Err(EngineError::Conflict(format!(
                    "job {id} has already ended ({})",
                    types::wire_name(&rec.job.state)
                ))),
                None => Err(EngineError::NotFound(format!("no job {id}"))),
            };
        };
        let owner = rec.job.requested_by.clone();
        if owner != actor && !force {
            self.emit_full(
                "job.cancel-refused",
                None,
                Some(id),
                None,
                actor,
                json!({"owner": owner, "reason": reason}),
            )
            .await?;
            return Err(EngineError::Refused(format!(
                "job {id} was requested by {owner}; cancelling it needs --force"
            )));
        }
        self.emit_full(
            "job.cancel",
            None,
            Some(id),
            None,
            actor,
            json!({"owner": owner, "forced": owner != actor, "reason": reason}),
        )
        .await?;
        let note = if reason.is_empty() {
            format!("cancelled by {actor}")
        } else {
            format!("cancelled by {actor}: {reason}")
        };
        let job = self
            .finish_job(&mut eng, id, Verdict::Cancelled, Some(note), actor)
            .await?;
        self.schedule_locked(&mut eng).await?;
        job.ok_or_else(|| EngineError::NotFound(format!("no job {id}")))
    }

    /// Runs a job again: all of it, or only the commands that failed for good.
    pub async fn retry_job(
        &self,
        id: &JobId,
        actor: &str,
        only_bad: bool,
    ) -> std::result::Result<Job, EngineError> {
        let rec = self.job_rec(id).await?;
        let mut spec = rec.job.spec.clone();
        let mut meta = JobMeta {
            retry_of: Some(id.clone()),
            lanes: rec.meta.lanes.clone(),
            base: rec.meta.base.clone(),
            ..Default::default()
        };
        if only_bad {
            let (only, arches) = bad_by_leg(&rec);
            if only.is_empty() {
                return Err(EngineError::Usage(format!(
                    "job {id} has no bad commands to run again"
                )));
            }
            spec.arches = arches;
            meta.only = only;
        }
        if spec.kind == JobKind::QueueBatch {
            // A re-run by hand answers no stage of the queue.
            spec.kind = JobKind::LaneRun;
        }
        let job = self.create_job(spec, actor, meta).await?;
        self.emit_full(
            "job.retry",
            None,
            Some(&job.id),
            None,
            actor,
            json!({"of": id, "only_bad": only_bad}),
        )
        .await?;
        Ok(job)
    }

    /// Runs the bad commands of `id` at another sha (design 13: "fails on
    /// main too" as one call).
    pub async fn compare_job(
        &self,
        id: &JobId,
        actor: &str,
        against: Sha,
    ) -> std::result::Result<Job, EngineError> {
        let rec = self.job_rec(id).await?;
        let (only, arches) = bad_by_leg(&rec);
        if only.is_empty() {
            return Err(EngineError::Usage(format!(
                "job {id} has no bad commands to compare"
            )));
        }
        let mut spec = rec.job.spec.clone();
        spec.kind = JobKind::LaneRun;
        spec.sha = against.clone();
        spec.arches = arches;
        spec.card_key = None;
        let meta = JobMeta {
            compare_of: Some(id.clone()),
            only,
            ..Default::default()
        };
        let job = self.create_job(spec, actor, meta).await?;
        self.emit_full(
            "job.compare",
            None,
            Some(&job.id),
            None,
            actor,
            json!({"of": id, "against": against}),
        )
        .await?;
        Ok(job)
    }

    /// Marks a job so that its workspaces are kept (design 10.5).
    pub async fn set_keep(
        &self,
        id: &JobId,
        keep: bool,
        actor: &str,
    ) -> std::result::Result<Job, EngineError> {
        let mut eng = self.engine.lock().await;
        let job = match eng.jobs.get_mut(id) {
            Some(rec) => {
                rec.job.spec.keep = keep;
                for t in rec
                    .tasks
                    .values_mut()
                    .filter(|t| !t.is_active() && t.is_open())
                {
                    t.spec.keep = keep;
                }
                let rec = rec.clone();
                self.db.save_job(&rec.job, &rec.meta).await?;
                for t in rec.tasks.values().filter(|t| !t.is_active() && t.is_open()) {
                    self.db.save_task(t).await?;
                }
                rec.shown()
            }
            None => {
                let Some(mut rec) = self.db.load_job(id).await? else {
                    return Err(EngineError::NotFound(format!("no job {id}")));
                };
                rec.job.spec.keep = keep;
                self.db.save_job(&rec.job, &rec.meta).await?;
                rec.job
            }
        };
        self.emit_full(
            "job.keep",
            None,
            Some(id),
            None,
            actor,
            json!({"keep": keep}),
        )
        .await?;
        Ok(job)
    }

    /// A job in any state, from memory or the database, with the state it
    /// is shown with.
    pub async fn job_rec(&self, id: &JobId) -> std::result::Result<JobRec, EngineError> {
        if let Some(rec) = self.engine.lock().await.jobs.get(id) {
            let mut rec = rec.clone();
            rec.job = rec.shown();
            return Ok(rec);
        }
        self.db
            .load_job(id)
            .await?
            .ok_or_else(|| EngineError::NotFound(format!("no job {id}")))
    }

    /// Waits until the job has ended or `timeout` has passed.
    pub async fn wait_job(
        &self,
        id: &JobId,
        timeout: std::time::Duration,
    ) -> std::result::Result<(Job, bool), EngineError> {
        let mut changes = self.changes();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let rec = self.job_rec(id).await?;
            if matches!(rec.job.state, JobState::Finished | JobState::Cancelled) {
                return Ok((rec.job, false));
            }
            if tokio::time::timeout_at(deadline, changes.changed())
                .await
                .is_err()
            {
                return Ok((rec.job, true));
            }
        }
    }

    /// Gives `holder` an exclusive lease on a machine (design 4.5, 7.2.1).
    /// The scheduler asks for it through `Decision::Lease`; later phases
    /// (perf, device) also call it directly.
    pub async fn hold_lease(
        &self,
        machine: &MachineId,
        kind: Exclusive,
        holder: &TaskId,
        expires: Ts,
    ) -> Result<()> {
        let name = match kind {
            Exclusive::Quiet => "quiet",
            Exclusive::Device => "device",
            Exclusive::None => return Ok(()),
        };
        self.db
            .save_lease(&store::LeaseRow {
                resource: format!("{name}:{machine}"),
                kind,
                holder: holder.clone(),
                machine: machine.clone(),
                expires,
            })
            .await?;
        self.emit_full(
            "lease.held",
            Some(machine),
            None,
            Some(holder),
            "scheduler",
            json!({"kind": kind, "expires": expires}),
        )
        .await?;
        Ok(())
    }

    /// Machines that could start a waiting task right now and got nothing in
    /// the last tick: the "idle while work waits" metric (design 7.2.6).
    pub async fn idle_while_work_waits(&self) -> Vec<MachineId> {
        self.engine.lock().await.idle.clone()
    }

    /// Why a queued task still waits, per machine, from the last tick.
    pub async fn waiting_reason(&self, task: &TaskId) -> Option<Waiting> {
        self.engine.lock().await.waiting.get(task).cloned()
    }

    /// The current speed factors and duration history (the UI's Durations page).
    pub async fn estimates(&self) -> (SpeedFactors, DurationHistory) {
        let eng = self.engine.lock().await;
        (eng.speeds.clone(), eng.history.clone())
    }
}

/// What a leg failed of is its build or a quick check, no test.
pub(crate) fn no_command(c: &str) -> bool {
    c.starts_with("build:") || c.starts_with("check:")
}

fn compares(spec: &JobSpec) -> bool {
    spec.env.contains_key(fleet_proto::ENV_COMPARE)
}

/// The commands of each leg that failed for good or were skipped without
/// that being accepted, and the arches they are on.
fn bad_by_leg(rec: &JobRec) -> (BTreeMap<String, Vec<String>>, Vec<Arch>) {
    let mut only = BTreeMap::new();
    let mut arches = Vec::new();
    for leg in rec.legs.values() {
        let skipped = leg.skipped.iter().filter(|(_, s)| !s.accepted);
        let bad: Vec<String> = leg
            .failed
            .iter()
            .chain(skipped.map(|(n, _)| n))
            .cloned()
            .collect();
        if bad.is_empty() || Arch::ALL.iter().all(|a| a.as_str() != leg.leg) {
            continue;
        }
        // A failed build is not a command: the whole leg runs again.
        let cmds: Vec<String> = if leg.failed.iter().any(|c| no_command(c)) {
            vec!["*".to_string()]
        } else {
            bad
        };
        only.insert(leg.leg.clone(), cmds);
        arches.push(leg.arch);
    }
    (only, arches)
}
