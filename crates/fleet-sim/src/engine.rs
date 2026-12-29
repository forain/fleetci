//! The discrete-event loop.
//!
//! The simulator plays the server's part around the pure crates:
//! - jobs arrive; a `Plan` task yields the command set; the shards come
//!   from [`fleet_sched::plan_shards_for_classes`];
//! - [`fleet_sched::plan`] runs after every event and every `tick_s`
//!   simulated seconds; a placed shard whose images are not on its host
//!   holds its slot there while the host builds the key (non-Pi hosts) or
//!   fetches it (Pis), one build per (host, key);
//! - a running task ends after its true duration: the recorded seconds on
//!   that host class, or the recorded seconds elsewhere scaled by the true
//!   speeds, with seeded noise;
//! - shard results go through [`fleet_sched::ledger::verdict`], the infra
//!   retry policy and the flaky re-run rule;
//! - queue batches are driven through [`fleet_queue::Queue::step`], with
//!   test merges answered at once and verdicts decided by the batch job.
//!
//! Everything is deterministic for a seed: ordered maps only, and one PRNG
//! drawn in event order.

use crate::fleet::{FleetModel, MachineModel};
use crate::history::AvailKind;
use crate::prng::{hash64, synth_sha, SplitMix64};
use crate::workload::{EntryInput, Fault, FaultKind, JobInput, Truth, Workload};
use fleet_proto::*;
use fleet_queue::{Action, Event, LaneMerge, MergeOutcome, NewEntry, Queue, QueueConfig, StageId};
use fleet_sched::estimate::task_history_name;
use fleet_sched::ledger::expected_boots;
use fleet_sched::state::is_quiet_shard;
use fleet_sched::{
    admit, eligible, flaky_rerun_host, infra_retry, plan_shards_for_classes, Adjust, Attempt,
    AttemptOutcome, CommandVerdict, Decision, FlakyHost, HeldLease, HostClass, HostState,
    ImageSource, LedgerOutcome, LocalArtifact, QueuedTask, RetryDecision, SchedConfig, SchedState,
    ShardClass, ShardReport, SpeedClass, SpeedFactors, WhyNot,
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

/// Knobs of one simulation.
#[derive(Clone, Debug)]
pub struct SimConfig {
    pub seed: u64,
    /// The placement tick while tasks wait, seconds (design 7.2: 10).
    pub tick_s: i64,
    pub faults: Vec<Fault>,
    pub sched: SchedConfig,
    pub queue: QueueConfig,
    /// Stages the queue may test at once.
    pub depth_limit: u32,
    /// Durations vary by plus or minus this fraction.
    pub noise: f64,
    /// Seconds a `Plan` task takes.
    pub plan_s: f64,
    /// Fixed seconds per shard for booting its guest.
    pub boot_s: f64,
    /// Seconds a machine stays down after a `worker-death` fault.
    pub death_s: i64,
    /// With tasks waiting and nothing running or due for this long, the
    /// waiting jobs end as infra errors and the run stops.
    pub stall_limit_s: i64,
    /// The scheduler starts with the recorded durations as its history.
    pub seed_history: bool,
    /// What every build on an overflow builder is (it then takes that
    /// kind's seed from `sched.build_seeds`). `None`: its tree is unknown,
    /// so every build there is cold.
    pub overflow_kind: Option<fleet_sched::BuildKind>,
    pub needs: Needs,
    /// The suite's time limit of one command.
    pub command_cap_s: Option<u64>,
    /// Open jobs and running shards a lane may have; 0: no limit.
    pub lane_jobs: usize,
    pub lane_shards: u32,
}

/// What tasks declare, in MB.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Needs {
    pub shard_mem: u64,
    pub shard_disk: u64,
    pub build_mem: u64,
    pub build_disk: u64,
    pub fetch_disk: u64,
}

impl Default for Needs {
    fn default() -> Self {
        Needs {
            shard_mem: 2048,
            shard_disk: 4096,
            build_mem: 4096,
            build_disk: 8192,
            fetch_disk: 4096,
        }
    }
}

impl Default for SimConfig {
    fn default() -> Self {
        SimConfig {
            seed: 1,
            tick_s: 10,
            faults: vec![],
            sched: SchedConfig::default(),
            queue: QueueConfig::default(),
            depth_limit: 2,
            noise: 0.1,
            plan_s: 5.0,
            boot_s: 15.0,
            death_s: 600,
            stall_limit_s: 6 * 3600,
            seed_history: true,
            overflow_kind: None,
            needs: Needs::default(),
            command_cap_s: None,
            lane_jobs: 0,
            lane_shards: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Ev {
    AvailEnd(usize),
    AvailStart(usize),
    Revive(usize),
    Done {
        task: usize,
        token: u64,
    },
    Die {
        host: usize,
        task: usize,
        token: u64,
    },
    Arrive(usize),
    GiveUp(usize),
    QueueAdd(usize),
    Tick,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TState {
    Queued,
    /// Holds a slot on its host while the host gets the images.
    Leased,
    Running,
    Done,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Purpose {
    Plan,
    Shard,
    Build,
    Fetch,
}

struct Task {
    /// Times it was stopped for a queue batch.
    stops: u32,
    /// Started beyond the limit of its lane.
    extra: bool,
    spec: TaskSpec,
    job: usize,
    purpose: Purpose,
    state: TState,
    host: Option<usize>,
    accel: Option<Accel>,
    started: Option<Ts>,
    queued_since: Ts,
    token: u64,
    lineage: usize,
    excluded: Vec<MachineId>,
    avoid: Vec<MachineId>,
    /// The image set a leased task waits for.
    need: Option<(BuildKey, Arch)>,
    fault: Option<FaultKind>,
    drop_idx: Option<usize>,
    cmd_secs: Vec<f64>,
    run_s: f64,
}

#[derive(Default)]
struct Leg {
    planned: Vec<PlannedCommand>,
    reports: Vec<ShardReport>,
    verdict: Option<Verdict>,
    attempts: BTreeMap<usize, Vec<Attempt>>,
    /// The last task that was given each command.
    held_by: BTreeMap<String, usize>,
}

struct Job {
    id: JobId,
    input: JobInput,
    created: Ts,
    legs: BTreeMap<Arch, Leg>,
    planned: bool,
    verdict: Option<Verdict>,
    finished: Option<Ts>,
    stage: Option<StageId>,
    note: Option<String>,
    key: BuildKey,
    sha: Sha,
    /// Ground truth: commands that really ran and passed in a shard whose
    /// report can be trusted.
    truth_ok: BTreeSet<(Arch, String)>,
    flaky_left: BTreeMap<(Arch, String), u32>,
    empty_plan: bool,
    flaky_ok: bool,
    culprits: Vec<String>,
    shards_on: BTreeMap<String, u32>,
    first_start: Option<Ts>,
}

struct Host {
    m: MachineModel,
    down: u32,
    away: u32,
    stall: u32,
    dead_since: Option<Ts>,
    leases: Vec<HeldLease>,
    /// The lease for shards that run alone made the machine drain.
    drained: bool,
    last_drain: Option<Ts>,
    /// Guest-slot seconds left empty while the machine drained.
    drain_idle_s: f64,
    drains: u32,
    local: Vec<LocalArtifact>,
    active: Vec<usize>,
    busy_s: f64,
    guest_s: f64,
    shards: u64,
    builds: u64,
    fetches: u64,
}

impl Host {
    fn state(&self) -> MachineState {
        if self.down > 0 {
            MachineState::Offline
        } else if self.away > 0 {
            MachineState::Away
        } else {
            MachineState::Online
        }
    }
}

struct EntryRun {
    input: EntryInput,
    added: Option<Ts>,
    merged: Option<Ts>,
}

/// One finished or unfinished job, for reports and tests.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct JobView {
    pub id: String,
    pub name: String,
    pub kind: JobKind,
    pub created: Ts,
    pub first_start: Option<Ts>,
    pub finished: Option<Ts>,
    pub verdict: Option<Verdict>,
    pub note: Option<String>,
    pub flaky_ok: bool,
    pub culprits: Vec<String>,
    /// Shards started per machine.
    pub shards_on: BTreeMap<String, u32>,
    pub recorded_wall_s: Option<f64>,
    /// Ground truth: a planned command fails every time.
    pub truth_failing: bool,
    /// Ground truth: planned commands that never really ran and passed.
    pub truth_missing: usize,
}

/// Shards that run alone, over a whole run.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize)]
pub struct QuietReport {
    /// Times a machine with work on it was emptied for them.
    pub drains: u32,
    /// Guest-slot seconds that stayed empty on machines held for them.
    pub idle_slot_s: f64,
    /// From a job's arrival to the start of such a shard, at most.
    pub max_wait_s: f64,
    /// Starts beside such a shard. Anything but 0 is a fault.
    pub not_alone: u32,
}

/// One queue entry at the end of a run.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct EntryView {
    pub lane: String,
    pub bad: bool,
    pub arrival: Ts,
    pub merged: Option<Ts>,
    pub recorded_merge: Option<Ts>,
    pub state: Option<EntryState>,
    pub strikes: u32,
    pub reason: Option<String>,
}

/// The simulator.
pub struct Sim {
    pub(crate) cfg: SimConfig,
    rng: SplitMix64,
    pub(crate) now: Ts,
    pub(crate) t0: Ts,
    heap: BinaryHeap<Reverse<(Ts, u64, Ev)>>,
    seq: u64,
    pending_real: usize,
    tick_pending: bool,
    last_progress: Ts,
    hosts: Vec<Host>,
    host_ix: BTreeMap<String, usize>,
    tasks: Vec<Task>,
    task_ix: BTreeMap<TaskId, usize>,
    queued: BTreeSet<usize>,
    jobs: Vec<Job>,
    inputs: Vec<JobInput>,
    st: SchedState,
    truth: Truth,
    store: BTreeSet<(BuildKey, Arch)>,
    open_builds: BTreeMap<(BuildKey, Arch), Vec<usize>>,
    open_fetches: BTreeMap<(usize, BuildKey, Arch), usize>,
    next_lineage: usize,
    avail: Vec<(usize, AvailKind, Ts, Ts)>,
    // The merge queue.
    queue: Queue,
    main: Sha,
    entries: Vec<EntryRun>,
    lane_cur: BTreeMap<String, usize>,
    stage_job: BTreeMap<StageId, usize>,
    queue_inbox: VecDeque<Event>,
    queue_commands: BTreeMap<Arch, Vec<PlannedCommand>>,
    queue_used: bool,
    // Metrics.
    pub(crate) plans: u64,
    pub(crate) faults_applied: BTreeMap<String, u64>,
    /// Hosts the last plan flagged idle while work waits, with the reason
    /// the scheduler gave a waiting task for that host.
    idle_now: Vec<(usize, String)>,
    /// Empty online hosts the last plan left a startable task waiting for.
    held_now: Vec<(usize, String)>,
    pub(crate) idle_flag_s: BTreeMap<(String, String), f64>,
    pub(crate) held_back_s: BTreeMap<(String, String), f64>,
    pub(crate) max_wait: (f64, String),
    /// The longest time from a job's arrival to the start of one of its
    /// shards that run alone.
    pub(crate) quiet_wait_s: f64,
    queue_exclusive: BTreeSet<String>,
    /// Lane shards stopped for a queue batch, and the seconds they had run.
    pub stopped: (u32, f64),
    /// Jobs with nothing left but shards that run alone, since when.
    only_quiet: BTreeMap<usize, Ts>,
    lane_active: BTreeMap<String, u32>,
    /// Shards that run beyond the limit of their lane, as on the server.
    lane_extra: BTreeSet<usize>,
    /// Starts beside a shard that should run alone. Must stay 0.
    pub(crate) not_alone: u32,
    pub(crate) alerts: Vec<String>,
    pub(crate) ledger_lines: u64,
    pub(crate) batch_jobs: u64,
    pub(crate) queue_errors: u64,
    pub(crate) stalled: Vec<String>,
    /// Times nothing at all moved until the simulator gave up on what waits.
    pub standstills: u32,
    pub(crate) recorded: crate::workload::Recorded,
}

fn shard_requirements(needs: &Needs, arch: Arch, pin: Option<MachineId>) -> Requirements {
    Requirements {
        arch,
        accel: vec![Accel::Hvf, Accel::Kvm, Accel::Tcg],
        cpus: 2,
        mem_mb: needs.shard_mem,
        disk_mb: needs.shard_disk,
        guests: 1,
        exclusive: Exclusive::None,
        image_policy: ImagePolicy::MayReceive,
        needs_cargo: false,
        pin,
    }
}

/// A machine that builds only as an overflow builder.
fn is_overflow(m: &crate::fleet::MachineModel) -> bool {
    m.tags
        .contains(&fleet_proto::MachineTag::OverflowBuilderA64)
        && !m.tags.contains(&fleet_proto::MachineTag::BuilderA64)
}

fn why_kind(w: &WhyNot) -> String {
    let tag = |v: serde_json::Value| {
        v.get("why")
            .and_then(|w| w.as_str())
            .unwrap_or("?")
            .to_string()
    };
    match w {
        WhyNot::Ineligible { reason } => {
            format!(
                "ineligible:{}",
                tag(serde_json::to_value(reason).unwrap_or_default())
            )
        }
        WhyNot::Inadmissible { reason } => {
            format!(
                "inadmissible:{}",
                tag(serde_json::to_value(reason).unwrap_or_default())
            )
        }
        WhyNot::Busy { .. } => "busy".to_string(),
        WhyNot::Draining { .. } => "draining".to_string(),
        WhyNot::LaneLimit { .. } => "lane-limit".to_string(),
        WhyNot::AwaitingPreemption => "awaiting-preemption".to_string(),
        WhyNot::LaterFinish { .. } => "later-finish".to_string(),
        WhyNot::TooSlow { .. } => "too-slow".to_string(),
        WhyNot::Avoided => "avoided".to_string(),
        WhyNot::Emulated => "emulated".to_string(),
        WhyNot::Reserved { .. } => "reserved".to_string(),
        WhyNot::NoBuildEstimate { .. } => "no-build-estimate".to_string(),
        WhyNot::OverflowNotNeeded { .. } => "overflow-not-needed".to_string(),
    }
}

impl Sim {
    pub fn new(fleet: &FleetModel, workload: Workload, cfg: SimConfig) -> Self {
        let t0 = workload.start();
        let mut st = SchedState {
            now: t0,
            hosts: vec![],
            queued: vec![],
            history: Default::default(),
            speeds: SpeedFactors::seeded(),
            skips: Default::default(),
            config: cfg.sched.clone(),
            build_kinds: Vec::new(),
            prep: Default::default(),
        };
        if cfg.seed_history {
            for s in &workload.samples {
                st.history.record(
                    &s.command,
                    &HostClass::new(s.class.clone()),
                    Some(s.accel),
                    s.seconds,
                );
            }
        }
        let hosts: Vec<Host> = fleet
            .machines
            .iter()
            .map(|m| Host {
                m: m.clone(),
                down: 0,
                away: 0,
                stall: 0,
                dead_since: None,
                leases: vec![],
                drained: false,
                last_drain: None,
                drain_idle_s: 0.0,
                drains: 0,
                local: vec![],
                active: vec![],
                busy_s: 0.0,
                guest_s: 0.0,
                shards: 0,
                builds: 0,
                fetches: 0,
            })
            .collect();
        let host_ix = hosts
            .iter()
            .enumerate()
            .map(|(i, h)| (h.m.name.clone(), i))
            .collect();
        let mut sim = Sim {
            rng: SplitMix64::new(cfg.seed),
            queue: Queue::new(cfg.queue.clone()),
            cfg,
            now: t0,
            t0,
            heap: BinaryHeap::new(),
            seq: 0,
            pending_real: 0,
            tick_pending: false,
            last_progress: t0,
            hosts,
            host_ix,
            tasks: vec![],
            task_ix: BTreeMap::new(),
            queued: BTreeSet::new(),
            jobs: vec![],
            inputs: vec![],
            st,
            truth: workload.truth,
            store: BTreeSet::new(),
            open_builds: BTreeMap::new(),
            open_fetches: BTreeMap::new(),
            next_lineage: 0,
            avail: vec![],
            main: Sha::new(synth_sha("main")),
            entries: vec![],
            lane_cur: BTreeMap::new(),
            stage_job: BTreeMap::new(),
            queue_inbox: VecDeque::new(),
            queue_commands: workload.queue_commands,
            queue_used: false,
            plans: 0,
            faults_applied: BTreeMap::new(),
            idle_now: vec![],
            held_now: vec![],
            idle_flag_s: BTreeMap::new(),
            held_back_s: BTreeMap::new(),
            max_wait: (0.0, String::new()),
            quiet_wait_s: 0.0,
            queue_exclusive: workload.queue_exclusive.clone(),
            stopped: (0, 0.0),
            only_quiet: BTreeMap::new(),
            lane_active: BTreeMap::new(),
            lane_extra: BTreeSet::new(),
            not_alone: 0,
            alerts: vec![],
            ledger_lines: 0,
            batch_jobs: 0,
            queue_errors: 0,
            stalled: vec![],
            standstills: 0,
            recorded: workload.recorded,
        };
        for (machine, sha, arch) in &workload.warm {
            if let Some(&h) = sim.host_ix.get(machine) {
                sim.hosts[h].local.push(LocalArtifact {
                    key: BuildKey::new(format!("key-{sha}")),
                    arch: *arch,
                    board: None,
                });
            }
        }
        for (i, j) in workload.jobs.into_iter().enumerate() {
            sim.push(j.arrival, Ev::Arrive(i));
            if let Some(t) = j.cancel_at {
                sim.push(t.max(j.arrival), Ev::GiveUp(i));
            }
            sim.inputs.push(j);
        }
        for (i, e) in workload.entries.into_iter().enumerate() {
            sim.push(e.arrival, Ev::QueueAdd(i));
            sim.entries.push(EntryRun {
                input: e,
                added: None,
                merged: None,
            });
        }
        for a in &workload.availability {
            if let Some(&h) = sim.host_ix.get(&a.machine) {
                let (start, end) = (t0 + a.start_s, t0 + a.start_s + a.duration_s);
                sim.avail.push((h, a.kind, start, end));
                let i = sim.avail.len() - 1;
                sim.push(start, Ev::AvailStart(i));
                sim.push(end, Ev::AvailEnd(i));
            }
        }
        sim
    }

    fn push(&mut self, at: Ts, ev: Ev) {
        self.seq += 1;
        if ev != Ev::Tick {
            self.pending_real += 1;
        }
        self.heap.push(Reverse((at.max(self.now), self.seq, ev)));
    }

    // -- time ---------------------------------------------------------------

    fn advance(&mut self, t: Ts) {
        let dt = (t - self.now) as f64;
        if dt > 0.0 {
            for h in &mut self.hosts {
                let guests: u32 = h
                    .active
                    .iter()
                    .filter(|&&i| self.tasks[i].state == TState::Running)
                    .map(|&i| self.tasks[i].spec.requirements.guests)
                    .sum();
                let running = h
                    .active
                    .iter()
                    .any(|&i| self.tasks[i].state == TState::Running);
                if running {
                    h.busy_s += dt;
                }
                h.guest_s += f64::from(guests) * dt;
                if h.leases.iter().any(|l| l.shards) {
                    h.drain_idle_s += f64::from(h.m.max_guests.saturating_sub(guests)) * dt;
                }
            }
            for (h, why) in &self.idle_now {
                let key = (self.hosts[*h].m.name.clone(), why.clone());
                *self.idle_flag_s.entry(key).or_default() += dt;
            }
            for (h, why) in &self.held_now {
                let key = (self.hosts[*h].m.name.clone(), why.clone());
                *self.held_back_s.entry(key).or_default() += dt;
            }
        }
        self.now = t;
    }

    /// What the shards that run alone cost.
    pub fn quiet_report(&self) -> QuietReport {
        QuietReport {
            drains: self.hosts.iter().map(|h| h.drains).sum(),
            idle_slot_s: self.hosts.iter().map(|h| h.drain_idle_s).sum(),
            max_wait_s: self.quiet_wait_s,
            not_alone: self.not_alone,
        }
    }

    /// Runs until nothing is left to do.
    pub fn run(&mut self) {
        while let Some(Reverse((t, _, ev))) = self.heap.pop() {
            self.advance(t);
            self.handle(ev);
            while let Some(Reverse((t2, _, _))) = self.heap.peek() {
                if *t2 != t {
                    break;
                }
                let Reverse((_, _, ev)) = self.heap.pop().expect("peeked");
                self.handle(ev);
            }
            self.settle();
            let zombies = self
                .hosts
                .iter()
                .any(|h| h.dead_since.is_some() && !h.active.is_empty());
            if (!self.queued.is_empty() || zombies) && !self.tick_pending {
                self.tick_pending = true;
                let at = self.now + self.cfg.tick_s.max(1);
                self.push(at, Ev::Tick);
            }
        }
    }

    fn handle(&mut self, ev: Ev) {
        if ev != Ev::Tick {
            self.pending_real -= 1;
        }
        match ev {
            Ev::Tick => {
                self.tick_pending = false;
                self.check_stall();
                return;
            }
            Ev::Arrive(i) => {
                let input = self.inputs[i].clone();
                self.new_job(input, None);
            }
            Ev::GiveUp(i) => {
                let name = &self.inputs[i].name;
                if let Some(j) = self.jobs.iter().position(|j| &j.input.name == name) {
                    self.cancel_job(j);
                }
            }
            Ev::QueueAdd(i) => self.queue_add(i),
            Ev::Done { task, token } => {
                if self.tasks[task].token != token || self.tasks[task].state != TState::Running {
                    return;
                }
                self.task_done(task);
            }
            Ev::Die { host, task, token } => {
                if self.tasks[task].token != token || self.tasks[task].state != TState::Running {
                    return;
                }
                self.host_down(host, true);
                let at = self.now + self.cfg.death_s.max(1);
                self.push(at, Ev::Revive(host));
            }
            Ev::Revive(host) => self.host_up(host, true),
            Ev::AvailStart(i) => {
                let (h, kind, _, end) = self.avail[i];
                match kind {
                    AvailKind::Stall => self.hosts[h].stall += 1,
                    AvailKind::Outage => self.host_down(h, true),
                    AvailKind::Away => self.host_down(h, false),
                    AvailKind::Quiet => self.hosts[h].leases.push(HeldLease {
                        kind: Exclusive::Quiet,
                        holder: TaskId::new(format!("perf-quiet-{i}")),
                        expires: end,
                        since: self.now,
                        shards: false,
                        class: None,
                        measures: false,
                    }),
                }
            }
            Ev::AvailEnd(i) => {
                let (h, kind, _, _) = self.avail[i];
                match kind {
                    AvailKind::Stall => self.hosts[h].stall = self.hosts[h].stall.saturating_sub(1),
                    AvailKind::Outage => self.host_up(h, true),
                    AvailKind::Away => self.host_up(h, false),
                    AvailKind::Quiet => {
                        let holder = TaskId::new(format!("perf-quiet-{i}"));
                        self.hosts[h].leases.retain(|l| l.holder != holder);
                    }
                }
            }
        }
        self.last_progress = self.now;
    }

    /// The machine stops answering. What it held stays on the books until
    /// the scheduler takes it back when the leases run out.
    fn host_down(&mut self, h: usize, offline: bool) {
        if offline {
            self.hosts[h].down += 1;
        } else {
            self.hosts[h].away += 1;
        }
        if self.hosts[h].dead_since.is_none() {
            self.hosts[h].dead_since = Some(self.now);
        }
        for &t in &self.hosts[h].active.clone() {
            // Whatever was scheduled for these tasks no longer happens.
            self.tasks[t].token += 1;
        }
    }

    fn host_up(&mut self, h: usize, offline: bool) {
        let host = &mut self.hosts[h];
        if offline {
            host.down = host.down.saturating_sub(1);
        } else {
            host.away = host.away.saturating_sub(1);
        }
        if host.down == 0 && host.away == 0 {
            host.dead_since = None;
            // A reboot loses nothing on disk, but anything still held here
            // was lost with the worker.
            for t in host.active.clone() {
                self.lost(t);
            }
        }
    }

    fn check_stall(&mut self) {
        if self.queued.is_empty()
            || self.pending_real > 0
            || self.now - self.last_progress < self.cfg.stall_limit_s
            || self.tasks.iter().any(|t| t.state == TState::Running)
        {
            return;
        }
        let stuck: Vec<usize> = self.queued.iter().copied().collect();
        self.refresh_state();
        self.standstills += 1;
        if std::env::var_os("FLEET_SIM_TRACE").is_some() {
            eprintln!(
                "standstill at {} s, nothing since {}",
                self.now, self.last_progress
            );
            for h in &self.hosts {
                let act: Vec<String> = h
                    .active
                    .iter()
                    .map(|&i| {
                        let t = &self.tasks[i];
                        format!(
                            "{} {:?} {:?} need {:?}",
                            t.spec.id,
                            t.purpose,
                            t.state,
                            t.need.is_some()
                        )
                    })
                    .collect();
                eprintln!("  {} leases {:?} active {act:?}", h.m.name, h.leases);
            }
            for w in &fleet_sched::plan(&self.st).waiting {
                eprintln!(
                    "  {} for {:?}: {:?}",
                    w.task,
                    w.intended,
                    w.why
                        .iter()
                        .map(|(m, y)| format!("{m} {y}"))
                        .collect::<Vec<_>>()
                );
            }
        }
        let plan = fleet_sched::plan(&self.st);
        for t in stuck {
            let j = self.tasks[t].job;
            let why: Vec<String> = plan
                .waiting
                .iter()
                .filter(|w| w.task == self.tasks[t].spec.id)
                .flat_map(|w| w.why.iter())
                .map(|(m, w)| format!("{m}={}", why_kind(w)))
                .collect();
            let id = format!(
                "{} ({:?}, pin {:?}): {}",
                self.tasks[t].spec.id,
                self.tasks[t].spec.kind,
                self.tasks[t]
                    .spec
                    .requirements
                    .pin
                    .as_ref()
                    .map(|p| p.as_str()),
                why.join(" ")
            );
            self.cancel_task(t);
            if self.jobs[j].verdict.is_none() {
                self.stalled.push(self.jobs[j].input.name.clone());
                self.fail_job_infra(j, format!("stalled: no host could take {id}"));
            }
        }
    }

    // -- scheduler state ----------------------------------------------------

    fn host_state(&self, h: &Host) -> HostState {
        let m = &h.m;
        let id = MachineId::new(m.name.clone());
        let mem_mb = m.mem_gb * 1024;
        let mut used = mem_mb / 10;
        let mut load = 0.0f32;
        let mut guests = 0u32;
        let mut active = Vec::new();
        let mut running = Vec::new();
        let lease = match h.dead_since {
            Some(d) => d + 60,
            None => self.now + 60,
        };
        for &i in &h.active {
            let t = &self.tasks[i];
            // As on the server: a shard that waits for its images takes
            // nothing of its machine.
            if t.need.is_some() {
                continue;
            }
            let r = &t.spec.requirements;
            let mut spec = t.spec.clone();
            guests += r.guests;
            if t.state == TState::Running {
                used += r.mem_mb;
                load += if t.purpose == Purpose::Build {
                    m.cpus as f32 * 0.75
                } else {
                    r.guests as f32
                };
            } else {
                // A shard that waits for its host's build holds its guest
                // slot but no memory yet; otherwise the build it waits for
                // might not fit beside it.
                spec.requirements.mem_mb = 0;
            }
            running.push(t.spec.id.clone());
            active.push(fleet_sched::ActiveTask {
                may_stop: self.jobs[t.job].input.kind == JobKind::LaneRun
                    && (t.stops < 2 || self.lane_extra.contains(&i)),
                extra: self.lane_extra.contains(&i),
                kept: self.jobs[t.job].input.kind == JobKind::Soak && t.stops >= 4,
                spec,
                state: if t.state == TState::Running {
                    TaskState::Running
                } else {
                    TaskState::Leased
                },
                class: self.jobs[t.job].input.kind.priority_class(),
                started: t.started,
                lease_expires: Some(lease),
            });
        }
        let waiting_builds = self
            .queued
            .iter()
            .filter(|&&i| {
                let t = &self.tasks[i];
                t.purpose == Purpose::Build && t.spec.requirements.pin.as_ref() == Some(&id)
            })
            .map(|&i| {
                let q = self.queued_task(i);
                fleet_sched::state::WaitingBuild {
                    spec: q.spec,
                    class: q.class,
                    priority: q.priority,
                    created: q.created,
                }
            })
            .collect();
        let flags = if h.stall > 0 {
            vec![HealthFlag::Unhealthy]
        } else {
            vec![]
        };
        HostState {
            view: MachineView {
                id: id.clone(),
                state: h.state(),
                tags: m.tags.clone(),
                policy: MachinePolicy {
                    receives_images: m.receives_images,
                    max_guests: m.max_guests,
                    max_parallel_builds: m.max_parallel_builds,
                    reserved_cpus: 0,
                    disk_floor_gb: m.disk_floor_gb,
                    disk_headroom_mb: 0,
                    farm_roots: vec!["/farm".to_string()],
                    protected_paths: vec![],
                    never_reboot: false,
                },
                info: Some(MachineInfo {
                    image_cache_mb: None,
                    id: id.clone(),
                    arch: m.arch,
                    guest_caps: m.caps.clone(),
                    cpus: m.cpus,
                    mem_mb,
                    os: "sim".to_string(),
                    worker_version: "sim".to_string(),
                    has_cargo: m.has_cargo,
                    capabilities: vec![],
                }),
                snapshot: Some(Snapshot {
                    machine: id,
                    ts: h.dead_since.unwrap_or(self.now),
                    cpu_pct: 0.0,
                    load1: load,
                    load5: load,
                    load15: load,
                    psi: Psi {
                        available: m.psi,
                        ..Default::default()
                    },
                    mem_used_mb: used.min(mem_mb),
                    mem_free_mb: mem_mb.saturating_sub(used),
                    swap_used_mb: 0,
                    system_disks: vec![],
                    disks: vec![DiskFree {
                        root: "/farm".to_string(),
                        free_mb: m.free_disk_gb * 1024,
                        total_mb: 500 * 1024,
                    }],
                    temp_c: None,
                    throttled: None,
                    on_ac: None,
                    running_tasks: running,
                    guest_count: guests,
                    flags,
                    flag_notes: Default::default(),
                }),
                last_seen: Some(h.dead_since.unwrap_or(self.now)),
                state_reason: None,
            },
            class: HostClass::new(m.class.clone()),
            active,
            leases: h.leases.clone(),
            local_artifacts: h.local.clone(),
            transfer_s: m.transfer_s,
            last_drain: h.last_drain,
            last_measured: None,
            measures_planned: false,
            measure_waits: None,
            waiting_builds,
        }
    }

    /// The class of the job, or for images that of the most important job
    /// that waits for them.
    fn class_for(&self, i: usize) -> fleet_proto::PriorityClass {
        let t = &self.tasks[i];
        let own = self.jobs[t.job].input.kind.priority_class();
        if !matches!(t.purpose, Purpose::Build | Purpose::Fetch) {
            return own;
        }
        let images = t.spec.key.as_ref().map(|k| (k, t.spec.requirements.arch));
        self.hosts
            .iter()
            .flat_map(|h| &h.active)
            .map(|&o| &self.tasks[o])
            .filter(|o| o.need.as_ref().map(|(k, a)| (k, *a)) == images)
            .map(|o| self.jobs[o.job].input.kind.priority_class())
            .fold(own, |a, b| a.max(b))
    }

    fn queued_task(&self, i: usize) -> QueuedTask {
        let t = &self.tasks[i];
        let job = &self.jobs[t.job];
        let boost = i32::from(matches!(t.purpose, Purpose::Build | Purpose::Fetch));
        QueuedTask {
            spec: t.spec.clone(),
            class: self.class_for(i),
            priority: job.input.priority + boost,
            created: job.created,
            excluded_hosts: t.excluded.clone(),
            avoid_hosts: t.avoid.clone(),
            only_quiet_since: self.only_quiet.get(&t.job).copied(),
            waiting_since: Some(t.queued_since),
            needed_since: None,
            lane: match &job.input.lane {
                Some(l) if self.cfg.lane_shards > 0 && job.input.kind == JobKind::LaneRun => {
                    let running = self.lane_active.get(l).copied().unwrap_or(0);
                    Some(fleet_sched::state::LaneRoom {
                        name: l.clone(),
                        shards: self.cfg.lane_shards.saturating_sub(running),
                        running,
                        extra: running.saturating_sub(self.cfg.lane_shards),
                    })
                }
                _ => None,
            },
        }
    }

    fn note_only_quiet(&mut self) {
        let mut open: BTreeMap<usize, bool> = BTreeMap::new();
        for t in &self.tasks {
            if !matches!(t.state, TState::Done | TState::Cancelled) {
                *open.entry(t.job).or_insert(true) &= is_quiet_shard(&t.spec);
            }
        }
        self.only_quiet.retain(|j, _| open.get(j) == Some(&true));
        for (j, _) in open.into_iter().filter(|(_, only)| *only) {
            self.only_quiet.entry(j).or_insert(self.now);
        }
    }

    /// Jobs over the limit of their lane: the oldest go first.
    fn held_jobs(&self) -> BTreeSet<usize> {
        let mut open: BTreeMap<&str, usize> = BTreeMap::new();
        let mut held = BTreeSet::new();
        for (j, job) in self.jobs.iter().enumerate() {
            let Some(lane) = &job.input.lane else {
                continue;
            };
            if self.cfg.lane_jobs == 0
                || job.verdict.is_some()
                || job.input.kind != JobKind::LaneRun
            {
                continue;
            }
            let n = open.entry(lane).or_default();
            *n += 1;
            if *n > self.cfg.lane_jobs {
                held.insert(j);
            }
        }
        held
    }

    fn refresh_state(&mut self) {
        self.note_only_quiet();
        self.st.now = self.now;
        let held = self.held_jobs();
        self.lane_active.clear();
        let mut late: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for h in &self.hosts {
            for &i in &h.active {
                let t = &self.tasks[i];
                if let (Purpose::Shard, Some(l)) = (t.purpose, &self.jobs[t.job].input.lane) {
                    *self.lane_active.entry(l.clone()).or_default() += 1;
                    if t.extra {
                        late.entry(l.clone()).or_default().push(i);
                    }
                }
            }
        }
        self.lane_extra.clear();
        for (l, mut tasks) in late {
            let over = self.lane_active[&l].saturating_sub(self.cfg.lane_shards);
            tasks
                .sort_by_key(|&i| std::cmp::Reverse((self.tasks[i].started.unwrap_or(Ts::MAX), i)));
            self.lane_extra.extend(tasks.iter().take(over as usize));
        }
        self.st.hosts = self.hosts.iter().map(|h| self.host_state(h)).collect();
        self.st.queued = self
            .queued
            .iter()
            .filter(|&&i| {
                let t = &self.tasks[i];
                // A build may be what another job waits for.
                !held.contains(&t.job) || matches!(t.purpose, Purpose::Build | Purpose::Fetch)
            })
            .map(|&i| self.queued_task(i))
            .collect();
        self.st.build_kinds.clear();
        if let Some(kind) = self.cfg.overflow_kind {
            for h in self.hosts.iter().filter(|h| is_overflow(&h.m)) {
                for q in &self.st.queued {
                    let Some(key) = &q.spec.key else { continue };
                    let machine = MachineId::new(h.m.name.clone());
                    if !self
                        .st
                        .build_kinds
                        .iter()
                        .any(|b| &b.key == key && b.machine == machine)
                    {
                        self.st.build_kinds.push(fleet_sched::state::BuildKindOf {
                            key: key.clone(),
                            machine,
                            kind,
                        });
                    }
                }
            }
        }
    }

    // -- the settle loop ----------------------------------------------------

    fn settle(&mut self) {
        for _ in 0..32 {
            let a = self.drive_queue();
            let b = self.place();
            if !a && !b {
                break;
            }
        }
    }

    /// Shards tied to a machine whose build or transfer of their images has
    /// not begun after a minute are placed anew, like the server does when
    /// another machine is done sooner; what nobody waits for is dropped.
    fn let_go(&mut self) {
        let waiting = |s: &Self, i: usize| {
            let t = &s.tasks[i];
            t.state == TState::Queued && s.now - t.queued_since >= 60
        };
        let mut late: Vec<(usize, usize)> = Vec::new(); // (machine, preparing task)
        for (&(h, _, _), &f) in &self.open_fetches {
            if waiting(self, f) {
                late.push((h, f));
            }
        }
        for &b in self.open_builds.values().flatten() {
            let pin = self.tasks[b].spec.requirements.pin.as_ref();
            if let (true, Some(m)) = (waiting(self, b), pin) {
                late.push((self.host_ix[m.as_str()], b));
            }
        }
        for (h, prep) in late {
            let (key, arch) = {
                let s = &self.tasks[prep].spec;
                (s.key.clone(), s.requirements.arch)
            };
            for i in 0..self.tasks.len() {
                let t = &self.tasks[i];
                let same = t
                    .need
                    .as_ref()
                    .is_some_and(|(k, a)| Some(k) == key.as_ref() && *a == arch);
                if t.state != TState::Leased || t.host != Some(h) || !same {
                    continue;
                }
                self.release(i);
                let t = &mut self.tasks[i];
                t.state = TState::Queued;
                t.host = None;
                t.need = None;
                self.queued.insert(i);
            }
            self.cancel_task(prep);
        }
    }

    fn place(&mut self) -> bool {
        let zombies = self
            .hosts
            .iter()
            .any(|h| h.dead_since.is_some() && !h.active.is_empty());
        self.idle_now.clear();
        self.held_now.clear();
        if self.queued.is_empty() && !zombies {
            return false;
        }
        self.let_go();
        self.refresh_state();
        let plan = fleet_sched::plan(&self.st);
        self.plans += 1;
        let mut changed = false;
        for d in &plan.decisions {
            changed |= self.apply(d);
        }
        changed |= self.release_strays(&plan);
        // Balance metrics, from the scheduler's own answers.
        for m in &plan.idle_while_work_waits {
            let h = self.host_ix[m.as_str()];
            let mut kinds: Vec<String> = plan
                .waiting
                .iter()
                .flat_map(|w| w.why.iter())
                .filter(|(id, w)| {
                    id == m && !matches!(w, WhyNot::Ineligible { .. } | WhyNot::Inadmissible { .. })
                })
                .map(|(_, w)| why_kind(w))
                .collect();
            // "busy" is the least telling reason: name another if there is one.
            kinds.sort_by_key(|k| k == "busy");
            let why = kinds
                .into_iter()
                .next()
                .unwrap_or_else(|| "unexplained".to_string());
            self.idle_now.push((h, why));
        }
        for (h, host) in self.hosts.iter().enumerate() {
            if !host.active.is_empty() || host.state() != MachineState::Online {
                continue;
            }
            // Something may have been placed here in this very plan.
            let placed_here = plan.decisions.iter().any(
                |d| matches!(d, Decision::Place { machine, .. } if machine.as_str() == host.m.name),
            );
            if placed_here {
                continue;
            }
            let held = plan
                .waiting
                .iter()
                .flat_map(|w| w.why.iter())
                .find(|(id, w)| {
                    id.as_str() == host.m.name
                        && !matches!(w, WhyNot::Ineligible { .. } | WhyNot::Inadmissible { .. })
                });
            if let Some((_, w)) = held {
                self.held_now.push((h, why_kind(w)));
            }
        }
        for &i in &self.queued {
            let t = &self.tasks[i];
            let waited = (self.now - t.queued_since) as f64;
            if waited > self.max_wait.0 {
                self.max_wait = (waited, t.spec.id.to_string());
            }
        }
        changed
    }

    /// Opens the machines that no shard waits for any more, like the server.
    fn release_strays(&mut self, plan: &fleet_sched::Plan) -> bool {
        let mut changed = false;
        for h in 0..self.hosts.len() {
            let Some(l) = self.hosts[h].leases.iter().find(|l| l.shards) else {
                continue;
            };
            let name = &self.hosts[h].m.name;
            let wanted = self.task_ix.get(&l.holder).is_some_and(|&i| {
                let t = &self.tasks[i];
                match t.state {
                    TState::Running => t.host == Some(h),
                    TState::Queued => plan
                        .waiting_for(l.holder.as_str())
                        .and_then(|w| w.intended.as_ref())
                        .is_some_and(|m| m.as_str() == name),
                    _ => false,
                }
            });
            if !wanted {
                let host = &mut self.hosts[h];
                host.leases.retain(|l| !l.shards);
                if host.drained {
                    host.last_drain = Some(self.now);
                }
                changed = true;
            }
        }
        changed
    }

    fn apply(&mut self, d: &Decision) -> bool {
        match d {
            Decision::Place {
                task,
                machine,
                accel,
                image,
                extra,
                ..
            } => {
                let Some(&i) = self.task_ix.get(task) else {
                    return false;
                };
                if self.tasks[i].state != TState::Queued {
                    return false;
                }
                let h = self.host_ix[machine.as_str()];
                self.queued.remove(&i);
                self.tasks[i].host = Some(h);
                self.tasks[i].accel = *accel;
                self.tasks[i].extra = *extra;
                // Like the server: a shard that runs alone takes no room on
                // its host while the host gets the images.
                let prepares = matches!(image, ImageSource::BuildHere | ImageSource::Transfer);
                if !(prepares && is_quiet_shard(&self.tasks[i].spec)) {
                    self.hosts[h].active.push(i);
                }
                let needs = match (self.tasks[i].purpose, image) {
                    (Purpose::Fetch, _) => None,
                    (_, ImageSource::BuildHere | ImageSource::Transfer) => self.tasks[i]
                        .spec
                        .key
                        .clone()
                        .map(|k| (k, self.tasks[i].spec.requirements.arch)),
                    _ => None,
                };
                match needs {
                    None => self.start(i),
                    Some((key, arch)) => {
                        self.tasks[i].state = TState::Leased;
                        self.tasks[i].need = Some((key.clone(), arch));
                        let job = self.tasks[i].job;
                        if *image == ImageSource::BuildHere {
                            self.ensure_build(Some(h), &key, arch, job);
                        } else {
                            self.ensure_fetch(h, &key, arch, job);
                        }
                    }
                }
                self.last_progress = self.now;
                true
            }
            Decision::Reclaim { task, .. } => {
                let Some(&i) = self.task_ix.get(task) else {
                    return false;
                };
                if !matches!(self.tasks[i].state, TState::Running | TState::Leased) {
                    return false;
                }
                self.lost(i);
                true
            }
            Decision::Error { task, error } => {
                let Some(&i) = self.task_ix.get(task) else {
                    return false;
                };
                let j = self.tasks[i].job;
                self.cancel_task(i);
                self.fail_job_infra(j, format!("scheduler error: {error}"));
                true
            }
            Decision::Lease {
                task,
                machine,
                kind,
            } => {
                let h = self.host_ix[machine.as_str()];
                if let Some(l) = self.hosts[h].leases.iter_mut().find(|l| l.shards) {
                    l.holder = task.clone();
                    return false;
                }
                let busy = self.hosts[h]
                    .active
                    .iter()
                    .any(|&i| !is_quiet_shard(&self.tasks[i].spec));
                let host = &mut self.hosts[h];
                host.drained = busy;
                host.drains += u32::from(busy);
                host.leases.push(HeldLease {
                    kind: *kind,
                    holder: task.clone(),
                    expires: Ts::MAX,
                    since: self.now,
                    shards: true,
                    class: None,
                    measures: false,
                });
                false
            }
            Decision::Preempt { task, .. } => {
                let Some(&i) = self.task_ix.get(task) else {
                    return false;
                };
                let ran = self.tasks[i].started.map_or(0, |s| self.now - s) as f64;
                self.stopped.0 += 1;
                self.stopped.1 += ran;
                if self.tasks[i].purpose != Purpose::Shard {
                    self.lost(i);
                    return true;
                }
                self.release(i);
                self.forget_prep(i);
                let t = &mut self.tasks[i];
                t.state = TState::Queued;
                t.host = None;
                t.started = None;
                t.need = None;
                t.token += 1;
                t.stops += u32::from(!self.lane_extra.contains(&i));
                t.queued_since = self.now;
                self.queued.insert(i);
                true
            }
        }
    }

    // -- tasks --------------------------------------------------------------

    fn add_task(
        &mut self,
        job: usize,
        purpose: Purpose,
        kind: TaskKind,
        requirements: Requirements,
        commands: Vec<PlannedCommand>,
        key: Option<BuildKey>,
        attempt: u32,
        lineage: Option<usize>,
    ) -> usize {
        let i = self.tasks.len();
        let id = TaskId::new(format!("{}.t{i}", self.jobs[job].id));
        let lineage = lineage.unwrap_or_else(|| {
            self.next_lineage += 1;
            self.next_lineage
        });
        let spec = TaskSpec {
            id: id.clone(),
            job: self.jobs[job].id.clone(),
            kind,
            sha: self.jobs[job].sha.clone(),
            requirements,
            depends_on: vec![],
            commands,
            argv: vec![],
            env: Default::default(),
            key,
            board: None,
            timeout_s: 4 * 3600,
            command_timeouts: Default::default(),
            keep: false,
            keep_output: false,
            attempt,
            upload: kind == TaskKind::Build,
            perf: None,
        };
        self.tasks.push(Task {
            spec,
            job,
            purpose,
            state: TState::Queued,
            host: None,
            accel: None,
            started: None,
            queued_since: self.now,
            token: 0,
            lineage,
            excluded: vec![],
            avoid: vec![],
            stops: 0,
            extra: false,
            need: None,
            fault: None,
            drop_idx: None,
            cmd_secs: vec![],
            run_s: 0.0,
        });
        self.task_ix.insert(id, i);
        self.queued.insert(i);
        i
    }

    fn noise(&mut self) -> f64 {
        1.0 + self.cfg.noise * (2.0 * self.rng.next_f64() - 1.0)
    }

    /// The task starts running on its host now.
    fn start(&mut self, i: usize) {
        let h = self.tasks[i].host.expect("placed");
        let arch = self.tasks[i].spec.requirements.arch;
        let m = self.hosts[h].m.clone();
        let purpose = self.tasks[i].purpose;
        let mut end_frac = 1.0;
        if is_quiet_shard(&self.tasks[i].spec) {
            let waited = (self.now - self.jobs[self.tasks[i].job].created) as f64;
            self.quiet_wait_s = self.quiet_wait_s.max(waited);
            let others = self.hosts[h]
                .active
                .iter()
                .any(|&o| o != i && self.tasks[o].state == TState::Running);
            self.not_alone += u32::from(others);
        } else if self.hosts[h]
            .active
            .iter()
            .any(|&o| self.tasks[o].state == TState::Running && is_quiet_shard(&self.tasks[o].spec))
        {
            self.not_alone += 1;
        }
        let run_s = match purpose {
            Purpose::Plan => self.cfg.plan_s,
            Purpose::Fetch => {
                self.hosts[h].fetches += 1;
                m.transfer_s.unwrap_or(self.cfg.sched.default_transfer_s) * self.noise()
            }
            Purpose::Build if is_overflow(&m) => {
                // An overflow builder takes what its kind of build takes.
                self.hosts[h].builds += 1;
                let kind = self
                    .cfg
                    .overflow_kind
                    .unwrap_or(fleet_sched::BuildKind::Cold);
                let seed = self
                    .cfg
                    .sched
                    .build_seeds
                    .iter()
                    .find(|s| s.machine.as_str() == m.name && s.kind == kind)
                    .map_or(self.truth.build_seconds(arch), |s| s.seconds);
                seed * self.noise()
            }
            Purpose::Build => {
                self.hosts[h].builds += 1;
                self.truth.build_seconds(arch) / m.build_factor(arch) * self.noise()
            }
            Purpose::Shard => {
                let accel = self.tasks[i].accel.unwrap_or(Accel::Tcg);
                let factor = m.guest_factor(arch, accel);
                let hosts = &self.hosts;
                let class_factor = |class: &str, a: Accel| {
                    hosts
                        .iter()
                        .find(|h| h.m.class == class)
                        .map_or(1.0, |h| h.m.guest_factor(arch, a))
                };
                let mut secs: Vec<f64> = self.tasks[i]
                    .spec
                    .commands
                    .iter()
                    .map(|c| {
                        self.truth
                            .seconds(&c.name, arch, &m.class, accel, factor, &class_factor)
                    })
                    .collect();
                // No command runs past its time limit, where there is one.
                let class = fleet_sched::HostClass::new(m.class.clone());
                let id = MachineId::new(m.name.clone());
                let speed = fleet_sched::SpeedClass::of(&self.tasks[i].spec, Some(accel));
                let est = self.st.estimator();
                for (s, c) in secs.iter_mut().zip(&self.tasks[i].spec.commands) {
                    let e = est.command(&c.name, &id, &class, Some(accel), speed);
                    if let Some(cap) = self.cfg.command_cap_s {
                        let limit = fleet_sched::command_timeout_s(e.seconds, cap, &self.cfg.sched);
                        *s = s.min(limit as f64);
                    }
                }
                for s in &mut secs {
                    *s *= 1.0 + self.cfg.noise * (2.0 * self.rng.next_f64() - 1.0);
                }
                let total: f64 = secs.iter().sum::<f64>() + self.cfg.boot_s;
                self.tasks[i].cmd_secs = secs;
                // Per-shard faults.
                let attempt = self.tasks[i].spec.attempt;
                let n = self.tasks[i].spec.commands.len();
                for f in self.cfg.faults.clone() {
                    if !f.kind.per_shard() || !(f.persistent || attempt == 1) {
                        continue;
                    }
                    if !self.rng.chance(f.rate) {
                        continue;
                    }
                    self.tasks[i].fault = Some(f.kind);
                    *self
                        .faults_applied
                        .entry(f.kind.name().to_string())
                        .or_default() += 1;
                    match f.kind {
                        FaultKind::DropCommand => {
                            let k = if f.persistent { 0 } else { self.rng.below(n) };
                            self.tasks[i].drop_idx = Some(k);
                        }
                        FaultKind::Infra => end_frac = 0.3,
                        _ => {}
                    }
                    break;
                }
                let job = self.tasks[i].job;
                *self.jobs[job].shards_on.entry(m.name.clone()).or_default() += 1;
                self.jobs[job].first_start.get_or_insert(self.now);
                self.hosts[h].shards += 1;
                total
            }
        };
        let t = &mut self.tasks[i];
        t.state = TState::Running;
        t.started = Some(self.now);
        t.need = None;
        t.run_s = run_s;
        t.token += 1;
        let token = t.token;
        let dur = |frac: f64| ((run_s * frac).ceil() as Ts).max(1);
        if t.fault == Some(FaultKind::WorkerDeath) {
            let at = self.now + dur(0.5);
            self.push(
                at,
                Ev::Die {
                    host: h,
                    task: i,
                    token,
                },
            );
        } else {
            let at = self.now + dur(end_frac);
            self.push(at, Ev::Done { task: i, token });
        }
    }

    fn release(&mut self, i: usize) {
        if let Some(h) = self.tasks[i].host {
            self.hosts[h].active.retain(|&t| t != i);
        }
        self.queued.remove(&i);
    }

    fn forget_prep(&mut self, i: usize) {
        let t = &self.tasks[i];
        let Some(key) = t.spec.key.clone() else {
            return;
        };
        let arch = t.spec.requirements.arch;
        match t.purpose {
            Purpose::Build => {
                if let Some(v) = self.open_builds.get_mut(&(key.clone(), arch)) {
                    v.retain(|&b| b != i);
                    if v.is_empty() {
                        self.open_builds.remove(&(key, arch));
                    }
                }
            }
            Purpose::Fetch => {
                self.open_fetches.retain(|_, v| *v != i);
            }
            _ => {}
        }
    }

    fn cancel_task(&mut self, i: usize) {
        if matches!(self.tasks[i].state, TState::Done | TState::Cancelled) {
            return;
        }
        self.release(i);
        self.forget_prep(i);
        let t = &mut self.tasks[i];
        t.state = TState::Cancelled;
        t.token += 1;
    }

    /// A task that was leased to or running on a machine is gone with it.
    fn lost(&mut self, i: usize) {
        let h = self.tasks[i].host;
        match self.tasks[i].purpose {
            Purpose::Shard => {
                let machine =
                    MachineId::new(h.map_or("?".to_string(), |h| self.hosts[h].m.name.clone()));
                let report = ShardReport::lost(&self.tasks[i].spec, &machine);
                let attempt = Attempt {
                    machine,
                    outcome: AttemptOutcome::Infra(InfraCause::WorkerLost),
                };
                self.release(i);
                self.tasks[i].state = TState::Done;
                self.tasks[i].token += 1;
                self.shard_report(i, report, attempt);
            }
            Purpose::Plan => {
                // Any host with the source can plan: queue it again.
                self.release(i);
                let t = &mut self.tasks[i];
                t.state = TState::Queued;
                t.host = None;
                t.started = None;
                t.token += 1;
                t.queued_since = self.now;
                self.queued.insert(i);
            }
            Purpose::Build | Purpose::Fetch => {
                // Whoever still needs the images asks again.
                self.cancel_task(i);
                self.rewake();
            }
        }
    }

    fn task_done(&mut self, i: usize) {
        self.release(i);
        self.tasks[i].state = TState::Done;
        let h = self.tasks[i].host.expect("ran somewhere");
        let j = self.tasks[i].job;
        match self.tasks[i].purpose {
            Purpose::Plan => self.plan_done(j),
            Purpose::Build | Purpose::Fetch => {
                let key = self.tasks[i].spec.key.clone().expect("prep has a key");
                let arch = self.tasks[i].spec.requirements.arch;
                self.forget_prep(i);
                if self.tasks[i].purpose == Purpose::Build {
                    self.store.insert((key.clone(), arch));
                }
                let class = HostClass::new(self.hosts[h].m.class.clone());
                let name = match (self.tasks[i].purpose, is_overflow(&self.hosts[h].m)) {
                    (Purpose::Build, true) => fleet_sched::estimate::build_kind_history_name(
                        arch,
                        self.cfg
                            .overflow_kind
                            .unwrap_or(fleet_sched::BuildKind::Cold),
                        &MachineId::new(self.hosts[h].m.name.clone()),
                    ),
                    _ => task_history_name(&self.tasks[i].spec),
                };
                self.st
                    .history
                    .record(&name, &class, None, self.tasks[i].run_s);
                self.hosts[h].local.push(LocalArtifact {
                    key,
                    arch,
                    board: None,
                });
                self.rewake();
            }
            Purpose::Shard => self.shard_done(i),
        }
    }

    /// Starts leased tasks whose images arrived, and asks again for images
    /// that are still missing.
    fn rewake(&mut self) {
        for i in 0..self.tasks.len() {
            if self.tasks[i].state != TState::Leased {
                continue;
            }
            let (Some(h), Some((key, arch))) = (self.tasks[i].host, self.tasks[i].need.clone())
            else {
                continue;
            };
            if self.hosts[h].dead_since.is_some() {
                continue;
            }
            let has = self.hosts[h]
                .local
                .iter()
                .any(|a| a.key == key && a.arch == arch);
            let job = self.tasks[i].job;
            // Held for shards that run alone, or without a free slot.
            let guests = self.hosts[h]
                .active
                .iter()
                .filter(|&&o| self.tasks[o].state == TState::Running)
                .map(|&o| self.tasks[o].spec.requirements.guests)
                .sum::<u32>();
            let held = self.hosts[h].leases.iter().any(|l| l.shards)
                || guests >= self.hosts[h].m.max_guests;
            if has && (held || is_quiet_shard(&self.tasks[i].spec)) {
                // Its images are there: now it waits for an empty host, or
                // for one that opens again.
                self.release(i);
                let t = &mut self.tasks[i];
                t.state = TState::Queued;
                t.host = None;
                t.need = None;
                self.queued.insert(i);
            } else if has {
                self.start(i);
            } else if self.hosts[h].m.receives_images {
                self.ensure_fetch(h, &key, arch, job);
            } else {
                self.ensure_build(Some(h), &key, arch, job);
            }
        }
    }

    /// One build per (host, key): `host` builds the key itself. With no
    /// host, any builder will do, because a Pi is going to fetch it.
    fn ensure_build(&mut self, host: Option<usize>, key: &BuildKey, arch: Arch, job: usize) {
        let open = self.open_builds.get(&(key.clone(), arch));
        let pin = host.map(|h| MachineId::new(self.hosts[h].m.name.clone()));
        let covered = open.is_some_and(|v| {
            v.iter().any(|&b| {
                let p = &self.tasks[b].spec.requirements.pin;
                pin.is_none() || *p == pin || (p.is_none() && self.tasks[b].host == host)
            })
        });
        if covered {
            return;
        }
        if let Some(pin) = &pin {
            // A build for the store that has no host yet serves both.
            let waiting = open.and_then(|v| {
                v.iter().copied().find(|&b| {
                    self.tasks[b].state == TState::Queued
                        && self.tasks[b].spec.requirements.pin.is_none()
                })
            });
            if let Some(b) = waiting {
                self.tasks[b].spec.requirements.pin = Some(pin.clone());
                return;
            }
        }
        let req = Requirements {
            arch,
            accel: vec![],
            cpus: 4,
            mem_mb: self.cfg.needs.build_mem,
            disk_mb: self.cfg.needs.build_disk,
            guests: 0,
            exclusive: Exclusive::None,
            image_policy: ImagePolicy::NoImages,
            needs_cargo: true,
            pin,
        };
        let b = self.add_task(
            job,
            Purpose::Build,
            TaskKind::Build,
            req,
            vec![],
            Some(key.clone()),
            1,
            None,
        );
        self.open_builds
            .entry((key.clone(), arch))
            .or_default()
            .push(b);
    }

    /// A Pi gets the key from the store, once somebody has built it.
    fn ensure_fetch(&mut self, h: usize, key: &BuildKey, arch: Arch, job: usize) {
        if !self.store.contains(&(key.clone(), arch)) {
            self.ensure_build(None, key, arch, job);
            return;
        }
        if self.open_fetches.contains_key(&(h, key.clone(), arch)) {
            return;
        }
        let req = Requirements {
            arch,
            accel: vec![],
            cpus: 1,
            mem_mb: 256,
            disk_mb: self.cfg.needs.fetch_disk,
            guests: 0,
            exclusive: Exclusive::None,
            image_policy: ImagePolicy::MayReceive,
            needs_cargo: false,
            pin: Some(MachineId::new(self.hosts[h].m.name.clone())),
        };
        let f = self.add_task(
            job,
            Purpose::Fetch,
            TaskKind::FetchArtifact,
            req,
            vec![],
            Some(key.clone()),
            1,
            None,
        );
        self.open_fetches.insert((h, key.clone(), arch), f);
    }

    // -- jobs ---------------------------------------------------------------

    fn new_job(&mut self, input: JobInput, stage: Option<StageId>) -> usize {
        let j = self.jobs.len();
        let sha = Sha::new(input.sha.clone());
        let mut job = Job {
            id: JobId::new(format!("j-{:06}", j + 1)),
            created: self.now,
            legs: BTreeMap::new(),
            planned: false,
            verdict: None,
            finished: None,
            stage,
            note: None,
            key: BuildKey::new(format!("key-{}", input.sha)),
            sha,
            truth_ok: BTreeSet::new(),
            flaky_left: input.flaky.clone(),
            empty_plan: false,
            flaky_ok: false,
            culprits: vec![],
            shards_on: BTreeMap::new(),
            first_start: None,
            input,
        };
        // Per-job faults.
        for f in self.cfg.faults.clone() {
            if f.kind.per_shard() || !self.rng.chance(f.rate) {
                continue;
            }
            *self
                .faults_applied
                .entry(f.kind.name().to_string())
                .or_default() += 1;
            match f.kind {
                FaultKind::EmptyPlan => job.empty_plan = true,
                FaultKind::Flaky | FaultKind::FailCommand => {
                    for (arch, cmds) in &job.input.commands {
                        if cmds.is_empty() {
                            continue;
                        }
                        let name = cmds[self.rng.below(cmds.len())].name.clone();
                        if f.kind == FaultKind::Flaky {
                            let n = if f.persistent { 2 } else { 1 };
                            job.flaky_left.insert((*arch, name), n);
                        } else {
                            job.input.failing.insert((*arch, name));
                        }
                    }
                }
                _ => {}
            }
        }
        self.jobs.push(job);
        let req = Requirements {
            arch: Arch::X86_64,
            accel: vec![],
            cpus: 1,
            mem_mb: 512,
            disk_mb: 0,
            guests: 0,
            exclusive: Exclusive::None,
            image_policy: ImagePolicy::NoImages,
            // The plan needs the source mirror: not a Pi.
            needs_cargo: true,
            pin: None,
        };
        self.add_task(j, Purpose::Plan, TaskKind::Plan, req, vec![], None, 1, None);
        j
    }

    /// The host classes that test `arch`, the best acceleration first.
    fn shard_classes(&self, arch: Arch) -> Vec<ShardClass> {
        let mut out: Vec<(u8, ShardClass)> = Vec::new();
        for h in &self.hosts {
            let Some(accel) = h.m.accel_for(arch) else {
                continue;
            };
            if out.iter().any(|(_, c)| c.class.as_str() == h.m.class) {
                continue;
            }
            out.push((
                u8::from(accel == Accel::Tcg),
                ShardClass {
                    class: HostClass::new(h.m.class.clone()),
                    machine: MachineId::new(h.m.name.clone()),
                    arch,
                    accel: Some(accel),
                    has_cargo: h.m.has_cargo,
                },
            ));
        }
        out.sort_by_key(|(slow, _)| *slow);
        out.into_iter().map(|(_, c)| c).collect()
    }

    fn plan_done(&mut self, j: usize) {
        self.jobs[j].planned = true;
        let arches = self.jobs[j].input.arches.clone();
        for arch in arches {
            let planned = if self.jobs[j].empty_plan {
                vec![]
            } else {
                self.jobs[j]
                    .input
                    .commands
                    .get(&arch)
                    .cloned()
                    .unwrap_or_default()
            };
            let classes = self.shard_classes(arch);
            let (alone, others): (Vec<_>, Vec<_>) = planned
                .iter()
                .cloned()
                .partition(|c| self.jobs[j].input.exclusive.contains(&c.name));
            let cut = [alone, others]
                .into_iter()
                .filter(|c| !c.is_empty() || planned.is_empty())
                .map(|c| {
                    plan_shards_for_classes(&c, &classes, &self.st.skips, &self.st.estimator())
                })
                .collect::<Result<Vec<_>, _>>()
                .map(|v| v.into_iter().flatten().collect::<Vec<_>>());
            self.jobs[j].legs.entry(arch).or_default().planned = planned;
            match cut {
                Ok(per_class) => {
                    for class in per_class {
                        for shard in class.shards {
                            self.new_shard(j, arch, shard.commands, None, 1, vec![], vec![], None);
                        }
                    }
                }
                Err(e) => {
                    // An empty plan is an error, never a pass (design 8.4).
                    let job = &mut self.jobs[j];
                    job.legs.entry(arch).or_default().verdict = Some(Verdict::InfraError);
                    job.note = Some(format!("plan: {e}"));
                }
            }
        }
        self.maybe_finish(j);
    }

    #[allow(clippy::too_many_arguments)]
    fn new_shard(
        &mut self,
        j: usize,
        arch: Arch,
        commands: Vec<PlannedCommand>,
        lineage: Option<usize>,
        attempt: u32,
        excluded: Vec<MachineId>,
        avoid: Vec<MachineId>,
        pin: Option<MachineId>,
    ) -> usize {
        let names: Vec<String> = commands.iter().map(|c| c.name.clone()).collect();
        let key = self.jobs[j].key.clone();
        let i = self.add_task(
            j,
            Purpose::Shard,
            TaskKind::TestShard,
            shard_requirements(&self.cfg.needs, arch, pin),
            commands,
            Some(key),
            attempt,
            lineage,
        );
        self.tasks[i].excluded = excluded;
        self.tasks[i].avoid = avoid;
        if names
            .iter()
            .all(|n| self.jobs[j].input.exclusive.contains(n))
        {
            self.tasks[i].spec.requirements.exclusive = Exclusive::Quiet;
        }
        let leg = self.jobs[j].legs.entry(arch).or_default();
        for n in names {
            leg.held_by.insert(n, i);
        }
        i
    }

    fn shard_done(&mut self, i: usize) {
        let t = &self.tasks[i];
        let (j, h) = (t.job, t.host.expect("ran somewhere"));
        let arch = t.spec.requirements.arch;
        let machine = MachineId::new(self.hosts[h].m.name.clone());
        let class = HostClass::new(self.hosts[h].m.class.clone());
        let fault = t.fault;
        let spec = t.spec.clone();
        let infra = fault == Some(FaultKind::Infra);
        let mut results = Vec::new();
        if !infra {
            for (k, c) in spec.commands.iter().enumerate() {
                if fault == Some(FaultKind::DropCommand) && t.drop_idx == Some(k) {
                    continue;
                }
                let key = (arch, c.name.clone());
                let job = &mut self.jobs[j];
                let status = if job.input.failing.contains(&key) {
                    CommandStatus::Fail
                } else if job.flaky_left.get(&key).is_some_and(|n| *n > 0) {
                    *job.flaky_left.get_mut(&key).expect("checked") -= 1;
                    CommandStatus::Fail
                } else {
                    CommandStatus::Ok
                };
                results.push(CommandResult {
                    task: spec.id.clone(),
                    name: c.name.clone(),
                    status,
                    rc: Some(i32::from(status != CommandStatus::Ok)),
                    seconds: self.tasks[i].cmd_secs.get(k).copied().unwrap_or(0.0),
                    ran_host: machine.clone(),
                    accel: self.tasks[i].accel,
                    attempt: spec.attempt,
                    prior_failures: 0,
                    detail: None,
                    runs: 1,
                });
            }
        }
        // Ground truth and what the scheduler learns, from trustworthy
        // shards only.
        let trustworthy = !matches!(
            fault,
            Some(FaultKind::OmitFinal | FaultKind::WrongBoots | FaultKind::Infra)
        );
        if trustworthy {
            let accel = self.tasks[i].accel;
            for r in &results {
                if r.status == CommandStatus::Ok {
                    self.jobs[j].truth_ok.insert((arch, r.name.clone()));
                }
                if let Some(a) = accel {
                    let st = &mut self.st;
                    st.speeds.observe_command(
                        &st.history,
                        &st.config,
                        &machine,
                        SpeedClass::Guest(arch, a),
                        &r.name,
                        r.seconds,
                    );
                }
                self.st.history.record_result(r, &class);
            }
        }
        let expected = expected_boots(&spec.commands);
        let started = self.tasks[i].started.unwrap_or(self.now);
        let result = TaskResult {
            task: spec.id.clone(),
            machine: machine.clone(),
            outcome: if infra {
                TaskOutcome::Infra {
                    cause: InfraCause::HarnessCrash,
                    detail: "injected".to_string(),
                }
            } else {
                TaskOutcome::Completed
            },
            rc: Some(0),
            started,
            finished: self.now,
            commands: results,
            final_lines_seen: fault != Some(FaultKind::OmitFinal),
            boots_seen: if fault == Some(FaultKind::WrongBoots) {
                Some(expected.unwrap_or(0) + 1)
            } else {
                expected
            },
            planned: vec![],
            key: None,
            key_inputs: vec![],
            artifact: None,
            how: None,
            copy_failed: None,
            failed_checks: vec![],
            perf: None,
        };
        let report = ShardReport::from_task(&spec, &result);
        let attempt = Attempt::from(&result);
        self.shard_report(i, report, attempt);
    }

    /// Books one shard attempt and decides what follows.
    fn shard_report(&mut self, i: usize, report: ShardReport, attempt: Attempt) {
        let j = self.tasks[i].job;
        let arch = self.tasks[i].spec.requirements.arch;
        let lineage = self.tasks[i].lineage;
        let is_infra = matches!(attempt.outcome, AttemptOutcome::Infra(_));
        let leg = self.jobs[j].legs.entry(arch).or_default();
        leg.reports.push(report);
        leg.attempts.entry(lineage).or_default().push(attempt);
        if self.jobs[j].verdict.is_some() || self.jobs[j].legs[&arch].verdict.is_some() {
            return;
        }
        if is_infra {
            // Design 8.5: re-place elsewhere, 2 per host and 3 in total.
            let attempts = self.jobs[j].legs[&arch].attempts[&lineage].clone();
            let hosts = self.eligible_hosts(i);
            match infra_retry(&attempts, &hosts, &self.cfg.sched) {
                RetryDecision::Replace { exclude, avoid } => {
                    let spec = &self.tasks[i].spec;
                    let (commands, n, pin) = (
                        spec.commands.clone(),
                        spec.attempt + 1,
                        spec.requirements.pin.clone(),
                    );
                    // A pinned re-run whose host failed it may go anywhere.
                    let pin = pin.filter(|p| !exclude.contains(p) && !avoid.contains(p));
                    self.new_shard(j, arch, commands, Some(lineage), n, exclude, avoid, pin);
                }
                RetryDecision::InfraError { infra_attempts, .. } => {
                    self.end_leg(
                        j,
                        arch,
                        Verdict::InfraError,
                        format!("shard failed for infrastructure reasons {infra_attempts} times"),
                    );
                    return;
                }
                RetryDecision::NotInfra => {}
            }
        }
        self.evaluate_leg(j, arch);
    }

    fn eligible_hosts(&self, i: usize) -> Vec<MachineId> {
        let mut qt = self.queued_task(i);
        qt.excluded_hosts.clear();
        qt.avoid_hosts.clear();
        qt.spec.requirements.pin = None;
        // "Could run it at all": an outage or a lease is no reason to give up.
        self.hosts
            .iter()
            .map(|h| {
                let mut hs = self.host_state(h);
                hs.view.state = MachineState::Online;
                hs.leases.clear();
                hs
            })
            .filter(|hs| eligible(&qt, hs, &self.st.skips, self.now).is_ok())
            .map(|hs| hs.id().clone())
            .collect()
    }

    fn open_shards(&self, j: usize, arch: Arch) -> Vec<usize> {
        (0..self.tasks.len())
            .filter(|&i| {
                let t = &self.tasks[i];
                t.job == j
                    && t.purpose == Purpose::Shard
                    && t.spec.requirements.arch == arch
                    && matches!(t.state, TState::Queued | TState::Leased | TState::Running)
            })
            .collect()
    }

    fn end_leg(&mut self, j: usize, arch: Arch, verdict: Verdict, note: String) {
        for i in self.open_shards(j, arch) {
            self.cancel_task(i);
        }
        let job = &mut self.jobs[j];
        job.legs.entry(arch).or_default().verdict = Some(verdict);
        if verdict != Verdict::Pass && job.note.is_none() {
            job.note = Some(note);
        }
        self.maybe_finish(j);
    }

    fn fail_job_infra(&mut self, j: usize, note: String) {
        for arch in self.jobs[j].input.arches.clone() {
            if self.jobs[j]
                .legs
                .get(&arch)
                .is_none_or(|l| l.verdict.is_none())
            {
                self.end_leg(j, arch, Verdict::InfraError, note.clone());
            }
        }
        if self.jobs[j].verdict.is_none() {
            // The plan never ran: there are no legs to wait for.
            self.jobs[j].planned = true;
            self.jobs[j].note.get_or_insert(note);
            self.maybe_finish(j);
        }
    }

    /// The ledger decides (design 8.4): pass, fail, or what to run again.
    fn evaluate_leg(&mut self, j: usize, arch: Arch) {
        let leg = &self.jobs[j].legs[&arch];
        if leg.verdict.is_some() {
            return;
        }
        let v = match fleet_sched::verdict(&leg.planned, &leg.reports, &self.cfg.sched) {
            Ok(v) => v,
            Err(e) => {
                self.end_leg(j, arch, Verdict::InfraError, format!("ledger: {e}"));
                return;
            }
        };
        let open = self.open_shards(j, arch);
        let running = open.iter().any(|&i| self.tasks[i].state == TState::Running);
        match v.outcome {
            LedgerOutcome::Pass => {
                if !v.flaky_ok.is_empty() {
                    self.jobs[j].flaky_ok = true;
                }
                self.end_leg(j, arch, Verdict::Pass, String::new());
            }
            LedgerOutcome::Fail | LedgerOutcome::InfraError => {
                // Nothing that still waits can change the answer; what
                // runs is left to finish.
                for &i in &open {
                    if self.tasks[i].state != TState::Running {
                        self.cancel_task(i);
                    }
                }
                if running {
                    return;
                }
                if v.outcome == LedgerOutcome::Fail {
                    let name = |c: &String| format!("{}: {c}", arch.as_str());
                    self.jobs[j].culprits.extend(v.failed.iter().map(name));
                    self.end_leg(
                        j,
                        arch,
                        Verdict::Fail,
                        format!("failed: {}", v.failed.join(", ")),
                    );
                } else {
                    self.end_leg(
                        j,
                        arch,
                        Verdict::InfraError,
                        format!("no final status for: {}", v.unrunnable.join(", ")),
                    );
                }
            }
            LedgerOutcome::Incomplete => {
                let open_cmds: BTreeSet<String> = open
                    .iter()
                    .flat_map(|&i| self.tasks[i].spec.commands.iter().map(|c| c.name.clone()))
                    .collect();
                let planned = self.jobs[j].legs[&arch].planned.clone();
                let by_name = |n: &str| planned.iter().find(|c| c.name == n).cloned();
                // Re-plans: one new shard per shard that came up short,
                // away from the host that came up short.
                let mut groups: BTreeMap<Option<usize>, Vec<PlannedCommand>> = BTreeMap::new();
                for name in v.replan.iter().filter(|n| !open_cmds.contains(*n)) {
                    let prev = self.jobs[j].legs[&arch].held_by.get(name).copied();
                    if let Some(c) = by_name(name) {
                        groups.entry(prev).or_default().push(c);
                    }
                }
                for (prev, cmds) in groups {
                    let (attempt, avoid) = match prev {
                        Some(p) => (
                            self.tasks[p].spec.attempt + 1,
                            self.tasks[p]
                                .host
                                .map(|h| MachineId::new(self.hosts[h].m.name.clone()))
                                .into_iter()
                                .collect(),
                        ),
                        None => (1, vec![]),
                    };
                    self.new_shard(j, arch, cmds, None, attempt, vec![], avoid, None);
                }
                // Flaky re-runs (design 8.6): the same host first, then a
                // host that has not tried it.
                for name in v.rerun.iter().filter(|n| !open_cmds.contains(*n)) {
                    let Some(CommandVerdict::NeedsRerun {
                        failures,
                        failed_on,
                        stalled,
                    }) = v.commands.get(name)
                    else {
                        continue;
                    };
                    let Some(c) = by_name(name) else { continue };
                    let hosts = self.flaky_hosts(j, arch, &c);
                    let tried: Vec<MachineId> = self.jobs[j].legs[&arch]
                        .reports
                        .iter()
                        .filter(|r| r.planned.contains(name))
                        .map(|r| r.machine.clone())
                        .collect();
                    let choice = flaky_rerun_host(
                        arch,
                        *failures,
                        failed_on,
                        *stalled,
                        &tried,
                        &hosts,
                        &self.cfg.sched,
                    );
                    let pin = Some(choice.machine().clone());
                    self.new_shard(j, arch, vec![c], None, failures + 1, vec![], vec![], pin);
                }
            }
        }
    }

    fn flaky_hosts(&self, j: usize, arch: Arch, c: &PlannedCommand) -> Vec<FlakyHost> {
        let job = &self.jobs[j];
        let probe = QueuedTask {
            spec: TaskSpec {
                id: TaskId::new("probe"),
                job: job.id.clone(),
                kind: TaskKind::TestShard,
                sha: job.sha.clone(),
                requirements: shard_requirements(&self.cfg.needs, arch, None),
                depends_on: vec![],
                commands: vec![c.clone()],
                argv: vec![],
                env: Default::default(),
                key: Some(job.key.clone()),
                board: None,
                timeout_s: 3600,
                command_timeouts: Default::default(),
                keep: false,
                keep_output: false,
                attempt: 1,
                upload: false,
                perf: None,
            },
            class: job.input.kind.priority_class(),
            priority: job.input.priority,
            created: job.created,
            excluded_hosts: vec![],
            avoid_hosts: vec![],
            only_quiet_since: None,
            waiting_since: None,
            needed_since: None,
            lane: None,
        };
        self.hosts
            .iter()
            .map(|h| self.host_state(h))
            .filter(|hs| eligible(&probe, hs, &self.st.skips, self.now).is_ok())
            .map(|hs| FlakyHost {
                id: hs.id().clone(),
                class: hs.class.clone(),
                free: admit(
                    &probe.spec,
                    &hs,
                    &Adjust::default(),
                    &self.cfg.sched,
                    self.now,
                )
                .is_ok(),
            })
            .collect()
    }

    fn maybe_finish(&mut self, j: usize) {
        let job = &self.jobs[j];
        if job.verdict.is_some() || !job.planned {
            return;
        }
        let legs: Vec<Option<Verdict>> = job
            .input
            .arches
            .iter()
            .map(|a| job.legs.get(a).and_then(|l| l.verdict))
            .collect();
        if legs.iter().any(|v| v.is_none()) && !legs.is_empty() {
            return;
        }
        let verdict = if legs.is_empty() {
            // A job that covers nothing has nothing to show.
            Verdict::InfraError
        } else if legs.contains(&Some(Verdict::Fail)) {
            Verdict::Fail
        } else if legs.iter().all(|v| *v == Some(Verdict::Pass)) {
            Verdict::Pass
        } else {
            Verdict::InfraError
        };
        let job = &mut self.jobs[j];
        job.verdict = Some(verdict);
        job.finished = Some(self.now);
        if let Some(stage) = job.stage {
            let mut culprits = job.culprits.clone();
            culprits.sort();
            culprits.dedup();
            self.queue_inbox.push_back(Event::JobFinished {
                blamed: Default::default(),
                base: Default::default(),
                summary: None,
                stage,
                verdict,
                arches: job.input.arches.clone(),
                flaky_ok: job.flaky_ok,
                culprit_commands: culprits,
            });
        }
    }

    fn cancel_job(&mut self, j: usize) {
        if self.jobs[j].verdict.is_some() {
            return;
        }
        for i in 0..self.tasks.len() {
            // Builds stay: another job of the same key may wait for them.
            if self.tasks[i].job == j
                && matches!(self.tasks[i].purpose, Purpose::Shard | Purpose::Plan)
            {
                self.cancel_task(i);
            }
        }
        let job = &mut self.jobs[j];
        job.verdict = Some(Verdict::Cancelled);
        job.finished = Some(self.now);
        job.stage = None;
    }

    // -- the merge queue ----------------------------------------------------

    fn queue_add(&mut self, i: usize) {
        self.queue_used = true;
        let e = &self.entries[i].input;
        let sha = Sha::new(e.sha.clone());
        let ev = Event::Add(NewEntry {
            lane: e.lane.clone(),
            sha: sha.clone(),
            desc: String::new(),
            priority: 0,
            added_by: "sim".to_string(),
            card_key: None,
            branch_tip: Some(sha),
        });
        let lane = e.lane.clone();
        match self.queue.step(self.now, ev) {
            Ok(actions) => {
                self.entries[i].added = Some(self.now);
                self.lane_cur.insert(lane, i);
                self.queue_actions(actions);
            }
            Err(fleet_queue::QueueError::LaneInTest(_)) => {
                // The lane's older sha is under test: try again later.
                let at = self.now + 300;
                self.push(at, Ev::QueueAdd(i));
            }
            Err(_) => self.queue_errors += 1,
        }
    }

    fn queue_actions(&mut self, actions: Vec<Action>) -> bool {
        let mut changed = false;
        for a in actions {
            match a {
                Action::TestMerge { stage, base, lanes } => {
                    changed = true;
                    let tip = synth_sha(&format!("{}+{}+{}", base, stage.0, lanes.len()));
                    self.queue_inbox.push_back(Event::TestMergeResult {
                        stage,
                        outcomes: lanes
                            .iter()
                            .map(|l| LaneMerge {
                                lane: l.lane.clone(),
                                outcome: MergeOutcome::Merged,
                            })
                            .collect(),
                        tip: Some(Sha::new(tip)),
                        changed_paths: vec![],
                    });
                }
                Action::StartBatchJob {
                    stage,
                    tip,
                    lanes,
                    arches,
                    only,
                    ..
                } => {
                    changed = true;
                    let j = self.batch_job(stage, &tip, &lanes, &arches, &only);
                    self.queue_inbox.push_back(Event::JobStarted {
                        stage,
                        job: self.jobs[j].id.clone(),
                    });
                }
                Action::CancelJob { stage, .. } => {
                    changed = true;
                    if let Some(j) = self.stage_job.remove(&stage) {
                        self.cancel_job(j);
                    }
                }
                Action::FastForward { main_to, lanes, .. } => {
                    changed = true;
                    self.main = main_to;
                    for lane in lanes {
                        if let Some(&i) = self.lane_cur.get(&lane) {
                            self.entries[i].merged = Some(self.now);
                        }
                    }
                    self.last_progress = self.now;
                }
                Action::Ledger { .. } => self.ledger_lines += 1,
                Action::Record { .. } => {}
                Action::Alert { message } => self.alerts.push(message),
            }
        }
        changed
    }

    fn batch_job(
        &mut self,
        stage: StageId,
        tip: &Sha,
        lanes: &[String],
        arches: &[Arch],
        only: &[String],
    ) -> usize {
        self.batch_jobs += 1;
        let mut failing = BTreeSet::new();
        for lane in lanes {
            let bad = self
                .lane_cur
                .get(lane)
                .is_some_and(|&i| self.entries[i].input.bad);
            if !bad {
                continue;
            }
            // The lane's culprit: one fixed command on one architecture.
            let h = hash64(lane);
            let arch = Arch::ALL[(h >> 40) as usize % Arch::ALL.len()];
            if let Some(cmds) = self.queue_commands.get(&arch).filter(|c| !c.is_empty()) {
                failing.insert((arch, cmds[h as usize % cmds.len()].name.clone()));
            }
        }
        let input = JobInput {
            exclusive: self.queue_exclusive.clone(),
            name: format!("batch-{}[{}]", stage.0, lanes.join(" ")),
            arrival: self.now,
            kind: JobKind::QueueBatch,
            arches: arches.to_vec(),
            commands: arches
                .iter()
                .map(|a| {
                    let mut c = self.queue_commands.get(a).cloned().unwrap_or_default();
                    let name = |c: &PlannedCommand| format!("{}: {}", a.as_str(), c.name);
                    c.retain(|c| only.is_empty() || only.contains(&name(c)));
                    (*a, c)
                })
                .collect(),
            failing,
            flaky: BTreeMap::new(),
            sha: tip.0.clone(),
            priority: 0,
            recorded_wall_s: None,
            recorded_host: None,
            lane: None,
            cancel_at: None,
        };
        let j = self.new_job(input, Some(stage));
        self.stage_job.insert(stage, j);
        j
    }

    fn drive_queue(&mut self) -> bool {
        if !self.queue_used {
            return false;
        }
        let mut changed = false;
        self.queue_inbox.push_back(Event::Tick {
            main: self.main.clone(),
            depth_limit: self.cfg.depth_limit,
        });
        while let Some(ev) = self.queue_inbox.pop_front() {
            match self.queue.step(self.now, ev) {
                Ok(actions) => changed |= self.queue_actions(actions),
                Err(_) => self.queue_errors += 1,
            }
        }
        changed
    }

    // -- views --------------------------------------------------------------

    /// When the last event happened.
    pub fn end_time(&self) -> Ts {
        self.now
    }

    pub fn start_time(&self) -> Ts {
        self.t0
    }

    pub fn jobs(&self) -> Vec<JobView> {
        self.jobs
            .iter()
            .map(|j| {
                let mut missing = 0;
                for (arch, cmds) in &j.input.commands {
                    if !j.input.arches.contains(arch) {
                        continue;
                    }
                    missing += cmds
                        .iter()
                        .filter(|c| !j.truth_ok.contains(&(*arch, c.name.clone())))
                        .count();
                }
                JobView {
                    id: j.id.to_string(),
                    name: j.input.name.clone(),
                    kind: j.input.kind,
                    created: j.created,
                    first_start: j.first_start,
                    finished: j.finished,
                    verdict: j.verdict,
                    note: j.note.clone(),
                    flaky_ok: j.flaky_ok,
                    culprits: j.culprits.clone(),
                    shards_on: j.shards_on.clone(),
                    recorded_wall_s: j.input.recorded_wall_s,
                    truth_failing: !j.input.failing.is_empty(),
                    truth_missing: missing,
                }
            })
            .collect()
    }

    pub fn entries(&self) -> Vec<EntryView> {
        let view = self.queue.view();
        self.entries
            .iter()
            .map(|e| {
                let q = view
                    .entries
                    .iter()
                    .find(|q| q.lane == e.input.lane && q.sha.0 == e.input.sha);
                EntryView {
                    lane: e.input.lane.clone(),
                    bad: e.input.bad,
                    arrival: e.input.arrival,
                    merged: e.merged,
                    recorded_merge: e.input.recorded_merge,
                    state: q.map(|q| q.state),
                    strikes: q.map_or(0, |q| q.strikes),
                    reason: q.and_then(|q| q.reason.clone()),
                }
            })
            .collect()
    }

    /// The queue's own state at the end of the run.
    pub fn queue(&self) -> &Queue {
        &self.queue
    }

    /// (machine, seconds with a running task, guest-seconds, guest limit,
    /// shards, builds, fetches).
    pub(crate) fn host_rows(&self) -> Vec<(String, f64, f64, u32, u64, u64, u64)> {
        self.hosts
            .iter()
            .map(|h| {
                (
                    h.m.name.clone(),
                    h.busy_s,
                    h.guest_s,
                    h.m.max_guests,
                    h.shards,
                    h.builds,
                    h.fetches,
                )
            })
            .collect()
    }
}
