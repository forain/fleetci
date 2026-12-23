//! The merge-queue state machine.

use std::collections::VecDeque;

use fleet_proto::{
    Arch, EntryState, JobId, QueueEntry, QueueGroup, QueueView, Sha, StageState, TrainStage,
    TrainView, Ts, Verdict,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

use crate::glob::glob_match;

/// How many finished fast-forwards are remembered (for `FastForwardRefused`).
const MERGE_HISTORY: usize = 16;

/// Identifies one stage (one batch under test). Unique for the queue's life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StageId(pub u64);

/// A path rule: a batch whose changed paths match any glob gets the extra leg.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LegRule {
    pub leg: String,
    /// See [`crate::glob`] for the syntax.
    pub globs: Vec<String>,
}

/// How K grows after `clean_batches_to_grow` clean batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Growth {
    Double,
    Add(u32),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct QueueConfig {
    /// Batch size while recent batches failed (and the starting size).
    pub k_min: u32,
    /// Upper bound of the adaptive batch size.
    pub k_max: u32,
    /// M: clean batches in a row before K grows one step.
    pub clean_batches_to_grow: u32,
    pub growth: Growth,
    /// Strikes that take an entry out of the queue.
    pub max_strikes: u32,
    /// Inconclusive (infra) results in a row for one batch before the queue
    /// pauses with an alert.
    pub infra_retry_cap: u32,
    /// false (batchq behaviour): bisection runs at depth 1.
    pub speculate_during_bisect: bool,
    /// After a failed batch, find the entry to blame with only the commands
    /// that failed instead of halving the batch with the whole suite. The
    /// search only decides how the entries are grouped: what merges has
    /// passed the whole suite. An entry it names, and one with a strike, is
    /// tested alone, after the others.
    pub search_culprit: bool,
    pub leg_rules: Vec<LegRule>,
    /// Extra legs of every batch, whatever it changes (`rpi5-check`).
    pub always_legs: Vec<String>,
}

impl Default for QueueConfig {
    fn default() -> Self {
        let rule = |leg: &str, globs: &[&str]| LegRule {
            leg: leg.to_string(),
            globs: globs.iter().map(|g| g.to_string()).collect(),
        };
        Self {
            k_min: 2,
            k_max: 40,
            clean_batches_to_grow: 3,
            growth: Growth::Double,
            max_strikes: 2,
            infra_retry_cap: 3,
            speculate_during_bisect: false,
            search_culprit: false,
            always_legs: Vec::new(),
            leg_rules: vec![
                rule(
                    "kvmgate",
                    &[
                        "kvm/**",
                        "kernel/src/kvm/**",
                        "configs/kvm.config",
                        "arch/aarch64/src/**el2**",
                        "arch/aarch64/src/**kvm**",
                        "arch/aarch64/src/**smp**",
                        "kernel/src/entry_aarch64.s",
                    ],
                ),
                rule(
                    "rpi5-build",
                    &[
                        "drivers/src/rpi**",
                        "drivers/src/bcm**",
                        "drivers/src/v3d**",
                        "drivers/src/sdhci**",
                        "arch/aarch64/**",
                        "configs/**",
                        "scripts/build-all.sh",
                        "scripts/mkfs-**",
                        "ports/mesa/**",
                    ],
                ),
            ],
        }
    }
}

/// A request to queue a lane. The server resolves the lane's branch and
/// passes its tip in; `None` means the branch does not exist.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NewEntry {
    pub lane: String,
    pub sha: Sha,
    pub desc: String,
    #[serde(default)]
    pub priority: i32,
    pub added_by: String,
    #[serde(default)]
    pub card_key: Option<String>,
    pub branch_tip: Option<Sha>,
}

/// One entry's outcome in a test merge.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "kind")]
pub enum MergeOutcome {
    Merged,
    /// The sha is already an ancestor of the base: nothing to merge.
    AlreadyMerged,
    Conflict {
        detail: String,
    },
    /// The lane's diff touches files it should not (hygiene gate).
    Hygiene {
        detail: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LaneMerge {
    pub lane: String,
    pub outcome: MergeOutcome,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LaneRef {
    pub lane: String,
    pub sha: Sha,
}

/// A failed command of a batch that fails on the batch's base as well.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OnBase {
    /// `aarch64: host:uartgaptest.py`.
    pub command: String,
    /// The whole finding: hosts and tries, with and without the lanes.
    pub text: String,
}

/// What running a batch's failed commands on its base said.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BaseReport {
    pub commands: Vec<OnBase>,
    /// The batch failed, and of nothing but these: no lane is to blame.
    pub only: bool,
    /// Lanes for which each of them has passed on another machine. They may
    /// merge, but not together with the others of the batch.
    pub mergeable: Vec<String>,
}

/// Inputs of [`Queue::step`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "event")]
pub enum Event {
    Add(NewEntry),
    Remove {
        lane: String,
        reason: String,
        by: String,
    },
    /// The lane's branch no longer points at the queued sha (`None`: gone).
    BranchMoved {
        lane: String,
        tip: Option<Sha>,
    },
    SetPriority {
        lane: String,
        priority: i32,
    },
    Pause {
        reason: String,
    },
    Resume,
    /// `Some(k)` pins the batch size; `None` returns to the adaptive K.
    SetBatchSize {
        size: Option<u32>,
    },
    /// Periodic: the current main and how many stages capacity allows
    /// (1 while timing benchmarks hold hosts, 0 to start nothing).
    Tick {
        main: Sha,
        depth_limit: u32,
    },
    /// Answer to [`Action::TestMerge`]. `tip` is the test-merge commit of the
    /// entries that merged; `changed_paths` is `diff --name-only base tip`.
    TestMergeResult {
        stage: StageId,
        outcomes: Vec<LaneMerge>,
        tip: Option<Sha>,
        #[serde(default)]
        changed_paths: Vec<String>,
    },
    JobStarted {
        stage: StageId,
        job: JobId,
    },
    /// Answer to [`Action::StartBatchJob`]. `arches` lists the architectures
    /// the verdict actually covered.
    JobFinished {
        stage: StageId,
        verdict: Verdict,
        arches: Vec<Arch>,
        #[serde(default)]
        flaky_ok: bool,
        #[serde(default)]
        culprit_commands: Vec<String>,
        /// The ledger counts in words, for the queue's own ledger.
        #[serde(default)]
        summary: Option<String>,
        /// Failures the base has too. Not in `culprit_commands`.
        #[serde(default)]
        base: BaseReport,
        /// Lanes that fail by themselves on the base, with what of: a batch
        /// of several needs no search for its culprit then.
        #[serde(default)]
        blamed: BTreeMap<String, Vec<String>>,
    },
    /// The server could not perform an [`Action::FastForward`].
    FastForwardRefused {
        tip: Sha,
        reason: String,
    },
}

/// Outputs of [`Queue::step`], to be performed in order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "action")]
pub enum Action {
    /// Merge `lanes` in order onto `base`, checking hygiene per lane; answer
    /// with [`Event::TestMergeResult`].
    TestMerge {
        stage: StageId,
        base: Sha,
        lanes: Vec<LaneRef>,
    },
    /// Start one job testing `tip`; answer with [`Event::JobStarted`] and
    /// later [`Event::JobFinished`]. `arches` is always both (policy 4.2).
    StartBatchJob {
        stage: StageId,
        base: Sha,
        tip: Sha,
        lanes: Vec<String>,
        arches: Vec<Arch>,
        extra_legs: Vec<String>,
        /// When not empty: a search for a culprit. Run only these commands
        /// (`<arch>: <command>`); a pass is no verdict on the tip.
        #[serde(default)]
        only: Vec<String>,
    },
    /// The stage was discarded: stop its job (if it has started).
    CancelJob { stage: StageId, job: Option<JobId> },
    /// Fast-forward main from `main_from` to the tested `main_to`.
    FastForward {
        main_from: Sha,
        main_to: Sha,
        lanes: Vec<String>,
    },
    /// A line for the human-readable queue ledger (batchq.log format).
    Ledger { line: String },
    /// An audit-log event.
    Record { kind: String, detail: Value },
    /// Needs a human: the queue paused itself.
    Alert { message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum QueueError {
    #[error("sha {0:?} is not a full 40-hex sha")]
    NotFullSha(String),
    #[error("branch of lane {0} is missing")]
    BranchMissing(String),
    #[error("sha {sha} is not the tip of lane {lane} (tip is {tip})")]
    NotBranchTip {
        lane: String,
        sha: String,
        tip: String,
    },
    #[error("lane {0} is not in the queue")]
    UnknownLane(String),
    #[error("lane {0} is under test; remove it first or wait for its batch")]
    LaneInTest(String),
    #[error("invalid input: {0}")]
    Invalid(String),
}

/// So many batches of others go before an entry that is under suspicion.
const SUSPECT_WAIT: u32 = 3;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Slot {
    entry: QueueEntry,
    /// Insertion order.
    seq: u64,
    /// Conflicted on a speculative base: not a candidate while main is this.
    #[serde(default)]
    hold_main: Option<Sha>,
    /// Commands that failed when the entry last failed alone.
    #[serde(default)]
    culprit: Vec<String>,
    /// Failed only of what fails on this main too: testing it again before
    /// main moves would say the same.
    #[serde(default)]
    base_hold: Option<Sha>,
    /// Found to fail its batch: tested alone, after the others.
    #[serde(default)]
    suspect: bool,
    /// Batches formed without it for that reason.
    #[serde(default)]
    passed_over: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Stage {
    id: StageId,
    base: Sha,
    lanes: Vec<String>,
    tip: Option<Sha>,
    job: Option<JobId>,
    state: StageState,
    /// Formed from the bisect work list rather than from the candidates.
    bisect: bool,
    extra_legs: Vec<String>,
    infra_attempts: u32,
    culprit: Vec<String>,
    flaky_ok: bool,
    /// The counts of the job that gave the verdict, in words.
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    on_base: BaseReport,
    #[serde(default)]
    blamed: BTreeMap<String, Vec<String>>,
    /// Part of a search: runs only the commands searched for and never
    /// merges.
    #[serde(default)]
    search: bool,
    /// Why these lanes, for people.
    #[serde(default)]
    why: Option<String>,
}

/// The search for the entry of a failed batch that makes `commands` fail:
/// with the first `good` lanes they pass, with the first `bad` they do not.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Search {
    lanes: Vec<LaneRef>,
    good: usize,
    bad: usize,
    commands: Vec<String>,
}

impl Search {
    /// The lanes of the next try; `None` when one lane is left.
    fn next(&self) -> Option<Vec<String>> {
        let mid = self.good + (self.bad - self.good) / 2;
        (mid > self.good).then(|| self.names(..mid))
    }

    fn names(&self, r: std::ops::RangeTo<usize>) -> Vec<String> {
        self.lanes[r].iter().map(|l| l.lane.clone()).collect()
    }
}

impl Stage {
    fn testing(&self) -> bool {
        matches!(self.state, StageState::Testing | StageState::Searching)
    }

    /// `; ALSO FAIL ON MAIN: ...`: never merged or struck without a word.
    fn base_note(&self) -> String {
        if self.on_base.commands.is_empty() {
            return String::new();
        }
        let all: Vec<&str> = self
            .on_base
            .commands
            .iter()
            .map(|c| c.text.as_str())
            .collect();
        format!("; ALSO FAIL ON MAIN: {}", all.join("; "))
    }

    /// ` (rpi5-check)`: the extra legs that failed, for the ledger line.
    fn failed_extra(&self) -> String {
        let bad: Vec<&str> = self
            .extra_legs
            .iter()
            .filter(|l| {
                self.culprit
                    .iter()
                    .any(|c| c.split(": ").next() == Some(l.as_str()))
            })
            .map(String::as_str)
            .collect();
        if bad.is_empty() {
            String::new()
        } else {
            format!(" ({})", bad.join(" "))
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct MergeRecord {
    prev_main: Sha,
    tip: Sha,
    lanes: Vec<LaneRef>,
}

/// The merge queue. See the crate docs for the protocol.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Queue {
    cfg: QueueConfig,
    slots: Vec<Slot>,
    next_seq: u64,
    next_stage: u64,
    train_id: u64,
    main: Option<Sha>,
    depth_limit: u32,
    paused: bool,
    pause_reason: Option<String>,
    /// Adaptive batch size.
    k: u32,
    k_override: Option<u32>,
    /// Clean candidate batches in a row since K last changed.
    clean: u32,
    /// The train: stage 0 is tested on main, stage n on the tip of n-1.
    stages: Vec<Stage>,
    /// Halves still to test after a batch failed, in order.
    bisect: VecDeque<Vec<String>>,
    /// The search for the culprit of a failed batch, before its rest is
    /// tested again.
    #[serde(default)]
    search: Option<Search>,
    /// What the last failed batch was searched for: a second failure of the
    /// same means that the search was misled, and the batch is halved.
    #[serde(default)]
    searched: Vec<String>,
    merges: Vec<MergeRecord>,
    /// The main commands were last found to fail on, with the commands.
    #[serde(default)]
    broken: Option<(Sha, Vec<OnBase>)>,
}

fn s8(sha: &Sha) -> &str {
    &sha.0[..sha.0.len().min(8)]
}

/// batchq prints the lanes of a batch as `a b ` (each name followed by a space).
/// The test leg a failed command (`<leg>: <command>`) belongs to.
fn arch_of(command: &str) -> Option<Arch> {
    let (leg, _) = command.split_once(": ")?;
    Arch::ALL.into_iter().find(|a| a.as_str() == leg)
}

fn lanes_fmt(lanes: &[String]) -> String {
    lanes.iter().map(|l| format!("{l} ")).collect()
}

fn record(out: &mut Vec<Action>, kind: &str, detail: Value) {
    out.push(Action::Record {
        kind: kind.to_string(),
        detail,
    });
}

fn ledger(out: &mut Vec<Action>, line: String) {
    out.push(Action::Ledger { line });
}

impl Queue {
    pub fn new(cfg: QueueConfig) -> Self {
        let k = cfg.k_min.max(1);
        Self {
            cfg,
            slots: Vec::new(),
            next_seq: 0,
            next_stage: 1,
            train_id: 0,
            main: None,
            depth_limit: 1,
            paused: false,
            pause_reason: None,
            k,
            k_override: None,
            clean: 0,
            stages: Vec::new(),
            bisect: VecDeque::new(),
            search: None,
            searched: Vec::new(),
            merges: Vec::new(),
            broken: None,
        }
    }

    /// Commands known to fail on the current main without any lane.
    pub fn broken_on_main(&self) -> &[OnBase] {
        match &self.broken {
            Some((sha, list)) if self.main.as_ref() == Some(sha) => list,
            _ => &[],
        }
    }

    pub fn config(&self) -> &QueueConfig {
        &self.cfg
    }

    /// Replace the config (e.g. after a config reload). K is clamped.
    pub fn set_config(&mut self, cfg: QueueConfig) {
        self.cfg = cfg;
        self.k = self.k.clamp(
            self.cfg.k_min.max(1),
            self.cfg.k_max.max(self.cfg.k_min).max(1),
        );
    }

    /// The batch size the next candidate batch will use.
    pub fn batch_size(&self) -> u32 {
        self.k_override.unwrap_or(self.k).max(1)
    }

    pub fn is_paused(&self) -> bool {
        self.paused
    }

    pub fn pause_reason(&self) -> Option<&str> {
        self.pause_reason.as_deref()
    }

    /// Main as the queue believes it (last `Tick` or last fast-forward).
    pub fn main(&self) -> Option<&Sha> {
        self.main.as_ref()
    }

    /// The commands that failed when `lane` last failed alone (for the UI).
    pub fn culprit_commands(&self, lane: &str) -> &[String] {
        self.slots
            .iter()
            .rev()
            .find(|s| s.entry.lane == lane && !s.culprit.is_empty())
            .map(|s| s.culprit.as_slice())
            .unwrap_or(&[])
    }

    /// Drop the oldest merged/removed entries, keeping the newest `keep`.
    pub fn prune_finished(&mut self, keep: usize) {
        let finished = |s: &Slot| matches!(s.entry.state, EntryState::Merged | EntryState::Removed);
        let mut excess = self
            .slots
            .iter()
            .filter(|s| finished(s))
            .count()
            .saturating_sub(keep);
        self.slots.retain(|s| {
            if excess > 0 && finished(s) {
                excess -= 1;
                false
            } else {
                true
            }
        });
    }

    /// The API view: stages' entries first, then waiting entries in test
    /// order, then finished ones (newest first).
    pub fn view(&self) -> QueueView {
        let mut entries: Vec<QueueEntry> = Vec::new();
        for st in &self.stages {
            for lane in &st.lanes {
                if let Some(i) = self.active(lane) {
                    entries.push(self.slots[i].entry.clone());
                }
            }
        }
        let mut waiting: Vec<&Slot> = self
            .slots
            .iter()
            .filter(|s| s.entry.state == EntryState::Waiting)
            .collect();
        waiting.sort_by_key(|s| (std::cmp::Reverse(s.entry.priority), s.seq));
        entries.extend(waiting.into_iter().map(|s| s.entry.clone()));
        entries.extend(
            self.slots
                .iter()
                .rev()
                .filter(|s| matches!(s.entry.state, EntryState::Merged | EntryState::Removed))
                .map(|s| s.entry.clone()),
        );
        let train = match (&self.main, self.stages.is_empty()) {
            (Some(main), false) => Some(TrainView {
                id: self.train_id,
                base: main.clone(),
                stages: self
                    .stages
                    .iter()
                    .map(|s| TrainStage {
                        lanes: s.lanes.clone(),
                        tip: s.tip.clone(),
                        job: s.job.clone(),
                        state: match s.state {
                            StageState::Searching => StageState::Testing,
                            s => s,
                        },
                        job_state: None,
                        extra_legs: s.extra_legs.clone(),
                        why: s.why.clone(),
                    })
                    .collect(),
            }),
            _ => None,
        };
        QueueView {
            paused: self.paused,
            batch_size: self.batch_size(),
            entries,
            train,
            groups: self.groups(),
        }
    }

    fn is_waiting(&self, lane: &str) -> bool {
        self.active(lane)
            .is_some_and(|i| self.slots[i].entry.state == EntryState::Waiting)
    }

    /// What is left of failed batches, the highest priority first, else in
    /// the order of the work list.
    fn groups(&self) -> Vec<QueueGroup> {
        let mut all: Vec<QueueGroup> = Vec::new();
        for g in &self.bisect {
            let lanes: Vec<String> = g.iter().filter(|l| self.is_waiting(l)).cloned().collect();
            let of = |l: &String| self.active(l).map(|i| self.slots[i].entry.priority);
            if let Some(priority) = lanes.iter().filter_map(of).max() {
                all.push(QueueGroup { lanes, priority });
            }
        }
        all.sort_by_key(|g| std::cmp::Reverse(g.priority));
        all
    }

    /// The lane goes its own way: it is no longer tested with what was left
    /// of its failed batch.
    fn leave_group(&mut self, lane: &str) {
        for g in &mut self.bisect {
            g.retain(|l| l != lane);
        }
        self.bisect.retain(|g| !g.is_empty());
    }

    /// The same for a lane that left the queue. A search among its batch
    /// ends with it, even if it is queued again at once.
    fn gone(&mut self, lane: &str, out: &mut Vec<Action>) {
        let has = |s: &Search| s.lanes.iter().any(|l| l.lane == lane);
        if self.search.as_ref().is_some_and(has) {
            if self.stages.first().is_some_and(|s| s.search) {
                self.discard_from(0, "a lane of the search left the queue", out);
            }
            self.end_search_split("its lanes changed", out);
        }
        self.leave_group(lane);
    }

    /// Requests whose answers are still owed: after a restart the server
    /// re-issues these (a stage whose job already has an id is re-attached
    /// by the server through that id instead).
    pub fn pending_actions(&self) -> Vec<Action> {
        let mut out = Vec::new();
        for st in &self.stages {
            match (st.state, &st.tip, &st.job) {
                (StageState::Planned, _, _) => out.push(self.test_merge_action(st)),
                (StageState::Testing | StageState::Searching, Some(_), None) => {
                    out.push(self.start_job_action(st))
                }
                _ => {}
            }
        }
        out
    }

    /// Feed one event; returns the actions to perform, in order.
    /// An `Err` means the event was rejected and the state is unchanged.
    pub fn step(&mut self, now: Ts, event: Event) -> Result<Vec<Action>, QueueError> {
        let mut out = Vec::new();
        match event {
            Event::Add(new) => self.on_add(now, new, &mut out)?,
            Event::Remove { lane, reason, by } => {
                let i = self
                    .active(&lane)
                    .ok_or_else(|| QueueError::UnknownLane(lane.clone()))?;
                self.pull_from_train(&lane, "an entry of the stage was removed", &mut out);
                let sha = self.slots[i].entry.sha.clone();
                self.remove_slot(i, reason.clone());
                self.gone(&lane, &mut out);
                record(
                    &mut out,
                    "queue.remove",
                    json!({"lane": lane, "sha": sha, "reason": reason, "by": by, "strike": false}),
                );
            }
            Event::BranchMoved { lane, tip } => {
                let Some(i) = self.active(&lane) else {
                    return Ok(out);
                };
                let sha = self.slots[i].entry.sha.clone();
                if tip.as_ref() == Some(&sha) {
                    return Ok(out);
                }
                let reason = match &tip {
                    Some(t) => format!("branch head {} != queued {}", s8(t), s8(&sha)),
                    None => format!("branch lane/{lane} missing"),
                };
                self.pull_from_train(&lane, "an entry's branch moved", &mut out);
                self.remove_slot(i, reason.clone());
                self.gone(&lane, &mut out);
                ledger(&mut out, format!("skip {lane} {}: {reason}", s8(&sha)));
                record(
                    &mut out,
                    "queue.skip",
                    json!({"lane": lane, "sha": sha, "reason": reason}),
                );
            }
            Event::SetPriority { lane, priority } => {
                let i = self
                    .active(&lane)
                    .ok_or_else(|| QueueError::UnknownLane(lane.clone()))?;
                self.slots[i].entry.priority = priority;
                record(
                    &mut out,
                    "queue.priority",
                    json!({"lane": lane, "priority": priority}),
                );
            }
            Event::Pause { reason } => {
                if !self.paused {
                    self.paused = true;
                    self.pause_reason = Some(reason.clone());
                    record(
                        &mut out,
                        "queue.paused",
                        json!({"reason": reason, "by": "user"}),
                    );
                }
            }
            Event::Resume => {
                if self.paused {
                    self.paused = false;
                    self.pause_reason = None;
                    record(&mut out, "queue.resumed", json!({}));
                }
            }
            Event::SetBatchSize { size } => {
                if size == Some(0) {
                    return Err(QueueError::Invalid("batch size must be at least 1".into()));
                }
                self.k_override = size;
                record(
                    &mut out,
                    "queue.batch-size",
                    json!({"size": self.batch_size(), "manual": size.is_some()}),
                );
            }
            Event::Tick { main, depth_limit } => {
                if !main.is_full() {
                    return Err(QueueError::NotFullSha(main.0));
                }
                if self.main.as_ref().is_some_and(|m| *m != main) {
                    // batchq: "main moved, not merging". Everything in flight
                    // was tested on a base that is no longer main.
                    self.discard_from(0, "main moved outside the queue", &mut out);
                }
                self.main = Some(main);
                self.depth_limit = depth_limit;
            }
            Event::TestMergeResult {
                stage,
                outcomes,
                tip,
                changed_paths,
            } => self.on_test_merge(stage, outcomes, tip, changed_paths, &mut out)?,
            Event::JobStarted { stage, job } => {
                if let Some(st) = self.stages.iter_mut().find(|s| s.id == stage) {
                    if st.testing() {
                        st.job = Some(job);
                    }
                }
            }
            Event::JobFinished {
                stage,
                verdict,
                arches,
                flaky_ok,
                culprit_commands,
                summary,
                base,
                blamed,
            } => {
                if let Some(st) = self.stages.iter_mut().find(|s| s.id == stage) {
                    st.summary = summary;
                    st.on_base = base;
                    st.blamed = blamed;
                }
                self.on_job_finished(stage, verdict, arches, flaky_ok, culprit_commands, &mut out)
            }
            Event::FastForwardRefused { tip, reason } => self.on_ff_refused(tip, reason, &mut out),
        }
        self.settle(&mut out);
        self.plan(&mut out);
        Ok(out)
    }

    // ----- entries ---------------------------------------------------------

    /// Index of the lane's live (waiting or testing) entry.
    fn active(&self, lane: &str) -> Option<usize> {
        self.slots.iter().position(|s| {
            s.entry.lane == lane
                && matches!(s.entry.state, EntryState::Waiting | EntryState::Testing)
        })
    }

    fn sha_of(&self, lane: &str) -> Option<Sha> {
        self.active(lane).map(|i| self.slots[i].entry.sha.clone())
    }

    fn set_state(&mut self, lane: &str, state: EntryState) {
        if let Some(i) = self.active(lane) {
            self.slots[i].entry.state = state;
        }
    }

    fn remove_slot(&mut self, i: usize, reason: String) {
        self.slots[i].entry.state = EntryState::Removed;
        self.slots[i].entry.reason = Some(reason);
    }

    fn on_add(&mut self, now: Ts, new: NewEntry, out: &mut Vec<Action>) -> Result<(), QueueError> {
        if new.lane.is_empty() || new.lane.contains(|c: char| c.is_whitespace() || c == '|') {
            return Err(QueueError::Invalid(format!("bad lane name {:?}", new.lane)));
        }
        if !new.sha.is_full() {
            return Err(QueueError::NotFullSha(new.sha.0));
        }
        match &new.branch_tip {
            None => return Err(QueueError::BranchMissing(new.lane)),
            Some(t) if *t != new.sha => {
                return Err(QueueError::NotBranchTip {
                    lane: new.lane,
                    sha: new.sha.0,
                    tip: t.0.clone(),
                })
            }
            Some(_) => {}
        }
        let detail =
            json!({"lane": new.lane, "sha": new.sha, "priority": new.priority, "by": new.added_by});
        if let Some(i) = self.active(&new.lane) {
            // One entry per lane. A newer tip replaces a waiting entry in
            // place; strikes are per (lane, sha), so they start over.
            if self.slots[i].entry.state == EntryState::Testing {
                return Err(QueueError::LaneInTest(new.lane));
            }
            let slot = &mut self.slots[i];
            if slot.entry.sha != new.sha {
                slot.entry.strikes = 0;
                slot.culprit.clear();
                slot.hold_main = None;
                slot.suspect = false;
                slot.passed_over = 0;
            }
            // Adding it again is asking for another try.
            slot.base_hold = None;
            slot.entry.reason = None;
            slot.entry.sha = new.sha;
            slot.entry.desc = new.desc;
            slot.entry.priority = new.priority;
            slot.entry.added_by = new.added_by;
            slot.entry.card_key = new.card_key;
            self.leave_group(&new.lane);
            record(out, "queue.replace", detail);
            return Ok(());
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        self.slots.push(Slot {
            entry: QueueEntry {
                lane: new.lane,
                sha: new.sha,
                desc: new.desc,
                priority: new.priority,
                strikes: 0,
                state: EntryState::Waiting,
                added_by: new.added_by,
                added: now,
                card_key: new.card_key,
                reason: None,
            },
            seq,
            hold_main: None,
            culprit: Vec::new(),
            base_hold: None,
            suspect: false,
            passed_over: 0,
        });
        record(out, "queue.add", detail);
        Ok(())
    }

    // ----- train -----------------------------------------------------------

    fn test_merge_action(&self, st: &Stage) -> Action {
        Action::TestMerge {
            stage: st.id,
            base: st.base.clone(),
            lanes: st
                .lanes
                .iter()
                .filter_map(|l| {
                    self.sha_of(l).map(|sha| LaneRef {
                        lane: l.clone(),
                        sha,
                    })
                })
                .collect(),
        }
    }

    fn start_job_action(&self, st: &Stage) -> Action {
        let only = match &self.search {
            Some(s) if st.search => s.commands.clone(),
            _ => Vec::new(),
        };
        Action::StartBatchJob {
            stage: st.id,
            base: st.base.clone(),
            tip: st.tip.clone().expect("a testing stage has a tip"),
            lanes: st.lanes.clone(),
            arches: if only.is_empty() {
                Arch::ALL.to_vec()
            } else {
                Arch::ALL
                    .into_iter()
                    .filter(|a| only.iter().any(|c| arch_of(c) == Some(*a)))
                    .collect()
            },
            extra_legs: st.extra_legs.clone(),
            only,
        }
    }

    /// Discard the stage holding `lane` (if any) and every later stage.
    fn pull_from_train(&mut self, lane: &str, why: &str, out: &mut Vec<Action>) {
        if let Some(idx) = self
            .stages
            .iter()
            .position(|s| s.lanes.iter().any(|l| l == lane))
        {
            self.discard_from(idx, why, out);
        }
    }

    /// Discard stages `idx..`: their entries go back to waiting with no
    /// strike, their jobs are cancelled, bisect groups return to the work list.
    fn discard_from(&mut self, idx: usize, why: &str, out: &mut Vec<Action>) {
        if idx >= self.stages.len() {
            return;
        }
        let gone: Vec<Stage> = self.stages.drain(idx..).collect();
        for st in gone.iter().rev() {
            if st.bisect {
                self.bisect.push_front(st.lanes.clone());
            }
        }
        for st in gone {
            for lane in &st.lanes {
                self.set_state(lane, EntryState::Waiting);
            }
            if st.tip.is_some() && st.testing() {
                out.push(Action::CancelJob {
                    stage: st.id,
                    job: st.job.clone(),
                });
            }
            ledger(
                out,
                format!(
                    "train: stage [{}] discarded ({why}); its lanes stay candidates",
                    lanes_fmt(&st.lanes)
                ),
            );
            record(
                out,
                "queue.discard",
                json!({"stage": st.id, "lanes": st.lanes, "base": st.base, "tip": st.tip, "job": st.job,
                       "state": st.state, "reason": why}),
            );
        }
    }

    fn pause_with_alert(&mut self, reason: String, out: &mut Vec<Action>) {
        self.paused = true;
        self.pause_reason = Some(reason.clone());
        record(
            out,
            "queue.paused",
            json!({"reason": reason, "by": "queue"}),
        );
        out.push(Action::Alert {
            message: format!("merge queue paused: {reason}"),
        });
    }

    fn extra_legs(&self, paths: &[String]) -> Vec<String> {
        let mut legs: Vec<String> = Vec::new();
        for leg in &self.cfg.always_legs {
            if !legs.contains(leg) {
                legs.push(leg.clone());
            }
        }
        for rule in &self.cfg.leg_rules {
            let hit = paths
                .iter()
                .any(|p| rule.globs.iter().any(|g| glob_match(g, p)));
            if hit && !legs.contains(&rule.leg) {
                legs.push(rule.leg.clone());
            }
        }
        legs
    }

    fn on_test_merge(
        &mut self,
        stage: StageId,
        outcomes: Vec<LaneMerge>,
        tip: Option<Sha>,
        changed_paths: Vec<String>,
        out: &mut Vec<Action>,
    ) -> Result<(), QueueError> {
        let Some(idx) = self.stages.iter().position(|s| s.id == stage) else {
            return Ok(());
        };
        if self.stages[idx].state != StageState::Planned {
            return Ok(());
        }
        let lanes = self.stages[idx].lanes.clone();
        let base = self.stages[idx].base.clone();
        let outcome_of = |lane: &str| outcomes.iter().find(|o| o.lane == lane).map(|o| &o.outcome);
        // Validate everything before changing any state.
        let mut any_merged = false;
        for lane in &lanes {
            match outcome_of(lane) {
                None => {
                    return Err(QueueError::Invalid(format!(
                        "no merge outcome for lane {lane}"
                    )))
                }
                Some(MergeOutcome::Merged) => any_merged = true,
                Some(_) => {}
            }
        }
        match &tip {
            Some(t) if !t.is_full() => return Err(QueueError::NotFullSha(t.0.clone())),
            Some(t) if any_merged && *t == base => {
                return Err(QueueError::Invalid(
                    "entries merged but the tip equals the base".into(),
                ))
            }
            None if any_merged => {
                return Err(QueueError::Invalid(
                    "entries merged but no tip was given".into(),
                ))
            }
            _ => {}
        }
        let speculative = self.main.as_ref() != Some(&base);
        let mut kept: Vec<String> = Vec::new();
        for lane in &lanes {
            let Some(i) = self.active(lane) else { continue };
            let sha = self.slots[i].entry.sha.clone();
            match outcome_of(lane).expect("validated above") {
                MergeOutcome::Merged | MergeOutcome::AlreadyMerged => kept.push(lane.clone()),
                MergeOutcome::Conflict { detail } if speculative => {
                    // The conflict may vanish if the parent stage fails: no
                    // removal, just not in this batch (batchq does the same).
                    self.slots[i].entry.state = EntryState::Waiting;
                    self.slots[i].hold_main = self.main.clone();
                    ledger(
                        out,
                        format!(
                            "conflict (speculative base): {lane} {} not in this batch",
                            s8(&sha)
                        ),
                    );
                    record(
                        out,
                        "queue.skip",
                        json!({"lane": lane, "sha": sha, "reason": "conflict on a speculative base",
                               "detail": detail, "base": base}),
                    );
                }
                MergeOutcome::Conflict { detail } => {
                    let reason =
                        "merge conflict with the batch base; lane needs main merged in".to_string();
                    self.remove_slot(i, reason.clone());
                    ledger(
                        out,
                        format!("conflict: {lane} {} not in this batch", s8(&sha)),
                    );
                    record(
                        out,
                        "queue.remove",
                        json!({"lane": lane, "sha": sha, "reason": reason, "cause": "conflict",
                               "detail": detail, "base": base, "strike": false}),
                    );
                }
                MergeOutcome::Hygiene { detail } => {
                    let reason = format!("hygiene: {detail}");
                    self.remove_slot(i, reason.clone());
                    ledger(out, format!("gate refuses {lane} {}: {detail}", s8(&sha)));
                    record(
                        out,
                        "queue.remove",
                        json!({"lane": lane, "sha": sha, "reason": reason, "cause": "hygiene",
                               "detail": detail, "strike": false}),
                    );
                }
            }
        }
        let tip = tip.filter(|t| *t != base);
        let Some(tip) = tip.filter(|_| !kept.is_empty()) else {
            // Nothing mergeable. What is left (if anything) is already in the base.
            for lane in &kept {
                let Some(i) = self.active(lane) else { continue };
                if speculative {
                    self.slots[i].entry.state = EntryState::Waiting;
                    self.slots[i].hold_main = self.main.clone();
                } else {
                    self.slots[i].entry.state = EntryState::Merged;
                    self.slots[i].entry.reason = Some("already in main".into());
                    let sha = self.slots[i].entry.sha.clone();
                    record(
                        out,
                        "queue.merged",
                        json!({"lanes": [{"lane": lane, "sha": sha}], "main": base, "tested": false}),
                    );
                }
            }
            ledger(out, "nothing mergeable".to_string());
            self.stages.remove(idx);
            return Ok(());
        };
        let legs = if self.stages[idx].search {
            Vec::new()
        } else {
            self.extra_legs(&changed_paths)
        };
        let st = &mut self.stages[idx];
        st.lanes = kept;
        st.tip = Some(tip.clone());
        st.extra_legs = legs;
        st.state = if st.search {
            StageState::Searching
        } else {
            StageState::Testing
        };
        ledger(
            out,
            format!(
                "testing [{}] on {} -> {}{}",
                lanes_fmt(&st.lanes),
                s8(&base),
                s8(&tip),
                if speculative {
                    " (speculative on the parent tip)"
                } else {
                    ""
                }
            ),
        );
        for leg in &st.extra_legs {
            ledger(out, format!("{leg} on for [{}]", lanes_fmt(&st.lanes)));
        }
        record(
            out,
            "queue.testing",
            json!({"stage": st.id, "lanes": st.lanes, "base": base, "tip": tip, "speculative": speculative,
                   "extra_legs": st.extra_legs}),
        );
        let action = self.start_job_action(&self.stages[idx]);
        out.push(action);
        Ok(())
    }

    fn on_job_finished(
        &mut self,
        stage: StageId,
        verdict: Verdict,
        arches: Vec<Arch>,
        flaky_ok: bool,
        culprit_commands: Vec<String>,
        out: &mut Vec<Action>,
    ) {
        let Some(idx) = self.stages.iter().position(|s| s.id == stage) else {
            return;
        };
        if !self.stages[idx].testing() {
            return;
        }
        if self.stages[idx].search && verdict != Verdict::Cancelled {
            return self.search_answered(idx, verdict, &culprit_commands, out);
        }
        let both = Arch::ALL.iter().all(|a| arches.contains(a));
        match verdict {
            Verdict::Pass if both => {
                let st = &mut self.stages[idx];
                st.state = StageState::Passed;
                st.flaky_ok = flaky_ok;
                if flaky_ok {
                    record(
                        out,
                        "queue.flaky-ok",
                        json!({"stage": st.id, "lanes": st.lanes, "tip": st.tip, "job": st.job}),
                    );
                }
            }
            Verdict::Pass => {
                // Policy 4.2: a verdict without both architectures proves
                // nothing and can never merge.
                let got: Vec<&str> = arches.iter().map(|a| a.as_str()).collect();
                self.inconclusive(
                    idx,
                    format!("verdict covered [{}], not x86_64+aarch64", got.join(" ")),
                    out,
                );
            }
            Verdict::Fail => {
                self.stages[idx].state = StageState::Failed;
                self.stages[idx].culprit = culprit_commands;
                // Later stages were built on this tip: void whatever they say.
                self.discard_from(idx + 1, "the parent stage failed", out);
            }
            Verdict::InfraError | Verdict::Inconclusive => {
                let why = match &self.stages[idx].summary {
                    Some(s) => format!("infrastructure error ({s})"),
                    None => "infrastructure error".to_string(),
                };
                self.inconclusive(idx, why, out)
            }
            Verdict::Cancelled => {
                self.stages[idx].state = StageState::Planned; // no job left to cancel
                self.discard_from(idx, "its job was cancelled", out);
                self.pause_with_alert("a batch job was cancelled".to_string(), out);
            }
        }
    }

    /// An infra result: no verdict, no strike, no effect on K. The same tip
    /// is tested again (later stages stay valid); after the cap the queue
    /// pauses for a human.
    fn inconclusive(&mut self, idx: usize, why: String, out: &mut Vec<Action>) {
        let cap = self.cfg.infra_retry_cap.max(1);
        let st = &mut self.stages[idx];
        st.infra_attempts += 1;
        st.job = None;
        let (n, lanes, id) = (st.infra_attempts, st.lanes.clone(), st.id);
        if n >= cap {
            st.state = StageState::Planned; // the job is over: nothing to cancel
            ledger(
                out,
                format!(
                    "batch [{}] inconclusive {n} times in a row: {why}; queue paused",
                    lanes_fmt(&lanes)
                ),
            );
            self.discard_from(idx, "inconclusive too many times", out);
            self.pause_with_alert(
                format!(
                    "batch [{}] inconclusive {n} times in a row ({why}); no strikes",
                    lanes_fmt(&lanes)
                ),
                out,
            );
            return;
        }
        ledger(
            out,
            format!(
                "batch [{}] inconclusive ({n} of {cap}): {why} no strikes, same candidates retried",
                lanes_fmt(&lanes)
            ),
        );
        record(
            out,
            "queue.infra-retry",
            json!({"stage": id, "lanes": lanes, "attempt": n, "cap": cap, "reason": why}),
        );
        let action = self.start_job_action(&self.stages[idx]);
        out.push(action);
    }

    /// Act on the head stage while it has a verdict. A speculative stage's
    /// verdict only counts once every stage before it has merged.
    fn settle(&mut self, out: &mut Vec<Action>) {
        while let Some(head) = self.stages.first() {
            match head.state {
                StageState::Passed => self.merge_head(out),
                StageState::Failed => self.fail_head(out),
                _ => break,
            }
        }
    }

    /// Remembers and reports what the head stage found broken on main:
    /// once per command and main. Only for the head, whose base is main; the
    /// base of a later stage has lanes in it that may be the cause.
    fn tell_broken(&mut self, st: &Stage, out: &mut Vec<Action>) {
        if st.on_base.commands.is_empty() {
            return;
        }
        if self.broken.as_ref().is_none_or(|(sha, _)| *sha != st.base) {
            self.broken = Some((st.base.clone(), Vec::new()));
        }
        let (_, known) = self.broken.as_mut().expect("just set");
        for c in &st.on_base.commands {
            if known.iter().any(|k| k.command == c.command) {
                continue;
            }
            known.push(c.clone());
            record(
                out,
                "queue.base-broken",
                json!({"command": c.command, "main": st.base, "job": st.job, "lanes": st.lanes,
                       "message": format!("main {} is broken: {}", s8(&st.base), c.text)}),
            );
        }
    }

    /// The batch failed only of what main fails of too. No strike and no
    /// bisection: the halves would say the same. The lanes that may merge
    /// are tested again without the others, which wait for a new main.
    fn base_failed_head(&mut self, st: Stage, out: &mut Vec<Action>) {
        let (free, held): (Vec<String>, Vec<String>) = st
            .lanes
            .iter()
            .cloned()
            .partition(|l| st.on_base.mergeable.contains(l));
        // All of them could merge and yet the batch did not: no progress in
        // trying that again.
        let (free, held) = if held.is_empty() {
            (held, free)
        } else {
            (free, held)
        };
        let names: Vec<&str> = st
            .on_base
            .commands
            .iter()
            .map(|c| c.command.as_str())
            .collect();
        for lane in &held {
            if let Some(i) = self.active(lane) {
                let slot = &mut self.slots[i];
                slot.entry.state = EntryState::Waiting;
                slot.entry.reason = Some(format!(
                    "waits for a new main: {} fail(s) on main {} too",
                    names.join(", "),
                    s8(&st.base)
                ));
                slot.base_hold = Some(st.base.clone());
            }
        }
        for lane in &free {
            self.set_state(lane, EntryState::Waiting);
        }
        ledger(
            out,
            format!(
                "main is broken, no strike: [{}] not merged, held until main moves{}",
                lanes_fmt(&held),
                st.base_note()
            ),
        );
        record(
            out,
            "queue.base-held",
            json!({"stage": st.id, "held": held, "again": free, "base": st.base, "tip": st.tip,
                   "job": st.job, "commands": st.on_base.commands}),
        );
        if !free.is_empty() {
            self.bisect.push_front(free);
        }
    }

    fn merge_head(&mut self, out: &mut Vec<Action>) {
        let st = self.stages.remove(0);
        self.tell_broken(&st, out);
        let tip = st.tip.clone().expect("a passed stage has a tip");
        let mut refs = Vec::new();
        for lane in &st.lanes {
            if let Some(i) = self.active(lane) {
                self.slots[i].entry.state = EntryState::Merged;
                refs.push(LaneRef {
                    lane: lane.clone(),
                    sha: self.slots[i].entry.sha.clone(),
                });
            }
        }
        out.push(Action::FastForward {
            main_from: st.base.clone(),
            main_to: tip.clone(),
            lanes: st.lanes.clone(),
        });
        ledger(
            out,
            format!(
                "MERGED [{}] main={} (tested x86_64+aarch64{}{}{})",
                lanes_fmt(&st.lanes),
                s8(&tip),
                st.extra_legs
                    .iter()
                    .map(|l| format!("+{l}"))
                    .collect::<String>(),
                st.summary
                    .as_ref()
                    .map(|s| format!("; {s}"))
                    .unwrap_or_default(),
                st.base_note()
            ),
        );
        record(
            out,
            "queue.merged",
            json!({"stage": st.id, "lanes": refs, "main": tip, "base": st.base, "job": st.job,
                   "arches": ["x86_64", "aarch64"], "extra_legs": st.extra_legs, "flaky_ok": st.flaky_ok, "summary": st.summary,
                   "on_base": st.on_base.commands, "tested": true}),
        );
        self.merges.push(MergeRecord {
            prev_main: st.base.clone(),
            tip: tip.clone(),
            lanes: refs,
        });
        if self.merges.len() > MERGE_HISTORY {
            self.merges.remove(0);
        }
        self.main = Some(tip);
        if !st.bisect {
            self.clean += 1;
            if self.clean >= self.cfg.clean_batches_to_grow.max(1) {
                self.clean = 0;
                let grown = match self.cfg.growth {
                    Growth::Double => self.k.saturating_mul(2),
                    Growth::Add(n) => self.k.saturating_add(n.max(1)),
                }
                .min(self.cfg.k_max.max(1));
                if grown > self.k {
                    record(
                        out,
                        "queue.batch-size",
                        json!({"size": grown, "was": self.k, "manual": false, "reason": "clean batches"}),
                    );
                    self.k = grown;
                }
            }
        }
    }

    fn fail_head(&mut self, out: &mut Vec<Action>) {
        let st = self.stages.remove(0);
        self.discard_from(0, "the parent stage failed", out);
        for slot in &mut self.slots {
            slot.hold_main = None;
        }
        self.tell_broken(&st, out);
        if st.on_base.only && !st.on_base.commands.is_empty() {
            return self.base_failed_head(st, out);
        }
        if st.lanes.len() > 1 && st.lanes.iter().any(|l| st.blamed.contains_key(l)) {
            return self.blamed_head(st, out);
        }
        if !st.bisect {
            self.clean = 0;
            let floor = self.cfg.k_min.max(1);
            if self.k != floor {
                record(
                    out,
                    "queue.batch-size",
                    json!({"size": floor, "was": self.k, "manual": false, "reason": "batch failed"}),
                );
                self.k = floor;
            }
        }
        record(
            out,
            "queue.batch-failed",
            json!({"stage": st.id, "lanes": st.lanes, "base": st.base, "tip": st.tip, "job": st.job,
                   "commands": st.culprit}),
        );
        if st.lanes.len() > 1 {
            let n = st.lanes.len();
            let k = n.div_ceil(2);
            let (a, b) = (st.lanes[..k].to_vec(), st.lanes[k..].to_vec());
            for lane in &st.lanes {
                self.set_state(lane, EntryState::Waiting);
            }
            if self.start_search(&st, out) {
                return;
            }
            ledger(
                out,
                format!(
                    "batch of {n} failed{}, splitting{}",
                    st.failed_extra(),
                    st.base_note()
                ),
            );
            record(
                out,
                "queue.split",
                json!({"stage": st.id, "first": a, "second": b}),
            );
            self.bisect.push_front(b);
            self.bisect.push_front(a);
            return;
        }
        // A single entry failed alone: it is a culprit.
        self.strike(&st, &st.lanes[0], &st.culprit, out);
    }

    /// The job itself has shown which lanes fail alone: each gets its strike
    /// now, and the others are tested again without them. The batch size
    /// stays: nothing was learned about it.
    fn blamed_head(&mut self, st: Stage, out: &mut Vec<Action>) {
        let (bad, rest): (Vec<String>, Vec<String>) = st
            .lanes
            .iter()
            .cloned()
            .partition(|l| st.blamed.contains_key(l));
        record(
            out,
            "queue.batch-failed",
            json!({"stage": st.id, "lanes": st.lanes, "base": st.base, "tip": st.tip, "job": st.job,
                   "commands": st.culprit, "blamed": st.blamed}),
        );
        for lane in &st.lanes {
            self.set_state(lane, EntryState::Waiting);
        }
        for lane in &bad {
            if let Some(i) = self.active(lane) {
                self.slots[i].suspect = true;
            }
            self.strike(&st, lane, &st.blamed[lane], out);
        }
        ledger(
            out,
            format!(
                "batch of {} failed of [{}] alone, [{}] again without",
                st.lanes.len(),
                lanes_fmt(&bad),
                lanes_fmt(&rest)
            ),
        );
        if !rest.is_empty() {
            self.bisect.push_front(rest);
        }
    }

    /// `lane` failed by itself, of `commands`.
    fn strike(&mut self, st: &Stage, lane: &str, commands: &[String], out: &mut Vec<Action>) {
        let Some(i) = self.active(lane) else { return };
        let max = self.cfg.max_strikes.max(1);
        let slot = &mut self.slots[i];
        slot.entry.strikes += 1;
        slot.passed_over = 0;
        slot.culprit = commands.to_vec();
        let (sha, strikes) = (slot.entry.sha.clone(), slot.entry.strikes);
        ledger(
            out,
            format!(
                "FAILED alone{}: {lane} {} ({strikes} of {max}){}",
                st.failed_extra(),
                s8(&sha),
                st.base_note()
            ),
        );
        record(
            out,
            "queue.strike",
            json!({"lane": lane, "sha": sha, "strikes": strikes, "of": max, "commands": commands, "job": st.job}),
        );
        if strikes >= max {
            let reason = format!("{max} strikes");
            slot.entry.state = EntryState::Removed;
            slot.entry.reason = Some(reason.clone());
            ledger(out, format!("skip {lane} {}: {reason}", s8(&sha)));
            record(
                out,
                "queue.remove",
                json!({"lane": lane, "sha": sha, "reason": reason, "commands": commands, "job": st.job, "strike": true}),
            );
        } else {
            slot.entry.state = EntryState::Waiting;
        }
    }

    /// Starts looking for the culprit of a failed batch. False when only
    /// halving it can tell: something other than commands of the two test
    /// legs failed, or a search for the same failure has just misled.
    fn start_search(&mut self, st: &Stage, out: &mut Vec<Action>) -> bool {
        if !st.bisect {
            self.searched.clear();
        }
        if !self.cfg.search_culprit
            || st.culprit.is_empty()
            || !st.culprit.iter().all(|c| arch_of(c).is_some())
            || st.culprit.iter().any(|c| self.searched.contains(c))
        {
            return false;
        }
        let lanes: Vec<LaneRef> = st
            .lanes
            .iter()
            .filter_map(|l| {
                self.sha_of(l).map(|sha| LaneRef {
                    lane: l.clone(),
                    sha,
                })
            })
            .collect();
        if lanes.len() < 2 {
            return false;
        }
        ledger(
            out,
            format!(
                "batch of {} failed{}, looking for the lane with these commands only{}",
                lanes.len(),
                st.failed_extra(),
                st.base_note()
            ),
        );
        record(
            out,
            "queue.search",
            json!({"stage": st.id, "lanes": st.lanes, "commands": st.culprit}),
        );
        self.searched.extend(st.culprit.iter().cloned());
        self.search = Some(Search {
            good: 0,
            bad: lanes.len(),
            lanes,
            commands: st.culprit.clone(),
        });
        true
    }

    /// Plans the next try of the search, or ends it.
    fn next_try(&mut self, main: &Sha, out: &mut Vec<Action>) {
        let Some(s) = self.search.clone() else { return };
        // Removed, or queued again with another commit: the batch the search
        // is about is no more.
        let same = |l: &LaneRef| {
            self.active(&l.lane).is_some_and(|i| {
                let e = &self.slots[i].entry;
                e.state == EntryState::Waiting && e.sha == l.sha
            })
        };
        if !s.lanes.iter().all(same) {
            return self.end_search_split("its lanes changed", out);
        }
        let Some(lanes) = s.next() else {
            let culprit = s.lanes[s.bad - 1].lane.clone();
            self.search = None;
            let rest: Vec<String> = s
                .names(..s.lanes.len())
                .into_iter()
                .filter(|l| *l != culprit)
                .collect();
            if let Some(i) = self.active(&culprit) {
                self.slots[i].suspect = true;
            }
            ledger(
                out,
                format!(
                    "found: {culprit} fails {}; it is tested alone later, [{}] without it now",
                    s.commands.join(", "),
                    lanes_fmt(&rest)
                ),
            );
            record(
                out,
                "queue.suspect",
                json!({"lane": culprit, "commands": s.commands, "rest": rest}),
            );
            self.bisect.push_front(rest);
            return;
        };
        self.train_id += 1;
        for lane in &lanes {
            self.set_state(lane, EntryState::Testing);
        }
        let why = format!("looks for the lane that fails {}", s.commands.join(", "));
        let st = Stage {
            id: StageId(self.next_stage),
            base: main.clone(),
            lanes,
            tip: None,
            job: None,
            state: StageState::Planned,
            bisect: false,
            extra_legs: Vec::new(),
            infra_attempts: 0,
            culprit: Vec::new(),
            flaky_ok: false,
            summary: None,
            on_base: BaseReport::default(),
            blamed: BTreeMap::new(),
            search: true,
            why: Some(why),
        };
        self.next_stage += 1;
        out.push(self.test_merge_action(&st));
        self.stages.push(st);
    }

    /// One try has ended. Whatever it says, nothing merges and no entry gets
    /// a strike.
    fn search_answered(
        &mut self,
        idx: usize,
        verdict: Verdict,
        failed: &[String],
        out: &mut Vec<Action>,
    ) {
        let st = self.stages.remove(idx);
        for lane in &st.lanes {
            self.set_state(lane, EntryState::Waiting);
        }
        record(
            out,
            "queue.search-try",
            json!({"stage": st.id, "lanes": st.lanes, "job": st.job, "verdict": verdict,
                   "commands": failed}),
        );
        let Some(s) = &mut self.search else { return };
        // A lane may have dropped out in the test merge.
        let asked = s.next().is_some_and(|l| l == st.lanes);
        match verdict {
            Verdict::Pass if asked => s.good = st.lanes.len(),
            Verdict::Fail if asked && failed.iter().any(|c| s.commands.contains(c)) => {
                s.bad = st.lanes.len()
            }
            _ => self.end_search_split("a try gave no answer", out),
        }
    }

    /// Gives the search up: halves with the whole suite, as without it.
    fn end_search_split(&mut self, why: &str, out: &mut Vec<Action>) {
        let Some(s) = self.search.take() else { return };
        let still = |l: &&LaneRef| self.sha_of(&l.lane).as_ref() == Some(&l.sha);
        let names = s.lanes.iter().filter(still);
        let names: Vec<String> = names.map(|l| l.lane.clone()).collect();
        let (a, b) = names.split_at(names.len().div_ceil(2));
        ledger(out, format!("search given up ({why}), splitting"));
        record(
            out,
            "queue.split",
            json!({"first": a, "second": b, "reason": why}),
        );
        self.bisect.push_front(b.to_vec());
        self.bisect.push_front(a.to_vec());
    }

    fn on_ff_refused(&mut self, tip: Sha, reason: String, out: &mut Vec<Action>) {
        let Some(pos) = self.merges.iter().position(|m| m.tip == tip) else {
            return;
        };
        // Main never reached that tip: that merge and every later one did
        // not happen. Nothing was proven wrong, so no strikes.
        self.discard_from(0, "a fast-forward was refused", out);
        let undone: Vec<MergeRecord> = self.merges.drain(pos..).collect();
        self.main = Some(undone[0].prev_main.clone());
        for rec in &undone {
            for r in &rec.lanes {
                if let Some(slot) = self.slots.iter_mut().find(|s| {
                    s.entry.lane == r.lane
                        && s.entry.sha == r.sha
                        && s.entry.state == EntryState::Merged
                }) {
                    slot.entry.state = EntryState::Waiting;
                }
            }
            record(
                out,
                "queue.unmerged",
                json!({"lanes": rec.lanes, "tip": rec.tip, "reason": reason}),
            );
        }
        ledger(out, format!("fast-forward refused: {reason}"));
        self.pause_with_alert(
            format!("fast-forward to {} refused: {reason}", s8(&tip)),
            out,
        );
    }

    /// Start as many stages as the depth limit allows.
    fn plan(&mut self, out: &mut Vec<Action>) {
        let Some(main) = self.main.clone() else {
            return;
        };
        loop {
            // A group whose lanes are all gone must not count as one that is
            // still to be tested.
            let mut left = std::mem::take(&mut self.bisect);
            left.retain(|g| g.iter().any(|l| self.is_waiting(l)));
            self.bisect = left;
            if self.paused || self.stages.len() >= self.depth_limit as usize {
                return;
            }
            if self.search.is_some() {
                // One try after the other: each depends on the last answer.
                if !self.stages.is_empty() {
                    return;
                }
                self.next_try(&main, out);
                continue;
            }
            let base = match self.stages.last() {
                None => main.clone(),
                Some(last) => {
                    // A speculative stage needs the parent's tip, and a
                    // parent that can still merge.
                    let ready = matches!(last.state, StageState::Testing | StageState::Passed);
                    let bisecting = !self.bisect.is_empty() || self.stages.iter().any(|s| s.bisect);
                    match &last.tip {
                        Some(tip) if ready && (self.cfg.speculate_during_bisect || !bisecting) => {
                            tip.clone()
                        }
                        _ => return,
                    }
                }
            };
            let mut passed: Vec<u64> = Vec::new();
            let groups = self.groups();
            let mut cands: Vec<&Slot> = self
                .slots
                .iter()
                .filter(|s| {
                    s.entry.state == EntryState::Waiting
                        && s.hold_main.as_ref() != Some(&main)
                        && s.base_hold.as_ref() != Some(&main)
                })
                .collect();
            cands.sort_by_key(|s| (std::cmp::Reverse(s.entry.priority), s.seq));
            if let Some(g) = groups.first() {
                // What a failed batch has left keeps its place by priority:
                // only lanes above it go first, and not mixed with it.
                cands.retain(|s| {
                    s.entry.priority > g.priority
                        && !groups.iter().any(|g| g.lanes.contains(&s.entry.lane))
                });
            }
            let (lanes, bisect, why) = if let (Some(g), true) = (groups.first(), cands.is_empty()) {
                let g = g.clone();
                let same = |l: &Vec<String>| {
                    let mut l = l.iter().filter(|l| self.is_waiting(l));
                    g.lanes.iter().all(|x| l.next() == Some(x)) && l.next().is_none()
                };
                let i = self.bisect.iter().position(same);
                self.bisect.remove(i.expect("groups() read it there"));
                let why = format!("left from a failed batch, priority {}", g.priority);
                (g.lanes, true, why)
            } else {
                let mut why = match (cands.first(), groups.first()) {
                    (Some(s), Some(g)) => format!(
                        "priority {} goes before what a failed batch left ({})",
                        s.entry.priority, g.priority
                    ),
                    (Some(s), None) => {
                        format!(
                            "first by priority and age, from priority {}",
                            s.entry.priority
                        )
                    }
                    (None, _) => String::new(),
                };
                // Entries under suspicion do not spoil a batch of others.
                let search = self.cfg.search_culprit;
                let under = |s: &&Slot| s.suspect || (search && s.entry.strikes > 0);
                if cands.iter().any(under) {
                    let others = cands.iter().filter(|s| !under(s));
                    let first = others.map(|s| s.entry.priority).max();
                    // Unless it goes first anyhow, or has waited enough.
                    let turn = cands.iter().position(|s| {
                        under(s)
                            && (first.is_none_or(|p| s.entry.priority > p)
                                || s.passed_over >= SUSPECT_WAIT)
                    });
                    match turn {
                        Some(i) => {
                            cands = vec![cands[i]];
                            why = "tested alone: it failed, or made its batch fail".into();
                        }
                        None => {
                            passed = cands.iter().filter(|s| under(s)).map(|s| s.seq).collect();
                            cands.retain(|s| !under(s));
                        }
                    }
                }
                let lanes: Vec<String> = cands
                    .into_iter()
                    .take(self.batch_size() as usize)
                    .map(|s| s.entry.lane.clone())
                    .collect();
                if lanes.is_empty() {
                    return;
                }
                (lanes, false, why)
            };
            for s in self.slots.iter_mut().filter(|s| passed.contains(&s.seq)) {
                s.passed_over += 1;
            }
            if self.stages.is_empty() {
                self.train_id += 1;
            }
            for lane in &lanes {
                if let Some(i) = self.active(lane) {
                    self.slots[i].entry.state = EntryState::Testing;
                    self.slots[i].entry.reason = None;
                }
            }
            let st = Stage {
                id: StageId(self.next_stage),
                base,
                lanes,
                tip: None,
                job: None,
                state: StageState::Planned,
                bisect,
                extra_legs: Vec::new(),
                infra_attempts: 0,
                culprit: Vec::new(),
                flaky_ok: false,
                summary: None,
                on_base: BaseReport::default(),
                blamed: BTreeMap::new(),
                search: false,
                why: Some(why),
            };
            self.next_stage += 1;
            out.push(self.test_merge_action(&st));
            self.stages.push(st);
        }
    }
}
