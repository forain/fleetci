//! The engine's records: what it keeps per job, leg and task beyond the
//! wire types.

use fleet_proto::{
    Arch, BuildKey, Job, JobId, LedgerSummary, MachineId, PlannedCommand, Sha, TaskId, TaskKind,
    TaskResult, TaskSpec, TaskState, TaskView, Ts, Verdict,
};
use fleet_sched::SettledSkip;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Engine-side facts of a job.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct JobMeta {
    /// The number of the next task id of the job.
    pub next_task: u32,
    /// Queue batches: the stage of the merge queue this job answers.
    pub stage: Option<u64>,
    pub lanes: Vec<String>,
    pub base: Option<Sha>,
    pub extra_legs: Vec<String>,
    /// When not empty: per leg, the only commands of the plan to run
    /// (`*` for the whole leg). Legs without an entry run everything.
    pub only: BTreeMap<String, Vec<String>>,
    pub compare_of: Option<JobId>,
    pub retry_of: Option<JobId>,
    /// The commit of each lane of a queue batch.
    pub lane_shas: BTreeMap<String, Sha>,
    /// This job asks the base about failures of a leg of that batch.
    pub base_of: Option<JobId>,
    pub base_leg: Option<String>,
    /// The lane of a lane run, for its limits ([`super::lanes`]).
    pub lane: Option<String>,
    /// What its verdicts are judged by ([`super::same::rules`]).
    pub rules: String,
    /// The merge queue has been told the verdict.
    pub queue_reported: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LegState {
    /// The `Plan` task has not reported yet.
    #[default]
    Planning,
    Testing,
    /// A build-only leg waits for its build.
    Building,
    /// A check leg waits for its check.
    Checking,
    /// Its failures are being run on the batch's base ([`super::base`]).
    BaseCheck,
    Done,
}

impl LegState {
    pub fn as_str(self) -> &'static str {
        match self {
            LegState::Planning => "planning",
            LegState::Testing => "testing",
            LegState::Building => "building",
            LegState::Checking => "checking",
            LegState::BaseCheck => "base-check",
            LegState::Done => "done",
        }
    }
}

/// One leg of a job: its plan, its key and its verdict.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Leg {
    pub leg: String,
    pub arch: Arch,
    #[serde(default)]
    pub kcfg: Option<String>,
    #[serde(default)]
    pub board: Option<String>,
    /// The leg builds an image that no QEMU guest may boot (a board image).
    #[serde(default)]
    pub build_only: bool,
    /// The leg is one compile check of this name: no plan, no key.
    #[serde(default)]
    pub check: Option<String>,
    #[serde(default)]
    pub state: LegState,
    #[serde(default)]
    pub key: Option<BuildKey>,
    /// The planned command set (design 8.4), after the `only` filter.
    #[serde(default)]
    pub planned: Vec<PlannedCommand>,
    #[serde(default)]
    pub verdict: Option<Verdict>,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub failed: Vec<String>,
    #[serde(default)]
    pub flaky_ok: Vec<String>,
    /// Commands that skipped themselves on every machine that could run
    /// them, with the final word on each.
    #[serde(default)]
    pub skipped: BTreeMap<String, SettledSkip>,
    /// Infra failures of builds and fetches for this leg, per host (8.5).
    #[serde(default)]
    pub prep_infra: BTreeMap<MachineId, u32>,
    /// Build-only and check legs: the task that decides the leg.
    #[serde(default)]
    pub build_task: Option<TaskId>,
    /// The last ledger counts, for the API.
    #[serde(default)]
    pub summary: LedgerSummary,
    /// The question to the base, and what came of it.
    #[serde(default)]
    pub base: Option<super::base::BaseCheck>,
    #[serde(default)]
    pub on_base: Vec<fleet_proto::BaseFinding>,
    /// Commands whose result is awaited from another job of the same key.
    #[serde(default)]
    pub awaits: BTreeMap<String, JobId>,
    /// This leg was not run: that leg of an earlier job stands for it.
    #[serde(default)]
    pub same_as: Option<(JobId, String)>,
    /// Speed tests: what is settled, and the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<super::perf::PerfLeg>,
    /// Lanes that could merge in spite of all of `on_base`.
    #[serde(default)]
    pub mergeable: Vec<String>,
    /// Queue batches: lanes that fail by themselves, and of what.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub blamed: BTreeMap<String, Vec<String>>,
}

impl Leg {
    pub fn new(leg: &str, arch: Arch) -> Self {
        Leg {
            leg: leg.to_string(),
            arch,
            kcfg: None,
            board: None,
            build_only: false,
            check: None,
            state: LegState::Planning,
            key: None,
            planned: Vec::new(),
            verdict: None,
            note: None,
            failed: Vec::new(),
            flaky_ok: Vec::new(),
            skipped: BTreeMap::new(),
            prep_infra: BTreeMap::new(),
            build_task: None,
            summary: LedgerSummary::default(),
            base: None,
            on_base: Vec::new(),
            mergeable: Vec::new(),
            blamed: BTreeMap::new(),
            awaits: BTreeMap::new(),
            same_as: None,
            perf: None,
        }
    }
}

/// Engine-side facts of a task.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskMeta {
    pub leg: String,
    /// The first task of this lineage: attempts of one shard share it (8.5).
    pub origin: Option<TaskId>,
    /// Hosts this task must not go to (8.5).
    pub excluded: Vec<MachineId>,
    /// Hosts to use only when no other can take it.
    pub avoid: Vec<MachineId>,
    /// Hosts where its command skipped itself while others were left: never
    /// again, and kept by every later attempt.
    pub skipped_on: Vec<MachineId>,
    /// A shard waiting for its images: the host it is bound to and the
    /// build or fetch task it waits for.
    pub bound: Option<MachineId>,
    pub wait_for: Option<TaskId>,
    /// A soak task asked to stop for a higher class; it is queued again.
    pub preempted: bool,
    /// How often it was stopped for something more urgent.
    pub stopped: u32,
    /// Started beyond the limit of its lane, because nobody else wanted the
    /// machine.
    pub extra: bool,
    /// Another task ran on its machine at the same time.
    pub beside: bool,
    /// Not run: its results are those of this task of another job.
    pub taken_from: Option<TaskId>,
    /// A flaky re-run (8.6).
    pub rerun: bool,
    pub cancel_reason: Option<String>,
    /// Hosts that refused the offer for a passing reason, until the time.
    pub refused: Vec<(MachineId, Ts)>,
    /// A build given to an overflow builder, with the kind of build it was
    /// estimated as.
    pub overflow: Option<fleet_sched::BuildKind>,
}

/// A task as the engine keeps it.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskRow {
    pub spec: TaskSpec,
    pub state: TaskState,
    pub machine: Option<MachineId>,
    pub lease_expires: Option<Ts>,
    pub result: Option<TaskResult>,
    pub created: Ts,
    pub started: Option<Ts>,
    pub finished: Option<Ts>,
    pub meta: TaskMeta,
}

impl TaskRow {
    pub fn id(&self) -> &TaskId {
        &self.spec.id
    }
    pub fn kind(&self) -> TaskKind {
        self.spec.kind
    }
    /// Blocked, queued, leased or running.
    pub fn is_open(&self) -> bool {
        !matches!(self.state, TaskState::Done | TaskState::Cancelled)
    }
    /// Leased or running: it holds resources on its machine.
    pub fn is_active(&self) -> bool {
        matches!(self.state, TaskState::Leased | TaskState::Running)
    }
    pub fn lineage(&self) -> &TaskId {
        self.meta.origin.as_ref().unwrap_or(&self.spec.id)
    }
    pub fn view(&self) -> TaskView {
        TaskView {
            spec: self.spec.clone(),
            state: self.state,
            machine: self.machine.clone(),
            lease_expires: self.lease_expires,
            result: self.result.clone(),
            started: self.started,
            finished: self.finished,
            estimate_s: None,
            remaining_s: None,
            late: false,
            commands_done: 0,
            waits: Vec::new(),
        }
    }
}

/// A job with its legs and tasks.
#[derive(Clone, Debug, PartialEq)]
pub struct JobRec {
    pub job: Job,
    pub meta: JobMeta,
    pub legs: BTreeMap<String, Leg>,
    pub tasks: BTreeMap<TaskId, TaskRow>,
}

impl JobRec {
    pub fn id(&self) -> &JobId {
        &self.job.id
    }
}

/// The kebab-case wire name of a serde enum value.
pub fn wire_name<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

/// Parses a kebab-case wire name back.
pub fn from_wire<T: serde::de::DeserializeOwned>(s: &str) -> Option<T> {
    serde_json::from_value(serde_json::Value::String(s.to_string())).ok()
}

/// Orders task ids `j-000001.t2` before `j-000001.t10`.
pub fn task_order(id: &TaskId) -> (String, u32) {
    match id.as_str().rsplit_once(".t") {
        Some((job, n)) => (job.to_string(), n.parse().unwrap_or(u32::MAX)),
        None => (id.to_string(), 0),
    }
}
