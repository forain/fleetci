//! Request and response bodies of the client API for jobs, the merge queue,
//! flakes and artifacts (design section 18). Shared by the server, the CLI
//! and the web UI.

use crate::{
    Arch, ArtifactKind, ArtifactRecord, BuildKey, CommandStatus, Job, JobId, KeyInput, MachineId,
    QueueView, Sha, TaskId, TaskKind, TaskView, Ts, Verdict,
};
use serde::{Deserialize, Serialize};

/// One leg of a job: an architecture, or an extra gate leg of a queue batch
/// (`kvmgate`, `rpi5-build`). Every leg has its own plan, key and ledger.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LegView {
    /// `x86_64`, `aarch64`, or the name of an extra leg.
    pub leg: String,
    pub arch: Arch,
    /// `planning`, `testing`, `building` or `done`.
    pub state: String,
    #[serde(default)]
    pub key: Option<BuildKey>,
    /// The leg only builds (a board image); it has no command ledger.
    #[serde(default)]
    pub build_only: bool,
    #[serde(default)]
    pub ledger: LedgerSummary,
    #[serde(default)]
    pub verdict: Option<Verdict>,
    #[serde(default)]
    pub note: Option<String>,
}

/// Counts over the planned commands of a leg or a job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerSummary {
    pub planned: u32,
    pub ok: u32,
    pub flaky_ok: u32,
    pub failed: u32,
    /// No final status yet (running, to re-plan or to re-run).
    pub pending: u32,
}

impl LedgerSummary {
    pub fn add(&mut self, o: &LedgerSummary) {
        self.planned += o.planned;
        self.ok += o.ok;
        self.flaky_ok += o.flaky_ok;
        self.failed += o.failed;
        self.pending += o.pending;
    }
}

/// `GET /jobs/{id}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobDetail {
    pub job: Job,
    pub legs: Vec<LegView>,
    pub tasks: Vec<TaskView>,
    pub ledger: LedgerSummary,
    /// Queue batches: the lanes under test.
    #[serde(default)]
    pub lanes: Vec<String>,
    /// The job this one re-runs bad commands of (`compare`, `retry`).
    #[serde(default)]
    pub compare_of: Option<JobId>,
    #[serde(default)]
    pub retry_of: Option<JobId>,
    /// When set, only these commands of the plan are run.
    #[serde(default)]
    pub only_commands: Vec<String>,
    /// Seconds since the job was created, by the server clock.
    #[serde(default)]
    pub age_s: i64,
    /// Seconds until the job should be done, from recorded runs. Absent when
    /// it has ended, is still being planned, or nothing backs a number.
    #[serde(default)]
    pub remaining_s: Option<i64>,
    /// A task of it runs longer than expected.
    #[serde(default)]
    pub late: bool,
}

/// One run of one command.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerAttempt {
    pub task: TaskId,
    #[serde(default)]
    pub host: Option<MachineId>,
    pub status: CommandStatus,
    #[serde(default)]
    pub rc: Option<i32>,
    #[serde(default)]
    pub seconds: f64,
    /// The API path of the task's log.
    pub log: String,
}

/// One planned command with everything that was reported for it
/// (`GET /jobs/{id}/ledger`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerRow {
    pub leg: String,
    pub arch: Arch,
    pub command: String,
    #[serde(default)]
    pub suite: String,
    /// `ok`, `flaky-ok`, `failed`, `pending` or `unrunnable`, by the ledger.
    pub verdict: String,
    #[serde(default)]
    pub attempts: Vec<LedgerAttempt>,
}

/// `GET /jobs/{id}/result`: the ledger verdict and what `fleet result` shows.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobResult {
    pub job: Job,
    /// `None` while the job runs.
    #[serde(default)]
    pub verdict: Option<Verdict>,
    pub legs: Vec<LegView>,
    pub ledger: LedgerSummary,
    /// Commands that failed for good, with every attempt.
    pub bad: Vec<LedgerRow>,
    /// Commands that failed and then passed on a re-run (design 8.6).
    pub flaky_ok: Vec<LedgerRow>,
    /// The whole ledger.
    pub commands: Vec<LedgerRow>,
}

/// `GET /jobs/{id}/wait`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitResult {
    pub job: Job,
    /// The job was still unfinished when the wait ended.
    pub timed_out: bool,
}

/// One task log (`GET /jobs/{id}/logs`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LogInfo {
    pub task: TaskId,
    pub kind: TaskKind,
    #[serde(default)]
    pub machine: Option<MachineId>,
    pub bytes: u64,
    pub lines: u64,
    /// The task ended; nothing more will be appended.
    pub closed: bool,
}

/// One SSE message of `GET /jobs/{id}/logs/{task}?follow=1`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LogChunk {
    pub offset: u64,
    pub data: String,
    /// The last message of a closed log.
    #[serde(default)]
    pub end: bool,
}

/// Body of `POST /jobs/{id}/cancel`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CancelRequest {
    /// Needed to cancel a job another user asked for.
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Body of `POST /jobs/{id}/retry`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RetryRequest {
    /// Run only the commands that failed for good.
    #[serde(default)]
    pub only_bad: bool,
}

/// Body of `POST /jobs/{id}/keep`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct KeepRequest {
    #[serde(default = "yes")]
    pub keep: bool,
}

fn yes() -> bool {
    true
}

/// Body of `POST /jobs/{id}/compare`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompareRequest {
    /// `main` or a full sha.
    pub against: String,
}

/// Body of `POST /queue`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueAddRequest {
    pub lane: String,
    pub sha: Sha,
    pub desc: String,
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub card_key: Option<String>,
}

/// Body of `POST /queue/batch-size`. No `k` returns to the adaptive size.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BatchSizeRequest {
    #[serde(default)]
    pub k: Option<u32>,
}

/// Body of `POST /queue/pause`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PauseRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

/// Body of `POST /queue/push-check` and `POST /queue/push-done`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PushRequest {
    pub sha: Sha,
}

/// `GET /queue`: the queue view plus how the queue runs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueStatus {
    #[serde(flatten)]
    pub view: QueueView,
    /// `off`, `shadow` or `live`.
    pub mode: String,
    #[serde(default)]
    pub pause_reason: Option<String>,
    /// Main as the queue believes it.
    #[serde(default)]
    pub main: Option<Sha>,
    /// The sha recorded by the last `push-done`.
    #[serde(default)]
    pub last_push: Option<Sha>,
}

/// One check of the push gate (design 12.6).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GateCheck {
    /// `attribution`, `paths`, `secrets`, `binaries`, `fsck`, `fast-forward`.
    pub name: String,
    pub ok: bool,
    /// What was found, one line each. Never the secret itself.
    #[serde(default)]
    pub detail: Vec<String>,
}

/// Answer of `POST /queue/push-check`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PushCheckReport {
    pub sha: Sha,
    /// The last recorded push: the range checked is `base..sha`.
    #[serde(default)]
    pub base: Option<Sha>,
    pub ok: bool,
    pub commits: u32,
    pub checks: Vec<GateCheck>,
}

/// Answer of `POST /queue/push-done`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PushDone {
    pub sha: Sha,
    #[serde(default)]
    pub previous: Option<Sha>,
}

/// One command of the flake ledger (`GET /flakes`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlakeView {
    pub command: String,
    pub arch: Arch,
    /// flaky-ok results in the last 7 days.
    pub count_7d: u32,
    pub total: u32,
    pub last: Ts,
    /// 6 or more in 7 days (design 8.6). Shown, never skipped.
    pub chronic: bool,
    #[serde(default)]
    pub hosts: Vec<MachineId>,
    #[serde(default)]
    pub last_job: Option<JobId>,
}

/// One artifact of the server's store (`GET /artifacts`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ArtifactView {
    pub key: BuildKey,
    pub arch: Arch,
    #[serde(default)]
    pub board: Option<String>,
    pub kind: ArtifactKind,
    pub size: u64,
    #[serde(default)]
    pub built_on: Option<MachineId>,
    pub files: u32,
    /// `live`, `pinned` or `evicted`.
    pub gc_state: String,
    pub created: Ts,
    #[serde(default)]
    pub last_used: Option<Ts>,
}

/// What one host reported for a key after building or fetching it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HostArtifact {
    pub machine: MachineId,
    pub ts: Ts,
    pub record: ArtifactRecord,
}

/// `GET /artifacts/{key}/manifest`: the key's inputs, the store's records
/// and what each host reported, for the cross-host comparison (design 8.3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ArtifactManifest {
    pub key: BuildKey,
    #[serde(default)]
    pub inputs: Vec<KeyInput>,
    #[serde(default)]
    pub store: Vec<ArtifactRecord>,
    #[serde(default)]
    pub hosts: Vec<HostArtifact>,
}
