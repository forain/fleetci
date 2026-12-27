//! Request and response bodies of the client API for jobs, the merge queue,
//! flakes and artifacts (design section 18). Shared by the server, the CLI
//! and the web UI.

use crate::{
    Arch, ArtifactKind, ArtifactRecord, BuildKey, CommandStatus, Job, JobId, KeyInput, MachineId,
    QueueView, Sha, TaskId, TaskKind, TaskView, Ts, Verdict,
};
use serde::{Deserialize, Serialize};

/// One leg of a job: an architecture, or an extra gate leg of a queue batch
/// (`kvmgate`, `rpi5-build`, `rpi5-check`). Every leg but a check has its own
/// plan, key and ledger.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LegView {
    /// `x86_64`, `aarch64`, or the name of an extra leg.
    pub leg: String,
    pub arch: Arch,
    /// `planning`, `testing`, `building`, `checking`, `base-check` or
    /// `done`; `queued` while no task of it runs.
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
    /// What the batch's base said about the leg's failures.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_base: Vec<BaseFinding>,
    /// Commands that did not run in this job, by the job that ran them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub taken_over: Vec<TakenOver>,
}

/// Results taken over from another job: same images, same tests.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TakenOver {
    pub from: JobId,
    pub commands: Vec<String>,
}

/// Tries of one command on one machine.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostTries {
    pub machine: MachineId,
    pub failures: u32,
    pub tries: u32,
}

/// What a command that failed in a queue batch does on the batch's base.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BaseOutcome {
    /// It fails there too, on every machine it failed on for the batch.
    FailsToo,
    /// It passed there: the failure is the batch's own.
    Passes,
    /// Nothing is known; the failure counts.
    NoResult,
}

/// One failed command of a queue batch compared with the batch's base.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BaseFinding {
    pub command: String,
    pub base: Sha,
    pub outcome: BaseOutcome,
    /// Tries of the batch.
    pub lane: Vec<HostTries>,
    /// Tries of the base, on the machines the batch failed on.
    pub on_base: Vec<HostTries>,
    /// Where it has passed for the lanes: `mac`, or `mac in j-000123`.
    #[serde(default)]
    pub passed_on: Vec<String>,
    /// It did not keep the batch from passing.
    #[serde(default)]
    pub tolerated: bool,
    /// The jobs that ran it on the base.
    #[serde(default)]
    pub jobs: Vec<JobId>,
}

impl BaseFinding {
    /// `uartgaptest ALSO FAILS ON MAIN 0123456789 (batch: pi2 3 of 3, main:
    /// pi2 3 of 3), passed on mac`
    pub fn text(&self) -> String {
        let tries = |list: &[HostTries]| {
            let one = |h: &HostTries| format!("{} {} of {}", h.machine, h.failures, h.tries);
            list.iter().map(one).collect::<Vec<_>>().join(", ")
        };
        let sha = &self.base.as_str()[..self.base.as_str().len().min(10)];
        let what = match self.outcome {
            BaseOutcome::FailsToo => "ALSO FAILS ON MAIN",
            BaseOutcome::Passes => "passes on main",
            BaseOutcome::NoResult => "has no result on main",
        };
        let mut s = format!(
            "{} {what} {sha} (failed: {}",
            self.command,
            tries(&self.lane)
        );
        if !self.on_base.is_empty() {
            s += &format!("; on main: {}", tries(&self.on_base));
        }
        s += ")";
        if !self.passed_on.is_empty() {
            s += &format!(", passed on {}", self.passed_on.join(", "));
        }
        s
    }
}

/// `GET /flow`: whether finished work comes out steadily.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlowReport {
    /// The stretch `merges`, the wait and the machine time are for.
    pub hours: u32,
    /// Lanes merged. A lane that joins many others counts once.
    pub merges: u32,
    /// Commits that came to main with them, without the merge commits.
    #[serde(default)]
    pub commits: u32,
    /// The last seven days, in the server's time zone.
    pub per_day: Vec<FlowDay>,
    /// From queueing to the merge.
    pub median_wait_s: Option<i64>,
    pub time: Vec<FlowShare>,
    pub oldest: Option<FlowWait>,
    /// Open jobs by lane, most first.
    pub lanes: Vec<FlowLane>,
    /// Set while the merge queue stands, with the reason.
    pub stands: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlowDay {
    /// Midnight of the day's date in UTC, whatever the time zone: it names the date.
    pub day: Ts,
    pub merges: u32,
    #[serde(default)]
    pub commits: u32,
    /// A day before the merge queue first moved main: the farm scripts
    /// merged then, and no event of FleetCI counts that.
    #[serde(default)]
    pub before_fleetci: bool,
}

/// Machine time for one purpose.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlowShare {
    pub what: String,
    pub hours: f64,
    pub percent: f64,
}

/// The task that has waited longest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlowWait {
    pub task: TaskId,
    pub kind: String,
    pub waiting_s: i64,
    pub why: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlowLane {
    pub lane: String,
    pub running: u32,
    pub queued: u32,
}

/// How a command did per machine (`GET /flakes/machines`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineFlakes {
    pub command: String,
    pub arch: Arch,
    pub hosts: Vec<HostTries>,
    /// Machines of a class on which it has not passed at all, while other
    /// machines passed it at the same commits: no flaky test, but a machine
    /// that lacks something, or a fault that shows only there.
    #[serde(default)]
    pub never: Vec<MachineId>,
}

impl MachineFlakes {
    /// `fails on pi2 only`, when others tried it and it never failed there.
    pub fn pattern(&self) -> String {
        if !self.never.is_empty() {
            let names: Vec<&str> = self.never.iter().map(|m| m.as_str()).collect();
            return format!("never passes on {}", names.join(", "));
        }
        let bad: Vec<&HostTries> = self.hosts.iter().filter(|h| h.failures > 0).collect();
        match bad[..] {
            [one] if self.hosts.len() > 1 => format!("fails on {} only", one.machine),
            [one] => format!("only {} ran it", one.machine),
            _ if bad.len() == self.hosts.len() => "fails on every machine".to_string(),
            _ => format!("fails on {} of {} machines", bad.len(), self.hosts.len()),
        }
    }
}

/// A test of main and its age (`GET /main-tests`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MainTestView {
    pub arch: Arch,
    pub suite: String,
    pub command: String,
    /// A batch of the merge queue runs it.
    pub in_queue: bool,
    /// When it last ran on main, and when it last passed there.
    pub last_run: Option<Ts>,
    pub last_pass: Option<Ts>,
    /// `passed`, `failed`, `skipped`, or nothing.
    pub result: String,
    pub job: Option<JobId>,
    /// The job that runs its suite now.
    pub running: Option<JobId>,
    /// False for what is not run on this architecture, or left out.
    pub applies: bool,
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
    /// Do not apply to the architecture; sent to no machine.
    #[serde(default)]
    pub not_applicable: u32,
    /// Skipped themselves on every machine that could run them.
    #[serde(default)]
    pub skipped: u32,
    /// Those of `skipped` that the server config does not accept. A leg
    /// with one of them never passes.
    #[serde(default)]
    pub unexpected_skips: u32,
    /// Those of the passed ones that did not run in this job: their results
    /// are those of another job.
    #[serde(default)]
    pub taken_over: u32,
}

impl LedgerSummary {
    pub fn add(&mut self, o: &LedgerSummary) {
        self.planned += o.planned;
        self.ok += o.ok;
        self.flaky_ok += o.flaky_ok;
        self.failed += o.failed;
        self.pending += o.pending;
        self.not_applicable += o.not_applicable;
        self.skipped += o.skipped;
        self.unexpected_skips += o.unexpected_skips;
        self.taken_over += o.taken_over;
    }

    /// Commands that passed, at once or on a re-run.
    pub fn passed(&self) -> u32 {
        self.ok + self.flaky_ok
    }

    /// The counts in words, the same everywhere they are shown:
    /// `229 planned: 222 passed, 7 not applicable`. Every command is in
    /// exactly one of the counts, and what is zero is left out, except
    /// `passed`.
    pub fn text(&self) -> String {
        let mut s = format!("{} planned: {} passed", self.planned, self.passed());
        if self.flaky_ok > 0 {
            s += &format!(" ({} only on a re-run)", self.flaky_ok);
        }
        if self.taken_over > 0 {
            s += &format!(" ({} taken over, not run here)", self.taken_over);
        }
        if self.failed > 0 {
            s += &format!(", {} failed", self.failed);
        }
        if self.skipped > 0 {
            s += &format!(", {} skipped", self.skipped);
            if self.unexpected_skips > 0 {
                s += &format!(" ({} unexpected)", self.unexpected_skips);
            }
        }
        if self.not_applicable > 0 {
            s += &format!(", {} not applicable", self.not_applicable);
        }
        if self.pending > 0 {
            s += &format!(", {} pending", self.pending);
        }
        s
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
    /// While the job is queued: the main reason, e.g. `waits for desktop,
    /// about 3 min`.
    #[serde(default)]
    pub waits: Option<String>,
    /// Seconds until the job should be done, from recorded runs. Absent when
    /// it has ended, is still being planned, or nothing backs a number.
    #[serde(default)]
    pub remaining_s: Option<i64>,
    /// A task of it runs longer than expected.
    #[serde(default)]
    pub late: bool,
    /// Speed tests: the verdict for each metric, without the boots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<crate::PerfReport>,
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
    /// Failed runs inside this one (the harness's own retry).
    #[serde(default)]
    pub prior_failures: u32,
    /// Why it was skipped or did not run, or how many runs failed.
    #[serde(default)]
    pub detail: Option<String>,
    /// Runs in a row, when the suite lists the command more than once.
    #[serde(default = "one_run")]
    pub runs: u32,
}

fn one_run() -> u32 {
    1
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
    /// By the ledger: `ok`, `flaky-ok`, `failed`, `pending`, `unrunnable`,
    /// `not-applicable`, `skipped` (accepted by the server config) or
    /// `unexpected-skip`.
    pub verdict: String,
    #[serde(default)]
    pub attempts: Vec<LedgerAttempt>,
    /// Why it is not applicable or was skipped.
    #[serde(default)]
    pub reason: Option<String>,
    /// It did not run in this job: this one ran it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub taken_from: Option<JobId>,
}

impl LedgerRow {
    /// How often it failed, the harness's own retries included.
    pub fn failures(&self) -> u32 {
        self.attempts
            .iter()
            .map(|a| {
                a.prior_failures
                    + u32::from(matches!(
                        a.status,
                        CommandStatus::Fail | CommandStatus::Timeout
                    ))
            })
            .sum()
    }

    /// How often it really ran to a result.
    pub fn tries(&self) -> u32 {
        let oks = self
            .attempts
            .iter()
            .filter(|a| a.status == CommandStatus::Ok)
            .count();
        self.failures() + oks as u32
    }

    /// What happened in words: `passed on try 3 of 3`, `failed 3 of 3
    /// tries`, or the reason it did not run. Empty when there is nothing to
    /// add to the verdict.
    pub fn story(&self) -> String {
        let own = self.own_story();
        match &self.taken_from {
            Some(j) if own.is_empty() => format!("not run here, passed in {j}"),
            Some(j) => format!("not run here, in {j}: {own}"),
            None => own,
        }
    }

    fn own_story(&self) -> String {
        let last = self.attempts.last();
        let runs = self.attempts.iter().map(|a| a.runs).max().unwrap_or(1);
        // "x runs each" of a command the suite repeats.
        let each = |s: String| match runs {
            0 | 1 => s,
            n => format!("{s}, {n} runs each"),
        };
        match self.verdict.as_str() {
            "ok" if runs > 1 => format!("all {runs} runs passed"),
            "flaky-ok" => {
                let (failed, tries) = (self.failures(), self.tries());
                let s = each(if tries == failed + 1 {
                    format!("passed on try {tries} of {tries}")
                } else {
                    format!("passed {} of {tries} tries", tries - failed)
                });
                let limit = |a: &LedgerAttempt| {
                    a.detail
                        .clone()
                        .filter(|d| d.starts_with(crate::OVER_LIMIT))
                };
                match self.attempts.iter().find_map(limit) {
                    Some(d) => format!("{s}, {d} before"),
                    None => s,
                }
            }
            "failed" if !self.attempts.is_empty() => {
                let s = format!("failed {} of {} tries", self.failures(), self.tries());
                match last.and_then(|a| a.detail.as_ref()) {
                    Some(d) => format!("{s}, the last {d}"),
                    None => s,
                }
            }
            "unrunnable" => last.and_then(|a| a.detail.clone()).unwrap_or_default(),
            _ => self.reason.clone().unwrap_or_default(),
        }
    }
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
    /// Commands that skipped themselves everywhere and whose skip the
    /// server config accepts. Unexpected skips are in `bad`.
    #[serde(default)]
    pub skipped: Vec<LedgerRow>,
    #[serde(default)]
    pub not_applicable: Vec<LedgerRow>,
    /// The whole ledger.
    pub commands: Vec<LedgerRow>,
    /// Speed tests: every metric, and every boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perf: Option<crate::PerfReport>,
}

/// `GET /jobs/{id}/wait`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WaitResult {
    pub job: Job,
    /// The job was still unfinished when the wait ended.
    pub timed_out: bool,
    #[serde(default)]
    pub ledger: Option<LedgerSummary>,
}

/// What a worker says about the evidence it kept of one failed command.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EvidenceMeta {
    pub command: String,
    /// `fail`, `timeout`, `passed later` for a failed first try, or, of a job
    /// that keeps all output, the harness's word for one that did not fail.
    pub status: String,
    /// Files in the archive.
    pub files: u32,
    pub ts: Ts,
}

/// The evidence of one failed command (`GET /jobs/{id}/evidence`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EvidenceInfo {
    pub task: TaskId,
    /// Of the archive: `GET /jobs/{id}/evidence/{task}/{name}`.
    pub name: String,
    #[serde(default)]
    pub machine: Option<MachineId>,
    pub attempt: u32,
    pub bytes: u64,
    #[serde(flatten)]
    pub meta: EvidenceMeta,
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
    /// The last speed tests of the lanes in the queue, by lane. For
    /// information: nothing waits for them.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub perf: std::collections::BTreeMap<String, Vec<crate::PerfNote>>,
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

/// The tries of one day (UTC) on one machine, and those that failed although
/// the command passed on another try in the same leg of the job (`GET /flakes/days`).
/// The causes are parts of `flaky`; for the rest no cause is known but the
/// test, or the system under test, itself.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlakeDay {
    /// Its first second.
    pub day: Ts,
    pub machine: MachineId,
    pub tries: u32,
    pub flaky: u32,
    /// The host stood still ([`crate::HOST_STALL`]).
    #[serde(default)]
    pub host_stall: u32,
    /// The emulator died under the test ([`crate::QEMU_DIED`]).
    #[serde(default)]
    pub qemu_died: u32,
    /// Stopped at the time limit, with none of the above.
    #[serde(default)]
    pub time_limit: u32,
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
    /// Tries and failures of the last flaky-ok result; 0 when it was
    /// recorded before they were counted.
    #[serde(default)]
    pub last_tries: u32,
    #[serde(default)]
    pub last_failures: u32,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_counts_in_words() {
        let mut l = LedgerSummary {
            planned: 229,
            ok: 222,
            not_applicable: 7,
            ..Default::default()
        };
        assert_eq!(l.text(), "229 planned: 222 passed, 7 not applicable");
        l = LedgerSummary {
            planned: 10,
            ok: 2,
            flaky_ok: 1,
            failed: 1,
            skipped: 3,
            unexpected_skips: 2,
            not_applicable: 1,
            pending: 2,
            taken_over: 2,
        };
        assert_eq!(
            l.text(),
            "10 planned: 3 passed (1 only on a re-run) (2 taken over, not run here), 1 failed, 3 skipped (2 unexpected), 1 not applicable, 2 pending"
        );
        // Counts of a server or database from before there were skips.
        let old: LedgerSummary =
            serde_json::from_str(r#"{"planned":3,"ok":3,"flaky_ok":0,"failed":0,"pending":0}"#)
                .unwrap();
        assert_eq!(old.text(), "3 planned: 3 passed");
    }

    #[test]
    fn a_row_tells_every_try() {
        let try_ = |status, prior_failures| LedgerAttempt {
            task: "t".into(),
            host: None,
            status,
            rc: None,
            seconds: 1.0,
            log: String::new(),
            prior_failures,
            detail: None,
            runs: 1,
        };
        let row = |verdict: &str, attempts| LedgerRow {
            leg: "aarch64".into(),
            arch: Arch::Aarch64,
            command: "x".into(),
            suite: String::new(),
            verdict: verdict.into(),
            attempts,
            reason: Some("why".into()),
            taken_from: None,
        };
        use CommandStatus::*;
        let cases = [
            (
                "flaky-ok",
                vec![try_(Fail, 0), try_(Timeout, 0), try_(Ok, 0)],
                "passed on try 3 of 3",
            ),
            ("flaky-ok", vec![try_(Ok, 1)], "passed on try 2 of 2"),
            // Two failures inside each failed run, as in five of six.
            (
                "flaky-ok",
                vec![try_(Fail, 1), try_(Fail, 1), try_(Ok, 1)],
                "passed on try 6 of 6",
            ),
            (
                "flaky-ok",
                vec![try_(Ok, 0), try_(Fail, 0), try_(Ok, 0)],
                "passed 2 of 3 tries",
            ),
            (
                "failed",
                vec![try_(Fail, 0), try_(NotRun, 0), try_(Fail, 0)],
                "failed 2 of 2 tries",
            ),
            ("not-applicable", vec![], "why"),
        ];
        for (verdict, attempts, want) in cases {
            assert_eq!(row(verdict, attempts).story(), want);
        }
        let mut stopped = try_(Timeout, 0);
        stopped.detail = Some(format!("{} of 9 s", crate::OVER_LIMIT));
        assert_eq!(
            row("flaky-ok", vec![stopped.clone(), try_(Ok, 0)]).story(),
            "passed on try 2 of 2, ran into its time limit of 9 s before"
        );
        assert_eq!(
            row("failed", vec![stopped.clone(), stopped]).story(),
            "failed 2 of 2 tries, the last ran into its time limit of 9 s"
        );
        let mut taken = row("ok", vec![try_(Ok, 0)]);
        taken.reason = None;
        taken.taken_from = Some("j-000007".into());
        assert_eq!(taken.story(), "not run here, passed in j-000007");
    }

    #[test]
    fn a_pass_in_no_time_needs_proof() {
        let mut c: crate::CommandResult = serde_json::from_str(
            r#"{"task":"t","name":"host:x.py","status":"ok","rc":0,"seconds":0.0,
                "ran_host":"m","accel":null,"attempt":1}"#,
        )
        .unwrap();
        assert!(c.unproven());
        c.detail = Some(crate::RAN_BY_ITS_LOG.into());
        assert!(!c.unproven());
        c.detail = None;
        c.seconds = 0.1;
        assert!(!c.unproven());
        c.seconds = 0.0;
        c.name = "/bin/true".into();
        assert!(!c.unproven(), "guest commands have no log of their own");
    }
}
