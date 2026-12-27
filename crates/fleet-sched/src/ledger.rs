//! The job verdict from the command ledger (design 8.4, with 8.6).
//!
//! The verdict is computed from the planned command set and the per-command
//! results only, never from a log's last line:
//! - PASS needs every planned command to be `ok`, or `ok` on a re-run within
//!   the flaky rule, except the two kinds below;
//! - a command that is missing, `not-run` or `skip` is planned again
//!   elsewhere and is never counted as passed;
//! - a command that is not applicable to the architecture (known when the
//!   job was planned) needs no result and is counted apart, neither as
//!   passed nor as failed;
//! - a command that skipped itself on every machine that could run it is
//!   *settled* as skipped by the caller, which knows the machines
//!   ([`verdict_with_skips`]). If the server config accepts the skip on
//!   this architecture, the leg can still pass, and the counts say how many
//!   were skipped. If not, the skip is unexpected and the outcome is
//!   [`LedgerOutcome::InfraError`]: nothing is known about the command, so
//!   it is no PASS, and no failure of the commit either;
//! - a leg in which no command passed is never a PASS, however well every
//!   skip is explained;
//! - a command that its suite lists more than once runs that often in one
//!   shard. It is one entry of the plan with a repeat count: every run has
//!   to be reported and to pass, one failed run fails the try;
//! - failures the harness retried away by itself (`flake=a/b`) are failed
//!   tries like any other: they count for the flaky rule;
//! - a shard that did not finish properly (no final lines, wrong boot count,
//!   infra failure) proves nothing: all its commands are planned again;
//! - tries are counted against a command only when its shard ran to its end:
//!   a shard that was refused or lost says nothing about its commands;
//! - an empty planned set is an error, never a PASS.

use crate::config::SchedConfig;
use fleet_proto::{
    CommandResult, CommandStatus, MachineId, PlannedCommand, TaskId, TaskKind, TaskOutcome,
    TaskResult, TaskSpec, Verdict,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// What one shard (one test task attempt) planned and reported.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ShardReport {
    pub task: TaskId,
    pub machine: MachineId,
    /// The exact command names the shard was given.
    pub planned: Vec<String>,
    pub results: Vec<CommandResult>,
    /// The task ran to its end (`TaskOutcome::Completed`).
    pub finished: bool,
    /// The runner prints final `overall:` and `runtests rc=` lines.
    pub final_lines_required: bool,
    /// Both of them were seen.
    pub final_lines_seen: bool,
    /// Guest boots the plan needs; `None` when the shard shares no VM.
    pub boots_expected: Option<u32>,
    /// Guest boots the runner reported.
    pub boots_seen: Option<u32>,
}

/// Guest boots a shard needs: one per boot group of its shared-VM commands.
/// `None` when every command boots its own VM.
pub fn expected_boots(commands: &[PlannedCommand]) -> Option<u32> {
    let groups: BTreeSet<&str> = commands
        .iter()
        .filter(|c| !c.self_boots)
        .map(|c| c.boot_group.as_str())
        .collect();
    if groups.is_empty() {
        None
    } else {
        Some(groups.len() as u32)
    }
}

impl ShardReport {
    /// The report of a finished task. A task that never reported is given
    /// with [`ShardReport::lost`].
    pub fn from_task(spec: &TaskSpec, result: &TaskResult) -> Self {
        ShardReport {
            task: spec.id.clone(),
            machine: result.machine.clone(),
            planned: spec.commands.iter().map(|c| c.name.clone()).collect(),
            results: result.commands.clone(),
            finished: result.outcome == TaskOutcome::Completed,
            final_lines_required: spec.kind == TaskKind::TestShard,
            final_lines_seen: result.final_lines_seen,
            boots_expected: expected_boots(&spec.commands),
            boots_seen: result.boots_seen,
        }
    }

    /// A shard that was placed on `machine` and never reported back.
    pub fn lost(spec: &TaskSpec, machine: &MachineId) -> Self {
        ShardReport {
            task: spec.id.clone(),
            machine: machine.clone(),
            planned: spec.commands.iter().map(|c| c.name.clone()).collect(),
            results: vec![],
            finished: false,
            final_lines_required: spec.kind == TaskKind::TestShard,
            final_lines_seen: false,
            boots_expected: expected_boots(&spec.commands),
            boots_seen: None,
        }
    }

    /// Why nothing this shard reported can be trusted, if so (8.4).
    pub fn defect(&self) -> Option<ShardDefect> {
        if !self.finished {
            return Some(ShardDefect::NotFinished);
        }
        if self.final_lines_required && !self.final_lines_seen {
            return Some(ShardDefect::FinalLinesMissing);
        }
        if let Some(expected) = self.boots_expected {
            if self.boots_seen != Some(expected) {
                return Some(ShardDefect::BootCount {
                    expected,
                    seen: self.boots_seen,
                });
            }
        }
        if let Some(r) = self
            .results
            .iter()
            .find(|r| !self.planned.contains(&r.name))
        {
            return Some(ShardDefect::ReportedUnplanned {
                name: r.name.clone(),
            });
        }
        None
    }
}

/// Why a whole shard counts for nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "defect", rename_all = "kebab-case")]
pub enum ShardDefect {
    /// Infra failure, cancelled or lost.
    NotFinished,
    /// The runner's `overall:` and `runtests rc=` lines are not both there.
    FinalLinesMissing,
    BootCount {
        expected: u32,
        seen: Option<u32>,
    },
    /// The shard reported a command it was not given.
    ReportedUnplanned {
        name: String,
    },
}

/// Why a command has to be planned again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReplanReason {
    /// No shard was ever given the command.
    NeverPlanned,
    /// A shard was given it and reported nothing for it.
    Missing,
    NotRun,
    /// Skipped where it should have run.
    Skipped,
    /// More results for it in one shard than it was to run there.
    Ambiguous,
    /// Its shard did not finish properly.
    ShardIncomplete,
}

/// The state of one planned command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "kebab-case")]
pub enum CommandVerdict {
    Ok,
    /// Failed, then passed on a re-run within the rule (8.6). Counts as
    /// passed; the failed output is kept by the server.
    FlakyOk {
        failures: u32,
    },
    /// Failed and has re-runs left: run it again (see `flaky_rerun_host`).
    NeedsRerun {
        failures: u32,
        failed_on: MachineId,
        /// That host stood still when it failed there last
        /// ([`CommandResult::host_stalled`]).
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        stalled: bool,
    },
    /// Failed for good.
    Failed {
        failures: u32,
    },
    /// No final status yet: plan it again on another eligible host.
    NeedsReplan {
        reason: ReplanReason,
    },
    /// Planned `max_replans` times without ever giving a final status.
    Unrunnable {
        planned: u32,
    },
    /// Does not apply to the architecture. Not passed, not failed.
    NotApplicable {
        reason: String,
    },
    /// Skipped itself on every machine that could run it. Not passed, not
    /// failed; without `accepted` the leg cannot pass.
    Skipped {
        reason: String,
        accepted: bool,
    },
}

/// The final word on a command that only ever skipped itself, given by the
/// caller once no other machine can run it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettledSkip {
    pub reason: String,
    /// The server config accepts this skip on this architecture.
    pub accepted: bool,
}

impl CommandVerdict {
    /// Only `ok` and `flaky-ok` count as passed.
    pub fn passed(&self) -> bool {
        matches!(self, CommandVerdict::Ok | CommandVerdict::FlakyOk { .. })
    }
}

/// The state of a job by its ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LedgerOutcome {
    /// Every applicable command passed or is an accepted skip, and at
    /// least one passed.
    Pass,
    /// At least one command failed for good.
    Fail,
    /// Commands still have to be planned or run again. Not a verdict.
    Incomplete,
    /// A command could not be brought to a final status, was skipped
    /// without the config accepting that, or nothing passed at all.
    InfraError,
}

/// The ledger's answer for a job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerVerdict {
    pub outcome: LedgerOutcome,
    /// One entry per planned command.
    pub commands: BTreeMap<String, CommandVerdict>,
    /// Commands to plan again on another eligible host, in plan order.
    pub replan: Vec<String>,
    /// Failed commands to run again, in plan order.
    pub rerun: Vec<String>,
    pub flaky_ok: Vec<String>,
    pub failed: Vec<String>,
    pub unrunnable: Vec<String>,
    pub not_applicable: Vec<String>,
    pub skipped: Vec<String>,
    /// Those of `skipped` that are not accepted.
    pub unexpected_skips: Vec<String>,
    /// Commands to plan again that skipped themselves: where, and why.
    pub skip_reports: BTreeMap<String, Vec<(MachineId, String)>>,
    /// Shards whose reports count for nothing, with the reason.
    pub incomplete_shards: Vec<(TaskId, ShardDefect)>,
}

impl LedgerVerdict {
    /// The job verdict, or `None` while the job is incomplete.
    pub fn verdict(&self) -> Option<Verdict> {
        match self.outcome {
            LedgerOutcome::Pass => Some(Verdict::Pass),
            LedgerOutcome::Fail => Some(Verdict::Fail),
            LedgerOutcome::InfraError => Some(Verdict::InfraError),
            LedgerOutcome::Incomplete => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case")]
pub enum LedgerError {
    /// The earlier "empty argument list, test nothing, PASS" bug.
    #[error("the planned command set is empty: a job that tests nothing has no verdict")]
    EmptyPlan,
    #[error("command {name:?} is planned twice")]
    DuplicatePlanned { name: String },
    /// A shard was given, or reported, a command the job never planned:
    /// planned and reported sets cannot be equal.
    #[error("task {task} holds command {name:?}, which is not in the job's plan")]
    UnplannedCommand { task: TaskId, name: String },
}

#[derive(Default)]
struct Tally {
    /// Runs every shard owes ([`PlannedCommand::repeat`]).
    repeat: u32,
    oks: u32,
    failures: u32,
    /// Those that count at once for a command that is never retried.
    final_failures: u32,
    /// Times a shard was given the command.
    planned: u32,
    /// Attempt, host, and whether the host stood still.
    last_failure: Option<(u32, MachineId, bool)>,
    last_gap: Option<ReplanReason>,
    skips: Vec<(MachineId, String)>,
    /// Results from shards that ran but whose report has a defect. They
    /// prove no pass.
    unproven_oks: u32,
    unproven_failures: u32,
    /// Those of them that ran out of time: the worker ends the shard there,
    /// so they never come with a proper report.
    timeouts: u32,
}

/// Tries of a command that runs out of time each time: one more than the
/// first, because the machine may have stalled. The limit stays the same, so
/// further ones only cost that time again.
const TIMEOUT_TRIES: u32 = 2;

impl Tally {
    /// Tries a command may use up without a final status. One that did give
    /// results, only not in a shard that can be trusted, gets twice as many.
    fn limit(&self, config: &SchedConfig) -> u32 {
        let seen = self.unproven_oks + self.unproven_failures > 0;
        config.max_replans.max(1) * if seen { 2 } else { 1 }
    }
}

/// Computes the state of a job from its ledger (8.4).
///
/// `planned` is the job's planned command set (`runtests --list` at the
/// sha). `shards` are all shard attempts of the job so far, including
/// re-plans and flaky re-runs, in any order.
///
/// A command that is never retried ([`PlannedCommand::no_retry`]) has failed
/// with its first failed attempt, whatever other shards say. A shard whose
/// report counts for nothing is no attempt of it either.
///
/// A command that only skipped itself is always given back in `replan`,
/// with its reports in `skip_reports`; see [`verdict_with_skips`].
pub fn verdict(
    planned: &[PlannedCommand],
    shards: &[ShardReport],
    config: &SchedConfig,
) -> Result<LedgerVerdict, LedgerError> {
    verdict_with_skips(planned, shards, config, &BTreeMap::new())
}

/// [`verdict`] with the skips the caller has settled: commands that skipped
/// themselves and that no further machine can run. A settled skip only
/// counts for a command without any pass or failure.
pub fn verdict_with_skips(
    planned: &[PlannedCommand],
    shards: &[ShardReport],
    config: &SchedConfig,
    settled: &BTreeMap<String, SettledSkip>,
) -> Result<LedgerVerdict, LedgerError> {
    if planned.is_empty() {
        return Err(LedgerError::EmptyPlan);
    }
    let mut tallies: BTreeMap<&str, Tally> = BTreeMap::new();
    for c in planned {
        let tally = Tally {
            repeat: c.repeat,
            ..Tally::default()
        };
        if tallies.insert(c.name.as_str(), tally).is_some() {
            return Err(LedgerError::DuplicatePlanned {
                name: c.name.clone(),
            });
        }
    }
    let mut incomplete_shards = Vec::new();
    for shard in shards {
        let names = shard
            .planned
            .iter()
            .chain(shard.results.iter().map(|r| &r.name));
        if let Some(name) = names
            .into_iter()
            .find(|n| !tallies.contains_key(n.as_str()))
        {
            return Err(LedgerError::UnplannedCommand {
                task: shard.task.clone(),
                name: name.clone(),
            });
        }
        let defect = shard.defect();
        if let Some(d) = &defect {
            incomplete_shards.push((shard.task.clone(), d.clone()));
        }
        let given: BTreeSet<&str> = shard.planned.iter().map(String::as_str).collect();
        for name in given {
            let tally = tallies.get_mut(name).expect("checked above");
            if let Some(defect) = &defect {
                tally.last_gap = Some(ReplanReason::ShardIncomplete);
                // A shard that never ran to its end used up no try of its
                // commands: those have their own bound (8.5).
                if *defect != ShardDefect::NotFinished {
                    tally.planned += 1;
                    for r in shard.results.iter().filter(|r| r.name == name) {
                        match r.status {
                            CommandStatus::Ok => tally.unproven_oks += 1,
                            CommandStatus::Fail | CommandStatus::Timeout => {
                                tally.unproven_failures += 1;
                                tally.timeouts += u32::from(r.timed_out());
                            }
                            CommandStatus::Skip | CommandStatus::NotRun => {}
                        }
                    }
                }
                continue;
            }
            tally.planned += 1;
            let rows: Vec<&CommandResult> =
                shard.results.iter().filter(|r| r.name == name).collect();
            let repeat = tally.repeat;
            let runs: u32 = rows.iter().map(|r| r.runs.max(1)).sum();
            let has = |f: fn(CommandStatus) -> bool| rows.iter().find(|r| f(r.status));
            // The worst of its runs speaks for all of them.
            let worst = has(|s| matches!(s, CommandStatus::Fail | CommandStatus::Timeout))
                .or_else(|| has(|s| s == CommandStatus::NotRun))
                .or_else(|| has(|s| s == CommandStatus::Skip))
                .or_else(|| rows.first());
            let prior: u32 = rows.iter().map(|r| r.prior_failures).sum();
            let gap = match worst {
                None => ReplanReason::Missing,
                // More results than runs were planned.
                Some(_) if rows.len() as u32 > repeat.max(1) => ReplanReason::Ambiguous,
                Some(r) => match r.status {
                    // Fewer runs than planned prove nothing.
                    CommandStatus::Ok if runs < repeat => ReplanReason::Missing,
                    CommandStatus::Ok => {
                        tally.oks += 1;
                        tally.failures += prior;
                        tally.final_failures += prior;
                        continue;
                    }
                    CommandStatus::Fail | CommandStatus::Timeout => {
                        tally.failures += 1 + prior;
                        let own = rows.iter().any(|r| r.failed_itself());
                        tally.final_failures += u32::from(own) + prior;
                        if tally
                            .last_failure
                            .as_ref()
                            .is_none_or(|(a, ..)| r.attempt >= *a)
                        {
                            let stalled = rows.iter().any(|r| r.host_stalled());
                            tally.last_failure = Some((r.attempt, r.ran_host.clone(), stalled));
                        }
                        continue;
                    }
                    CommandStatus::Skip => {
                        let why = r.detail.clone();
                        tally.skips.push((
                            shard.machine.clone(),
                            why.unwrap_or_else(|| "it skipped itself".to_string()),
                        ));
                        ReplanReason::Skipped
                    }
                    CommandStatus::NotRun => ReplanReason::NotRun,
                },
            };
            tally.last_gap = Some(gap);
        }
    }

    let mut out = LedgerVerdict {
        outcome: LedgerOutcome::Pass,
        commands: BTreeMap::new(),
        replan: vec![],
        rerun: vec![],
        flaky_ok: vec![],
        failed: vec![],
        unrunnable: vec![],
        not_applicable: vec![],
        skipped: vec![],
        unexpected_skips: vec![],
        skip_reports: BTreeMap::new(),
        incomplete_shards,
    };
    for c in planned {
        let t = &tallies[c.name.as_str()];
        let failures = t.failures;
        let v = if let Some(reason) = &c.not_applicable {
            CommandVerdict::NotApplicable {
                reason: reason.clone(),
            }
        } else if failures > config.flaky_max_reruns || (c.no_retry && t.final_failures > 0) {
            CommandVerdict::Failed { failures }
        } else if t.oks > 0 && failures + t.timeouts == 0 {
            CommandVerdict::Ok
        } else if t.oks > 0 {
            CommandVerdict::FlakyOk {
                failures: failures + t.timeouts,
            }
        } else if t.timeouts >= TIMEOUT_TRIES && t.unproven_oks == 0 {
            CommandVerdict::Failed {
                failures: failures + t.unproven_failures,
            }
        } else if let Some((_, failed_on, stalled)) = &t.last_failure {
            CommandVerdict::NeedsRerun {
                failures,
                failed_on: failed_on.clone(),
                stalled: *stalled,
            }
        } else if let (Some(s), false) = (settled.get(&c.name), t.skips.is_empty()) {
            CommandVerdict::Skipped {
                reason: s.reason.clone(),
                accepted: s.accepted,
            }
        } else if t.planned - t.skips.len() as u32 >= t.limit(config) {
            // It ran again and again and never passed: that is a failure,
            // not a command nobody could run.
            if t.unproven_failures > 0 && t.unproven_oks == 0 {
                CommandVerdict::Failed {
                    failures: t.unproven_failures,
                }
            } else {
                CommandVerdict::Unrunnable { planned: t.planned }
            }
        } else {
            CommandVerdict::NeedsReplan {
                reason: t.last_gap.unwrap_or(ReplanReason::NeverPlanned),
            }
        };
        let list = match &v {
            CommandVerdict::Ok => None,
            CommandVerdict::FlakyOk { .. } => Some(&mut out.flaky_ok),
            CommandVerdict::NeedsRerun { .. } => Some(&mut out.rerun),
            CommandVerdict::Failed { .. } => Some(&mut out.failed),
            CommandVerdict::NeedsReplan { .. } => Some(&mut out.replan),
            CommandVerdict::Unrunnable { .. } => Some(&mut out.unrunnable),
            CommandVerdict::NotApplicable { .. } => Some(&mut out.not_applicable),
            CommandVerdict::Skipped { accepted, .. } => {
                if !accepted {
                    out.unexpected_skips.push(c.name.clone());
                }
                Some(&mut out.skipped)
            }
        };
        if matches!(v, CommandVerdict::NeedsReplan { .. }) && !t.skips.is_empty() {
            out.skip_reports.insert(c.name.clone(), t.skips.clone());
        }
        if let Some(list) = list {
            list.push(c.name.clone());
        }
        out.commands.insert(c.name.clone(), v);
    }
    out.outcome = if !out.failed.is_empty() {
        LedgerOutcome::Fail
    } else if !out.unrunnable.is_empty() || !out.unexpected_skips.is_empty() {
        LedgerOutcome::InfraError
    } else if !out.replan.is_empty() || !out.rerun.is_empty() {
        LedgerOutcome::Incomplete
    } else if !out.commands.values().any(CommandVerdict::passed) {
        // Nothing ran: that is no PASS, whatever the reasons.
        LedgerOutcome::InfraError
    } else {
        LedgerOutcome::Pass
    };
    // The invariant of 8.4, checked rather than assumed.
    debug_assert!(
        out.outcome != LedgerOutcome::Pass
            || out.commands.values().all(|c| c.passed()
                || matches!(
                    c,
                    CommandVerdict::NotApplicable { .. }
                        | CommandVerdict::Skipped { accepted: true, .. }
                ))
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testkit::cmd;
    use CommandStatus::*;

    fn plan(names: &[&str]) -> Vec<PlannedCommand> {
        names.iter().map(|n| cmd(n)).collect()
    }

    fn res(name: &str, status: CommandStatus, host: &str, attempt: u32) -> CommandResult {
        CommandResult {
            task: "t".into(),
            name: name.to_string(),
            status,
            rc: Some(i32::from(status != Ok)),
            seconds: 1.0,
            ran_host: host.into(),
            accel: None,
            attempt,
            prior_failures: 0,
            detail: None,
            runs: 1,
        }
    }

    /// A proper shard on `host` that was given `names` and reported `results`.
    fn shard(task: &str, host: &str, names: &[&str], results: Vec<CommandResult>) -> ShardReport {
        ShardReport {
            task: task.into(),
            machine: host.into(),
            planned: names.iter().map(|s| s.to_string()).collect(),
            results,
            finished: true,
            final_lines_required: true,
            final_lines_seen: true,
            boots_expected: Some(1),
            boots_seen: Some(1),
        }
    }

    /// A proper shard in which every given command has the same status.
    fn all(task: &str, host: &str, names: &[&str], status: CommandStatus) -> ShardReport {
        shard(
            task,
            host,
            names,
            names.iter().map(|n| res(n, status, host, 1)).collect(),
        )
    }

    fn judge(planned: &[&str], shards: &[ShardReport]) -> LedgerVerdict {
        verdict(&plan(planned), shards, &SchedConfig::default()).unwrap()
    }

    #[test]
    fn empty_command_list_is_not_pass() {
        let cfg = SchedConfig::default();
        assert_eq!(verdict(&[], &[], &cfg), Err(LedgerError::EmptyPlan));
        // Not even with a shard that "ran" nothing and ended with rc 0.
        let nothing = shard("t1", "mac", &[], vec![]);
        assert_eq!(verdict(&[], &[nothing], &cfg), Err(LedgerError::EmptyPlan));
    }

    #[test]
    fn all_ok_is_pass() {
        let v = judge(
            &["a", "b", "c"],
            &[
                all("t1", "mac", &["a", "b"], Ok),
                all("t2", "pi1", &["c"], Ok),
            ],
        );
        assert_eq!(v.outcome, LedgerOutcome::Pass);
        assert_eq!(v.verdict(), Some(Verdict::Pass));
        assert!(v.commands.values().all(|c| *c == CommandVerdict::Ok));
        assert!(v.replan.is_empty() && v.rerun.is_empty() && v.flaky_ok.is_empty());
    }

    #[test]
    fn dropped_shard_command_is_not_pass() {
        // The shard was given a, b, c; it reports only a and c, with clean final lines.
        let dropped = shard(
            "t1",
            "mac",
            &["a", "b", "c"],
            vec![res("a", Ok, "mac", 1), res("c", Ok, "mac", 1)],
        );
        let v = judge(&["a", "b", "c"], &[dropped]);
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        assert_eq!(v.verdict(), None);
        assert_eq!(v.replan, ["b"]);
        assert_eq!(
            v.commands["b"],
            CommandVerdict::NeedsReplan {
                reason: ReplanReason::Missing
            }
        );
        assert_eq!(v.commands["a"], CommandVerdict::Ok);

        // The sharding itself dropped it: no shard was ever given "b".
        let v = judge(&["a", "b", "c"], &[all("t1", "mac", &["a", "c"], Ok)]);
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        assert_eq!(
            v.commands["b"],
            CommandVerdict::NeedsReplan {
                reason: ReplanReason::NeverPlanned
            }
        );

        // No shards at all.
        let v = judge(&["a"], &[]);
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        assert_eq!(v.replan, ["a"]);
    }

    #[test]
    fn single_status_table() {
        // One shard, one command "x" next to an ok command "a".
        let cases: [(Option<CommandStatus>, LedgerOutcome, CommandVerdict); 6] = [
            (Some(Ok), LedgerOutcome::Pass, CommandVerdict::Ok),
            (
                Some(Fail),
                LedgerOutcome::Incomplete,
                CommandVerdict::NeedsRerun {
                    failures: 1,
                    failed_on: "pi1".into(),
                    stalled: false,
                },
            ),
            (
                Some(Timeout),
                LedgerOutcome::Incomplete,
                CommandVerdict::NeedsRerun {
                    failures: 1,
                    failed_on: "pi1".into(),
                    stalled: false,
                },
            ),
            (
                Some(Skip),
                LedgerOutcome::Incomplete,
                CommandVerdict::NeedsReplan {
                    reason: ReplanReason::Skipped,
                },
            ),
            (
                Some(NotRun),
                LedgerOutcome::Incomplete,
                CommandVerdict::NeedsReplan {
                    reason: ReplanReason::NotRun,
                },
            ),
            (
                None,
                LedgerOutcome::Incomplete,
                CommandVerdict::NeedsReplan {
                    reason: ReplanReason::Missing,
                },
            ),
        ];
        for (status, outcome, want) in cases {
            let mut results = vec![res("a", Ok, "pi1", 1)];
            results.extend(status.map(|s| res("x", s, "pi1", 1)));
            let v = judge(&["a", "x"], &[shard("t1", "pi1", &["a", "x"], results)]);
            assert_eq!(v.outcome, outcome, "{status:?}");
            assert_eq!(v.commands["x"], want, "{status:?}");
            assert_eq!(v.commands["x"].passed(), status == Some(Ok));
            assert_eq!(v.commands["a"], CommandVerdict::Ok);
        }
    }

    #[test]
    fn incomplete_shards_prove_nothing() {
        let good = all("t1", "mac", &["a", "b"], Ok);
        let cases: Vec<(&str, ShardReport, ShardDefect)> = vec![
            (
                "infra",
                ShardReport {
                    finished: false,
                    ..good.clone()
                },
                ShardDefect::NotFinished,
            ),
            (
                "no final lines",
                ShardReport {
                    final_lines_seen: false,
                    ..good.clone()
                },
                ShardDefect::FinalLinesMissing,
            ),
            (
                "one boot too many",
                ShardReport {
                    boots_seen: Some(2),
                    ..good.clone()
                },
                ShardDefect::BootCount {
                    expected: 1,
                    seen: Some(2),
                },
            ),
            (
                "no boot count",
                ShardReport {
                    boots_seen: None,
                    ..good.clone()
                },
                ShardDefect::BootCount {
                    expected: 1,
                    seen: None,
                },
            ),
        ];
        for (what, bad, defect) in cases {
            let v = judge(&["a", "b"], std::slice::from_ref(&bad));
            assert_eq!(v.outcome, LedgerOutcome::Incomplete, "{what}");
            assert_eq!(v.replan, ["a", "b"], "{what}");
            assert_eq!(v.incomplete_shards, vec![("t1".into(), defect)], "{what}");
            // Planned again elsewhere and ok there: PASS.
            let again = ShardReport {
                task: "t2".into(),
                ..all("t2", "pi1", &["a", "b"], Ok)
            };
            let v = judge(&["a", "b"], &[bad, again]);
            assert_eq!(v.outcome, LedgerOutcome::Pass, "{what}");
        }
        // Failures in a broken shard are not test failures either (no false FAIL).
        let broken = ShardReport {
            final_lines_seen: false,
            ..all("t1", "mac", &["a", "b"], Fail)
        };
        let v = judge(&["a", "b"], &[broken]);
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        assert!(v.failed.is_empty() && v.rerun.is_empty());
        // Where final lines or boot counts do not apply they are not asked for.
        let host_tests = ShardReport {
            final_lines_required: false,
            final_lines_seen: false,
            boots_expected: None,
            boots_seen: None,
            ..good
        };
        assert_eq!(
            judge(&["a", "b"], &[host_tests]).outcome,
            LedgerOutcome::Pass
        );
    }

    #[test]
    fn exactly_one_final_status_per_command() {
        let twice = shard(
            "t1",
            "mac",
            &["a"],
            vec![res("a", Ok, "mac", 1), res("a", Ok, "mac", 1)],
        );
        let v = judge(&["a"], &[twice]);
        assert_eq!(
            v.commands["a"],
            CommandVerdict::NeedsReplan {
                reason: ReplanReason::Ambiguous
            }
        );
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
    }

    #[test]
    fn unplanned_commands_are_an_error() {
        let cfg = SchedConfig::default();
        // Reported but never planned by the job.
        let extra = shard(
            "t1",
            "mac",
            &["a"],
            vec![res("a", Ok, "mac", 1), res("zz", Ok, "mac", 1)],
        );
        assert_eq!(
            verdict(&plan(&["a"]), &[extra], &cfg),
            Err(LedgerError::UnplannedCommand {
                task: "t1".into(),
                name: "zz".into()
            })
        );
        // Given to a shard but never planned by the job.
        let given = all("t1", "mac", &["a", "zz"], Ok);
        assert!(matches!(
            verdict(&plan(&["a"]), &[given], &cfg),
            Err(LedgerError::UnplannedCommand { .. })
        ));
        assert_eq!(
            verdict(&plan(&["a", "a"]), &[], &cfg),
            Err(LedgerError::DuplicatePlanned { name: "a".into() })
        );
        // Planned by the job, reported by a shard that was not given it: that shard is void.
        let stray = shard(
            "t1",
            "mac",
            &["a"],
            vec![res("a", Ok, "mac", 1), res("b", Ok, "mac", 1)],
        );
        let v = judge(&["a", "b"], &[stray]);
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        assert_eq!(
            v.incomplete_shards[0].1,
            ShardDefect::ReportedUnplanned { name: "b".into() }
        );
    }

    #[test]
    fn one_failed_attempt_of_a_command_that_is_never_retried_is_final() {
        let mut planned = plan(&["race", "other"]);
        planned[0].no_retry = true;
        let judge = |s: &[ShardReport]| verdict(&planned, s, &SchedConfig::default()).unwrap();
        let once = |t: &str, on: &str, s| all(t, on, &["race", "other"], s);
        for bad in [Fail, Timeout] {
            let first = once("t1", "mac", bad);
            let v = judge(std::slice::from_ref(&first));
            assert_eq!(v.commands["race"], CommandVerdict::Failed { failures: 1 });
            assert_eq!(v.rerun, ["other"], "any other one has its re-runs");
            // A pass elsewhere, before or after, does not hide it.
            for shards in [
                [first.clone(), once("t2", "pi1", Ok)],
                [once("t2", "pi1", Ok), first],
            ] {
                let v = judge(&shards);
                assert_eq!((v.failed.len(), v.flaky_ok.len()), (1, 1));
                assert_eq!(v.outcome, LedgerOutcome::Fail);
            }
        }
        // The harness retried it by itself.
        let mut hidden = once("t1", "mac", Ok);
        hidden.results[0].prior_failures = 1;
        assert_eq!(judge(&[hidden]).failed, ["race"]);

        // The machine's faults are no attempts: the machine was lost with a
        // failure already reported, the guest crashed with its QEMU.
        let mut lost = once("t1", "mac", Fail);
        lost.finished = false;
        let v = judge(&[lost.clone()]);
        assert_eq!((v.failed.len(), v.replan.len()), (0, 2));
        assert_eq!(
            judge(&[lost, once("t2", "pi1", Ok)]).outcome,
            LedgerOutcome::Pass
        );
        let mut died = once("t1", "mac", Fail);
        died.results[0].detail = Some(format!("{}: signal 11", fleet_proto::QEMU_DIED));
        let v = judge(&[died]);
        assert_eq!((v.failed.len(), v.rerun.len()), (0, 2));
        let not_run = judge(&[once("t1", "mac", NotRun)]);
        assert_eq!((not_run.failed.len(), not_run.replan.len()), (0, 2));
    }

    #[test]
    fn flaky_rule_table() {
        // Statuses of "x" over successive runs (first run, then re-runs).
        let failed = |n| CommandVerdict::Failed { failures: n };
        let rerun = |n| CommandVerdict::NeedsRerun {
            failures: n,
            failed_on: "pi1".into(),
            stalled: false,
        };
        let cases: Vec<(&[CommandStatus], LedgerOutcome, CommandVerdict)> = vec![
            (&[Ok], LedgerOutcome::Pass, CommandVerdict::Ok),
            (&[Fail], LedgerOutcome::Incomplete, rerun(1)),
            (
                &[Fail, Ok],
                LedgerOutcome::Pass,
                CommandVerdict::FlakyOk { failures: 1 },
            ),
            (&[Fail, Fail], LedgerOutcome::Incomplete, rerun(2)),
            (
                &[Fail, Fail, Ok],
                LedgerOutcome::Pass,
                CommandVerdict::FlakyOk { failures: 2 },
            ),
            (
                &[Timeout, Fail, Ok],
                LedgerOutcome::Pass,
                CommandVerdict::FlakyOk { failures: 2 },
            ),
            // Two re-runs used up: failed for good.
            (&[Fail, Fail, Fail], LedgerOutcome::Fail, failed(3)),
            (&[Fail, Timeout, Timeout], LedgerOutcome::Fail, failed(3)),
            // A pass outside the rule does not rescue it.
            (&[Fail, Fail, Fail, Ok], LedgerOutcome::Fail, failed(3)),
            // A re-run that did not run is not a pass and not a failure.
            (&[Fail, NotRun], LedgerOutcome::Incomplete, rerun(1)),
            (
                &[Fail, Skip, Ok],
                LedgerOutcome::Pass,
                CommandVerdict::FlakyOk { failures: 1 },
            ),
        ];
        for (runs, outcome, want) in cases {
            let shards: Vec<ShardReport> = runs
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    shard(
                        &format!("t{i}"),
                        "pi1",
                        &["x"],
                        vec![res("x", *s, "pi1", i as u32 + 1)],
                    )
                })
                .collect();
            let v = judge(&["x"], &shards);
            assert_eq!(v.outcome, outcome, "{runs:?}");
            assert_eq!(v.commands["x"], want, "{runs:?}");
            // The order the shards are given in does not matter.
            let reversed: Vec<ShardReport> = shards.iter().rev().cloned().collect();
            assert_eq!(
                judge(&["x"], &reversed).commands["x"],
                want,
                "{runs:?} reversed"
            );
        }
    }

    #[test]
    fn flaky_ok_passes_the_batch_and_is_listed() {
        let first = shard(
            "t1",
            "pi1",
            &["a", "x"],
            vec![res("a", Ok, "pi1", 1), res("x", Fail, "pi1", 1)],
        );
        let again = shard("t2", "pi2", &["x"], vec![res("x", Ok, "pi2", 2)]);
        let v = judge(&["a", "x"], std::slice::from_ref(&first));
        assert_eq!(
            (v.outcome, v.rerun.clone()),
            (LedgerOutcome::Incomplete, vec!["x".to_string()])
        );
        let v = judge(&["a", "x"], &[first, again]);
        assert_eq!(v.outcome, LedgerOutcome::Pass);
        assert_eq!(v.flaky_ok, ["x"]);
    }

    #[test]
    fn rerun_names_the_host_of_the_latest_failure() {
        let s1 = shard("t1", "pi1", &["x"], vec![res("x", Fail, "pi1", 1)]);
        let s2 = shard("t2", "pi2", &["x"], vec![res("x", Fail, "pi2", 2)]);
        for shards in [[s1.clone(), s2.clone()], [s2, s1]] {
            let v = judge(&["x"], &shards);
            assert_eq!(
                v.commands["x"],
                CommandVerdict::NeedsRerun {
                    failures: 2,
                    failed_on: "pi2".into(),
                    stalled: false,
                }
            );
        }
    }

    #[test]
    fn a_stalled_host_is_named_and_its_failure_counts() {
        let stall = |status, attempt| {
            let mut r = res("x", status, "pi1", attempt);
            r.detail = Some("host stall: the disk completed nothing for 20 s".into());
            shard(&format!("t{attempt}"), "pi1", &["x"], vec![r])
        };
        let v = judge(&["x"], &[stall(Fail, 1)]);
        assert_eq!(
            v.commands["x"],
            CommandVerdict::NeedsRerun {
                failures: 1,
                failed_on: "pi1".into(),
                stalled: true,
            }
        );
        // It is no way to a pass: the tries are as many as ever.
        let all: Vec<_> = (1..=3).map(|i| stall(Fail, i)).collect();
        assert_eq!(judge(&["x"], &all).outcome, LedgerOutcome::Fail);
        let mut never = plan(&["x"]);
        never[0].no_retry = true;
        let v = verdict(&never, &[stall(Fail, 1)], &SchedConfig::default()).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::Fail);
    }

    #[test]
    fn one_failure_fails_the_job_whatever_else_is_pending() {
        let bad: Vec<ShardReport> = (1..=3)
            .map(|i| {
                shard(
                    &format!("f{i}"),
                    "mac",
                    &["x"],
                    vec![res("x", Fail, "mac", i)],
                )
            })
            .collect();
        let v = judge(&["x", "y", "z"], &bad);
        assert_eq!(v.outcome, LedgerOutcome::Fail);
        assert_eq!(v.verdict(), Some(Verdict::Fail));
        assert_eq!(v.failed, ["x"]);
        assert_eq!(v.replan, ["y", "z"]);
    }

    #[test]
    fn replans_are_bounded_and_end_as_infra_error() {
        let gap = |i: u32| {
            shard(
                &format!("t{i}"),
                "pi1",
                &["x"],
                vec![res("x", NotRun, "pi1", i)],
            )
        };
        let v = judge(&["x"], &[gap(1), gap(2)]);
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        let v = judge(&["x"], &[gap(1), gap(2), gap(3)]);
        assert_eq!(v.outcome, LedgerOutcome::InfraError);
        assert_eq!(v.verdict(), Some(Verdict::InfraError));
        assert_eq!(v.commands["x"], CommandVerdict::Unrunnable { planned: 3 });
        // A final status on the third try still counts.
        let ok = shard("t3", "mac", &["x"], vec![res("x", Ok, "mac", 3)]);
        assert_eq!(
            judge(&["x"], &[gap(1), gap(2), ok]).outcome,
            LedgerOutcome::Pass
        );
    }

    #[test]
    fn pass_needs_every_planned_command_passed() {
        // Exhaustive over three commands and five states each: PASS exactly
        // when every command is ok.
        let states = [Some(Ok), Some(Fail), Some(Skip), Some(NotRun), None];
        let names = ["a", "b", "c"];
        for sa in states {
            for sb in states {
                for sc in states {
                    let picked = [sa, sb, sc];
                    let results: Vec<CommandResult> = names
                        .iter()
                        .zip(picked)
                        .filter_map(|(n, s)| s.map(|s| res(n, s, "mac", 1)))
                        .collect();
                    let v = judge(&names, &[shard("t1", "mac", &names, results)]);
                    let all_ok = picked.iter().all(|s| *s == Some(Ok));
                    assert_eq!(v.outcome == LedgerOutcome::Pass, all_ok, "{picked:?}");
                }
            }
        }
    }

    fn skipped(name: &str, host: &str, why: &str) -> CommandResult {
        CommandResult {
            rc: Some(0),
            detail: Some(why.into()),
            runs: 1,
            ..res(name, Skip, host, 1)
        }
    }

    fn settle(names: &[(&str, bool)]) -> BTreeMap<String, SettledSkip> {
        names
            .iter()
            .map(|(n, accepted)| {
                let s = SettledSkip {
                    reason: "x86_64 only".into(),
                    accepted: *accepted,
                };
                (n.to_string(), s)
            })
            .collect()
    }

    #[test]
    fn a_command_of_the_other_arch_is_neither_passed_nor_failed() {
        let cfg = SchedConfig::default();
        let mut p = plan(&["a", "b"]);
        p[1].not_applicable = Some("x86_64 only".into());
        let v = verdict(&p, &[all("t1", "mac", &["a"], Ok)], &cfg).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::Pass);
        assert_eq!(v.not_applicable, ["b"]);
        assert!(!v.commands["b"].passed() && v.replan.is_empty() && v.failed.is_empty());
        // Nothing but such commands: nothing was tested, so no PASS.
        p[0].not_applicable = Some("x86_64 only".into());
        let v = verdict(&p, &[], &cfg).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::InfraError);
    }

    #[test]
    fn a_skip_is_planned_again_until_it_is_settled() {
        let cfg = SchedConfig::default();
        let p = plan(&["a", "x"]);
        let on = |t: &str, m: &str| {
            shard(
                t,
                m,
                &["a", "x"],
                vec![res("a", Ok, m, 1), skipped("x", m, "no GPU")],
            )
        };
        // However often it is skipped, it is the caller who settles it.
        let four = [
            on("t1", "m1"),
            on("t2", "m2"),
            on("t3", "m3"),
            on("t4", "m4"),
        ];
        let v = verdict(&p, &four, &cfg).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::Incomplete);
        assert_eq!(v.replan, ["x"]);
        assert_eq!(v.skip_reports["x"].len(), 4);
        assert_eq!(v.skip_reports["x"][0], ("m1".into(), "no GPU".to_string()));

        let v = verdict_with_skips(&p, &four, &cfg, &settle(&[("x", true)])).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::Pass);
        assert_eq!((v.skipped.len(), v.unexpected_skips.len()), (1, 0));
        assert!(!v.commands["x"].passed());
        let v = verdict_with_skips(&p, &four, &cfg, &settle(&[("x", false)])).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::InfraError);
        assert_eq!(v.unexpected_skips, ["x"]);

        // A pass or a failure elsewhere outweighs any settled skip.
        for (status, outcome) in [(Ok, LedgerOutcome::Pass), (Fail, LedgerOutcome::Incomplete)] {
            let shards = [
                on("t1", "m1"),
                shard("t2", "m2", &["x"], vec![res("x", status, "m2", 2)]),
            ];
            let v = verdict_with_skips(&p, &shards, &cfg, &settle(&[("x", false)])).unwrap();
            assert_eq!(v.outcome, outcome, "{status:?}");
            assert!(v.skipped.is_empty());
        }
        // Only accepted skips and nothing passed: no PASS.
        let only = shard("t1", "m1", &["x"], vec![skipped("x", "m1", "no GPU")]);
        let v = verdict_with_skips(&p[1..], &[only], &cfg, &settle(&[("x", true)])).unwrap();
        assert_eq!(v.outcome, LedgerOutcome::InfraError);
    }

    #[test]
    fn a_command_that_runs_out_of_time_gets_one_more_try() {
        // "a" had passed when the worker stopped the shard at "x"; "z" was
        // still to come.
        let stopped = |t: &str, host: &str| ShardReport {
            final_lines_seen: false,
            boots_seen: None,
            ..shard(
                t,
                host,
                &["a", "x", "z"],
                vec![res("a", Ok, host, 1), res("x", Timeout, host, 1)],
            )
        };
        let names = ["a", "x", "z"];
        let v = judge(&names, &[stopped("t1", "m1")]);
        assert_eq!(v.replan, names, "the machine may have stalled");
        let v = judge(&names, &[stopped("t1", "m1"), stopped("t2", "m2")]);
        assert_eq!(v.commands["x"], CommandVerdict::Failed { failures: 2 });
        assert_eq!(v.replan, ["a", "z"], "no fault of theirs");

        // It passed on the second try, on whichever machine: that is told.
        let v = judge(&names, &[stopped("t1", "m1"), all("t2", "m2", &names, Ok)]);
        assert_eq!(v.outcome, LedgerOutcome::Pass);
        assert_eq!(v.commands["x"], CommandVerdict::FlakyOk { failures: 1 });
        assert_eq!(v.flaky_ok, ["x"]);

        // A crash of its QEMU is not its time limit.
        let mut died = stopped("t1", "m1");
        died.results[1].detail = Some(format!("{}: signal 11", fleet_proto::QEMU_DIED));
        let v = judge(&names, &[died.clone(), died]);
        assert_eq!(v.replan, names);
    }

    #[test]
    fn a_shard_that_did_not_run_uses_up_no_try() {
        let refused = |t: &str| ShardReport {
            finished: false,
            final_lines_seen: false,
            boots_seen: None,
            results: vec![],
            ..all(t, "m1", &["x"], Ok)
        };
        let cut = |t: &str, s: CommandStatus| ShardReport {
            final_lines_seen: false,
            ..all(t, "m2", &["x"], s)
        };
        // Refused however often: still to be planned. How often a shard may
        // be refused is bounded elsewhere.
        let many: Vec<ShardReport> = (0..8).map(|i| refused(&format!("t{i}"))).collect();
        assert_eq!(judge(&["x"], &many).replan, ["x"]);
        // Two refusals and one result that is not proven, as recorded once.
        let mut three = vec![refused("t1"), refused("t2"), cut("t3", Fail)];
        assert_eq!(judge(&["x"], &three).replan, ["x"]);
        three.push(all("t4", "m1", &["x"], Ok));
        assert_eq!(judge(&["x"], &three).outcome, LedgerOutcome::Pass);

        // Results in every try, none of them proven.
        let tries = |n: usize, s| -> Vec<ShardReport> {
            (0..n).map(|i| cut(&format!("t{i}"), s)).collect()
        };
        assert_eq!(judge(&["x"], &tries(5, Fail)).replan, ["x"]);
        let v = judge(&["x"], &tries(6, Fail));
        assert_eq!(v.commands["x"], CommandVerdict::Failed { failures: 6 });
        // A pass that is never proven is no pass.
        let v = judge(&["x"], &tries(6, Ok));
        assert_eq!(v.outcome, LedgerOutcome::InfraError);
    }

    #[test]
    fn a_repeated_command_passes_only_if_every_run_did() {
        let mut p = plan(&["x"]);
        p[0].repeat = 3;
        let of = |rows: Vec<CommandResult>| {
            verdict(
                &p,
                &[shard("t1", "m1", &["x"], rows)],
                &SchedConfig::default(),
            )
            .unwrap()
            .commands["x"]
                .clone()
        };
        let row = |status, runs| CommandResult {
            runs,
            ..res("x", status, "m1", 1)
        };
        let again = |reason| CommandVerdict::NeedsReplan { reason };
        // One row for all runs, or one row each.
        assert_eq!(of(vec![row(Ok, 3)]), CommandVerdict::Ok);
        assert_eq!(of(vec![row(Ok, 1); 3]), CommandVerdict::Ok);
        assert_eq!(of(vec![row(Ok, 2)]), again(ReplanReason::Missing));
        assert_eq!(of(vec![row(Ok, 1); 2]), again(ReplanReason::Missing));
        assert_eq!(
            of(vec![row(Ok, 1), row(NotRun, 1), row(Ok, 1)]),
            again(ReplanReason::NotRun)
        );
        // One bad run is one failed try, whatever the others did.
        for rows in [
            vec![row(Fail, 3)],
            vec![row(Ok, 1), row(Fail, 1), row(Timeout, 1)],
        ] {
            assert!(matches!(
                of(rows),
                CommandVerdict::NeedsRerun { failures: 1, .. }
            ));
        }
        // More results than planned runs contradict the plan.
        assert_eq!(of(vec![row(Ok, 1); 4]), again(ReplanReason::Ambiguous));
    }

    #[test]
    fn failures_the_harness_retried_away_are_failed_tries() {
        let ok_after = |t: &str, n: u32| {
            let mut r = res("x", Ok, "m1", 1);
            r.prior_failures = n;
            shard(t, "m1", &["x"], vec![r])
        };
        let v = judge(&["x"], &[ok_after("t1", 1)]);
        assert_eq!(v.commands["x"], CommandVerdict::FlakyOk { failures: 1 });
        assert_eq!(v.flaky_ok, ["x"]);
        // More failures than the flaky rule allows: failed, pass or not.
        let v = judge(&["x"], &[ok_after("t1", 3)]);
        assert_eq!(v.commands["x"], CommandVerdict::Failed { failures: 3 });
        assert_eq!(v.outcome, LedgerOutcome::Fail);
    }

    #[test]
    fn report_from_task_result() {
        use fleet_proto::Arch;
        let mut q = crate::testkit::shard("t9", Arch::Aarch64, &["a", "b"]);
        q.spec.commands[1].boot_group = "other".into();
        let mut r = TaskResult {
            task: "t9".into(),
            machine: "pi1".into(),
            outcome: TaskOutcome::Completed,
            rc: Some(0),
            started: 0,
            finished: 10,
            commands: vec![res("a", Ok, "pi1", 1), res("b", Ok, "pi1", 1)],
            final_lines_seen: true,
            boots_seen: Some(2),
            planned: Vec::new(),
            key: None,
            key_inputs: Vec::new(),
            artifact: None,
            how: None,
            copy_failed: None,
            failed_checks: vec![],
            perf: None,
        };
        let rep = ShardReport::from_task(&q.spec, &r);
        assert_eq!(rep.boots_expected, Some(2));
        assert_eq!(rep.defect(), None);
        assert_eq!(judge(&["a", "b"], &[rep]).outcome, LedgerOutcome::Pass);

        r.outcome = TaskOutcome::Infra {
            cause: fleet_proto::InfraCause::LostSsh,
            detail: String::new(),
        };
        let rep = ShardReport::from_task(&q.spec, &r);
        assert_eq!(rep.defect(), Some(ShardDefect::NotFinished));
        let lost = ShardReport::lost(&q.spec, &"pi1".into());
        assert_eq!(judge(&["a", "b"], &[lost]).replan, ["a", "b"]);

        let mut own = q.spec.clone();
        own.commands.iter_mut().for_each(|c| c.self_boots = true);
        assert_eq!(expected_boots(&own.commands), None);
    }
}
