//! The job verdict from the command ledger (design 8.4, with 8.6).
//!
//! The verdict is computed from the planned command set and the per-command
//! results only, never from a log's last line:
//! - PASS needs every planned command to be `ok`, or `ok` on a re-run within
//!   the flaky rule;
//! - a command that is missing, `not-run` or `skip` is planned again
//!   elsewhere and is never counted as passed;
//! - a shard that did not finish properly (no final lines, wrong boot count,
//!   infra failure) proves nothing: all its commands are planned again;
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
    /// More than one result for it in one shard.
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
    /// planned == reported and every command passed.
    Pass,
    /// At least one command failed for good.
    Fail,
    /// Commands still have to be planned or run again. Not a verdict.
    Incomplete,
    /// A command could not be brought to a final status: infra error.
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
    oks: u32,
    failures: u32,
    /// Times a shard was given the command.
    planned: u32,
    last_failure: Option<(u32, MachineId)>,
    last_gap: Option<ReplanReason>,
}

/// Computes the state of a job from its ledger (8.4).
///
/// `planned` is the job's planned command set (`runtests --list` at the
/// sha). `shards` are all shard attempts of the job so far, including
/// re-plans and flaky re-runs, in any order.
pub fn verdict(
    planned: &[PlannedCommand],
    shards: &[ShardReport],
    config: &SchedConfig,
) -> Result<LedgerVerdict, LedgerError> {
    if planned.is_empty() {
        return Err(LedgerError::EmptyPlan);
    }
    let mut tallies: BTreeMap<&str, Tally> = BTreeMap::new();
    for c in planned {
        if tallies.insert(c.name.as_str(), Tally::default()).is_some() {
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
            tally.planned += 1;
            if defect.is_some() {
                tally.last_gap = Some(ReplanReason::ShardIncomplete);
                continue;
            }
            let mut results = shard.results.iter().filter(|r| r.name == name);
            let gap = match (results.next(), results.next()) {
                (None, _) => ReplanReason::Missing,
                (Some(_), Some(_)) => ReplanReason::Ambiguous,
                (Some(r), None) => match r.status {
                    CommandStatus::Ok => {
                        tally.oks += 1;
                        continue;
                    }
                    CommandStatus::Fail | CommandStatus::Timeout => {
                        tally.failures += 1;
                        if tally
                            .last_failure
                            .as_ref()
                            .is_none_or(|(a, _)| r.attempt >= *a)
                        {
                            tally.last_failure = Some((r.attempt, r.ran_host.clone()));
                        }
                        continue;
                    }
                    CommandStatus::Skip => ReplanReason::Skipped,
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
        incomplete_shards,
    };
    for c in planned {
        let t = &tallies[c.name.as_str()];
        let failures = t.failures;
        let v = if failures > config.flaky_max_reruns {
            CommandVerdict::Failed { failures }
        } else if t.oks > 0 && failures == 0 {
            CommandVerdict::Ok
        } else if t.oks > 0 {
            CommandVerdict::FlakyOk { failures }
        } else if let Some((_, failed_on)) = &t.last_failure {
            CommandVerdict::NeedsRerun {
                failures,
                failed_on: failed_on.clone(),
            }
        } else if t.planned >= config.max_replans.max(1) {
            CommandVerdict::Unrunnable { planned: t.planned }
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
        };
        if let Some(list) = list {
            list.push(c.name.clone());
        }
        out.commands.insert(c.name.clone(), v);
    }
    out.outcome = if !out.failed.is_empty() {
        LedgerOutcome::Fail
    } else if !out.unrunnable.is_empty() {
        LedgerOutcome::InfraError
    } else if !out.replan.is_empty() || !out.rerun.is_empty() {
        LedgerOutcome::Incomplete
    } else {
        LedgerOutcome::Pass
    };
    // The invariant of 8.4, checked rather than assumed.
    debug_assert!(
        out.outcome != LedgerOutcome::Pass || out.commands.values().all(CommandVerdict::passed)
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
                },
            ),
            (
                Some(Timeout),
                LedgerOutcome::Incomplete,
                CommandVerdict::NeedsRerun {
                    failures: 1,
                    failed_on: "pi1".into(),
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
    fn flaky_rule_table() {
        // Statuses of "x" over successive runs (first run, then re-runs).
        let failed = |n| CommandVerdict::Failed { failures: n };
        let rerun = |n| CommandVerdict::NeedsRerun {
            failures: n,
            failed_on: "pi1".into(),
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
                    failed_on: "pi2".into()
                }
            );
        }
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
