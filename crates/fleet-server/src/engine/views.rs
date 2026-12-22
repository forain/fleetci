//! The API views of jobs: detail, ledger and result.

use super::types::{task_order, JobRec, Leg, LegState};
use super::EngineError;
use crate::hub::Core;
use fleet_proto::{
    JobDetail, JobId, JobResult, JobState, LedgerAttempt, LedgerRow, LedgerSummary, LegView,
    LogInfo, TaskId, TaskKind, TaskState,
};
use fleet_sched::ledger::{CommandVerdict, ShardReport};
use std::collections::BTreeMap;

fn leg_view(rec: &JobRec, l: &Leg) -> LegView {
    LegView {
        leg: l.leg.clone(),
        arch: l.arch,
        state: rec.leg_shown(l).to_string(),
        key: l.key.clone(),
        build_only: l.build_only,
        ledger: l.summary,
        verdict: l.verdict,
        note: l.note.clone(),
        on_base: l.on_base.clone(),
        taken_over: Core::taken_over(rec, l),
    }
}

fn legs_of(rec: &JobRec) -> (Vec<LegView>, LedgerSummary) {
    let legs: Vec<LegView> = rec.legs.values().map(|l| leg_view(rec, l)).collect();
    let mut total = LedgerSummary::default();
    for l in &legs {
        total.add(&l.ledger);
    }
    (legs, total)
}

fn perf_of(rec: &JobRec) -> Option<fleet_proto::PerfReport> {
    let mut legs = rec.legs.values();
    legs.find_map(|l| l.perf.as_ref()?.report.clone())
}

impl Core {
    pub async fn job_detail(&self, id: &JobId) -> Result<JobDetail, EngineError> {
        let rec = self.job_rec(id).await?;
        let (legs, ledger) = legs_of(&rec);
        let mut tasks: Vec<_> = rec.tasks.values().collect();
        tasks.sort_by_key(|t| task_order(t.id()));
        let timing = match rec.job.state {
            JobState::Finished | JobState::Cancelled => Default::default(),
            _ => {
                let done = self.commands_done(&rec.job).await?;
                self.job_timing(&rec, &done).await
            }
        };
        let secs = |s: f64| s.round() as i64;
        let mut waits = self.waits_of(&rec).await;
        // A leg nothing online can run says so where its note would be.
        let mut legs = legs;
        for s in self.stuck_tasks().await {
            if &s.job != id {
                continue;
            }
            if let Some(l) = legs.iter_mut().find(|l| l.leg == s.leg) {
                l.note.get_or_insert(s.why);
            }
        }
        Ok(JobDetail {
            waits: self.job_waits(&rec).await,
            remaining_s: timing.remaining_s.map(secs),
            late: timing.late,
            legs,
            ledger,
            tasks: tasks
                .into_iter()
                .map(|t| {
                    let mut v = t.view();
                    v.waits = waits.remove(t.id()).unwrap_or_default();
                    if let Some(x) = timing.tasks.get(t.id()) {
                        v.estimate_s = x.estimate_s.map(secs);
                        v.remaining_s = x.remaining_s.map(secs);
                        v.late = x.late;
                        v.commands_done = x.commands_done;
                    }
                    v
                })
                .collect(),
            lanes: rec.meta.lanes.clone(),
            compare_of: rec.meta.compare_of.clone(),
            retry_of: rec.meta.retry_of.clone(),
            only_commands: rec.meta.only.values().flatten().cloned().collect(),
            age_s: self.now() - rec.job.created,
            // The boots are in the result.
            perf: perf_of(&rec).map(|r| fleet_proto::PerfReport {
                boots: Vec::new(),
                ..r
            }),
            job: rec.job,
        })
    }

    /// The per-command table: every planned command of every leg with all
    /// its reported runs and the ledger's word on it.
    pub async fn job_ledger(&self, id: &JobId) -> Result<Vec<LedgerRow>, EngineError> {
        let rec = self.job_rec(id).await?;
        self.ledger_rows(&rec).await
    }

    async fn ledger_rows(&self, rec: &JobRec) -> Result<Vec<LedgerRow>, EngineError> {
        let stored = self.db.commands_of_job(&rec.job.id).await?;
        let mut out = Vec::new();
        for leg in rec.legs.values() {
            if let Some((job, old)) = &leg.same_as {
                let from = self.job_rec(job).await?;
                let all = Box::pin(self.ledger_rows(&from)).await?;
                out.extend(all.into_iter().filter(|r| &r.leg == old).map(|mut r| {
                    r.leg = leg.leg.clone();
                    if matches!(r.verdict.as_str(), "ok" | "flaky-ok") {
                        r.taken_from.get_or_insert_with(|| job.clone());
                    }
                    r
                }));
                continue;
            }
            let mut shards: Vec<_> = rec
                .tasks
                .values()
                .filter(|t| t.spec.kind == TaskKind::TestShard && t.meta.leg == leg.leg)
                .collect();
            shards.sort_by_key(|t| task_order(t.id()));
            let reports: Vec<ShardReport> = shards
                .iter()
                .filter(|t| t.state == TaskState::Done)
                .filter_map(|t| {
                    t.result
                        .as_ref()
                        .map(|r| ShardReport::from_task(&t.spec, r))
                })
                .collect();
            let verdicts = fleet_sched::verdict_with_skips(
                &leg.planned,
                &reports,
                &self.cfg.admission,
                &leg.skipped,
            )
            .map(|v| v.commands)
            .unwrap_or_default();
            // Results taken over have their log where they were made.
            let log_of = |t: &TaskId| {
                let from = rec.tasks.get(t).and_then(|t| t.meta.taken_from.clone());
                from.unwrap_or_else(|| t.clone())
            };
            let log_url = |t: &TaskId| {
                let job = t.as_str().split(".t").next().unwrap_or_default();
                format!("/api/v1/jobs/{job}/logs/{t}")
            };
            // Stored rows cover running shards too; finished ones are the same rows.
            let mut by_cmd: BTreeMap<&str, Vec<LedgerAttempt>> = BTreeMap::new();
            for row in &stored {
                if !shards.iter().any(|t| t.id() == &row.task) {
                    continue;
                }
                by_cmd
                    .entry(row.result.name.as_str())
                    .or_default()
                    .push(LedgerAttempt {
                        task: log_of(&row.task),
                        host: (!row.result.ran_host.as_str().is_empty())
                            .then(|| row.result.ran_host.clone()),
                        status: row.result.status,
                        rc: row.result.rc,
                        seconds: row.result.seconds,
                        log: log_url(&log_of(&row.task)),
                        prior_failures: row.result.prior_failures,
                        detail: row.result.detail.clone(),
                        runs: row.result.runs,
                    });
            }
            for c in &leg.planned {
                let mut why = None;
                let verdict = match verdicts.get(&c.name) {
                    Some(CommandVerdict::NotApplicable { reason }) => {
                        why = Some(reason.clone());
                        "not-applicable"
                    }
                    Some(CommandVerdict::Skipped { reason, accepted }) => {
                        why = Some(reason.clone());
                        if *accepted {
                            "skipped"
                        } else {
                            "unexpected-skip"
                        }
                    }
                    Some(CommandVerdict::Ok) => "ok",
                    Some(CommandVerdict::FlakyOk { .. }) => "flaky-ok",
                    Some(CommandVerdict::Failed { .. }) => "failed",
                    Some(CommandVerdict::Unrunnable { .. }) => "unrunnable",
                    _ => "pending",
                };
                let took =
                    |t: &&&super::types::TaskRow| t.spec.commands.iter().any(|x| x.name == c.name);
                let taken_from = shards.iter().filter(|t| t.meta.taken_from.is_some());
                let taken_from = taken_from
                    .filter(took)
                    .find_map(|t| t.meta.taken_from.as_ref())
                    .map(super::same::job_of);
                if let (None, "pending", Some(j)) = (&why, verdict, leg.awaits.get(&c.name)) {
                    why = Some(format!("waits for the result in {j}"));
                }
                out.push(LedgerRow {
                    taken_from,
                    leg: leg.leg.clone(),
                    arch: leg.arch,
                    command: c.name.clone(),
                    suite: c.suite.clone(),
                    verdict: verdict.to_string(),
                    attempts: by_cmd.remove(c.name.as_str()).unwrap_or_default(),
                    reason: why,
                });
            }
            // A failed build or check is shown as one row, so that "bad" is never empty
            // on a FAIL.
            for f in leg
                .failed
                .iter()
                .filter(|f| f.starts_with("build:") || f.starts_with("check:"))
            {
                let kind = if f.starts_with("check:") {
                    TaskKind::Check
                } else {
                    TaskKind::Build
                };
                out.push(LedgerRow {
                    taken_from: None,
                    leg: leg.leg.clone(),
                    arch: leg.arch,
                    command: f.clone(),
                    suite: String::new(),
                    verdict: "failed".to_string(),
                    attempts: rec
                        .tasks
                        .values()
                        .filter(|t| {
                            t.spec.kind == kind
                                && t.state == TaskState::Done
                                && t.result
                                    .as_ref()
                                    .is_some_and(|r| r.rc.is_some_and(|rc| rc != 0))
                        })
                        .map(|t| LedgerAttempt {
                            task: t.id().clone(),
                            host: t.machine.clone(),
                            status: fleet_proto::CommandStatus::Fail,
                            rc: t.result.as_ref().and_then(|r| r.rc),
                            seconds: t
                                .result
                                .as_ref()
                                .map_or(0.0, |r| (r.finished - r.started) as f64),
                            log: format!("/api/v1/jobs/{}/logs/{}", rec.job.id, t.id()),
                            prior_failures: 0,
                            detail: None,
                            runs: 1,
                        })
                        .collect(),
                    reason: None,
                });
            }
        }
        Ok(out)
    }

    /// The ledger verdict with the bad and the flaky-ok commands.
    pub async fn job_result(&self, id: &JobId) -> Result<JobResult, EngineError> {
        let rec = self.job_rec(id).await?;
        let commands = self.ledger_rows(&rec).await?;
        let (legs, ledger) = legs_of(&rec);
        // While a leg still runs, "failed" is only what the ledger already
        // calls final.
        let _ = LegState::Done;
        let with = |verdicts: &[&str]| -> Vec<LedgerRow> {
            commands
                .iter()
                .filter(|c| verdicts.contains(&c.verdict.as_str()))
                .cloned()
                .collect()
        };
        Ok(JobResult {
            verdict: rec.job.verdict,
            legs,
            ledger,
            bad: with(&["failed", "unrunnable", "unexpected-skip"]),
            flaky_ok: with(&["flaky-ok"]),
            skipped: with(&["skipped"]),
            not_applicable: with(&["not-applicable"]),
            commands,
            perf: perf_of(&rec),
            job: rec.job,
        })
    }

    /// The logs of a job's tasks, in task order.
    pub async fn job_logs(&self, id: &JobId) -> Result<Vec<LogInfo>, EngineError> {
        let rec = self.job_rec(id).await?;
        let mut tasks: Vec<_> = rec.tasks.values().collect();
        tasks.sort_by_key(|t| task_order(t.id()));
        let mut out = Vec::new();
        for t in tasks {
            let row = self.db.log_row(t.id()).await?;
            out.push(LogInfo {
                task: t.id().clone(),
                kind: t.spec.kind,
                machine: t.machine.clone(),
                bytes: row.as_ref().map_or(0, |r| r.bytes),
                lines: row.as_ref().map_or(0, |r| r.lines),
                closed: row
                    .as_ref()
                    .map_or(!t.is_open(), |r| r.closed || !t.is_open()),
            });
        }
        Ok(out)
    }
}
