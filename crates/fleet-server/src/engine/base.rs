//! Is it the lane, or does main fail as well?
//!
//! Before a leg of a queue batch ends as FAIL, exactly the commands that
//! failed are run on the batch's base, on the machines they failed on, up to
//! three times each: one job per machine ([`JobMeta::base_of`]). The leg
//! waits in [`LegState::BaseCheck`]. Then, per command:
//!
//! - it fails on the base on every one of those machines: it *also fails on
//!   main*, and no lane is to blame;
//! - it passed there once: the failure is the batch's own;
//! - no answer within `queue.base_check_timeout_s`, or none at all: as if it
//!   had passed there. A machine problem never excuses a lane.
//!
//! A leg all of whose failures main has too passes if each of the commands
//! has also passed for every lane of the batch on another machine, as the very
//! same test ([`super::same::TestFiles`]) (or, with
//! `queue.merge_base_broken`, without that). Else it fails, and the queue
//! holds the lanes without a strike. Either way the leg names every such
//! command with machines and tries.

use super::store::JobFilter;
use super::types::{JobMeta, JobRec, Leg, LegState};
use super::Engine;
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    BaseFinding, BaseOutcome, CommandResult, CommandStatus, HostTries, JobId, JobKind, MachineId,
    MachineState, PriorityClass, Sha, TaskId, TaskKind, TaskState, Ts, Verdict,
};
use fleet_sched::ShardReport;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

/// Before other batches: a stage of the queue waits for the answer.
const BASE_PRIORITY: i32 = 10;
/// A re-run waits this long for the machine chosen for it, which was free.
const RERUN_PIN_S: i64 = 60;
/// Jobs of a lane that are searched for a pass on another machine.
const EVIDENCE_JOBS: u32 = 20;

/// A leg's question to its base, while it is open and for the record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BaseCheck {
    pub base: Sha,
    pub started: Ts,
    /// Per machine the jobs that answer for it: new ones, and earlier ones
    /// that saw a command fail on the same base.
    pub jobs: BTreeMap<MachineId, BTreeSet<JobId>>,
    /// The leg's note so far.
    #[serde(default)]
    pub note: Option<String>,
    /// Why the leg could not pass even without its failures.
    #[serde(default)]
    pub rest: Option<String>,
    #[serde(default)]
    pub timed_out: bool,
}

/// The rows of a leg's shards that can be trusted (design 8.4).
pub(super) fn rows(rec: &JobRec, leg: &Leg) -> Vec<CommandResult> {
    let planned: BTreeSet<&str> = leg.planned.iter().map(|c| c.name.as_str()).collect();
    rec.tasks
        .values()
        .filter(|t| {
            t.spec.kind == TaskKind::TestShard
                && t.meta.leg == leg.leg
                && t.state == TaskState::Done
        })
        .filter_map(|t| Some(ShardReport::from_task(&t.spec, t.result.as_ref()?)))
        .flat_map(|mut r| {
            r.results.retain(|c| planned.contains(c.name.as_str()));
            if r.defect().is_some() {
                r.results.clear();
            }
            r.results
        })
        .collect()
}

/// Tries of `command` per machine.
fn tries(rows: &[CommandResult], command: &str) -> Vec<HostTries> {
    let mut out: BTreeMap<&MachineId, HostTries> = BTreeMap::new();
    for r in rows.iter().filter(|r| r.name == command) {
        let failed = match r.status {
            CommandStatus::Fail | CommandStatus::Timeout => 1,
            CommandStatus::Ok => 0,
            CommandStatus::Skip | CommandStatus::NotRun => continue,
        };
        let e = out.entry(&r.ran_host).or_insert_with(|| HostTries {
            machine: r.ran_host.clone(),
            failures: 0,
            tries: 0,
        });
        e.failures += failed + r.prior_failures;
        e.tries += 1 + r.prior_failures;
    }
    out.into_values().collect()
}

fn failed_hosts(t: &[HostTries]) -> Vec<MachineId> {
    t.iter()
        .filter(|h| h.failures > 0)
        .map(|h| h.machine.clone())
        .collect()
}

/// The scheduling class of a job: a stage of the queue waits for a base job.
pub(super) fn class_of(rec: &JobRec) -> PriorityClass {
    if rec.meta.base_of.is_some() {
        PriorityClass::Queue
    } else {
        rec.job.spec.kind.priority_class()
    }
}

/// A base job, its rows, and what failed for good in it.
type Answer = (JobId, Vec<CommandResult>, Vec<String>);

type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

impl Core {
    /// Asks the base about the failures of a leg. False when there is
    /// nothing to ask: the leg ends as it is.
    pub(super) async fn ask_base(
        &self,
        eng: &mut Engine,
        job: &JobId,
        leg_name: &str,
        note: Option<String>,
        rest: Option<String>,
        now: Ts,
    ) -> Result<bool> {
        let Some(rec) = eng.jobs.get(job) else {
            return Ok(false);
        };
        let (Some(leg), Some(base)) = (rec.legs.get(leg_name), rec.meta.base.clone()) else {
            return Ok(false);
        };
        let is_command = |f: &String| leg.planned.iter().any(|c| &c.name == f);
        if !self.cfg.queue.base_check
            || rec.job.spec.kind != JobKind::QueueBatch
            || leg.base.is_some()
            // A search for a culprit: that batch has asked the base already.
            || !rec.meta.only.is_empty()
            || leg.failed.is_empty()
            // The harness or a build failed: main has no such command.
            || !leg.failed.iter().all(is_command)
        {
            return Ok(false);
        }
        let seen = rows(rec, leg);
        let mut wanted: BTreeMap<MachineId, BTreeSet<String>> = BTreeMap::new();
        for c in &leg.failed {
            for m in failed_hosts(&tries(&seen, c)) {
                wanted.entry(m).or_default().insert(c.clone());
            }
        }
        if wanted.is_empty() {
            return Ok(false);
        }
        let (arch, kcfg) = (leg.arch, leg.kcfg.clone());
        let mut spec = rec.job.spec.clone();
        spec.kind = JobKind::LaneRun;
        spec.sha = base.clone();
        if spec.suites.is_empty() {
            spec.suites = self.cfg.queue.suites.clone();
        }
        spec.arches = vec![arch];
        spec.kcfg = kcfg.clone();
        spec.board = None;
        spec.checks = vec![];
        spec.priority = spec.priority.saturating_add(BASE_PRIORITY);
        spec.card_key = None;
        spec.keep = false;
        spec.keep_output = false;

        let mut jobs: BTreeMap<MachineId, BTreeSet<JobId>> = BTreeMap::new();
        // What the base is known to fail of need not fail again for every
        // batch. A pass is not reused: that would blame a lane by chance.
        let filter = JobFilter {
            sha: Some(base.to_string()),
            limit: 200,
            ..Default::default()
        };
        for (j, meta) in self.db.list_jobs(&filter).await? {
            let same = meta.base_of.is_some()
                && j.spec.kcfg == kcfg
                && j.spec.cmdline == spec.cmdline
                && j.spec.env == spec.env
                && j.finished.is_some();
            let Some(m) = j.spec.machine.filter(|_| same) else {
                continue;
            };
            let Some(cmds) = wanted.get_mut(&m).filter(|c| !c.is_empty()) else {
                continue;
            };
            let Some(old) = self.db.load_job(&j.id).await? else {
                continue;
            };
            let Some(l) = old.legs.get(arch.as_str()) else {
                continue;
            };
            let n = cmds.len();
            cmds.retain(|c| !l.failed.contains(c));
            if cmds.len() < n {
                jobs.entry(m).or_default().insert(j.id);
            }
        }
        let check = BaseCheck {
            base: base.clone(),
            started: now,
            jobs: jobs.clone(),
            note,
            rest,
            timed_out: false,
        };
        let leg = eng
            .jobs
            .get_mut(job)
            .and_then(|j| j.legs.get_mut(leg_name))
            .expect("checked above");
        leg.state = LegState::BaseCheck;
        leg.base = Some(check);
        self.save_l(eng, job, leg_name).await?;
        for (m, cmds) in wanted.iter().filter(|(_, c)| !c.is_empty()) {
            let mut spec = spec.clone();
            spec.machine = Some(m.clone());
            let only = BTreeMap::from([(
                arch.as_str().to_string(),
                cmds.iter().cloned().collect::<Vec<_>>(),
            )]);
            let meta = JobMeta {
                base_of: Some(job.clone()),
                base_leg: Some(leg_name.to_string()),
                compare_of: Some(job.clone()),
                only,
                ..Default::default()
            };
            match self.create_job_locked(eng, spec, "queue", meta).await {
                Ok(j) => {
                    jobs.entry(m.clone()).or_default().insert(j.id);
                }
                // No answer from there; the failure counts.
                Err(e) => tracing::warn!("no base check of {job} on {m}: {e}"),
            }
        }
        if let Some(b) = eng
            .jobs
            .get_mut(job)
            .and_then(|j| j.legs.get_mut(leg_name))
            .and_then(|l| l.base.as_mut())
        {
            b.jobs = jobs.clone();
        }
        self.save_l(eng, job, leg_name).await?;
        self.emit_full(
            "job.base-check",
            None,
            Some(job),
            None,
            "scheduler",
            json!({"leg": leg_name, "base": base, "commands": wanted, "jobs": jobs}),
        )
        .await?;
        self.base_answered(eng, job.clone(), leg_name.to_string(), now)
            .await?;
        Ok(true)
    }

    /// Ends the leg when nothing it asked is still open.
    pub(super) fn base_answered<'a>(
        &'a self,
        eng: &'a mut Engine,
        job: JobId,
        leg_name: String,
        now: Ts,
    ) -> Boxed<'a, ()> {
        Box::pin(async move {
            let Some(rec) = eng.jobs.get(&job).cloned() else {
                return Ok(());
            };
            let Some(leg) = rec.legs.get(&leg_name) else {
                return Ok(());
            };
            let Some(check) = leg.base.clone() else {
                return Ok(());
            };
            let open = check
                .jobs
                .values()
                .flatten()
                .any(|j| eng.jobs.contains_key(j));
            if leg.state != LegState::BaseCheck || open {
                return Ok(());
            }
            // What each machine said, over all its jobs.
            let mut said: BTreeMap<&MachineId, Vec<Answer>> = BTreeMap::new();
            for (m, jobs) in &check.jobs {
                for j in jobs {
                    let Some(old) = self.db.load_job(j).await? else {
                        continue;
                    };
                    if let Some(l) = old.legs.get(leg.arch.as_str()) {
                        let r = rows(&old, l);
                        let answer = (j.clone(), r, l.failed.clone());
                        said.entry(m).or_default().push(answer);
                    }
                }
            }
            let seen = rows(&rec, leg);
            let mut findings = Vec::new();
            for c in &leg.failed {
                let lane = tries(&seen, c);
                let mut on_base = Vec::new();
                let mut jobs = Vec::new();
                let mut outcomes = Vec::new();
                for m in failed_hosts(&lane) {
                    let mut outcome = BaseOutcome::NoResult;
                    for (j, r, failed) in said.get(&m).into_iter().flatten() {
                        let t = tries(r, c);
                        if t.is_empty() || outcome == BaseOutcome::FailsToo {
                            continue;
                        }
                        if failed.contains(c) {
                            outcome = BaseOutcome::FailsToo;
                        } else if t.iter().any(|h| h.failures < h.tries) {
                            outcome = BaseOutcome::Passes;
                        }
                        on_base.retain(|h: &HostTries| h.machine != m);
                        on_base.extend(t);
                        jobs.push(j.clone());
                    }
                    outcomes.push(outcome);
                }
                let has = |o| outcomes.contains(&o);
                findings.push(BaseFinding {
                    command: c.clone(),
                    base: check.base.clone(),
                    outcome: if has(BaseOutcome::Passes) {
                        BaseOutcome::Passes
                    } else if outcomes.is_empty() || has(BaseOutcome::NoResult) {
                        BaseOutcome::NoResult
                    } else {
                        BaseOutcome::FailsToo
                    },
                    lane,
                    on_base,
                    passed_on: Vec::new(),
                    tolerated: false,
                    jobs,
                });
            }
            let excused =
                !findings.is_empty() && findings.iter().all(|f| f.outcome == BaseOutcome::FailsToo);
            let mut mergeable = Vec::new();
            if excused {
                mergeable = self.passed_elsewhere(&rec, leg, &mut findings).await?;
            }
            let everywhere = findings.iter().all(|f| !f.passed_on.is_empty())
                && rec.meta.lanes.iter().all(|l| mergeable.contains(l));
            let tolerated = excused && (everywhere || self.cfg.queue.merge_base_broken);
            for f in &mut findings {
                f.tolerated = tolerated;
            }
            let mut notes: Vec<String> = check.note.iter().cloned().collect();
            notes.extend(findings.iter().map(BaseFinding::text));
            if check.timed_out {
                notes.push(format!(
                    "main gave no answer within {} min",
                    self.cfg.queue.base_check_timeout_s / 60
                ));
            }
            let verdict = match (tolerated, &check.rest) {
                (false, _) => Verdict::Fail,
                (true, None) if leg.summary.passed() > 0 => Verdict::Pass,
                (true, rest) => {
                    notes.extend(rest.clone());
                    Verdict::InfraError
                }
            };
            let l = eng
                .jobs
                .get_mut(&job)
                .and_then(|j| j.legs.get_mut(&leg_name))
                .expect("cloned above");
            l.on_base = findings;
            l.mergeable = mergeable;
            let note = Some(notes.join("; "));
            self.finish_leg(eng, &job, &leg_name, verdict, note, now)
                .await
        })
    }

    /// Fills in where each command has passed for the lanes, on a machine it
    /// did not fail on: in this job, or in another one whose commit holds
    /// the lane's. Returns the lanes that have such a pass for all of them.
    async fn passed_elsewhere(
        &self,
        rec: &JobRec,
        leg: &Leg,
        findings: &mut [BaseFinding],
    ) -> Result<Vec<String>> {
        let mut others: Vec<(JobId, BTreeSet<String>, Vec<CommandResult>)> = Vec::new();
        let mut looked: BTreeSet<JobId> = BTreeSet::from([rec.job.id.clone()]);
        let mine = self.test_files(&rec.job.spec.sha).await;
        for (lane, sha) in &rec.meta.lane_shas {
            let by_lane = JobFilter {
                lane: Some(lane.clone()),
                limit: EVIDENCE_JOBS,
                ..Default::default()
            };
            let by_sha = JobFilter {
                sha: Some(sha.to_string()),
                limit: EVIDENCE_JOBS,
                ..Default::default()
            };
            let mut list = self.db.list_jobs(&by_lane).await?;
            list.extend(self.db.list_jobs(&by_sha).await?);
            for (j, meta) in list {
                if meta.base_of.is_some()
                    || j.spec.cmdline != rec.job.spec.cmdline
                    || j.spec.env != rec.job.spec.env
                    || !looked.insert(j.id.clone())
                {
                    continue;
                }
                let Some(old) = self.db.load_job(&j.id).await? else {
                    continue;
                };
                let files = self.test_files(&j.spec.sha).await;
                let same = |l: &&Leg| l.arch == leg.arch && l.kcfg == leg.kcfg && !l.build_only;
                let r: Vec<CommandResult> = old
                    .legs
                    .values()
                    .filter(same)
                    .flat_map(|l| rows(&old, l))
                    // The lane's own test may be older than the batch's.
                    .filter(|r| {
                        let mut planned = leg.planned.iter().filter(|c| c.name == r.name);
                        planned.any(|c| super::same::same_test(&mine, &files, c))
                    })
                    .collect();
                if !findings
                    .iter()
                    .any(|f| r.iter().any(|c| c.name == f.command))
                {
                    continue;
                }
                let holds = self.lanes_in(&rec.meta.lane_shas, &j.spec.sha).await;
                others.push((j.id, holds, r));
            }
        }
        let own = rows(rec, leg);
        let mut able: BTreeSet<String> = rec.meta.lanes.iter().cloned().collect();
        for f in findings {
            let bad = failed_hosts(&f.lane);
            let passes = |r: &[CommandResult]| -> Vec<MachineId> {
                tries(r, &f.command)
                    .into_iter()
                    .filter(|h| h.failures < h.tries && !bad.contains(&h.machine))
                    .map(|h| h.machine)
                    .collect()
            };
            let mut on: Vec<String> = passes(&own).iter().map(MachineId::to_string).collect();
            if !on.is_empty() {
                f.passed_on = on;
                continue; // for all lanes at once
            }
            let mut lanes = BTreeSet::new();
            for (job, holds, r) in &others {
                let hosts = passes(r);
                if hosts.is_empty() || holds.is_empty() {
                    continue;
                }
                lanes.extend(holds.iter().cloned());
                on.extend(hosts.iter().map(|m| format!("{m} in {job}")));
            }
            on.truncate(3);
            f.passed_on = on;
            able.retain(|l| lanes.contains(l));
        }
        Ok(able.into_iter().collect())
    }

    /// The lanes whose commit is in `sha`.
    async fn lanes_in(&self, lanes: &BTreeMap<String, Sha>, sha: &Sha) -> BTreeSet<String> {
        let Ok(git) = self.git() else {
            return BTreeSet::new();
        };
        let (lanes, sha) = (lanes.clone(), sha.clone());
        tokio::task::spawn_blocking(move || {
            lanes
                .into_iter()
                .filter(|(_, l)| l == &sha || git.is_ancestor(l, &sha).unwrap_or(false))
                .map(|(name, _)| name)
                .collect()
        })
        .await
        .unwrap_or_default()
    }

    /// Before each scheduling pass: base checks whose time is up or whose
    /// answer was missed (a restart), and re-runs whose machine is gone.
    pub(super) async fn base_upkeep(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        let waiting: Vec<(JobId, String, BaseCheck)> = eng
            .jobs
            .values()
            .flat_map(|j| j.legs.values().map(move |l| (j, l)))
            .filter(|(_, l)| l.state == LegState::BaseCheck)
            .filter_map(|(j, l)| Some((j.job.id.clone(), l.leg.clone(), l.base.clone()?)))
            .collect();
        for (job, leg, check) in waiting {
            if now - check.started >= self.cfg.queue.base_check_timeout_s as i64 {
                let open: Vec<JobId> = check
                    .jobs
                    .values()
                    .flatten()
                    .filter(|j| eng.jobs.contains_key(j))
                    .cloned()
                    .collect();
                if let (false, Some(b)) = (
                    open.is_empty(),
                    eng.jobs
                        .get_mut(&job)
                        .and_then(|j| j.legs.get_mut(&leg))
                        .and_then(|l| l.base.as_mut()),
                ) {
                    b.timed_out = true;
                }
                self.save_l(eng, &job, &leg).await?;
                for j in open {
                    let why = "the merge queue waits no longer for it".to_string();
                    self.finish_job(eng, &j, Verdict::Cancelled, Some(why), "scheduler")
                        .await?;
                }
            }
            self.base_answered(eng, job, leg, now).await?;
        }
        self.free_reruns(eng, now).await
    }

    /// A re-run chosen for a machine that has gone offline since is chosen
    /// anew; one that has waited very long may run anywhere.
    async fn free_reruns(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        let pinned: Vec<(TaskId, MachineId, Ts)> = eng
            .jobs
            .values()
            .filter(|j| j.job.spec.machine.is_none())
            .flat_map(|j| j.tasks.values())
            .filter(|t| t.meta.rerun && t.state == TaskState::Queued && t.meta.bound.is_none())
            .filter_map(|t| {
                let pin = t.spec.requirements.pin.clone()?;
                Some((t.id().clone(), pin, t.created))
            })
            .collect();
        if pinned.is_empty() {
            return Ok(());
        }
        let machines = self.machines().await;
        for (id, pin, created) in pinned {
            let online = machines
                .iter()
                .any(|m| m.id == pin && m.state == MachineState::Online);
            if !online {
                let Some((job, leg)) = eng
                    .task(&id)
                    .map(|t| (t.spec.job.clone(), t.meta.leg.clone()))
                else {
                    continue;
                };
                self.cancel_task(eng, &id, "its machine is not online", now)
                    .await?;
                self.eval_leg(eng, &job, &leg, now).await?;
            } else if now - created > RERUN_PIN_S {
                if let Some(t) = eng.task_mut(&id) {
                    t.spec.requirements.pin = None;
                }
                self.save_t(eng, &id).await?;
            }
        }
        Ok(())
    }
}
