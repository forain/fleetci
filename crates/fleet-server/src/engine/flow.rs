//! What happens when a worker reports: task state changes, the plan, builds
//! and fetches, the command ledger, retries, re-plans and the job verdict.
//!
//! The verdict of a test leg comes from `fleet_sched::ledger::verdict` and
//! from nothing else (design 8.4): no log line is ever read here.

use super::types::{task_order, wire_name, LegState, TaskRow};
use super::why;
use super::{builder_tag, tester_tag, Engine, CHRONIC_AT, LEASE_S, REFUSAL_BACKOFF_S, WEEK_S};
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::LedgerSummary;
use fleet_proto::{
    Arch, CommandResult, CommandStatus, Exclusive, HeldImages, InfraCause, Job, JobId, JobState,
    KeyInput, MachineId, MachineState, PlannedCommand, ServerMsg, TaskId, TaskKind, TaskOutcome,
    TaskResult, TaskState, Ts, Verdict, WorkerMsg, ENV_COMPARE, OVER_LIMIT,
};
use fleet_sched::estimate::task_history_name;
use fleet_sched::ledger::{CommandVerdict, LedgerOutcome, ShardReport};
use fleet_sched::{
    flaky_rerun_host, infra_retry, median, plan_shards, plan_shards_for_classes, Attempt,
    Estimator, FlakyHost, FlakyHostChoice, HostClass, RetryDecision, SettledSkip, ShardClass,
    SpeedClass,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// A machine that tests an architecture.
struct Tester {
    id: MachineId,
    class: HostClass,
    has_cargo: bool,
    online: bool,
}

impl Tester {
    /// Whether the settings and what is known of the machine allow it to run
    /// `cmd`, and it is not among the `barred`.
    fn may_run(&self, eng: &Engine, cmd: &PlannedCommand, barred: &[MachineId]) -> bool {
        !barred.contains(&self.id)
            && (self.has_cargo || !cmd.needs_cargo || !self.online)
            && eng
                .skips
                .skip_reason(&cmd.name, &self.class, Some(&self.id))
                .is_none()
    }
}

/// An overflow "build" shorter than this found the key in the host's cache.
const OVERFLOW_MIN_BUILD_S: f64 = 60.0;

fn infra_result(
    t: &TaskRow,
    machine: &MachineId,
    cause: InfraCause,
    detail: String,
    now: Ts,
) -> TaskResult {
    TaskResult {
        task: t.spec.id.clone(),
        machine: machine.clone(),
        outcome: TaskOutcome::Infra { cause, detail },
        rc: None,
        started: t.started.unwrap_or(now),
        finished: now,
        commands: vec![],
        final_lines_seen: false,
        boots_seen: None,
        planned: vec![],
        key: None,
        key_inputs: vec![],
        artifact: None,
        how: None,
        copy_failed: None,
        failed_checks: vec![],
        perf: None,
    }
}

pub(super) fn outcome_text(r: &TaskResult) -> String {
    match &r.outcome {
        TaskOutcome::Completed => match r.rc {
            Some(rc) => format!("rc={rc}"),
            None => "timed out".to_string(),
        },
        TaskOutcome::Infra { cause, detail } => format!("{}: {detail}", wire_name(cause)),
        TaskOutcome::Cancelled => "cancelled on the worker".to_string(),
    }
}

/// The inputs that differ between two key input lists, one line each.
pub fn key_input_diff(plan: &[KeyInput], build: &[KeyInput]) -> Vec<String> {
    let a: BTreeMap<&str, &str> = plan
        .iter()
        .map(|i| (i.name.as_str(), i.digest.as_str()))
        .collect();
    let b: BTreeMap<&str, &str> = build
        .iter()
        .map(|i| (i.name.as_str(), i.digest.as_str()))
        .collect();
    let names: BTreeSet<&str> = a.keys().chain(b.keys()).copied().collect();
    names
        .into_iter()
        .filter(|n| a.get(n) != b.get(n))
        .map(|n| {
            format!(
                "{n}: plan {} build {}",
                a.get(n).copied().unwrap_or("(absent)"),
                b.get(n).copied().unwrap_or("(absent)")
            )
        })
        .collect()
}

/// How often a shard may find its images gone before that ends its leg.
const GONE_MAX: usize = 5;

pub(super) fn images_gone(r: &TaskResult) -> bool {
    matches!(
        &r.outcome,
        TaskOutcome::Infra { cause: InfraCause::ImageMismatch, detail }
            if detail.contains(fleet_proto::IMAGES_GONE)
    )
}

/// Shards are cut per host class, but rules can name one machine. A shard
/// whose commands no single machine may run is cut into its commands; one
/// that no machine at all may run is an error.
fn split_for_machines(
    shards: Vec<fleet_sched::Shard>,
    on: impl Fn(&PlannedCommand) -> BTreeSet<MachineId>,
) -> std::result::Result<Vec<fleet_sched::Shard>, String> {
    let mut out = Vec::new();
    for s in shards {
        let sets: Vec<BTreeSet<MachineId>> = s.commands.iter().map(&on).collect();
        if let Some(i) = sets.iter().position(BTreeSet::is_empty) {
            return Err(format!("no machine may run {}", s.commands[i].name));
        }
        let together = sets[0].iter().any(|m| sets.iter().all(|x| x.contains(m)));
        if together {
            out.push(s);
            continue;
        }
        let n = s.commands.len() as f64;
        out.extend(s.commands.into_iter().map(|c| fleet_sched::Shard {
            commands: vec![c],
            estimate_s: s.estimate_s / n,
            self_boots: s.self_boots,
        }));
    }
    Ok(out)
}

/// The note of a leg whose job names a machine that may not run it.
pub(super) fn may_not_run(machine: &MachineId, commands: &[String]) -> String {
    format!(
        "{machine} may not run {} of the tests: {}",
        commands.len(),
        commands.join("; ").chars().take(300).collect::<String>()
    )
}

/// A pass that nothing shows to be one is not believed: a worker that does
/// not read the logs of host commands reports a script that skipped itself
/// as ok after 0.0 s. It is recorded as a skip, which another machine may
/// still turn into a result.
fn distrust(r: &mut CommandResult) {
    if r.unproven() {
        r.status = CommandStatus::Skip;
        r.detail = Some("reported ok after 0.0 s, nothing shows that it ran".to_string());
    }
}

/// The note of a failure that nobody is left to try again.
fn stands_note(name: &str, failed_on: &[MachineId], skippers: &[MachineId]) -> String {
    let list = |ms: &[MachineId]| {
        let names: Vec<&str> = ms.iter().map(MachineId::as_str).collect();
        names.join(", ")
    };
    format!(
        "{name} failed on {}, its re-run skipped itself on {}, no other machine is left: the failure stands",
        list(failed_on),
        list(skippers)
    )
}

/// Failures and tries of one command over the finished runs of a leg.
fn tries_of<'a>(results: impl Iterator<Item = &'a CommandResult>, name: &str) -> (u32, u32) {
    let (mut failures, mut oks) = (0, 0);
    for c in results.filter(|c| c.name == name) {
        failures += c.prior_failures;
        match c.status {
            CommandStatus::Fail | CommandStatus::Timeout => failures += 1,
            CommandStatus::Ok => oks += 1,
            CommandStatus::Skip | CommandStatus::NotRun => {}
        }
    }
    (failures, failures + oks)
}

/// Where a command ran out of its time, in the order of the tries.
fn timeouts<'a>(
    reports: &'a [ShardReport],
    name: &'a str,
) -> impl Iterator<Item = &'a CommandResult> {
    let rows = reports.iter().flat_map(|r| r.results.iter());
    rows.filter(move |c| c.name == name && c.timed_out())
}

/// `x ran into its time limit of 1200 s on a, b`, for one that never did
/// anything else.
fn timeout_note(reports: &[ShardReport], name: &str) -> Option<String> {
    let last = timeouts(reports, name).last()?;
    let mut hosts: Vec<&str> = timeouts(reports, name)
        .map(|c| c.ran_host.as_str())
        .collect();
    hosts.dedup();
    let what = last.detail.as_deref();
    let what = what.filter(|d| d.starts_with(OVER_LIMIT));
    Some(format!(
        "{name} {} on {}",
        what.unwrap_or(OVER_LIMIT),
        hosts.join(", ")
    ))
}

impl Core {
    /// One seq-carrying worker message. Everything it changes is stored
    /// before this returns; the caller acks afterwards. A resend of the same
    /// message changes nothing.
    pub(crate) async fn on_worker_msg(&self, machine: &MachineId, msg: WorkerMsg) -> Result<()> {
        let now = self.clock.now();
        if let WorkerMsg::Log {
            task, offset, data, ..
        } = &msg
        {
            return self.log_append(task, *offset, data).await;
        }
        let mut eng = self.engine.lock().await;
        let actor = format!("worker:{machine}");
        match msg {
            WorkerMsg::TaskRefused { task, reason, .. } => {
                self.on_refused(&mut eng, machine, &task, &reason, now)
                    .await?;
                self.schedule_locked(&mut eng).await?;
            }
            WorkerMsg::TaskStarted { task, .. } => {
                let Some(t) = eng.task_mut(&task) else {
                    return Ok(());
                };
                if !t.is_active() || t.machine.as_ref() != Some(machine) {
                    return Ok(());
                }
                if t.state != TaskState::Running {
                    t.state = TaskState::Running;
                    t.started = Some(now);
                    t.lease_expires = Some(now + LEASE_S);
                    let job_id = t.spec.job.clone();
                    Self::note_beside(&mut eng, machine, &task);
                    self.save_t(&eng, &task).await?;
                    if let Some(j) = eng.jobs.get_mut(&job_id) {
                        if j.job.state == JobState::Queued {
                            j.job.state = JobState::Running;
                            j.job.started = Some(now);
                            self.save_j(&eng, &job_id).await?;
                        }
                    }
                    self.emit_full(
                        "task.started",
                        Some(machine),
                        Some(&job_id),
                        Some(&task),
                        &actor,
                        json!({}),
                    )
                    .await?;
                }
            }
            WorkerMsg::Command { mut result, .. } => {
                distrust(&mut result);
                let Some(t) = eng.task(&result.task) else {
                    return Ok(());
                };
                if t.machine.as_ref() != Some(machine) {
                    return Ok(());
                }
                self.store_command(t, &result).await?;
                self.bump();
            }
            WorkerMsg::TaskDone { mut result, .. } => {
                result.commands.iter_mut().for_each(distrust);
                let ours = eng
                    .task(&result.task)
                    .is_some_and(|t| t.is_active() && t.machine.as_ref() == Some(machine));
                if !ours {
                    // Cancelled or re-placed meanwhile, or the job has ended.
                    self.db.close_log(&result.task, now).await?;
                    return Ok(());
                }
                self.complete_task(&mut eng, result, now).await?;
                self.schedule_locked(&mut eng).await?;
            }
            _ => {}
        }
        Ok(())
    }

    /// A heartbeat lists what the worker runs. A task the server believes
    /// is running there and that two heartbeats in a row do not list is
    /// gone (the worker restarted, or the server did and the worker dropped
    /// the task meanwhile): an infra failure, placed again elsewhere. One
    /// miss is tolerated: a heartbeat can be composed just before a start.
    pub(crate) async fn note_running(&self, machine: &MachineId, running: &[TaskId]) -> Result<()> {
        let mut eng = self.engine.lock().await;
        let now = self.clock.now();
        let mine: Vec<TaskId> = eng
            .all_tasks()
            .filter(|t| t.state == TaskState::Running && t.machine.as_ref() == Some(machine))
            .map(|t| t.id().clone())
            .collect();
        for id in mine {
            if running.contains(&id) {
                eng.absent.remove(&id);
                continue;
            }
            let n = eng.absent.entry(id.clone()).or_insert(0);
            *n += 1;
            if *n < 2 {
                continue;
            }
            eng.absent.remove(&id);
            let Some(t) = eng.task(&id) else { continue };
            let job = t.spec.job.clone();
            let result = infra_result(
                t,
                machine,
                InfraCause::WorkerLost,
                format!("{machine} no longer runs it"),
                now,
            );
            self.emit_full(
                "task.lost",
                Some(machine),
                Some(&job),
                Some(&id),
                "scheduler",
                json!({}),
            )
            .await?;
            self.complete_task(&mut eng, result, now).await?;
        }
        Ok(())
    }

    /// The image sets a worker still has. What the server believes is there
    /// and two heartbeats in a row do not list was dropped to make room: no
    /// shard is sent there for it any more. One miss is tolerated, because
    /// a heartbeat can be composed just before a build or transfer ends.
    pub(crate) async fn note_held(&self, machine: &MachineId, held: &[HeldImages]) -> Result<()> {
        let mut eng = self.engine.lock().await;
        for h in held.iter().filter(|h| h.board.is_none()) {
            if let Some(mb) = h.mb {
                let known = eng.image_mb.entry((machine.clone(), h.arch)).or_default();
                *known = mb.max(*known);
            }
        }
        let missing: Vec<fleet_sched::LocalArtifact> = eng
            .host_arts
            .iter()
            .filter(|(m, _)| m == machine)
            .map(|(_, a)| a.clone())
            .filter(|a| {
                !held
                    .iter()
                    .any(|h| h.key == a.key && h.arch == a.arch && h.board == a.board)
            })
            .collect();
        let before = eng
            .not_held
            .insert(machine.clone(), missing.clone())
            .unwrap_or_default();
        for a in missing.iter().filter(|a| before.contains(a)) {
            eng.host_arts.retain(|(m, x)| !(m == machine && x == a));
            self.db
                .drop_host_artifact(machine, &a.key, a.arch, a.board.as_deref())
                .await?;
            tracing::info!(%machine, key = %a.key, "image set dropped by the worker");
        }
        Ok(())
    }

    pub(super) async fn store_command(&self, t: &TaskRow, r: &CommandResult) -> Result<()> {
        let pos = t.spec.commands.iter().position(|c| c.name == r.name);
        let idx = match pos {
            Some(i) => i as u32,
            None => {
                100_000
                    + r.name
                        .bytes()
                        .fold(0u32, |h, b| h.wrapping_mul(31).wrapping_add(b as u32))
                        % 100_000
            }
        };
        let suite = pos.map(|i| t.spec.commands[i].suite.as_str());
        self.db
            .save_command(idx, suite, t.machine.as_ref(), r)
            .await
    }

    async fn on_refused(
        &self,
        eng: &mut Engine,
        machine: &MachineId,
        task: &TaskId,
        reason: &str,
        now: Ts,
    ) -> Result<()> {
        let Some(t) = eng.task_mut(task) else {
            return Ok(());
        };
        if t.state != TaskState::Leased || t.machine.as_ref() != Some(machine) {
            return Ok(());
        }
        let job = t.spec.job.clone();
        let word = reason
            .split(|c: char| c == ':' || c.is_whitespace())
            .next()
            .unwrap_or("");
        self.emit_full(
            "task.refused",
            Some(machine),
            Some(&job),
            Some(task),
            &format!("worker:{machine}"),
            json!({"reason": reason}),
        )
        .await?;
        match word {
            "already-running" => Ok(()),
            "lease-expired" | "draining" | "shutting-down" | "no-room" => {
                // A passing state of the host: queue again, try it later.
                let t = eng.task_mut(task).expect("checked above");
                t.state = TaskState::Queued;
                t.machine = None;
                t.lease_expires = None;
                t.meta.refused.retain(|(m, _)| m != machine);
                t.meta
                    .refused
                    .push((machine.clone(), now + REFUSAL_BACKOFF_S));
                self.save_t(eng, task).await
            }
            other => {
                let cause = if other == "path-guard" {
                    InfraCause::PathRefused
                } else {
                    InfraCause::Other
                };
                let t = eng.task(task).expect("checked above");
                let result = infra_result(t, machine, cause, format!("refused: {reason}"), now);
                self.complete_task(eng, result, now).await
            }
        }
    }

    /// Takes an active task back because its lease ran out (section 9).
    pub(crate) async fn reclaim(
        &self,
        eng: &mut Engine,
        task: &TaskId,
        machine: &MachineId,
        reason: fleet_sched::ReclaimReason,
        now: Ts,
    ) -> Result<()> {
        let Some(t) = eng.task_mut(task) else {
            return Ok(());
        };
        if !t.is_active() || t.machine.as_ref() != Some(machine) {
            return Ok(());
        }
        let job = t.spec.job.clone();
        let was = t.state;
        self.send_to(
            machine,
            ServerMsg::Cancel {
                task: task.clone(),
                reason: "lease expired; the task was taken back".to_string(),
            },
        )
        .await;
        self.emit_full(
            "task.reclaimed",
            Some(machine),
            Some(&job),
            Some(task),
            "scheduler",
            json!({"reason": reason, "state": was}),
        )
        .await?;
        if was == TaskState::Leased {
            // Never started: nothing ran, so this is not an attempt.
            let t = eng.task_mut(task).expect("checked above");
            t.state = TaskState::Queued;
            t.machine = None;
            t.lease_expires = None;
            t.meta.refused.retain(|(m, _)| m != machine);
            t.meta
                .refused
                .push((machine.clone(), now + REFUSAL_BACKOFF_S));
            return self.save_t(eng, task).await;
        }
        let cause = match reason {
            fleet_sched::ReclaimReason::HostOffline => InfraCause::WorkerLost,
            _ => InfraCause::LeaseExpired,
        };
        let t = eng.task(task).expect("checked above");
        let result = infra_result(
            t,
            machine,
            cause,
            format!("the lease ran out on {machine} ({})", wire_name(&reason)),
            now,
        );
        self.complete_task(eng, result, now).await
    }

    /// Records the end of a task and acts on it.
    pub(crate) async fn complete_task(
        &self,
        eng: &mut Engine,
        result: TaskResult,
        now: Ts,
    ) -> Result<()> {
        let id = result.task.clone();
        let Some(t) = eng.task_mut(&id) else {
            return Ok(());
        };
        t.state = TaskState::Done;
        t.finished = Some(now);
        t.started.get_or_insert(now);
        t.lease_expires = None;
        t.result = Some(result.clone());
        let t = t.clone();
        let job_id = t.spec.job.clone();
        self.db.save_task(&t).await?;
        for c in &result.commands {
            self.store_command(&t, c).await?;
        }
        self.db.close_log(&id, now).await?;
        self.emit_full(
            "task.done",
            t.machine.as_ref(),
            Some(&job_id),
            Some(&id),
            &format!("worker:{}", result.machine),
            json!({"kind": t.spec.kind, "leg": t.meta.leg, "outcome": outcome_text(&result)}),
        )
        .await?;

        if t.meta.preempted && result.outcome == TaskOutcome::Cancelled {
            // Stopped for something more urgent: queue it again, it is
            // nobody's failure and counts as no try.
            self.respawn(eng, &id, t.meta.excluded.clone(), t.meta.avoid.clone(), now)
                .await?;
            return Ok(());
        }
        if !t.spec.env.contains_key(ENV_COMPARE) {
            self.record_durations(eng, &t, &result, now).await?;
        }
        self.learn_disk(eng, &t, now).await?;
        if let (TaskKind::PerfRun, Some(m)) = (t.spec.kind, &t.machine) {
            eng.last_measured.insert(m.clone(), now);
            let key = format!("last_measured:{m}");
            self.db.kv_set(&key, &now.to_string()).await?;
        }
        match t.spec.kind {
            // Speed tests look at their tasks themselves ([`super::perf`]).
            TaskKind::Plan if t.meta.leg == super::perf::LEG => Ok(()),
            TaskKind::Plan => self.on_plan_done(eng, &t, &result, now).await,
            TaskKind::Build | TaskKind::FetchArtifact => {
                self.on_prep_done(eng, &t, &result, now).await
            }
            TaskKind::TestShard => self.on_shard_done(eng, &t, &result, now).await,
            TaskKind::Check => self.on_check_done(eng, &t, &result, now).await,
            _ => Ok(()),
        }
    }

    /// A new attempt of a task under a new id (workers refuse an id they
    /// have already run). Returns the new id.
    pub(crate) async fn respawn(
        &self,
        eng: &mut Engine,
        old: &TaskId,
        exclude: Vec<MachineId>,
        avoid: Vec<MachineId>,
        now: Ts,
    ) -> Result<Option<TaskId>> {
        let Some(t) = eng.task(old).cloned() else {
            return Ok(None);
        };
        let Some(job) = eng.jobs.get_mut(&t.spec.job) else {
            return Ok(None);
        };
        job.meta.next_task += 1;
        let id = TaskId::new(format!("{}.t{}", job.job.id, job.meta.next_task));
        let mut n = t.clone();
        n.spec.id = id.clone();
        n.spec.attempt = t.spec.attempt + 1;
        n.state = TaskState::Queued;
        n.machine = None;
        n.lease_expires = None;
        n.result = None;
        n.created = now;
        n.started = None;
        n.finished = None;
        n.meta.origin = Some(t.lineage().clone());
        n.meta.bound = None;
        n.meta.wait_for = None;
        n.meta.preempted = false;
        n.meta.beside = false;
        n.meta.extra = false;
        n.meta.cancel_reason = None;
        n.meta.refused.clear();
        if n.spec.kind == TaskKind::TestShard {
            n.spec.depends_on.clear();
        }
        if n.spec
            .requirements
            .pin
            .as_ref()
            .is_some_and(|p| exclude.contains(p))
        {
            n.spec.requirements.pin = None;
        }
        n.meta.excluded = exclude;
        n.meta.avoid = avoid;
        // The leg that one task decides follows the new attempt.
        let leg = job
            .legs
            .values_mut()
            .find(|l| l.build_task.as_ref() == Some(old));
        if let Some(l) = leg {
            l.build_task = Some(id.clone());
            self.db.save_leg(&job.job.id, l).await?;
        }
        Ok(Some(self.add_task(eng, n).await?))
    }

    /// Duration history and speed factors (design 7.4).
    async fn record_durations(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        r: &TaskResult,
        now: Ts,
    ) -> Result<()> {
        let cfg = &self.cfg.admission;
        let class_of = |m: &MachineId| {
            self.cfg
                .machine(m)
                .map(|c| c.host_class())
                .unwrap_or_else(|| HostClass::new(m.to_string()))
        };
        let mut changed = false;
        let arch = t.spec.requirements.arch;
        for c in r.commands.iter().filter(|c| c.status == CommandStatus::Ok) {
            if !(c.seconds.is_finite() && c.seconds > 0.0) {
                continue;
            }
            let each_s = c.seconds_each();
            let class = class_of(&c.ran_host);
            let speed = match c.accel {
                Some(a) => SpeedClass::Guest(arch, a),
                None => SpeedClass::Host,
            };
            let Engine {
                history, speeds, ..
            } = &mut *eng;
            speeds.observe_command(history, cfg, &c.ran_host, speed, &c.name, each_s);
            history.record(&c.name, &class, c.accel, each_s);
            self.db
                .add_duration(
                    &super::store::DurationRow {
                        name: c.name.clone(),
                        class: class.as_str().to_string(),
                        accel: c.accel,
                        seconds: each_s,
                    },
                    now,
                )
                .await?;
            changed = true;
        }
        let seconds = (r.finished - r.started).max(1) as f64;
        // An overflow build is kept apart, per machine and kind: its seconds
        // say nothing about the regular builders. A cache hit (seconds) is
        // no build and teaches nothing.
        let overflow = (t.spec.kind == TaskKind::Build)
            .then_some(t.meta.overflow)
            .flatten();
        let cache_hit = overflow.is_some() && seconds < OVERFLOW_MIN_BUILD_S;
        if t.spec.commands.is_empty()
            && r.outcome == TaskOutcome::Completed
            && r.rc == Some(0)
            && !cache_hit
        {
            let name = match overflow {
                Some(kind) => fleet_sched::estimate::build_kind_history_name(
                    t.spec.requirements.arch,
                    kind,
                    &r.machine,
                ),
                None => task_history_name(&t.spec),
            };
            let class = class_of(&r.machine);
            let speed = SpeedClass::of(&t.spec, None);
            // How long a speed test takes is up to its command.
            let own = overflow.is_some() || t.spec.kind == TaskKind::PerfRun;
            if let (false, Some(reference)) = (
                own,
                median(&eng.history.all_hosts(&name, cfg.history_window)),
            ) {
                eng.speeds
                    .observe(&r.machine, speed, reference, seconds, cfg.speed_ewma_alpha);
            }
            eng.history.record(&name, &class, None, seconds);
            self.db
                .add_duration(
                    &super::store::DurationRow {
                        name,
                        class: class.as_str().to_string(),
                        accel: None,
                        seconds,
                    },
                    now,
                )
                .await?;
            changed = true;
        }
        if changed {
            self.db
                .kv_set("speed_factors", &serde_json::to_string(&eng.speeds)?)
                .await?;
        }
        Ok(())
    }

    /// How often the shard found its images gone.
    fn times_gone(eng: &Engine, t: &TaskRow) -> usize {
        eng.jobs.get(&t.spec.job).map_or(0, |j| {
            j.tasks
                .values()
                .filter(|o| o.lineage() == t.lineage())
                .filter(|o| o.result.as_ref().is_some_and(images_gone))
                .count()
        })
    }

    /// The attempts of one lineage, oldest first.
    fn attempts(eng: &Engine, job: &JobId, lineage: &TaskId) -> Vec<Attempt> {
        let Some(j) = eng.jobs.get(job) else {
            return vec![];
        };
        let mut done: Vec<&TaskRow> = j
            .tasks
            .values()
            .filter(|t| t.lineage() == lineage && t.state == TaskState::Done && t.result.is_some())
            .filter(|t| !t.result.as_ref().is_some_and(images_gone))
            .collect();
        done.sort_by_key(|t| task_order(t.id()));
        done.iter()
            .filter_map(|t| t.result.as_ref().map(Attempt::from))
            .collect()
    }

    pub(super) fn tagged_machines(&self, tag: fleet_proto::MachineTag) -> Vec<MachineId> {
        self.cfg
            .machines
            .iter()
            .filter(|m| m.tags.contains(&tag))
            .map(|m| m.name.clone())
            .collect()
    }

    /// The retry rule of 8.5 for a task that ended without a result that
    /// counts. Returns the new attempt, or `None` after giving up.
    pub(super) async fn retry_infra(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        eligible: &[MachineId],
        now: Ts,
    ) -> Result<std::result::Result<TaskId, String>> {
        let mut attempts = Self::attempts(eng, &t.spec.job, t.lineage());
        // A worker-side cancel or a timeout nobody asked for counts as infra.
        for a in attempts.iter_mut() {
            if !matches!(a.outcome, fleet_sched::AttemptOutcome::Infra(_)) {
                a.outcome = fleet_sched::AttemptOutcome::Infra(InfraCause::Other);
            }
        }
        match infra_retry(&attempts, eligible, &self.cfg.admission) {
            RetryDecision::Replace { exclude, avoid } => {
                match self.respawn(eng, t.id(), exclude, avoid, now).await? {
                    Some(id) => {
                        self.emit_full(
                            "task.retry",
                            t.machine.as_ref(),
                            Some(&t.spec.job),
                            Some(&id),
                            "scheduler",
                            json!({"of": t.id(), "attempts": attempts.len()}),
                        )
                        .await?;
                        Ok(Ok(id))
                    }
                    None => Ok(Err("the job is gone".to_string())),
                }
            }
            RetryDecision::InfraError {
                infra_attempts,
                no_host_left,
            } => Ok(Err(if no_host_left {
                format!("{infra_attempts} infrastructure failures and no host left to try")
            } else {
                format!("{infra_attempts} infrastructure failures")
            })),
            RetryDecision::NotInfra => Ok(Err("not an infrastructure failure".to_string())),
        }
    }

    // ---------------------------------------------------------------- plan

    async fn on_plan_done(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        r: &TaskResult,
        now: Ts,
    ) -> Result<()> {
        let job_id = t.spec.job.clone();
        let leg_name = t.meta.leg.clone();
        let ok = r.outcome == TaskOutcome::Completed && r.rc == Some(0);
        if !ok {
            if !r.failed_checks.is_empty() {
                return self.quick_check_failed(eng, t, r, now).await;
            }
            if r.outcome == TaskOutcome::Completed && r.rc.is_some() {
                // The planner says why only in its log (an unknown or empty
                // suite, a scan that failed): show the end of it.
                let why = match self.log_text(t.id()).await {
                    Ok(Some(log)) => why::plan(&log).map(|w| format!("; {w}")),
                    _ => None,
                };
                let why = match why {
                    Some(w) => w,
                    None => self.log_tail(t.id(), 6).await,
                };
                return self
                    .finish_leg(
                        eng,
                        &job_id,
                        &leg_name,
                        Verdict::InfraError,
                        Some(format!("the plan step failed ({}){why}", outcome_text(r))),
                        now,
                    )
                    .await;
            }
            let eligible = self.tagged_machines(builder_tag(t.spec.requirements.arch));
            if let Err(why) = self.retry_infra(eng, t, &eligible, now).await? {
                return self
                    .finish_leg(
                        eng,
                        &job_id,
                        &leg_name,
                        Verdict::InfraError,
                        Some(format!("the plan step: {why}; last: {}", outcome_text(r))),
                        now,
                    )
                    .await;
            }
            return Ok(());
        }
        let Some(key) = r.key.clone() else {
            // Design 8.1: the scan fails closed. Without a key nothing can
            // be addressed, so nothing is tested.
            return self
                .finish_leg(
                    eng,
                    &job_id,
                    &leg_name,
                    Verdict::InfraError,
                    Some("the plan step reported no build key".to_string()),
                    now,
                )
                .await;
        };
        self.db.save_build_key(&key, &r.key_inputs, now).await?;
        if t.spec.env.contains_key(fleet_proto::ENV_LIST_SUITES) {
            // The task's result is the answer: `main_tests` reads it there.
            return self
                .finish_leg(eng, &job_id, &leg_name, Verdict::Pass, None, now)
                .await;
        }
        let mut planned = r.planned.clone();
        self.new_ones_alone(eng, &job_id, &leg_name, &mut planned)
            .await?;
        let Some(job) = eng.jobs.get_mut(&job_id) else {
            return Ok(());
        };
        if job.meta.base_of.is_some() {
            // Whether main fails too is asked for every command alike: a
            // chance failure there must not excuse the lane.
            planned.iter_mut().for_each(|p| p.no_retry = false);
        }
        let only = job.meta.only.get(&leg_name).cloned();
        let Some(leg) = job.legs.get_mut(&leg_name) else {
            return Ok(());
        };
        if leg.state != LegState::Planning {
            return Ok(());
        }
        leg.key = Some(key.clone());
        // A try of the queue's search for what the build or a quick check
        // failed of: the checks have just passed, and no test is asked for.
        if let Some(o) = only
            .as_ref()
            .filter(|o| o.iter().all(|c| super::no_command(c)))
        {
            if o.iter().any(|c| c.starts_with("build:")) {
                leg.build_only = true;
            } else {
                return self
                    .finish_leg(eng, &job_id, &leg_name, Verdict::Pass, None, now)
                    .await;
            }
        }
        if leg.build_only {
            leg.state = LegState::Building;
            let board = leg.board.clone();
            let mut b = self.new_task(job, TaskKind::Build, &leg_name, now);
            b.spec.board = board;
            b.spec.key = Some(key);
            if b.spec.env.contains_key(ENV_COMPARE) {
                // It leaves no images: nobody may wait for them.
                b.spec.key = None;
                b.spec.requirements.pin = job.job.spec.machine.clone();
            }
            let id = b.spec.id.clone();
            job.legs.get_mut(&leg_name).expect("leg exists").build_task = Some(id);
            self.add_task(eng, b).await?;
            return self.save_l(eng, &job_id, &leg_name).await;
        }
        let mut note = None;
        if let Some(only) = only.filter(|o| !o.iter().any(|c| c == "*")) {
            let missing: Vec<&String> = only
                .iter()
                .filter(|c| !planned.iter().any(|p| &p.name == *c))
                .collect();
            if !missing.is_empty() {
                note = Some(format!(
                    "not planned at {}: {}",
                    t.spec.sha.short(),
                    missing
                        .iter()
                        .map(|s| s.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            planned.retain(|p| only.contains(&p.name));
            // A try of the queue's search, which never merges: tests that
            // only a later lane brings do not fail here.
            if planned.is_empty() && job.meta.stage.is_some() {
                return self
                    .finish_leg(eng, &job_id, &leg_name, Verdict::Pass, note, now)
                    .await;
            }
        }
        if planned.is_empty() {
            // The earlier "empty argument list, test nothing, PASS" bug.
            let tail = self.log_tail(t.id(), 6).await;
            let why = match note {
                Some(n) => format!("empty planned command set ({n}): an error, never a PASS{tail}"),
                None => format!("empty planned command set: an error, never a PASS{tail}"),
            };
            return self
                .finish_leg(eng, &job_id, &leg_name, Verdict::InfraError, Some(why), now)
                .await;
        }
        leg.planned = planned.clone();
        leg.state = LegState::Testing;
        leg.note = note;
        // Commands of the other architecture stay in the plan and the
        // ledger, and go to no machine.
        let total = planned.len();
        planned.retain(|p| p.not_applicable.is_none());
        let not_applicable = total - planned.len();
        leg.summary = LedgerSummary {
            planned: total as u32,
            pending: planned.len() as u32,
            not_applicable: not_applicable as u32,
            ..Default::default()
        };
        self.save_l(eng, &job_id, &leg_name).await?;
        self.emit_full(
            "job.planned",
            None,
            Some(&job_id),
            Some(t.id()),
            "scheduler",
            json!({"leg": leg_name, "key": key, "commands": planned.len(),
                   "not_applicable": not_applicable}),
        )
        .await?;
        let Some(planned) = self
            .share_results(eng, &job_id, &leg_name, planned, now)
            .await?
        else {
            return Ok(());
        };
        if planned.is_empty() {
            return self.eval_leg(eng, &job_id, &leg_name, now).await;
        }
        self.make_shards(
            eng,
            &job_id,
            &leg_name,
            planned,
            (vec![], vec![]),
            None,
            false,
            now,
        )
        .await
    }

    /// A quick check failed in the plan step: the commit is at fault, no
    /// other machine need say so, and nothing is built.
    async fn quick_check_failed(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        r: &TaskResult,
        now: Ts,
    ) -> Result<()> {
        let (job_id, leg_name) = (t.spec.job.clone(), t.meta.leg.clone());
        let Some(job) = eng.jobs.get_mut(&job_id) else {
            return Ok(());
        };
        let (base, lane_shas) = (job.meta.base.clone(), job.meta.lane_shas.clone());
        let Some(leg) = job.legs.get_mut(&leg_name) else {
            return Ok(());
        };
        if leg.state != LegState::Planning {
            return Ok(());
        }
        let mut notes = Vec::new();
        let mut mergeable: Vec<String> = lane_shas.keys().cloned().collect();
        for f in &r.failed_checks {
            let command = format!("check:{}", f.check);
            leg.failed.push(command.clone());
            let mut note = format!("{} failed: {}", f.check, f.lines.join(" | "));
            let guilty: Vec<&String> = lane_shas
                .iter()
                .filter(|(_, sha)| f.lanes.contains(sha))
                .map(|(l, _)| l)
                .collect();
            // On a base that fails it too, a lane without it is the repair:
            // it may merge without the others.
            if f.on_base {
                mergeable.retain(|l| !guilty.contains(&l));
            }
            for l in guilty.iter().filter(|_| !f.on_base) {
                let of = leg.blamed.entry(l.to_string()).or_default();
                of.push(format!("{leg_name}: {command}"));
            }
            if !guilty.is_empty() && !f.on_base {
                let names: Vec<&str> = guilty.iter().map(|l| l.as_str()).collect();
                note += &format!("; it fails with {} alone", names.join(", "));
            }
            if let (true, Some(base)) = (f.on_base, &base) {
                let tries = || {
                    vec![fleet_proto::HostTries {
                        machine: r.machine.clone(),
                        failures: 1,
                        tries: 1,
                    }]
                };
                let finding = fleet_proto::BaseFinding {
                    command,
                    base: base.clone(),
                    outcome: fleet_proto::BaseOutcome::FailsToo,
                    lane: tries(),
                    on_base: tries(),
                    passed_on: Vec::new(),
                    tolerated: false,
                    jobs: Vec::new(),
                };
                note += "; it fails on the base too";
                leg.on_base.push(finding);
            }
            notes.push(note);
        }
        if !leg.on_base.is_empty() {
            leg.mergeable = mergeable;
        }
        self.finish_leg(
            eng,
            &job_id,
            &leg_name,
            Verdict::Fail,
            Some(notes.join("; ")),
            now,
        )
        .await?;
        // The other legs have the same tree and would say the same.
        self.fail_fast(eng, &job_id, &leg_name).await
    }

    /// The host classes that test `arch`, best first: classes with an online
    /// machine, then the faster ones.
    async fn shard_classes(
        &self,
        eng: &Engine,
        arch: Arch,
        only: Option<&MachineId>,
    ) -> Vec<ShardClass> {
        let views = self.machines().await;
        let mut cands: Vec<(bool, f64, ShardClass)> = Vec::new();
        for v in &views {
            if only.is_some_and(|m| m != &v.id) {
                continue;
            }
            if !v.tags.contains(&tester_tag(arch)) {
                continue;
            }
            let (Some(info), Some(mc)) = (&v.info, self.cfg.machine(&v.id)) else {
                continue;
            };
            let accel = [
                fleet_proto::Accel::Kvm,
                fleet_proto::Accel::Hvf,
                fleet_proto::Accel::Tcg,
            ]
            .into_iter()
            .find(|a| {
                info.guest_caps
                    .iter()
                    .any(|c| c.arch == arch && c.accel == *a)
            });
            let Some(accel) = accel else { continue };
            let speed = eng.speeds.get(&v.id, SpeedClass::Guest(arch, accel));
            cands.push((
                v.state == MachineState::Online,
                speed,
                ShardClass {
                    class: mc.host_class(),
                    machine: v.id.clone(),
                    arch,
                    accel: Some(accel),
                    has_cargo: info.has_cargo,
                },
            ));
        }
        cands.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then(b.1.total_cmp(&a.1))
                .then(a.2.machine.cmp(&b.2.machine))
        });
        let mut out: Vec<ShardClass> = Vec::new();
        for (_, _, c) in cands {
            if !out.iter().any(|o| o.class == c.class) {
                out.push(c);
            }
        }
        out
    }

    /// Cuts `commands` into test shards of a leg and queues them.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn make_shards(
        &self,
        eng: &mut Engine,
        job_id: &JobId,
        leg_name: &str,
        commands: Vec<PlannedCommand>,
        (avoid, exclude): (Vec<MachineId>, Vec<MachineId>),
        pin: Option<MachineId>,
        rerun: bool,
        now: Ts,
    ) -> Result<()> {
        let Some(arch) = eng
            .jobs
            .get(job_id)
            .and_then(|j| j.legs.get(leg_name))
            .map(|l| l.arch)
        else {
            return Ok(());
        };
        // A job for one machine never leaves it, whatever asked for shards.
        let only = eng
            .jobs
            .get(job_id)
            .and_then(|j| j.job.spec.machine.clone());
        let strict = only.is_some();
        let pin = only.or(pin);
        let classes = self.shard_classes(eng, arch, pin.as_ref()).await;
        // Commands that run alone go first: a host that just built the
        // images is still idle and need not drain for them.
        let (alone, others): (Vec<_>, Vec<_>) = commands
            .iter()
            .cloned()
            .partition(|c| self.cfg.tasks.runs_alone(c));
        let testers = self.testers(arch, None).await;
        let est = Estimator::new(&eng.history, &eng.speeds, &self.cfg.admission);
        let cut_one = |commands: &[PlannedCommand]| {
            if let Some(m) = &pin {
                // Rules for the one machine, which the cut by class below
                // does not know.
                let bad: Vec<String> = commands
                    .iter()
                    .filter_map(|c| {
                        let why = eng.skips.skip_reason(&c.name, &classes[0].class, Some(m))?;
                        Some(format!("{} ({why})", c.name))
                    })
                    .collect();
                if !bad.is_empty() {
                    return Err(if strict {
                        may_not_run(m, &bad)
                    } else {
                        "pinned-host-excluded".to_string()
                    });
                }
                // A re-run on a named host: its class only; what the class
                // may not run falls back to the normal cut.
                match plan_shards(commands, &classes[0], &eng.skips, &est) {
                    Ok(p) if p.excluded.is_empty() => Ok(p.shards),
                    Ok(p) if strict => {
                        let names: Vec<String> = p
                            .excluded
                            .iter()
                            .map(|x| format!("{} ({})", x.command.name, x.reason))
                            .collect();
                        Err(may_not_run(&classes[0].machine, &names))
                    }
                    Ok(_) => Err("pinned-host-excluded".to_string()),
                    Err(e) => Err(e.to_string()),
                }
            } else {
                let shards = plan_shards_for_classes(commands, &classes, &eng.skips, &est)
                    .map(|cs| cs.into_iter().flat_map(|c| c.shards).collect::<Vec<_>>())
                    .map_err(|e| e.to_string())?;
                split_for_machines(shards, |c| {
                    testers
                        .iter()
                        .filter(|t| {
                            eng.skips
                                .skip_reason(&c.name, &t.class, Some(&t.id))
                                .is_none()
                        })
                        .map(|t| t.id.clone())
                        .collect()
                })
            }
        };
        let cut: std::result::Result<Vec<(bool, fleet_sched::Shard)>, String> =
            if classes.is_empty() {
                Err(format!("no registered tester host for {}", arch.as_str()))
            } else {
                [(true, alone), (false, others)]
                    .into_iter()
                    .filter(|(_, c)| !c.is_empty())
                    .map(|(alone, c)| Ok(cut_one(&c)?.into_iter().map(move |s| (alone, s))))
                    .collect::<std::result::Result<Vec<_>, String>>()
                    .map(|v| v.into_iter().flatten().collect())
            };
        let shards = match cut {
            Ok(s) => s,
            Err(e) if e == "pinned-host-excluded" => {
                return Box::pin(self.make_shards(
                    eng,
                    job_id,
                    leg_name,
                    commands,
                    (avoid, exclude),
                    None,
                    rerun,
                    now,
                ))
                .await;
            }
            Err(e) => {
                return self
                    .finish_leg(eng, job_id, leg_name, Verdict::InfraError, Some(e), now)
                    .await;
            }
        };
        for (alone, s) in shards {
            let Some(job) = eng.jobs.get_mut(job_id) else {
                return Ok(());
            };
            let mut t = self.new_task(job, TaskKind::TestShard, leg_name, now);
            t.spec.commands = s.commands;
            t.spec.requirements.pin = pin.clone();
            // A suite with a large guest.
            let large = t.spec.commands.iter();
            let large = large.map(|c| self.cfg.main_tests.mem_mb(&c.suite, arch));
            let mem = &mut t.spec.requirements.mem_mb;
            *mem = large.fold(*mem, u64::max);
            if alone {
                t.spec.requirements.exclusive = Exclusive::Quiet;
            }
            t.meta.avoid = avoid.clone();
            t.meta.skipped_on = exclude.clone();
            t.meta.rerun = rerun;
            self.add_task(eng, t).await?;
        }
        Ok(())
    }

    // ------------------------------------------------------ build and fetch

    async fn unbind(&self, eng: &mut Engine, shard: &TaskId) -> Result<()> {
        if let Some(t) = eng.task_mut(shard) {
            t.meta.bound = None;
            t.meta.wait_for = None;
            t.spec.depends_on.clear();
        }
        self.save_t(eng, shard).await
    }

    /// A build failed, and that says nothing about the commit yet: what
    /// waited for it goes to other machines (the scheduler leaves this one
    /// out for the key). A job tied to the machine has nowhere to go.
    async fn build_elsewhere(
        &self,
        eng: &mut Engine,
        waiters: &[TaskId],
        legs: &BTreeSet<(JobId, String)>,
        r: &TaskResult,
        note: &str,
        now: Ts,
    ) -> Result<()> {
        for w in waiters {
            if let Some(t) = eng.task_mut(w) {
                let pin = &mut t.spec.requirements.pin;
                if pin.as_ref() == Some(&r.machine) {
                    *pin = None;
                }
            }
            self.save_t(eng, w).await?;
        }
        for (j, l) in legs {
            let tied = eng
                .jobs
                .get(j)
                .is_some_and(|j| j.job.spec.machine.as_ref() == Some(&r.machine));
            if tied {
                let why = format!("{note}; the job is only for that machine");
                self.finish_leg(eng, j, l, Verdict::InfraError, Some(why), now)
                    .await?;
            }
        }
        self.emit_full(
            "build.elsewhere",
            Some(&r.machine),
            None,
            Some(&r.task),
            "scheduler",
            json!({"why": note, "legs": legs}),
        )
        .await?;
        Ok(())
    }

    async fn on_prep_done(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        r: &TaskResult,
        now: Ts,
    ) -> Result<()> {
        let id = t.id().clone();
        let arch = t.spec.requirements.arch;
        let what = if t.spec.kind == TaskKind::Build {
            "build"
        } else {
            "fetch"
        };
        let waiters = eng.waiters(&id);
        // (job, leg) pairs this task matters to.
        let mut legs: BTreeSet<(JobId, String)> = waiters
            .iter()
            .filter_map(|w| eng.task(w))
            .map(|w| (w.spec.job.clone(), w.meta.leg.clone()))
            .collect();
        let own_leg_build_only = eng
            .jobs
            .get(&t.spec.job)
            .and_then(|j| j.legs.get(&t.meta.leg))
            .is_some_and(|l| l.build_task.as_ref() == Some(&id));
        if own_leg_build_only {
            legs.insert((t.spec.job.clone(), t.meta.leg.clone()));
        }

        if t.spec.kind == TaskKind::Build {
            self.note_copy(eng, r).await?;
        }
        let completed = r.outcome == TaskOutcome::Completed;
        if completed && r.rc == Some(0) {
            if let (Some(want), Some(got)) = (&t.spec.key, &r.key) {
                if want != got {
                    // Two keys of one sha must match (design 8.1).
                    let plan_inputs = self.db.build_key_inputs(want).await?.unwrap_or_default();
                    let diff = key_input_diff(&plan_inputs, &r.key_inputs);
                    let note = format!(
                        "build key mismatch on {}: plan {} build {}; moved inputs: {}",
                        r.machine,
                        want.as_str().get(..12).unwrap_or(want.as_str()),
                        got.as_str().get(..12).unwrap_or(got.as_str()),
                        if diff.is_empty() {
                            "(no input list)".to_string()
                        } else {
                            diff.join("; ")
                        }
                    );
                    self.emit_full(
                        "build.key-mismatch",
                        Some(&r.machine),
                        Some(&t.spec.job),
                        Some(&id),
                        "scheduler",
                        json!({"plan": want, "build": got, "diff": diff}),
                    )
                    .await?;
                    let jobs: BTreeSet<JobId> = legs.iter().map(|(j, _)| j.clone()).collect();
                    for j in jobs {
                        self.finish_job(
                            eng,
                            &j,
                            Verdict::InfraError,
                            Some(note.clone()),
                            "scheduler",
                        )
                        .await?;
                    }
                    return Ok(());
                }
            }
            if let (TaskKind::Build, None, Some(key)) = (t.spec.kind, &t.spec.board, &t.spec.key) {
                self.clear_builder(eng, &r.machine, arch).await?;
                eng.failed_builds
                    .retain(|f| !(f.machine == r.machine && &f.key == key && f.arch == arch));
                self.blame_builders(eng, key, arch, now).await?;
            }
            if let Some(key) = &t.spec.key {
                let board = t.spec.board.as_deref();
                self.db
                    .save_host_artifact(&r.machine, key, arch, board, r.artifact.as_ref(), now)
                    .await?;
                if !eng.has_artifact(&r.machine, key, arch, board) {
                    eng.host_arts.push((
                        r.machine.clone(),
                        fleet_sched::LocalArtifact {
                            key: key.clone(),
                            arch,
                            board: t.spec.board.clone(),
                        },
                    ));
                }
            }
            // An overflow builder keeps one build tree: it now holds this key.
            if t.spec.kind == TaskKind::Build
                && t.spec.board.is_none()
                && self.cfg.machine(&r.machine).is_some_and(|c| {
                    c.tags
                        .contains(&fleet_proto::MachineTag::OverflowBuilderA64)
                })
            {
                if let Some(key) = &t.spec.key {
                    eng.kept_trees.insert(r.machine.clone(), key.clone());
                    self.db
                        .kv_set(&format!("kept_tree:{}", r.machine), key.as_str())
                        .await?;
                }
            }
            // Shards bound to this very task become plain queued tasks: the
            // image is local now. Shards behind a fetch keep waiting for it.
            for w in &waiters {
                if eng
                    .task(w)
                    .is_some_and(|s| s.meta.wait_for.as_ref() == Some(&id))
                {
                    self.unbind(eng, w).await?;
                }
            }
            if own_leg_build_only {
                self.finish_leg(eng, &t.spec.job, &t.meta.leg, Verdict::Pass, None, now)
                    .await?;
            }
            return Ok(());
        }

        // Fetches that depended on a failed build go with it.
        let dependents: Vec<TaskId> = eng
            .all_tasks()
            .filter(|f| {
                f.is_open()
                    && f.spec.kind == TaskKind::FetchArtifact
                    && f.spec.depends_on.contains(&id)
            })
            .map(|f| f.id().clone())
            .collect();
        for f in &dependents {
            self.cancel_task(eng, f, &format!("its build {id} failed"), now)
                .await?;
        }
        for w in &waiters {
            self.unbind(eng, w).await?;
        }

        if completed && r.rc.is_some() && t.spec.kind == TaskKind::Build {
            // The build ran and failed: the commit does not build.
            let log = self.log_text(&id).await.ok().flatten();
            let why = log.and_then(|l| why::build(&l)).unwrap_or_default();
            let mut note = format!(
                "{what} failed on {} ({}), task {id}{}{why}",
                r.machine,
                outcome_text(r),
                if why.is_empty() { "" } else { ": " },
            );
            if let (None, Some(key)) = (&t.spec.board, &t.spec.key) {
                let failed = super::builders::Failed {
                    key: key.clone(),
                    arch,
                    machine: r.machine.clone(),
                    job: t.spec.job.clone(),
                    task: id.clone(),
                    note: note.clone(),
                };
                let how = r.how.as_deref().unwrap_or_default();
                let refused = how.contains(super::builders::COMPILE_ERROR);
                if self.doubt_builder(eng, failed, refused, now).await? {
                    return self
                        .build_elsewhere(eng, &waiters, &legs, r, &note, now)
                        .await;
                }
                let on: Vec<String> = eng
                    .failed_on(Some(key), arch)
                    .map(MachineId::to_string)
                    .collect();
                if on.len() > 1 {
                    note = format!("{note}; it failed on {}", on.join(" and "));
                }
            }
            for (j, l) in &legs {
                if let Some(leg) = eng.jobs.get_mut(j).and_then(|j| j.legs.get_mut(l)) {
                    leg.failed = vec![format!("build:{}", arch.as_str())];
                }
                self.finish_leg(eng, j, l, Verdict::Fail, Some(note.clone()), now)
                    .await?;
            }
            return Ok(());
        }

        // An overflow build that broke or ran over its limit: the host stays
        // a tester (nothing is counted against it), it only gets no build of
        // this key again. The shards ask anew and a regular builder builds.
        if t.spec.kind == TaskKind::Build && t.meta.overflow.is_some() {
            if let Some(key) = &t.spec.key {
                let pair = (r.machine.clone(), key.clone());
                if !eng.overflow_failed.contains(&pair) {
                    eng.overflow_failed.push(pair);
                }
            }
            // Its tree is in an unknown state: the next build there is cold.
            eng.kept_trees.remove(&r.machine);
            self.db.kv_del(&format!("kept_tree:{}", r.machine)).await?;
            self.emit_full(
                "build.overflow-failed",
                Some(&r.machine),
                Some(&t.spec.job),
                Some(&id),
                "scheduler",
                json!({"outcome": outcome_text(r), "then": "a regular builder builds the key"}),
            )
            .await?;
            return Ok(());
        }

        // Infrastructure: count per leg and host, steer the shards away.
        if matches!(
            &r.outcome,
            TaskOutcome::Infra {
                cause: InfraCause::ImageMismatch,
                ..
            }
        ) {
            self.forget_artifact(eng, t, &r.machine).await?;
        }
        let cfg = &self.cfg.admission;
        // A worker that refuses an image by policy 4.3 was asked for
        // something the scheduler must never ask: an error to see, and that
        // host is not tried again.
        let policy_refusal = matches!(
            &r.outcome,
            TaskOutcome::Infra { cause: InfraCause::PathRefused, detail } if detail.starts_with("image-policy")
        );
        if policy_refusal {
            tracing::error!(machine = %r.machine, task = %id, "image transfer refused by the worker's policy: scheduler bug");
            self.emit_full(
                "scheduler.error",
                Some(&r.machine),
                Some(&t.spec.job),
                Some(&id),
                "scheduler",
                json!({"what": "image offered to a host that does not receive images",
                       "detail": outcome_text(r)}),
            )
            .await?;
        }
        for (j, l) in &legs {
            let Some(leg) = eng.jobs.get_mut(j).and_then(|j| j.legs.get_mut(l)) else {
                continue;
            };
            let n = leg.prep_infra.entry(r.machine.clone()).or_insert(0);
            *n += 1;
            if policy_refusal {
                *n = (*n).max(cfg.infra_max_per_host);
            }
            let per_host = *n;
            let total: u32 = leg.prep_infra.values().sum();
            self.save_l(eng, j, l).await?;
            if total >= cfg.infra_max_total {
                self.finish_leg(
                    eng,
                    j,
                    l,
                    Verdict::InfraError,
                    Some(format!(
                        "{what} failed {total} times for infrastructure reasons; last on {}: {}",
                        r.machine,
                        outcome_text(r)
                    )),
                    now,
                )
                .await?;
                continue;
            }
            let shards: Vec<TaskId> = eng
                .jobs
                .get(j)
                .map(|j| {
                    j.tasks
                        .values()
                        .filter(|s| {
                            s.is_open() && s.spec.kind == TaskKind::TestShard && &s.meta.leg == l
                        })
                        .map(|s| s.id().clone())
                        .collect()
                })
                .unwrap_or_default();
            let mut stranded = false;
            for s in shards {
                if let Some(st) = eng.task_mut(&s) {
                    if st.state != TaskState::Queued {
                        continue;
                    }
                    if per_host >= cfg.infra_max_per_host {
                        if !st.meta.excluded.contains(&r.machine) {
                            st.meta.excluded.push(r.machine.clone());
                        }
                    } else if !st.meta.avoid.contains(&r.machine) {
                        st.meta.avoid.push(r.machine.clone());
                    }
                }
                self.save_t(eng, &s).await?;
                if let Some(st) = eng.task(&s) {
                    let barred = [&st.meta.excluded[..], &st.meta.skipped_on].concat();
                    stranded |= self.hosts_left(eng, st, &barred).await.is_empty();
                }
            }
            if stranded {
                self.finish_leg(
                    eng,
                    j,
                    l,
                    Verdict::InfraError,
                    Some(format!(
                        "{what} failed {total} times for infrastructure reasons and no host is left to try; last on {}: {}",
                        r.machine,
                        outcome_text(r)
                    )),
                    now,
                )
                .await?;
                continue;
            }
            // A build-only leg has no shard to pull the build along: retry it.
            if own_leg_build_only && j == &t.spec.job && l == &t.meta.leg {
                let exclude: Vec<MachineId> = eng.jobs[j].legs[l]
                    .prep_infra
                    .iter()
                    .filter(|(_, n)| **n >= cfg.infra_max_per_host)
                    .map(|(m, _)| m.clone())
                    .collect();
                if let Some(new) = self
                    .respawn(eng, &id, exclude, vec![r.machine.clone()], now)
                    .await?
                {
                    if let Some(leg) = eng.jobs.get_mut(j).and_then(|j| j.legs.get_mut(l)) {
                        leg.build_task = Some(new);
                    }
                    self.save_l(eng, j, l).await?;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn forget_artifact(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        machine: &MachineId,
    ) -> Result<()> {
        let Some(key) = &t.spec.key else {
            return Ok(());
        };
        let arch = t.spec.requirements.arch;
        // A test shard never carries a board; its image set is the plain one.
        let board = t.spec.board.as_deref();
        eng.host_arts.retain(|(m, a)| {
            !(m == machine && &a.key == key && a.arch == arch && a.board.as_deref() == board)
        });
        self.db.drop_host_artifact(machine, key, arch, board).await
    }

    // -------------------------------------------------------------- shards

    async fn on_shard_done(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        r: &TaskResult,
        now: Ts,
    ) -> Result<()> {
        let job_id = t.spec.job.clone();
        let leg_name = t.meta.leg.clone();
        if r.outcome != TaskOutcome::Completed {
            if matches!(
                &r.outcome,
                TaskOutcome::Infra {
                    cause: InfraCause::ImageMismatch,
                    ..
                }
            ) {
                self.forget_artifact(eng, t, &r.machine).await?;
            }
            // The host dropped the images to make room: no fault of anybody
            // and no attempt, unless it goes on like that.
            if images_gone(r) && Self::times_gone(eng, t) <= GONE_MAX {
                let (exclude, avoid) = (t.meta.excluded.clone(), t.meta.avoid.clone());
                self.respawn(eng, t.id(), exclude, avoid, now).await?;
                return Ok(());
            }
            // Design 8.5: re-place elsewhere, 2 per host and 3 in total.
            let eligible = self.hosts_left(eng, t, &t.meta.skipped_on).await;
            if images_gone(r) {
                let note = format!(
                    "shard {}: its images were gone {} times when it was to start; last: {}",
                    t.lineage(),
                    Self::times_gone(eng, t),
                    outcome_text(r)
                );
                return self
                    .finish_leg(
                        eng,
                        &job_id,
                        &leg_name,
                        Verdict::InfraError,
                        Some(note),
                        now,
                    )
                    .await;
            }
            if let Err(why) = self.retry_infra(eng, t, &eligible, now).await? {
                return self
                    .finish_leg(
                        eng,
                        &job_id,
                        &leg_name,
                        Verdict::InfraError,
                        Some(format!(
                            "shard {}: {why}; last: {}",
                            t.lineage(),
                            outcome_text(r)
                        )),
                        now,
                    )
                    .await;
            }
        }
        self.eval_leg(eng, &job_id, &leg_name, now).await
    }

    /// Asks the ledger where a test leg stands and acts on the answer:
    /// re-plan what has no final status, re-run what failed within the
    /// flaky rule, or close the leg with the ledger's verdict.
    pub(crate) async fn eval_leg(
        &self,
        eng: &mut Engine,
        job_id: &JobId,
        leg_name: &str,
        now: Ts,
    ) -> Result<()> {
        let Some(job) = eng.jobs.get(job_id) else {
            return Ok(());
        };
        let Some(leg) = job.legs.get(leg_name) else {
            return Ok(());
        };
        if leg.state != LegState::Testing {
            return Ok(());
        }
        let arch = leg.arch;
        let shards: Vec<&TaskRow> = job
            .tasks
            .values()
            .filter(|t| t.spec.kind == TaskKind::TestShard && t.meta.leg == leg_name)
            .collect();
        let mut reports: Vec<ShardReport> = shards
            .iter()
            .filter(|t| t.state == TaskState::Done)
            .filter_map(|t| {
                t.result
                    .as_ref()
                    .map(|r| ShardReport::from_task(&t.spec, r))
            })
            .collect();
        // A real shard also reports rows nobody planned: the harness's guard
        // lines, its refaudit step, and `fleet:overall[...]` when the
        // harness's own overall line says fail. The ledger compares planned
        // with reported, so they are taken out first: an ok one says
        // nothing, a failed one fails the leg under the name it came with.
        let planned_names: BTreeSet<&str> = leg.planned.iter().map(|c| c.name.as_str()).collect();
        let mut extra_failed: BTreeSet<String> = BTreeSet::new();
        for rep in &mut reports {
            rep.results.retain(|c| {
                if planned_names.contains(c.name.as_str()) {
                    return true;
                }
                if c.status == CommandStatus::Fail {
                    extra_failed.insert(c.name.clone());
                }
                false
            });
        }
        let in_flight: BTreeSet<&str> = shards
            .iter()
            .filter(|t| t.is_open())
            .flat_map(|t| t.spec.commands.iter().map(|c| c.name.as_str()))
            .chain(leg.awaits.keys().map(String::as_str))
            .collect();
        // Skips are settled here, because only the server knows which
        // machines are left to ask.
        let mut settled = leg.skipped.clone();
        let mut v =
            fleet_sched::verdict_with_skips(&leg.planned, &reports, &self.cfg.admission, &settled);
        let testers = self.testers(arch, job.job.spec.machine.as_ref()).await;
        if let Ok(first) = &v {
            let known = settled.len();
            for (name, skips) in &first.skip_reports {
                let Some(cmd) = leg.planned.iter().find(|c| &c.name == name) else {
                    continue;
                };
                if !in_flight.contains(name.as_str()) {
                    if let Some(s) = self.settle_skip(eng, arch, cmd, skips, &testers) {
                        settled.insert(name.clone(), s);
                    }
                }
            }
            if settled.len() > known {
                v = fleet_sched::verdict_with_skips(
                    &leg.planned,
                    &reports,
                    &self.cfg.admission,
                    &settled,
                );
            }
        }
        let v = match v {
            Ok(v) => v,
            Err(e) => {
                return self
                    .finish_leg(
                        eng,
                        job_id,
                        leg_name,
                        Verdict::InfraError,
                        Some(format!("ledger: {e}")),
                        now,
                    )
                    .await;
            }
        };
        let mut summary = LedgerSummary {
            planned: leg.planned.len() as u32,
            ..Default::default()
        };
        let taken: BTreeSet<&str> = shards
            .iter()
            .filter(|t| t.meta.taken_from.is_some())
            .flat_map(|t| t.spec.commands.iter().map(|c| c.name.as_str()))
            .collect();
        for (name, cv) in &v.commands {
            let passed = matches!(cv, CommandVerdict::Ok | CommandVerdict::FlakyOk { .. });
            summary.taken_over += u32::from(passed && taken.contains(name.as_str()));
            match cv {
                CommandVerdict::Ok => summary.ok += 1,
                CommandVerdict::FlakyOk { .. } => summary.flaky_ok += 1,
                CommandVerdict::Failed { .. } => summary.failed += 1,
                CommandVerdict::NotApplicable { .. } => summary.not_applicable += 1,
                CommandVerdict::Skipped { accepted, .. } => {
                    summary.skipped += 1;
                    summary.unexpected_skips += u32::from(!accepted);
                }
                _ => summary.pending += 1,
            }
        }
        let by_name: BTreeMap<&str, &PlannedCommand> =
            leg.planned.iter().map(|c| (c.name.as_str(), c)).collect();
        // A command that skipped itself goes where it was not tried yet, so
        // it is cut into shards apart from the others.
        let mut skip_replans: BTreeMap<Vec<MachineId>, Vec<PlannedCommand>> = BTreeMap::new();
        for (n, skips) in &v.skip_reports {
            if let (false, Some(c)) = (in_flight.contains(n.as_str()), by_name.get(n.as_str())) {
                let mut tried: Vec<MachineId> = skips.iter().map(|(m, _)| m.clone()).collect();
                tried.sort();
                tried.dedup();
                skip_replans.entry(tried).or_default().push((*c).clone());
            }
        }
        let replan: Vec<PlannedCommand> = v
            .replan
            .iter()
            .filter(|n| !in_flight.contains(n.as_str()) && !v.skip_reports.contains_key(*n))
            .filter_map(|n| by_name.get(n.as_str()).map(|c| (*c).clone()))
            .collect();
        // One that ran out of time runs by itself: it would take the others
        // of its shard with it again.
        let (slow, rest): (Vec<PlannedCommand>, Vec<PlannedCommand>) = replan
            .into_iter()
            .partition(|c| timeouts(&reports, &c.name).next().is_some());
        // Each with the hosts that were given the commands and gave no final
        // status.
        let replan: Vec<(Vec<MachineId>, Vec<PlannedCommand>)> = std::iter::once(rest)
            .chain(slow.into_iter().map(|c| vec![c]))
            .filter(|cmds| !cmds.is_empty())
            .map(|cmds| {
                let mut avoid: Vec<MachineId> = Vec::new();
                for r in &reports {
                    if r.planned.iter().any(|p| cmds.iter().any(|c| &c.name == p))
                        && !avoid.contains(&r.machine)
                    {
                        avoid.push(r.machine.clone());
                    }
                }
                (avoid, cmds)
            })
            .collect();
        let out_of_time: Vec<String> = v
            .failed
            .iter()
            .filter_map(|n| timeout_note(&reports, n))
            .collect();
        // Where each one is to run again; commands that run alone apart from
        // the others.
        let mut reruns: BTreeMap<
            (MachineId, bool, Vec<MachineId>),
            (FlakyHostChoice, bool, Vec<PlannedCommand>),
        > = BTreeMap::new();
        let mut tried_by: BTreeMap<String, Vec<MachineId>> = BTreeMap::new();
        let mut stalls: BTreeSet<String> = BTreeSet::new();
        // Failures nobody is left to try again, with the reason.
        let mut stands: BTreeMap<String, String> = BTreeMap::new();
        for n in v.rerun.iter().filter(|n| !in_flight.contains(n.as_str())) {
            if let (
                Some(CommandVerdict::NeedsRerun {
                    failed_on,
                    failures,
                    stalled,
                }),
                Some(c),
            ) = (v.commands.get(n), by_name.get(n.as_str()))
            {
                let alone = self.cfg.tasks.runs_alone(c);
                let mut hosts = self
                    .flaky_hosts(eng, arch, alone, c, job.job.spec.machine.as_ref())
                    .await;
                // The machines with this answer, in whole reports: the ledger
                // does not read the others either.
                let answered = |status: CommandStatus| -> Vec<MachineId> {
                    let ms: BTreeSet<&MachineId> = reports
                        .iter()
                        .filter(|r| r.defect().is_none())
                        .filter(|r| r.results.iter().any(|c| &c.name == n && c.status == status))
                        .map(|r| &r.machine)
                        .collect();
                    ms.into_iter().cloned().collect()
                };
                // One that skipped it has given its answer.
                let skippers = answered(CommandStatus::Skip);
                hosts.retain(|h| !skippers.contains(&h.id));
                // One that is not online is waited for only if it ran the
                // command before.
                let mut failed = answered(CommandStatus::Fail);
                // Its last failure can be one of its time or of a stalled host.
                if !failed.contains(failed_on) {
                    failed.push(failed_on.clone());
                }
                let left = testers
                    .iter()
                    .any(|t| (t.online || failed.contains(&t.id)) && t.may_run(eng, c, &skippers));
                if !skippers.is_empty() && !left {
                    stands.insert(n.clone(), stands_note(n, &failed, &skippers));
                    continue;
                }
                // Also a machine that skipped it or gave no proper report.
                let mut tried: Vec<MachineId> = reports
                    .iter()
                    .filter(|r| r.planned.contains(n))
                    .map(|r| r.machine.clone())
                    .collect();
                tried.sort();
                tried.dedup();
                let choice = flaky_rerun_host(
                    arch,
                    *failures,
                    failed_on,
                    *stalled,
                    &tried,
                    &hosts,
                    &self.cfg.admission,
                );
                tried_by.insert(n.clone(), tried);
                if *stalled {
                    stalls.insert(n.clone());
                }
                let free = hosts.iter().any(|h| h.free && &h.id == choice.machine());
                reruns
                    .entry((choice.machine().clone(), alone, skippers))
                    .or_insert_with(|| (choice, free, Vec::new()))
                    .2
                    .push((*c).clone());
            }
        }
        let idle = in_flight.is_empty()
            && replan.is_empty()
            && skip_replans.is_empty()
            && reruns.is_empty();
        let outcome = v.outcome;
        let mut failed = v.failed.clone();
        failed.extend(extra_failed.iter().cloned());
        failed.extend(stands.keys().cloned());
        summary.failed += (extra_failed.len() + stands.len()) as u32;
        summary.pending -= stands.len() as u32;
        let flaky_ok = v.flaky_ok.clone();
        let unrunnable = v.unrunnable.clone();
        let skip_list = |accepted: bool| -> String {
            settled
                .iter()
                .filter(|(n, s)| s.accepted == accepted && v.skipped.contains(n))
                .map(|(n, s)| format!("{n} ({})", s.reason))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let (accepted, unexpected) = (skip_list(true), skip_list(false));
        let defects = v.incomplete_shards.clone();

        let leg = eng
            .jobs
            .get_mut(job_id)
            .and_then(|j| j.legs.get_mut(leg_name))
            .expect("checked above");
        leg.summary = summary;
        leg.failed = failed;
        leg.flaky_ok = flaky_ok;
        leg.skipped = settled;
        self.save_l(eng, job_id, leg_name).await?;

        // A skip is never tried again on the machine that gave it while
        // another one is left (that is why it is not final): not as a wish
        // that gives way after a while, but as a rule.
        let replans = replan
            .into_iter()
            .map(|(avoid, cmds)| ((avoid, vec![]), cmds))
            .chain(
                skip_replans
                    .into_iter()
                    .map(|(tried, cmds)| ((tried.clone(), tried), cmds)),
            );
        for ((avoid, exclude), replan) in replans {
            self.emit_full(
                "job.replan",
                None,
                Some(job_id),
                None,
                "scheduler",
                json!({"leg": leg_name, "commands": replan.iter().map(|c| &c.name).collect::<Vec<_>>(),
                       "avoid": avoid, "incomplete_shards": defects}),
            )
            .await?;
            self.make_shards(
                eng,
                job_id,
                leg_name,
                replan,
                (avoid, exclude),
                None,
                false,
                now,
            )
            .await?;
        }
        for ((machine, _, skippers), (choice, free, cmds)) in reruns {
            let names: Vec<&String> = cmds.iter().map(|c| &c.name).collect();
            let mut tried: Vec<MachineId> = names
                .iter()
                .filter_map(|n| tried_by.get(*n))
                .flatten()
                .cloned()
                .collect();
            tried.sort();
            tried.dedup();
            let stalled: Vec<_> = names.iter().filter(|n| stalls.contains(**n)).collect();
            self.emit_full(
                "job.flaky-rerun",
                Some(&machine),
                Some(job_id),
                None,
                "scheduler",
                json!({"leg": leg_name, "tried_on": tried, "choice": choice, "commands": names,
                       "host_stalled": stalled}),
            )
            .await?;
            // Should the machine not take it after all, then rather one that
            // has not tried it.
            let avoid = match choice {
                FlakyHostChoice::OtherHost(_) => tried,
                _ => vec![],
            };
            // Only to a machine that can start it now, and not to a slow one:
            // else it goes where it is done first, and that can be the same.
            let pin = free.then_some(machine);
            // Where it skipped itself it never goes again, also not while the
            // chosen machine is busy.
            self.make_shards(
                eng,
                job_id,
                leg_name,
                cmds,
                (avoid, skippers),
                pin,
                true,
                now,
            )
            .await?;
        }
        if !idle {
            return Ok(());
        }
        let (verdict, note) = match outcome {
            // The ledger still wants the re-runs.
            _ if !stands.is_empty() => (
                Verdict::Fail,
                Some(stands.into_values().collect::<Vec<_>>().join("; ")),
            ),
            LedgerOutcome::Pass if !extra_failed.is_empty() => (
                Verdict::Fail,
                Some(format!(
                    "failed outside the plan: {}",
                    extra_failed.iter().cloned().collect::<Vec<_>>().join(", ")
                )),
            ),
            LedgerOutcome::Pass => (Verdict::Pass, None),
            LedgerOutcome::Fail => (Verdict::Fail, None),
            LedgerOutcome::InfraError if !unrunnable.is_empty() => (
                Verdict::InfraError,
                Some(format!(
                    "no final status after {} tries: {}",
                    self.cfg.admission.max_replans,
                    unrunnable.join(", ")
                )),
            ),
            LedgerOutcome::InfraError if !unexpected.is_empty() => (Verdict::InfraError, None),
            LedgerOutcome::InfraError => (
                Verdict::InfraError,
                Some("nothing was tested: no command of the leg ran".to_string()),
            ),
            LedgerOutcome::Incomplete => (
                Verdict::InfraError,
                Some("the ledger is incomplete and nothing is left to run".to_string()),
            ),
        };
        let mut notes: Vec<String> = note.into_iter().collect();
        notes.extend(out_of_time);
        let leg = eng.jobs.get(job_id).and_then(|j| j.legs.get(leg_name));
        notes.extend(leg.and_then(|l| super::alone::note(&l.planned, &l.failed)));
        if !unexpected.is_empty() {
            notes.push(format!("skipped everywhere, unexpected: {unexpected}"));
        }
        if !accepted.is_empty() {
            notes.push(format!("skipped: {accepted}"));
        }
        let note = (!notes.is_empty()).then(|| notes.join("; "));
        if verdict == Verdict::Fail {
            // Its other commands: could the leg have passed without these?
            let mut rest = Vec::new();
            if !unrunnable.is_empty() {
                rest.push(format!("no final status: {}", unrunnable.join(", ")));
            }
            if !unexpected.is_empty() {
                rest.push(format!("skipped, unexpected: {unexpected}"));
            }
            let rest = (!rest.is_empty()).then(|| rest.join("; "));
            if self
                .ask_base(eng, job_id, leg_name, note.clone(), rest, now)
                .await?
            {
                return Ok(());
            }
        }
        self.finish_leg(eng, job_id, leg_name, verdict, note, now)
            .await
    }

    /// The machines that may still take a shard: not `barred`, and allowed to
    /// run every command of it. Also those that are not online.
    async fn hosts_left(&self, eng: &Engine, t: &TaskRow, barred: &[MachineId]) -> Vec<MachineId> {
        let only = eng
            .jobs
            .get(&t.spec.job)
            .and_then(|j| j.job.spec.machine.as_ref());
        self.testers(t.spec.requirements.arch, only)
            .await
            .into_iter()
            .filter(|m| t.spec.commands.iter().all(|c| m.may_run(eng, c, barred)))
            .map(|m| m.id)
            .collect()
    }

    /// The configured testers of `arch` with whether they can take work now.
    async fn testers(&self, arch: Arch, only: Option<&MachineId>) -> Vec<Tester> {
        self.machine_states()
            .await
            .into_iter()
            .filter(|(v, _)| v.tags.contains(&tester_tag(arch)) && only.is_none_or(|m| m == &v.id))
            .filter_map(|(v, connected)| {
                Some(Tester {
                    class: self.cfg.machine(&v.id)?.host_class(),
                    has_cargo: v.info.as_ref().is_some_and(|i| i.has_cargo),
                    online: connected && v.state == MachineState::Online,
                    id: v.id,
                })
            })
            .collect()
    }

    /// The final word on a command that skipped itself, or `None` while a
    /// machine is left that could run it (design 8.4).
    ///
    /// It is final when every online machine that may run the command was
    /// tried (a machine that skipped it is never given it again, so the
    /// others are waited for, however busy they are); or at the first skip when the config says that the skip depends on
    /// the architecture alone. Machines that were not online are named in
    /// the reason. Whether the skip is accepted is for the config to say
    /// ([`AcceptedSkip`](crate::config::AcceptedSkip)).
    fn settle_skip(
        &self,
        eng: &Engine,
        arch: Arch,
        cmd: &PlannedCommand,
        skips: &[(MachineId, String)],
        testers: &[Tester],
    ) -> Option<SettledSkip> {
        let config = self.cfg.tasks.accepted_skip(&cmd.name, arch);
        let tried: Vec<MachineId> = skips.iter().map(|(m, _)| m.clone()).collect();
        let left: Vec<&Tester> = testers
            .iter()
            .filter(|t| t.may_run(eng, cmd, &tried))
            .collect();
        let whole_arch = config.is_some_and(|c| c.whole_arch);
        if !whole_arch && left.iter().any(|t| t.online) {
            return None;
        }
        let mut reasons: Vec<&str> = skips.iter().map(|(_, r)| r.as_str()).collect();
        reasons.dedup();
        let mut reason = match reasons[..] {
            [one] => one.to_string(),
            _ => skips
                .iter()
                .map(|(m, r)| format!("{m}: {r}"))
                .collect::<Vec<_>>()
                .join("; "),
        };
        if !whole_arch && !left.is_empty() {
            let names: Vec<&str> = left.iter().map(|t| t.id.as_str()).collect();
            reason += &format!("; not tried on {}", names.join(", "));
        }
        Some(SettledSkip {
            reason,
            accepted: config.is_some(),
        })
    }

    /// The last lines of a task's log as a note suffix ("" without a log).
    pub(super) async fn log_tail(&self, task: &TaskId, lines: usize) -> String {
        let text = match self.log_text(task).await {
            Ok(Some(t)) => t,
            _ => return String::new(),
        };
        let tail: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
        if tail.is_empty() {
            return String::new();
        }
        let from = tail.len().saturating_sub(lines);
        let joined: String = tail[from..].join(" | ");
        let short: String = joined
            .chars()
            .rev()
            .take(600)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        format!("; log: {short}")
    }

    /// The machines a flaky re-run could go to, with whether they are free:
    /// for one that runs `alone`, whether nothing runs there.
    /// Only those that may run `cmd`, and only `only` if the job is tied to it.
    async fn flaky_hosts(
        &self,
        eng: &Engine,
        arch: Arch,
        alone: bool,
        cmd: &PlannedCommand,
        only: Option<&MachineId>,
    ) -> Vec<FlakyHost> {
        let mut out = Vec::new();
        for v in self.machines().await {
            if !v.tags.contains(&tester_tag(arch)) || v.state != MachineState::Online {
                continue;
            }
            let Some(mc) = self.cfg.machine(&v.id) else {
                continue;
            };
            let has_cargo = v.info.as_ref().is_some_and(|i| i.has_cargo);
            let skipped = eng
                .skips
                .skip_reason(&cmd.name, &mc.host_class(), Some(&v.id));
            if only.is_some_and(|m| m != &v.id)
                || (cmd.needs_cargo && !has_cargo)
                || skipped.is_some()
            {
                continue;
            }
            let active = || {
                eng.all_tasks()
                    .filter(|t| t.is_active() && t.machine.as_ref() == Some(&v.id))
            };
            let guests: u32 = active().map(|t| t.spec.requirements.guests).sum();
            // Emulated: many times slower than elsewhere.
            let slow = v.info.as_ref().is_some_and(|i| {
                let of = |a| i.guest_caps.iter().any(|c| c.arch == arch && c.accel == a);
                of(fleet_proto::Accel::Tcg)
                    && !of(fleet_proto::Accel::Kvm)
                    && !of(fleet_proto::Accel::Hvf)
            });
            out.push(FlakyHost {
                id: v.id.clone(),
                class: mc.host_class(),
                free: if slow {
                    false
                } else if alone {
                    active().next().is_none()
                } else {
                    guests < v.policy.max_guests
                },
            });
        }
        out
    }

    // ---------------------------------------------------- legs and the job

    pub(crate) async fn cancel_task(
        &self,
        eng: &mut Engine,
        id: &TaskId,
        reason: &str,
        now: Ts,
    ) -> Result<()> {
        let Some(t) = eng.task_mut(id) else {
            return Ok(());
        };
        if !t.is_open() {
            return Ok(());
        }
        let active = t.is_active();
        let machine = t.machine.clone();
        t.state = TaskState::Cancelled;
        t.finished = Some(now);
        t.lease_expires = None;
        t.meta.cancel_reason = Some(reason.to_string());
        self.save_t(eng, id).await?;
        self.db.close_log(id, now).await?;
        if let (true, Some(m)) = (active, machine) {
            self.send_to(
                &m,
                ServerMsg::Cancel {
                    task: id.clone(),
                    reason: reason.to_string(),
                },
            )
            .await;
        }
        Ok(())
    }

    /// Closes a leg with its verdict and stops what it no longer needs.
    pub(crate) async fn finish_leg(
        &self,
        eng: &mut Engine,
        job_id: &JobId,
        leg_name: &str,
        verdict: Verdict,
        note: Option<String>,
        now: Ts,
    ) -> Result<()> {
        let Some(job) = eng.jobs.get_mut(job_id) else {
            return Ok(());
        };
        let Some(leg) = job.legs.get(leg_name) else {
            return Ok(());
        };
        if leg.state == LegState::Done {
            return Ok(());
        }
        let taken = Self::taken_over(job, leg);
        let note = match &leg.same_as {
            None if !taken.is_empty() => {
                let n: usize = taken.iter().map(|t| t.commands.len()).sum();
                let from: Vec<String> = taken
                    .iter()
                    .map(|t| format!("{} from {}", t.commands.len(), t.from))
                    .collect();
                let text = format!(
                    "{n} of {} results taken over, not run here: {}",
                    leg.planned.len(),
                    from.join(", ")
                );
                Some(note.map_or(text.clone(), |n| format!("{n}; {text}")))
            }
            _ => note,
        };
        let leg = job.legs.get_mut(leg_name).expect("just read");
        leg.state = LegState::Done;
        leg.verdict = Some(verdict);
        if let Some(n) = note {
            leg.note = Some(match leg.note.take() {
                Some(old) => format!("{old}; {n}"),
                None => n,
            });
        }
        let build_task = leg.build_task.clone();
        let note = leg.note.clone();
        let summary = leg.summary.text();
        let full_rpi5 = leg_name == super::LEG_RPI5_BUILD && verdict == Verdict::Pass;
        let stop: Vec<TaskId> = job
            .tasks
            .values()
            .filter(|t| {
                t.is_open()
                    && t.meta.leg == leg_name
                    && (matches!(t.spec.kind, TaskKind::Plan | TaskKind::TestShard)
                        || build_task.as_ref() == Some(t.id()))
            })
            .map(|t| t.id().clone())
            .collect();
        self.save_l(eng, job_id, leg_name).await?;
        if full_rpi5 {
            self.note_rpi5_pass(eng, job_id, now).await?;
        }
        for id in stop {
            self.cancel_task(eng, &id, "its leg has ended", now).await?;
        }
        self.emit_full(
            "job.leg-done",
            None,
            Some(job_id),
            None,
            "scheduler",
            json!({"leg": leg_name, "verdict": verdict, "note": note, "summary": summary}),
        )
        .await?;
        let all_done = eng
            .jobs
            .get(job_id)
            .is_some_and(|j| j.legs.values().all(|l| l.state == LegState::Done));
        if all_done {
            let legs = &eng.jobs[job_id].legs;
            let any = |v: Verdict| legs.values().any(|l| l.verdict == Some(v));
            let verdict = if any(Verdict::Fail) {
                Verdict::Fail
            } else if any(Verdict::InfraError) || legs.is_empty() {
                Verdict::InfraError
            } else if any(Verdict::Inconclusive) {
                Verdict::Inconclusive
            } else {
                Verdict::Pass
            };
            self.finish_job(eng, job_id, verdict, None, "scheduler")
                .await?;
        }
        Ok(())
    }

    fn finish_job_boxed<'a>(
        &'a self,
        eng: &'a mut Engine,
        id: JobId,
        verdict: Verdict,
        note: Option<String>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Option<Job>>> + Send + 'a>> {
        Box::pin(async move { self.finish_job(eng, &id, verdict, note, "scheduler").await })
    }

    /// Ends a job: stops its tasks, writes the verdict and the flake
    /// ledger, and drops it from memory.
    pub(crate) async fn finish_job(
        &self,
        eng: &mut Engine,
        id: &JobId,
        verdict: Verdict,
        note: Option<String>,
        actor: &str,
    ) -> Result<Option<Job>> {
        let now = self.clock.now();
        let Some(job) = eng.jobs.get(id) else {
            return Ok(None);
        };
        let open: Vec<TaskId> = job
            .tasks
            .values()
            .filter(|t| t.is_open())
            .map(|t| t.id().clone())
            .collect();
        for tid in open {
            let kind = eng.task(&tid).map(|t| t.spec.kind);
            let heir = if matches!(kind, Some(TaskKind::Build | TaskKind::FetchArtifact)) {
                eng.waiters(&tid)
                    .iter()
                    .filter_map(|w| eng.task(w))
                    .map(|w| w.spec.job.clone())
                    .find(|j| j != id)
            } else {
                None
            };
            match heir {
                Some(heir) => {
                    // Another job waits for this build: it moves there.
                    let mut t = eng
                        .jobs
                        .get_mut(id)
                        .and_then(|j| j.tasks.remove(&tid))
                        .expect("listed above");
                    t.spec.job = heir.clone();
                    self.db.save_task(&t).await?;
                    eng.task_job.insert(tid.clone(), heir.clone());
                    if let Some(h) = eng.jobs.get_mut(&heir) {
                        h.tasks.insert(tid, t);
                    }
                }
                None => {
                    self.cancel_task(eng, &tid, "its job has ended", now)
                        .await?;
                }
            }
        }
        let rec = eng.jobs.get_mut(id).expect("checked above");
        rec.job.state = if verdict == Verdict::Cancelled {
            JobState::Cancelled
        } else {
            JobState::Finished
        };
        rec.job.verdict = Some(verdict);
        rec.job.finished = Some(now);
        let mut notes: Vec<String> = rec.job.note.take().into_iter().collect();
        notes.extend(note);
        for l in rec.legs.values() {
            if let Some(n) = &l.note {
                notes.push(format!("{}: {n}", l.leg));
            }
        }
        rec.job.note = (!notes.is_empty()).then(|| notes.join("; "));
        let rec = rec.clone();
        let mut summary = LedgerSummary::default();
        rec.legs.values().for_each(|l| summary.add(&l.summary));
        self.db.save_job(&rec.job, &rec.meta).await?;
        self.note_main_results(&rec);

        if matches!(verdict, Verdict::Pass | Verdict::Fail) {
            for leg in rec.legs.values() {
                for cmd in &leg.flaky_ok {
                    let runs = || {
                        rec.tasks
                            .values()
                            .filter(|t| t.meta.leg == leg.leg)
                            .filter_map(|t| t.result.as_ref())
                            .flat_map(|r| r.commands.iter())
                    };
                    let host = runs()
                        .find(|c| {
                            &c.name == cmd
                                && (c.prior_failures > 0
                                    || matches!(
                                        c.status,
                                        CommandStatus::Fail | CommandStatus::Timeout
                                    ))
                        })
                        .map(|c| c.ran_host.clone());
                    let (failures, tries) = tries_of(runs(), cmd);
                    self.db
                        .add_flake(now, id, cmd, leg.arch, host.as_ref(), (failures, tries))
                        .await?;
                    self.emit_full(
                        "job.flaky-ok",
                        host.as_ref(),
                        Some(id),
                        None,
                        "scheduler",
                        json!({"leg": leg.leg, "command": cmd, "failures": failures, "tries": tries}),
                    )
                    .await?;
                    self.note_never(cmd, leg.arch, id).await?;
                }
            }
            if rec.legs.values().any(|l| !l.flaky_ok.is_empty()) {
                for f in self.db.flakes(now - WEEK_S, CHRONIC_AT).await? {
                    let mine = rec
                        .legs
                        .values()
                        .any(|l| l.arch == f.arch && l.flaky_ok.contains(&f.command));
                    // Raised once, when the count reaches the line.
                    if mine && f.count_7d == CHRONIC_AT {
                        self.emit_full(
                            "flake.chronic",
                            None,
                            Some(id),
                            None,
                            "scheduler",
                            json!({"command": f.command, "arch": f.arch, "count_7d": f.count_7d}),
                        )
                        .await?;
                    }
                }
            }
        }
        for l in self.db.leases().await? {
            // A machine held for shards that run alone is opened by the next
            // scheduling pass, unless shards of other jobs wait for it.
            if rec.tasks.contains_key(&l.holder) && !eng.quiet.contains_key(&l.machine) {
                self.db.drop_lease(&l.resource).await?;
                self.emit_full(
                    "lease.released",
                    Some(&l.machine),
                    None,
                    Some(&l.holder),
                    "scheduler",
                    json!({"kind": l.kind}),
                )
                .await?;
            }
        }
        for tid in rec.tasks.keys() {
            eng.task_job.remove(tid);
            eng.waiting.remove(tid);
        }
        eng.jobs.remove(id);
        self.emit_full(
            "job.finished",
            None,
            Some(id),
            None,
            actor,
            json!({"verdict": verdict, "note": rec.job.note, "summary": summary.text(), "kind": rec.job.spec.kind,
                   "seconds": now - rec.job.created}),
        )
        .await?;
        // A batch that is over has no more questions to its base.
        let asked: Vec<JobId> = eng
            .jobs
            .values()
            .filter(|j| j.meta.base_of.as_ref() == Some(id))
            .map(|j| j.job.id.clone())
            .collect();
        for j in asked {
            let why = Some(format!("{id} has ended"));
            self.finish_job_boxed(eng, j, Verdict::Cancelled, why)
                .await?;
        }
        if let (Some(parent), Some(leg)) = (&rec.meta.base_of, &rec.meta.base_leg) {
            self.base_answered(eng, parent.clone(), leg.clone(), now)
                .await?;
        }
        Ok(Some(rec.job))
    }
}
