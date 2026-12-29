//! The scheduling pass (design 7.2): builds the scheduler's snapshot from
//! the engine and the hub, runs `fleet_sched::plan`, and carries out what it
//! decides: offers under a lease, lease renewals and expiry, soak
//! preemption, exclusive leases, and the builds and fetches a placement
//! needs (policy 4.3).
//!
//! A test shard needs its host's own build, so a shard the scheduler places
//! on a host without the image is *bound* to that host while a `Build` (or,
//! on one that receives images, a `FetchArtifact`) runs there. Bound shards are looked at again
//! in a second pass each tick and move to another host when that gives an
//! earlier estimated finish (7.2.5).

use super::types::TaskRow;
use super::{builder_tag, Engine, LEASE_S, REFUSAL_BACKOFF_S};
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    Accel, Exclusive, JobId, MachineId, MachineState, ServerMsg, TaskId, TaskKind, TaskOutcome,
    TaskState, Ts, Verdict,
};
use fleet_sched::{
    asked_seconds, command_timeout_s, declared_limit_s, ActiveTask, Decision, Estimator, HeldLease,
    HostState, ImageSource, LocalArtifact, QueuedTask, SchedState, SpeedClass, WaitingBuild,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// Added to the priority of a compile check, within its class.
const CHECK_PRIORITY: i32 = 1000;

/// What a worker adds to a command's limit for a boot (its `boot_timeout_s`
/// by default).
const BOOT_MARGIN_S: u64 = 900;

impl Core {
    /// One scheduling pass. Runs on every relevant event and from the tick.
    pub async fn schedule(&self) -> Result<()> {
        let mut eng = self.engine.lock().await;
        self.schedule_locked(&mut eng).await
    }

    pub(crate) async fn schedule_locked(&self, eng: &mut Engine) -> Result<()> {
        let now = self.clock.now();
        self.lease_upkeep(eng, now).await?;
        self.base_upkeep(eng, now).await?;
        self.serve_waiting(eng, now).await?;
        self.perf_upkeep(eng, now).await?;
        if !eng.has_work() {
            eng.idle.clear();
            eng.waiting.clear();
            self.release_strays(eng, now).await?;
            return Ok(());
        }
        // A placement can create a build, and a build wants placing too.
        for _ in 0..4 {
            self.refresh(eng, now).await?;
            let before = eng.task_job.len();
            let state = self.sched_state(eng, now, false).await?;
            let plan = fleet_sched::plan(&state);
            for d in &plan.decisions {
                self.apply(eng, &state, d, now).await?;
            }
            let mut idle = plan.idle_while_work_waits.clone();
            for x in &plan.stalled {
                let empty = state.host(&x.machine).is_some_and(|h| h.active.is_empty());
                if empty && !idle.contains(&x.machine) {
                    idle.push(x.machine.clone());
                }
            }
            let stalled: Vec<(TaskId, MachineId)> = plan
                .stalled
                .iter()
                .map(|x| (x.task.clone(), x.machine.clone()))
                .collect();
            let any = !idle.is_empty() || !stalled.is_empty();
            if any && (idle != eng.idle || stalled != eng.stalled) {
                let tasks: Vec<_> = plan
                    .stalled
                    .iter()
                    .map(
                        |x| json!({"task": x.task, "machine": x.machine, "why": x.why.to_string()}),
                    )
                    .collect();
                self.emit_full(
                    "sched.idle-while-work-waits",
                    None,
                    None,
                    None,
                    "scheduler",
                    json!({"machines": idle, "tasks": tasks}),
                )
                .await?;
            }
            eng.stalled = stalled;
            eng.idle = idle;
            eng.waiting = plan
                .waiting
                .into_iter()
                .map(|w| (w.task.clone(), w))
                .collect();
            let freed = self.leave_dead_ends(eng, &state, now).await?;
            // A machine that was opened again can take what just waited.
            let opened = self.release_strays(eng, now).await?;
            if eng.task_job.len() == before && !opened && !freed {
                break;
            }
        }
        // Second pass: shards bound to a host that still builds or fetches.
        if eng.all_tasks().any(is_bound) {
            let state = self.sched_state(eng, now, true).await?;
            let plan = fleet_sched::plan(&state);
            for d in &plan.decisions {
                if let Decision::Place {
                    task,
                    machine,
                    accel,
                    image,
                    est_finish_s,
                    extra,
                    ..
                } = d
                {
                    if let Some(t) = eng.task_mut(task) {
                        t.meta.extra = *extra;
                    }
                    self.consider_move(
                        eng,
                        &state,
                        task,
                        machine,
                        *accel,
                        *image,
                        *est_finish_s,
                        now,
                    )
                    .await?;
                }
            }
        }
        self.drop_orphans(eng, now).await?;
        self.bump();
        Ok(())
    }

    /// Disk a transfer of an image set of `arch` to `machine` needs.
    fn fetch_disk_mb(&self, eng: &Engine, machine: &MachineId, arch: fleet_proto::Arch) -> u64 {
        let td = &self.cfg.tasks;
        let base = eng
            .host_arts
            .iter()
            .any(|(m, a)| m == machine && a.arch == arch && a.board.is_none());
        if base {
            td.fetch_delta_disk_mb.min(td.fetch_disk_mb)
        } else {
            td.fetch_disk_mb
        }
    }

    /// Unblocks tasks whose dependencies are done and drops bindings to
    /// tasks that are gone.
    async fn refresh(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        enum Act {
            Ready(TaskId),
            Dead(TaskId),
            Unbind(TaskId),
            Unpin(TaskId),
        }
        // Machines nothing can be sent to now: work that only waits to be
        // sent there is let go, so it can be placed elsewhere.
        let gone: Vec<MachineId> = self
            .machine_states()
            .await
            .into_iter()
            .filter(|(v, connected)| {
                !connected
                    || matches!(
                        v.state,
                        MachineState::Offline | MachineState::Away | MachineState::Quarantined
                    )
            })
            .map(|(v, _)| v.id)
            .collect();
        // A waiting transfer needs less disk once the host has an image set
        // to build on, and more again when that was dropped.
        let mut resize = Vec::new();
        for t in eng.all_tasks() {
            let r = &t.spec.requirements;
            let waits = matches!(t.state, TaskState::Queued | TaskState::Blocked);
            if let (TaskKind::FetchArtifact, true, Some(m)) = (t.spec.kind, waits, &r.pin) {
                let mb = self.fetch_disk_mb(eng, m, r.arch);
                if mb != r.disk_mb {
                    resize.push((t.id().clone(), mb));
                }
            }
        }
        for (id, mb) in resize {
            if let Some(t) = eng.task_mut(&id) {
                t.spec.requirements.disk_mb = mb;
            }
            self.save_t(eng, &id).await?;
        }
        let mut acts = Vec::new();
        for t in eng.all_tasks() {
            if t.state == TaskState::Queued
                && t.spec.kind == TaskKind::Build
                && t.spec.upload
                // Images of a speed test come from this builder or none.
                && !t.spec.env.contains_key(fleet_proto::ENV_PERF_SIDE)
                && t.spec
                    .requirements
                    .pin
                    .as_ref()
                    .is_some_and(|m| gone.contains(m))
            {
                acts.push(Act::Unpin(t.id().clone()));
            }
            if t.state == TaskState::Blocked {
                let mut ready = true;
                let mut dead = false;
                for d in &t.spec.depends_on {
                    match eng.task(d) {
                        Some(dep) if dep.is_open() => ready = false,
                        Some(dep)
                            if dep.state == TaskState::Done
                                && dep.result.as_ref().is_some_and(|r| {
                                    r.outcome == TaskOutcome::Completed && r.rc == Some(0)
                                }) => {}
                        _ => dead = true,
                    }
                }
                if dead {
                    acts.push(Act::Dead(t.id().clone()));
                } else if ready {
                    acts.push(Act::Ready(t.id().clone()));
                }
            } else if is_bound(t) {
                let alive = t
                    .meta
                    .wait_for
                    .as_ref()
                    .and_then(|w| eng.task(w))
                    .is_some_and(|w| w.is_open());
                let host_gone = t.meta.bound.as_ref().is_some_and(|m| gone.contains(m))
                    && t.meta
                        .wait_for
                        .as_ref()
                        .and_then(|w| eng.task(w))
                        .is_some_and(|w| !w.is_active());
                if !alive || host_gone {
                    acts.push(Act::Unbind(t.id().clone()));
                }
            }
        }
        for a in acts {
            match a {
                Act::Ready(id) => {
                    if let Some(t) = eng.task_mut(&id) {
                        t.state = TaskState::Queued;
                    }
                    self.save_t(eng, &id).await?;
                }
                Act::Dead(id) => {
                    self.cancel_task(eng, &id, "a task it depends on did not succeed", now)
                        .await?;
                }
                Act::Unpin(id) => {
                    if let Some(t) = eng.task_mut(&id) {
                        t.spec.requirements.pin = None;
                    }
                    self.save_t(eng, &id).await?;
                }
                Act::Unbind(id) => {
                    if let Some(t) = eng.task_mut(&id) {
                        t.meta.bound = None;
                        t.meta.wait_for = None;
                        t.spec.depends_on.clear();
                    }
                    self.save_t(eng, &id).await?;
                }
            }
        }
        Ok(())
    }

    /// Renews the leases of running tasks on machines that are heard from,
    /// and the exclusive leases of tasks that still need them.
    async fn lease_upkeep(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        let states = self.machine_states().await;
        let heard: Vec<&MachineId> = states
            .iter()
            .filter(|(v, connected)| {
                *connected && !matches!(v.state, MachineState::Offline | MachineState::Away)
            })
            .map(|(v, _)| &v.id)
            .collect();
        let mut renew: BTreeMap<MachineId, Vec<TaskId>> = BTreeMap::new();
        for t in eng.all_tasks() {
            if t.state != TaskState::Running {
                continue;
            }
            let Some(m) = &t.machine else { continue };
            if heard.contains(&m) && t.lease_expires.is_none_or(|e| e - now < LEASE_S - 20) {
                renew.entry(m.clone()).or_default().push(t.id().clone());
            }
        }
        for (machine, tasks) in renew {
            for id in &tasks {
                if let Some(t) = eng.task_mut(id) {
                    t.lease_expires = Some(now + LEASE_S);
                }
                self.save_t(eng, id).await?;
            }
            self.send_to(
                &machine,
                ServerMsg::Renew {
                    tasks,
                    lease_expires: now + LEASE_S,
                },
            )
            .await;
        }
        for l in self.db.leases().await? {
            let open = eng.task(&l.holder).is_some_and(|t| t.is_open());
            if open {
                if l.expires - now < LEASE_S - 20 {
                    let mut l = l.clone();
                    l.expires = now + LEASE_S;
                    self.db.save_lease(&l).await?;
                }
            } else if eng.quiet.contains_key(&l.machine) {
                // Other shards may still wait for the machine. The next
                // plan says so, and release_strays acts on it.
            } else {
                // The holder ended (or its job did): the lease ends with it.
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
        Ok(())
    }

    /// Frees what waits for something that will not happen.
    ///
    /// - A shard bound to a machine whose build or transfer no machine can
    ///   start (the machine ran out of disk since, say) is placed again,
    ///   and stays away from that machine for a while, unless that is only
    ///   busy. All of it gets [`PREP_GRACE_S`] first.
    /// - A shard of a job for one machine that this machine may never run
    ///   ends its leg: that was asked for and cannot be done.
    ///
    /// True when something is to be placed again.
    async fn leave_dead_ends(&self, eng: &mut Engine, state: &SchedState, now: Ts) -> Result<bool> {
        let nowhere = |eng: &Engine, id: &TaskId| {
            eng.task(id)
                .is_some_and(|t| t.state == TaskState::Queued && now - t.created >= PREP_GRACE_S)
                && eng.waiting.get(id).is_some_and(|w| w.intended.is_none())
        };
        let mut free: Vec<(TaskId, MachineId, TaskId)> = Vec::new();
        for t in eng.all_tasks().filter(|t| is_bound(t)) {
            let (Some(on), Some(prep)) = (&t.meta.bound, &t.meta.wait_for) else {
                continue;
            };
            if t.spec.requirements.pin.as_ref() == Some(on) {
                continue; // it has nowhere else to go
            }
            // The transfer itself, or the build a transfer waits for.
            let build = eng.task(prep).and_then(|p| p.spec.depends_on.first());
            if nowhere(eng, prep) || build.is_some_and(|b| nowhere(eng, b)) {
                free.push((t.id().clone(), on.clone(), prep.clone()));
            }
        }
        for (id, on, prep) in &free {
            let why = eng.waiting.get(prep).and_then(|w| {
                let (_, why) = w.why.iter().find(|(m, _)| m == on)?;
                Some(why.clone())
            });
            let passing = matches!(&why, Some(fleet_sched::placement::WhyNot::Inadmissible { reason }) if reason.passes());
            let why = why.map(|w| w.to_string());
            let Some(t) = eng.task_mut(id) else { continue };
            t.meta.bound = None;
            t.meta.wait_for = None;
            t.spec.depends_on.clear();
            t.meta.refused.retain(|(m, _)| m != on);
            // A busy machine is free again in a moment, and is looked at
            // again in every pass.
            if !passing {
                t.meta.refused.push((on.clone(), now + DEAD_END_S));
            }
            let job = t.spec.job.clone();
            self.save_t(eng, id).await?;
            self.emit_full(
                "task.unbound",
                Some(on),
                Some(&job),
                Some(id),
                "scheduler",
                json!({"waited_for": prep, "why": why}),
            )
            .await?;
        }
        let mut never: Vec<(JobId, String, String)> = Vec::new();
        for t in eng.all_tasks() {
            let only = eng
                .jobs
                .get(&t.spec.job)
                .and_then(|j| j.job.spec.machine.as_ref());
            let (true, Some(m)) = (t.state == TaskState::Queued, only) else {
                continue;
            };
            let class = state.host(m).map(|h| &h.class);
            let bad: Vec<String> = t
                .spec
                .commands
                .iter()
                .filter_map(|c| {
                    let why = eng.skips.skip_reason(&c.name, class?, Some(m))?;
                    Some(format!("{} ({why})", c.name))
                })
                .collect();
            if !bad.is_empty() {
                let note = super::flow::may_not_run(m, &bad);
                never.push((t.spec.job.clone(), t.meta.leg.clone(), note));
            }
        }
        for (job, leg, note) in never {
            self.finish_leg(eng, &job, &leg, Verdict::InfraError, Some(note), now)
                .await?;
        }
        Ok(!free.is_empty())
    }

    /// Opens every machine held for shards that run alone that none of them
    /// waits for or runs on any more, by the last plan: a machine is only
    /// kept empty for a task that is about to run there. True when a
    /// machine was opened.
    async fn release_strays(&self, eng: &mut Engine, now: Ts) -> Result<bool> {
        let mut opened = false;
        for l in self.db.leases().await? {
            let Some(hold) = eng.quiet.get(&l.machine).copied() else {
                continue;
            };
            let wanted = eng.task(&l.holder).is_some_and(|t| {
                let on = if t.is_active() {
                    t.machine.as_ref()
                } else if t.is_open() && !is_bound(t) {
                    eng.waiting.get(&l.holder).and_then(|w| w.intended.as_ref())
                } else {
                    None
                };
                on == Some(&l.machine)
            });
            if wanted {
                if let Some(q) = eng.quiet.get_mut(&l.machine) {
                    q.lost = None;
                }
                continue;
            }
            // For the moment no machine at all can take the shard: a short
            // spell of load, or a heartbeat that is late. What has been
            // emptied so far is not thrown away for that.
            let nowhere = eng.task(&l.holder).is_some_and(|t| {
                t.is_open()
                    && !t.is_active()
                    && !is_bound(t)
                    && eng
                        .waiting
                        .get(&l.holder)
                        .is_some_and(|w| w.intended.is_none())
            });
            if nowhere {
                if let Some(q) = eng.quiet.get_mut(&l.machine) {
                    if now - *q.lost.get_or_insert(now) < DRAIN_GRACE_S {
                        continue;
                    }
                }
            }
            opened = true;
            self.db.drop_lease(&l.resource).await?;
            eng.quiet.remove(&l.machine);
            if hold.drained {
                eng.last_drain.insert(l.machine.clone(), now);
                self.db
                    .kv_set(&format!("last_drain:{}", l.machine), &now.to_string())
                    .await?;
            }
            self.emit_full(
                "lease.released",
                Some(&l.machine),
                None,
                Some(&l.holder),
                "scheduler",
                json!({"kind": l.kind, "drained": hold.drained, "seconds": now - hold.since}),
            )
            .await?;
        }
        Ok(opened)
    }

    /// Holds a machine for shards that run alone, or names the next of them
    /// in the lease that is already there.
    async fn hold_for_shards(
        &self,
        eng: &mut Engine,
        machine: &MachineId,
        task: &TaskId,
        now: Ts,
    ) -> Result<()> {
        if eng.quiet.contains_key(machine) {
            for mut l in self.db.leases().await? {
                if &l.machine == machine && l.kind == Exclusive::Quiet {
                    l.holder = task.clone();
                    l.expires = now + LEASE_S;
                    self.db.save_lease(&l).await?;
                    return Ok(());
                }
            }
        }
        let drained = eng.all_tasks().any(|t| {
            t.is_active()
                && t.machine.as_ref() == Some(machine)
                && !fleet_sched::state::is_quiet_shard(&t.spec)
        });
        eng.quiet.insert(
            machine.clone(),
            super::QuietHold {
                since: now,
                drained,
                lost: None,
            },
        );
        self.hold_lease(machine, Exclusive::Quiet, task, now + LEASE_S)
            .await
    }

    /// The scheduler's snapshot. `bound` selects which queued tasks are in
    /// it: the shards bound to a host (second pass) or everything else.
    pub(crate) async fn sched_state(
        &self,
        eng: &Engine,
        now: Ts,
        bound: bool,
    ) -> Result<SchedState> {
        let leases = self.db.leases().await?;
        let extra = self.extra_shards(eng);
        // By the machine they wait for.
        let mut waiting_builds: BTreeMap<MachineId, Vec<WaitingBuild>> = BTreeMap::new();
        for j in eng.jobs.values() {
            let waits =
                |t: &&TaskRow| t.spec.kind == TaskKind::Build && t.state == TaskState::Queued;
            for t in j.tasks.values().filter(waits) {
                let Some(on) = &t.spec.requirements.pin else {
                    continue;
                };
                let b = WaitingBuild {
                    spec: t.spec.clone(),
                    class: needed_by(eng, j, t),
                    priority: j.job.spec.priority,
                    created: j.job.created,
                };
                waiting_builds.entry(on.clone()).or_default().push(b);
            }
        }
        let mut hosts = Vec::new();
        for (mut view, connected) in self.machine_states().await {
            let Some(mc) = self.cfg.machine(&view.id) else {
                continue;
            };
            eng.roles(&view.id, &mut view.tags, now);
            if !connected && view.state == MachineState::Online {
                // Disconnected but not silent for 90 s yet: nothing can be
                // offered to it right now.
                view.state = MachineState::Offline;
            }
            // Snapshot age is judged by when the server received it, not by
            // the worker's clock.
            if let (Some(s), Some(seen)) = (view.snapshot.as_mut(), view.last_seen) {
                s.ts = seen;
            }
            let mut active = Vec::new();
            for j in eng.jobs.values() {
                for t in j.tasks.values() {
                    if t.is_active() && t.machine.as_ref() == Some(&view.id) {
                        active.push(ActiveTask {
                            may_stop: may_stop(eng, j, t) || extra.contains(t.id()),
                            extra: extra.contains(t.id()),
                            kept: super::base::class_of(j) == fleet_proto::PriorityClass::Soak
                                && t.meta.stopped >= MAX_SOAK_STOPS,
                            spec: by_measure(eng, t),
                            state: t.state,
                            class: super::base::class_of(j),
                            started: t.started,
                            lease_expires: t.lease_expires,
                        });
                    }
                }
            }
            hosts.push(HostState {
                class: mc.host_class(),
                active,
                leases: leases
                    .iter()
                    .filter(|l| l.machine == view.id)
                    .map(|l| HeldLease {
                        class: eng
                            .task_job
                            .get(&l.holder)
                            .and_then(|j| eng.jobs.get(j))
                            .map(super::base::class_of),
                        measures: eng
                            .task(&l.holder)
                            .is_some_and(|t| t.spec.kind == TaskKind::PerfRun),
                        kind: l.kind,
                        holder: l.holder.clone(),
                        expires: l.expires,
                        since: eng.quiet.get(&l.machine).map_or(now, |q| q.since),
                        shards: eng.quiet.contains_key(&l.machine),
                    })
                    .collect(),
                local_artifacts: eng
                    .host_arts
                    .iter()
                    .filter(|(m, _)| m == &view.id)
                    .map(|(_, a)| LocalArtifact {
                        key: a.key.clone(),
                        arch: a.arch,
                        board: a.board.clone(),
                    })
                    .collect(),
                transfer_s: mc.transfer_s,
                last_drain: eng.last_drain.get(&view.id).copied(),
                last_measured: eng.last_measured.get(&view.id).copied(),
                measures_planned: eng.measure_planned(&view.id),
                measure_waits: eng.measure_waits(&view.id, now),
                waiting_builds: waiting_builds.remove(&view.id).unwrap_or_default(),
                view,
            });
        }
        let held = self.held_jobs(eng);
        let mut queued = Vec::new();
        for j in eng.jobs.values() {
            let only_quiet_since = only_quiet_since(j);
            let (waits, lane) = (held.contains_key(&j.job.id), self.lane_room(eng, j));
            for t in j.tasks.values() {
                if t.state != TaskState::Queued || is_bound(t) != bound {
                    continue;
                }
                // Over its lane's limit. A build may be what another job
                // waits for.
                if waits && matches!(t.spec.kind, TaskKind::Plan | TaskKind::TestShard) {
                    continue;
                }
                // Its images are made or sent again: the machine is not
                // kept for it before they are there.
                if t.spec.kind == TaskKind::PerfRun && !eng.measure_ready(t) {
                    continue;
                }
                // It could not deliver what it builds.
                if t.spec.upload && self.uploads_stopped().is_some() {
                    continue;
                }
                let mut excluded = t.meta.excluded.clone();
                for m in &t.meta.skipped_on {
                    if !excluded.contains(m) {
                        excluded.push(m.clone());
                    }
                }
                // Where the key failed to build it cannot come from.
                if matches!(t.spec.kind, TaskKind::Build | TaskKind::TestShard)
                    && t.spec.board.is_none()
                    // A speed test has no other machine: it fails there again.
                    && t.meta.leg != super::perf::LEG
                {
                    let r = &t.spec.requirements;
                    for m in eng.failed_on(t.spec.key.as_ref(), r.arch) {
                        if !excluded.contains(m) {
                            excluded.push(m.clone());
                        }
                    }
                }
                for (m, until) in &t.meta.refused {
                    if *until > now && !excluded.contains(m) {
                        excluded.push(m.clone());
                    }
                }
                if t.spec.kind == TaskKind::Plan {
                    // The plan runs on a host with the source mirror: a builder.
                    let tag = builder_tag(t.spec.requirements.arch);
                    for m in &self.cfg.machines {
                        if !m.tags.contains(&tag) && !excluded.contains(&m.name) {
                            excluded.push(m.name.clone());
                        }
                    }
                }
                queued.push(QueuedTask {
                    waiting_since: Some(t.created),
                    needed_since: eng
                        .waiters(t.id())
                        .iter()
                        .filter_map(|w| Some(eng.task(w)?.created))
                        .min(),
                    lane: lane.clone(),
                    spec: by_measure(eng, t),
                    class: needed_by(eng, j, t),
                    // Seconds of work that can save the rest of the batch.
                    priority: j.job.spec.priority
                        + if t.spec.kind == TaskKind::Check {
                            CHECK_PRIORITY
                        } else {
                            0
                        },
                    created: j.job.created,
                    excluded_hosts: excluded,
                    avoid_hosts: t.meta.avoid.clone(),
                    only_quiet_since,
                });
            }
        }
        // What a build of each waiting key would be on the overflow
        // builders: their kept tree against the key's inputs.
        let overflow: Vec<&MachineId> = self
            .cfg
            .machines
            .iter()
            .filter(|m| {
                m.tags
                    .contains(&fleet_proto::MachineTag::OverflowBuilderA64)
            })
            .map(|m| &m.name)
            .collect();
        let mut build_kinds = Vec::new();
        if !overflow.is_empty() {
            let keys: BTreeSet<&fleet_proto::BuildKey> = queued
                .iter()
                .filter(|q| q.spec.requirements.arch == fleet_proto::Arch::Aarch64)
                .filter_map(|q| q.spec.key.as_ref())
                .collect();
            for key in keys {
                let new = self.db.build_key_inputs(key).await?.unwrap_or_default();
                for m in &overflow {
                    let last = match eng.kept_trees.get(*m) {
                        Some(k) => self.db.build_key_inputs(k).await?,
                        None => None,
                    };
                    build_kinds.push(fleet_sched::state::BuildKindOf {
                        key: key.clone(),
                        machine: (*m).clone(),
                        kind: fleet_sched::BuildKind::classify(last.as_deref(), &new),
                    });
                }
            }
        }
        let need = |kind, declared| eng.disk_use.need_mb(kind, declared);
        Ok(SchedState {
            now,
            hosts,
            queued,
            build_kinds,
            prep: fleet_sched::state::PrepNeeds {
                build_disk_mb: need(TaskKind::Build, self.cfg.tasks.build_disk_mb),
                // The first image set of a machine takes what it takes.
                fetch_disk_mb: self.cfg.tasks.fetch_disk_mb,
                fetch_delta_disk_mb: need(
                    TaskKind::FetchArtifact,
                    self.cfg.tasks.fetch_delta_disk_mb,
                ),
            },
            history: eng.history.clone(),
            speeds: eng.speeds.clone(),
            skips: eng.skips.clone(),
            config: self.cfg.admission.clone(),
        })
    }

    async fn apply(
        &self,
        eng: &mut Engine,
        state: &SchedState,
        d: &Decision,
        now: Ts,
    ) -> Result<()> {
        match d {
            Decision::Reclaim {
                task,
                machine,
                reason,
            } => self.reclaim(eng, task, machine, *reason, now).await,
            Decision::Place {
                task,
                machine,
                accel,
                image,
                reason,
                est_run_s,
                est_finish_s,
                extra,
            } => {
                if let Some(t) = eng.task_mut(task) {
                    t.meta.extra = *extra;
                }
                if let fleet_sched::placement::PlaceReason::Overflow {
                    regular,
                    regular_wait_s,
                    regular_finish_s,
                } = reason
                {
                    self.note_overflow(
                        eng,
                        state,
                        task,
                        machine,
                        (regular.as_ref(), *regular_wait_s, *regular_finish_s),
                        (*est_run_s, *est_finish_s),
                    )
                    .await?;
                }
                self.place(eng, state, task, machine, *accel, *image, now)
                    .await
            }
            Decision::Preempt {
                task,
                machine,
                for_task,
            } => {
                // It had time that nobody wanted: that is no stop to count.
                let extra = self.extra_shards(eng).contains(task);
                let Some(t) = eng.task_mut(task) else {
                    return Ok(());
                };
                if t.meta.preempted || !t.is_active() {
                    return Ok(());
                }
                t.meta.preempted = true;
                t.meta.stopped += u32::from(!extra);
                let job = t.spec.job.clone();
                self.save_t(eng, task).await?;
                self.send_to(
                    machine,
                    ServerMsg::Cancel {
                        task: task.clone(),
                        reason: format!("preempted for {for_task}"),
                    },
                )
                .await;
                self.emit_full(
                    "task.preempted",
                    Some(machine),
                    Some(&job),
                    Some(task),
                    "scheduler",
                    json!({"for": for_task}),
                )
                .await?;
                Ok(())
            }
            Decision::Lease {
                task,
                machine,
                kind,
            } => {
                let shard = eng
                    .task(task)
                    .is_some_and(|t| fleet_sched::state::is_quiet_shard(&t.spec));
                if shard {
                    self.hold_for_shards(eng, machine, task, now).await
                } else {
                    self.hold_lease(machine, *kind, task, now + LEASE_S).await
                }
            }
            Decision::Error { task, error } => {
                let Some(job) = eng.task(task).map(|t| t.spec.job.clone()) else {
                    return Ok(());
                };
                self.emit_full(
                    "sched.error",
                    None,
                    Some(&job),
                    Some(task),
                    "scheduler",
                    json!({"error": error}),
                )
                .await?;
                self.finish_job(
                    eng,
                    &job,
                    Verdict::InfraError,
                    Some(format!("scheduler error: {error}")),
                    "scheduler",
                )
                .await?;
                Ok(())
            }
        }
    }

    /// A build goes to an overflow builder: say why, remember the kind it
    /// was estimated as, and bound its run time so that a wrong estimate
    /// sends it back to a regular builder.
    async fn note_overflow(
        &self,
        eng: &mut Engine,
        state: &SchedState,
        task: &TaskId,
        machine: &MachineId,
        regular: (Option<&MachineId>, u64, u64),
        est: (f64, f64),
    ) -> Result<()> {
        let Some(t) = eng.task_mut(task) else {
            return Ok(());
        };
        if t.state != TaskState::Queued {
            return Ok(());
        }
        let kind = state.build_kind(t.spec.key.as_ref(), machine);
        let limit = (est.0 * self.cfg.admission.overflow_limit_factor)
            .ceil()
            .max(60.0) as u64;
        t.meta.overflow = Some(kind);
        t.spec.timeout_s = t.spec.timeout_s.min(limit);
        let job = t.spec.job.clone();
        self.save_t(eng, task).await?;
        self.emit_full(
            "build.overflow",
            Some(machine),
            Some(&job),
            Some(task),
            "scheduler",
            json!({
                "kind": kind.as_str(),
                "est_build_s": est.0.round(),
                "est_finish_s": est.1.round(),
                "limit_s": limit,
                "regular": regular.0,
                "regular_wait_s": regular.1,
                "regular_finish_s": regular.2,
                "why": match regular.0 {
                    Some(m) => format!(
                        "{m} cannot start the build for about {} s and would be done in {} s; {machine} is done in {} s",
                        regular.1, regular.2, est.1.round()
                    ),
                    None => format!("no regular builder can take the build; {machine} is done in {} s", est.1.round()),
                },
            }),
        )
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn place(
        &self,
        eng: &mut Engine,
        state: &SchedState,
        task: &TaskId,
        machine: &MachineId,
        accel: Option<Accel>,
        image: ImageSource,
        now: Ts,
    ) -> Result<()> {
        let Some(t) = eng.task(task) else {
            return Ok(());
        };
        if t.state != TaskState::Queued {
            return Ok(());
        }
        match (t.spec.kind, image) {
            (TaskKind::TestShard, ImageSource::BuildHere) => {
                let prep = self.ensure_build(eng, task, machine, now).await?;
                self.bind(eng, task, machine, prep).await
            }
            (TaskKind::TestShard, ImageSource::Transfer) => {
                // Only a host that receives images ever gets here (policy
                // 4.3): the scheduler names `Transfer` for no other host.
                let receives = state
                    .host(machine)
                    .is_some_and(|h| h.view.policy.receives_images);
                if !receives {
                    let job = t.spec.job.clone();
                    self.finish_job(
                        eng,
                        &job,
                        Verdict::InfraError,
                        Some(format!(
                            "scheduler error: image transfer to {machine}, which does not receive images"
                        )),
                        "scheduler",
                    )
                    .await?;
                    return Ok(());
                }
                let prep = self.ensure_fetch(eng, state, task, machine, now).await?;
                self.bind(eng, task, machine, prep).await
            }
            _ => self.offer(eng, state, task, machine, accel, now).await,
        }
    }

    async fn bind(
        &self,
        eng: &mut Engine,
        task: &TaskId,
        machine: &MachineId,
        prep: TaskId,
    ) -> Result<()> {
        let Some(t) = eng.task_mut(task) else {
            return Ok(());
        };
        t.meta.bound = Some(machine.clone());
        t.meta.wait_for = Some(prep.clone());
        t.spec.depends_on = vec![prep.clone()];
        let job = t.spec.job.clone();
        self.save_t(eng, task).await?;
        self.emit_full(
            "task.bound",
            Some(machine),
            Some(&job),
            Some(task),
            "scheduler",
            json!({"waits_for": prep}),
        )
        .await?;
        Ok(())
    }

    /// Leases a queued task to a machine and sends the offer.
    async fn offer(
        &self,
        eng: &mut Engine,
        state: &SchedState,
        task: &TaskId,
        machine: &MachineId,
        accel: Option<Accel>,
        now: Ts,
    ) -> Result<()> {
        let Some(host) = state.host(machine) else {
            return Ok(());
        };
        let Some(t) = eng.task(task) else {
            return Ok(());
        };
        let mut timeouts = BTreeMap::new();
        let mut total = None;
        if t.spec.kind == TaskKind::TestShard {
            // Timeouts for the host the shard really runs on (7.4): a slow
            // host gets the time it needs, and never more than the cap.
            let cfg = &self.cfg.admission;
            let est = Estimator::new(&eng.history, &eng.speeds, cfg);
            let speed = SpeedClass::of(&t.spec, accel);
            let mut sum = 0u64;
            // Commands with a limit of their own, and all the others.
            let (mut own, mut others) = (0u64, 0u64);
            let scheduled = eng
                .jobs
                .get(&t.spec.job)
                .is_some_and(|j| j.job.requested_by == super::main_tests::ACTOR);
            for c in &t.spec.commands {
                let e = est
                    .command(&c.name, machine, &host.class, accel, speed)
                    .seconds;
                let mut limit = command_timeout_s(e, self.cfg.tasks.suite_timeout_s, cfg);
                if scheduled {
                    let arch = t.spec.requirements.arch;
                    limit = limit.max(self.cfg.main_tests.limit_s(&c.suite, arch));
                }
                // What the harness declares is no guess: no cap cuts it.
                let declared = declared_limit_s(c, accel);
                limit = limit.max(declared.unwrap_or(0));
                // Nor is the time the command is told to run for.
                let asked = asked_seconds(&c.name);
                if asked > 0.0 {
                    limit = limit.max((asked + cfg.timeout_slack_s) as u64);
                }
                // The worker applies the limit to each run.
                let all = limit.saturating_mul(c.repeat.max(1).into());
                sum = sum.saturating_add(all);
                let part = if declared.is_some() || asked > 0.0 {
                    &mut own
                } else {
                    &mut others
                };
                *part = part.saturating_add(all);
                timeouts.insert(c.name.clone(), limit);
            }
            let slack = cfg.timeout_slack_s as u64;
            let cap = self.cfg.tasks.shard_timeout_max_s;
            let mut all = sum.saturating_add(slack).min(cap).max(1);
            if own > 0 {
                // The cap is for the guesses. A declared limit comes on top,
                // with the time for a boot that the worker adds to it.
                all = all.max(
                    own.saturating_add(others.min(cap))
                        .saturating_add(slack)
                        .saturating_add(BOOT_MARGIN_S),
                );
            }
            total = Some(all);
        }
        let spec = by_measure(eng, t);
        let t = eng.task_mut(task).expect("checked above");
        // The worker checks its disk by this too.
        t.spec.requirements.disk_mb = spec.requirements.disk_mb;
        if let Some(total) = total {
            t.spec.command_timeouts = timeouts;
            t.spec.timeout_s = total;
        }
        t.state = TaskState::Leased;
        t.machine = Some(machine.clone());
        t.lease_expires = Some(now + LEASE_S);
        let spec = t.spec.clone();
        let job = spec.job.clone();
        self.save_t(eng, task).await?;
        let sent = self
            .send_to(
                machine,
                ServerMsg::Offer {
                    task: Box::new(spec.clone()),
                    lease_expires: now + LEASE_S,
                    keep_images: Self::perf_images(eng, machine),
                },
            )
            .await;
        if !sent {
            let t = eng.task_mut(task).expect("checked above");
            t.state = TaskState::Queued;
            t.machine = None;
            t.lease_expires = None;
            t.meta
                .refused
                .push((machine.clone(), now + REFUSAL_BACKOFF_S));
            return self.save_t(eng, task).await;
        }
        if spec.kind == TaskKind::TestShard
            && eng
                .task(task)
                .is_some_and(|t| t.meta.avoid.contains(machine))
        {
            self.note_again(eng, task, machine).await?;
        }
        self.emit_full(
            "task.placed",
            Some(machine),
            Some(&job),
            Some(task),
            "scheduler",
            json!({"kind": spec.kind, "leg": eng.task(task).map(|t| t.meta.leg.clone()),
                   "accel": accel, "commands": spec.commands.len(), "attempt": spec.attempt}),
        )
        .await?;
        Ok(())
    }

    /// A shard runs where it gave no result before. The job says so: when it
    /// fails there again, the machine can be the reason.
    async fn note_again(&self, eng: &mut Engine, task: &TaskId, machine: &MachineId) -> Result<()> {
        let Some(job) = eng.task(task).map(|t| t.spec.job.clone()) else {
            return Ok(());
        };
        let Some(rec) = eng.jobs.get_mut(&job) else {
            return Ok(());
        };
        let commands: BTreeSet<&str> = rec
            .tasks
            .get(task)
            .into_iter()
            .flat_map(|t| t.spec.commands.iter().map(|c| c.name.as_str()))
            .collect();
        let timed_out = rec
            .tasks
            .values()
            .filter_map(|t| t.result.as_ref())
            .any(|r| {
                &r.machine == machine
                    && r.commands
                        .iter()
                        .any(|c| c.timed_out() && commands.contains(c.name.as_str()))
            });
        let before = if timed_out {
            "ran into its time limit"
        } else {
            "gave no result"
        };
        let text = format!(
            "{task} ran on {machine} again, where it {before} before: no other machine could start it soon"
        );
        rec.job.note = Some(match rec.job.note.take() {
            Some(n) if n.contains(&text) => n,
            Some(n) => format!("{n}; {text}"),
            None => text,
        });
        self.save_j(eng, &job).await
    }

    /// The build of the shard's key on `machine`: one per (host, key) across
    /// all jobs (design 7.5).
    async fn ensure_build(
        &self,
        eng: &mut Engine,
        shard: &TaskId,
        machine: &MachineId,
        now: Ts,
    ) -> Result<TaskId> {
        let s = eng.task(shard).expect("the caller checked").clone();
        let arch = s.spec.requirements.arch;
        let found = eng.all_tasks().find(|b| {
            b.is_open()
                && b.spec.kind == TaskKind::Build
                && b.spec.key == s.spec.key
                && b.spec.requirements.arch == arch
                && b.spec.board.is_none()
                && (b.spec.requirements.pin.as_ref() == Some(machine)
                    || (b.is_active() && b.machine.as_ref() == Some(machine)))
        });
        if let Some(b) = found {
            return Ok(b.id().clone());
        }
        let job = eng
            .jobs
            .get_mut(&s.spec.job)
            .expect("the shard's job is open");
        let mut b = self.new_task(job, TaskKind::Build, &s.meta.leg, now);
        b.spec.key = s.spec.key.clone();
        b.spec.requirements.pin = Some(machine.clone());
        self.add_task(eng, b).await
    }

    /// The fetch of the shard's key onto a machine that receives images, and the uploading build it
    /// needs when the store does not hold the artifact yet.
    async fn ensure_fetch(
        &self,
        eng: &mut Engine,
        state: &SchedState,
        shard: &TaskId,
        machine: &MachineId,
        now: Ts,
    ) -> Result<TaskId> {
        let s = eng.task(shard).expect("the caller checked").clone();
        let arch = s.spec.requirements.arch;
        let same = |t: &TaskRow| {
            t.is_open()
                && t.spec.key == s.spec.key
                && t.spec.requirements.arch == arch
                && t.spec.board.is_none()
        };
        if let Some(f) = eng.all_tasks().find(|f| {
            same(f)
                && f.spec.kind == TaskKind::FetchArtifact
                && f.spec.requirements.pin.as_ref() == Some(machine)
        }) {
            return Ok(f.id().clone());
        }
        let key = s.spec.key.clone().expect("a shard has a key");
        let in_store = self
            .db
            .artifacts(Some(key.as_str()), Some(arch.as_str()))
            .await?
            .iter()
            .any(|a| {
                a.view.key == key
                    && a.view.board.is_none()
                    && a.record.is_some()
                    && a.view.gc_state != "evicted"
            });
        let mut dep = None;
        if !in_store {
            let uploading = eng
                .all_tasks()
                .find(|b| same(b) && b.spec.kind == TaskKind::Build && b.spec.upload)
                .map(|b| b.id().clone());
            // With an overflow builder in the fleet a build that waits for
            // one fixed regular builder is not the only way to the key: the
            // store's build is then a task of its own, free to go wherever
            // it is done first.
            let overflow_online = arch == fleet_proto::Arch::Aarch64
                && self.cfg.machines.iter().any(|m| {
                    m.tags
                        .contains(&fleet_proto::MachineTag::OverflowBuilderA64)
                        && state
                            .host(&m.name)
                            .is_some_and(|h| h.view.state == MachineState::Online)
                });
            let waiting_build = eng
                .all_tasks()
                .find(|b| {
                    same(b)
                        && b.spec.kind == TaskKind::Build
                        && !b.is_active()
                        && !(overflow_online && b.spec.requirements.pin.is_some())
                })
                .map(|b| b.id().clone());
            dep = Some(match (uploading, waiting_build) {
                (Some(id), _) => id,
                (None, Some(id)) => {
                    // Not offered yet: the same build can upload as well.
                    if let Some(b) = eng.task_mut(&id) {
                        b.spec.upload = true;
                    }
                    self.save_t(eng, &id).await?;
                    id
                }
                (None, None) => {
                    // Prefer a builder that has or is making the key.
                    let builder = |m: &MachineId| {
                        self.cfg
                            .machine(m)
                            .is_some_and(|c| c.tags.contains(&builder_tag(arch)))
                    };
                    let pin = eng
                        .host_arts
                        .iter()
                        .find(|(m, a)| {
                            a.key == key
                                && a.arch == arch
                                && a.board.is_none()
                                && builder(m)
                                && state
                                    .host(m)
                                    .is_some_and(|h| h.view.state == MachineState::Online)
                        })
                        .map(|(m, _)| m.clone())
                        .or_else(|| {
                            eng.all_tasks()
                                .find(|b| {
                                    same(b) && b.spec.kind == TaskKind::Build && b.is_active()
                                })
                                .and_then(|b| b.machine.clone())
                        });
                    let job = eng
                        .jobs
                        .get_mut(&s.spec.job)
                        .expect("the shard's job is open");
                    let mut b = self.new_task(job, TaskKind::Build, &s.meta.leg, now);
                    b.spec.key = Some(key.clone());
                    b.spec.upload = true;
                    b.spec.requirements.pin = pin;
                    b.meta.excluded = eng
                        .overflow_failed
                        .iter()
                        .filter(|(_, k)| k == &key)
                        .map(|(m, _)| m.clone())
                        .collect();
                    self.add_task(eng, b).await?
                }
            });
        }
        let job = eng
            .jobs
            .get_mut(&s.spec.job)
            .expect("the shard's job is open");
        let mut f = self.new_task(job, TaskKind::FetchArtifact, &s.meta.leg, now);
        f.spec.key = Some(key);
        f.spec.requirements.pin = Some(machine.clone());
        // With an image set there already only the missing blocks are written.
        f.spec.requirements.disk_mb = self.fetch_disk_mb(eng, machine, arch);
        if let Some(dep) = dep {
            f.spec.depends_on = vec![dep];
            f.state = TaskState::Blocked;
        }
        self.add_task(eng, f).await
    }

    /// A bound shard could start (or prepare) on another host: move it when
    /// that ends clearly earlier than waiting where it is.
    #[allow(clippy::too_many_arguments)]
    async fn consider_move(
        &self,
        eng: &mut Engine,
        state: &SchedState,
        task: &TaskId,
        to: &MachineId,
        accel: Option<Accel>,
        image: ImageSource,
        est_finish_s: f64,
        now: Ts,
    ) -> Result<()> {
        let Some(t) = eng.task(task) else {
            return Ok(());
        };
        let (Some(from), Some(wait_for)) = (t.meta.bound.clone(), t.meta.wait_for.clone()) else {
            return Ok(());
        };
        if &from == to || t.state != TaskState::Queued {
            return Ok(());
        }
        let cfg = &self.cfg.admission;
        let est = Estimator::new(&eng.history, &eng.speeds, cfg);
        let Some(host) = state.host(&from) else {
            return Ok(());
        };
        let run_s = est
            .task(
                &t.spec,
                &from,
                &host.class,
                host.accel_for(&t.spec.requirements),
            )
            .seconds;
        let mut wait_s = 0.0;
        let mut cur = eng.task(&wait_for);
        // The task waited for, and the build a blocked fetch waits for.
        for _ in 0..2 {
            let Some(w) = cur else { break };
            let wm = w.machine.clone().unwrap_or_else(|| from.clone());
            let class = state.host(&wm).map_or(&host.class, |h| &h.class);
            let full = est.task(&w.spec, &wm, class, None).seconds;
            // One that has not begun waits itself.
            if w.state == TaskState::Queued {
                let start = eng.waiting.get(w.id()).map(|x| {
                    // No machine can say when: as long again as until now.
                    let nobody_knows = || (now - w.created) as f64;
                    x.est_start_s.unwrap_or_else(nobody_knows)
                });
                wait_s += start.unwrap_or(0.0);
            }
            wait_s += match (w.state, w.started) {
                (TaskState::Running, Some(s)) => (full - (now - s) as f64).max(cfg.min_remaining_s),
                _ => full,
            };
            cur = if w.state == TaskState::Blocked {
                w.spec.depends_on.first().and_then(|d| eng.task(d))
            } else {
                None
            };
        }
        let here = wait_s + run_s;
        let margin = (here * 0.1).max(30.0);
        if est_finish_s + margin >= here {
            return Ok(());
        }
        let job = t.spec.job.clone();
        if let Some(t) = eng.task_mut(task) {
            t.meta.bound = None;
            t.meta.wait_for = None;
            t.spec.depends_on.clear();
        }
        self.save_t(eng, task).await?;
        self.emit_full(
            "task.moved",
            Some(to),
            Some(&job),
            Some(task),
            "scheduler",
            json!({"from": from, "to": to, "est_finish_here_s": here, "est_finish_there_s": est_finish_s}),
        )
        .await?;
        self.place(eng, state, task, to, accel, image, now).await
    }

    /// Cancels builds and fetches nobody waits for any more, as long as
    /// they have not been offered.
    async fn drop_orphans(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        let mut orphans: Vec<TaskId> = Vec::new();
        // A speed test asks for its images before the task that uses them.
        let shards = |j: &&super::types::JobRec| j.legs.values().all(|l| l.perf.is_none());
        for j in eng.jobs.values().filter(shards) {
            for t in j.tasks.values() {
                if !matches!(t.spec.kind, TaskKind::Build | TaskKind::FetchArtifact)
                    || !matches!(t.state, TaskState::Queued | TaskState::Blocked)
                {
                    continue;
                }
                if j.legs
                    .values()
                    .any(|l| l.build_task.as_ref() == Some(t.id()))
                {
                    continue;
                }
                let needed = eng.all_tasks().any(|o| {
                    o.is_open()
                        && (o.meta.wait_for.as_ref() == Some(t.id())
                            || (o.spec.kind == TaskKind::FetchArtifact
                                && o.spec.depends_on.contains(t.id())))
                });
                if !needed {
                    orphans.push(t.id().clone());
                }
            }
        }
        for id in orphans {
            self.cancel_task(eng, &id, "nothing waits for it any more", now)
                .await?;
        }
        Ok(())
    }

    /// Jobs that reference a key: their artifacts are pinned in the store.
    pub(crate) async fn keys_in_use(&self) -> Vec<(JobId, fleet_proto::BuildKey)> {
        let eng = self.engine.lock().await;
        eng.jobs
            .values()
            .flat_map(|j| {
                j.legs
                    .values()
                    .flat_map(|l| {
                        let perf = l.perf.iter().flat_map(|p| p.keys.clone());
                        l.key.clone().into_iter().chain(perf)
                    })
                    .map(|k| (j.job.id.clone(), k))
            })
            .collect()
    }
}

/// How long a machine is kept for a shard that no machine can take.
const DRAIN_GRACE_S: i64 = 180;
/// A lane task is stopped for the merge queue at most this often.
const MAX_STOPS: u32 = 2;
/// Soak work gives way to everything else, but a long test on a machine that
/// is often wanted would never end: after this many stops it keeps its place.
const MAX_SOAK_STOPS: u32 = 4;

/// The class of the job, or for a build or a transfer that of the most
/// important job that waits for it: a lane run may have asked for the images
/// of a queue batch first.
fn needed_by(eng: &Engine, j: &super::types::JobRec, t: &TaskRow) -> fleet_proto::PriorityClass {
    let own = super::base::class_of(j);
    if !matches!(t.spec.kind, TaskKind::Build | TaskKind::FetchArtifact) {
        return own;
    }
    eng.waiters(t.id())
        .iter()
        .filter_map(|w| eng.jobs.get(eng.task_job.get(w)?))
        .map(super::base::class_of)
        .fold(own, |a, b| a.max(b))
}

/// The task with the disk its kind really uses. A transfer says itself what
/// it needs: that depends on what its machine has already.
fn by_measure(eng: &Engine, t: &TaskRow) -> fleet_proto::TaskSpec {
    let mut spec = t.spec.clone();
    if matches!(spec.kind, TaskKind::TestShard | TaskKind::Build) {
        let r = &mut spec.requirements;
        r.disk_mb = eng.disk_use.need_mb(spec.kind, r.disk_mb);
    }
    spec
}

/// Lane work that may be stopped and queued again for a queue batch.
fn may_stop(eng: &Engine, j: &super::types::JobRec, t: &TaskRow) -> bool {
    super::base::class_of(j) == fleet_proto::PriorityClass::Lane
        && t.meta.stopped < MAX_STOPS
        && match t.spec.kind {
            TaskKind::TestShard => true,
            // Not if a batch waits for the images too.
            TaskKind::Build => {
                let mut queue = eng
                    .jobs
                    .values()
                    .filter(|o| super::base::class_of(o) == fleet_proto::PriorityClass::Queue)
                    .flat_map(|o| o.tasks.values());
                !queue.any(|o| o.is_open() && t.spec.key.is_some() && o.spec.key == t.spec.key)
            }
            _ => false,
        }
}

/// Since when a queue batch waits for nothing but shards that run alone.
fn only_quiet_since(j: &super::types::JobRec) -> Option<Ts> {
    let quiet = |t: &&TaskRow| fleet_sched::state::is_quiet_shard(&t.spec);
    if super::base::class_of(j) != fleet_proto::PriorityClass::Queue
        || !j.tasks.values().filter(|t| t.is_open()).all(|t| quiet(&t))
    {
        return None;
    }
    let ended = j.tasks.values().filter(|t| !quiet(t));
    Some(
        ended
            .filter_map(|t| t.finished)
            .fold(j.job.created, i64::max),
    )
}

/// A shard that waits for a build or fetch on the host it is bound to.
/// How long a build or transfer may find no machine before the shards that
/// wait for it are placed again.
const PREP_GRACE_S: i64 = 30;
/// How long a shard then stays away from that machine.
const DEAD_END_S: i64 = 600;

pub(super) fn is_bound(t: &TaskRow) -> bool {
    t.state == TaskState::Queued && t.meta.wait_for.is_some()
}
