//! What a batch needs besides both architectures: compile checks
//! (`<name>-check`), the full Pi 5 image build (`rpi5-build`), its nightly
//! run on main, and the alerts for legs no machine can run.
//!
//! A check that fails fails its job at once: the other tasks are cancelled,
//! because nothing they could still say would let the batch merge.

use super::flow::outcome_text;
use super::store::JobFilter;
use super::types::{JobMeta, LegState, TaskRow};
use super::{builder_tag, tester_tag, Engine, LEG_RPI5_BUILD};
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    board_capability, Arch, JobId, JobKind, JobSpec, MachineId, MachineState, MachineView,
    PlannedCommand, TaskId, TaskKind, TaskOutcome, TaskResult, TaskSpec, TaskState, Ts, Verdict,
    PERF_CAPABILITY, PERF_CMDLINE_CAPABILITY,
};
use fleet_web::{Alert, AlertLevel};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

/// A task waits this long before its missing host is worth an alert: a
/// worker that reconnects is back well before.
pub const STUCK_ALERT_S: i64 = 60;
/// The requester recorded for the nightly board build.
pub const NIGHTLY_ACTOR: &str = "nightly";
const NIGHTLY_PRIORITY: i32 = -100;
const KV_RPI5: &str = "rpi5_full";
const KV_WARM: &str = "warm_check";

/// The last comparison of a warm and a cold build, by `<machine> <arch>`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct WarmCheck {
    at: Ts,
    sha: String,
    job: JobId,
    judged: bool,
    /// What the last one that said anything found, if they differed.
    #[serde(default)]
    found: Option<WarmFinding>,
    /// Up to 0.2.20: only the text, whichever check it came from.
    #[serde(default, skip_serializing)]
    differs: Option<String>,
}

/// A warm and a cold build of this commit differed, seen in this job.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct WarmFinding {
    sha: String,
    job: JobId,
    why: String,
}

/// A task no online machine can run.
pub(crate) struct Stuck {
    pub task: TaskId,
    pub job: JobId,
    pub leg: String,
    pub why: String,
}

/// The full Pi 5 builds the nightly rule remembers.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Rpi5Full {
    last_ok: Option<FullBuild>,
    /// The last nightly try.
    last_try: Option<FullBuild>,
    /// Why the last nightly try did not pass.
    failed: Option<String>,
    /// The end of the last try has been looked at.
    judged: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct FullBuild {
    sha: String,
    job: JobId,
    at: Ts,
}

/// Whether the worker of `m` is set up for the task (its reported
/// capabilities; true for tasks that need none).
pub(crate) fn configured(m: &MachineView, spec: &TaskSpec) -> bool {
    spec.capability()
        .is_none_or(|c| can(m, &c, builder_arch(spec)))
}

fn builder_arch(spec: &TaskSpec) -> Option<Arch> {
    (spec.kind == TaskKind::Build).then_some(spec.requirements.arch)
}

fn can(m: &MachineView, capability: &str, builds: Option<Arch>) -> bool {
    builds.is_none_or(|a| m.tags.contains(&builder_tag(a)))
        && m.info.as_ref().is_some_and(|i| {
            // Only what compiles needs cargo.
            (i.has_cargo || capability == PERF_CAPABILITY || capability == PERF_CMDLINE_CAPABILITY)
                && i.capabilities.iter().any(|c| c == capability)
        })
}

fn state_name(m: &MachineView, connected: bool) -> String {
    if m.state == MachineState::Online && !connected {
        "not connected".to_string()
    } else {
        super::types::wire_name(&m.state)
    }
}

/// `None` when a machine that is online can do it, else why not.
fn nobody_can(
    machines: &[(MachineView, bool)],
    capability: &str,
    builds: Option<Arch>,
    pin: Option<&MachineId>,
) -> Option<String> {
    let able: Vec<_> = machines
        .iter()
        .filter(|(m, _)| pin.is_none_or(|p| p == &m.id) && can(m, capability, builds))
        .collect();
    if able
        .iter()
        .any(|(m, connected)| *connected && m.state == MachineState::Online)
    {
        return None;
    }
    Some(if able.is_empty() {
        format!("no machine is configured for {capability}")
    } else {
        let names: Vec<String> = able
            .iter()
            .map(|(m, c)| format!("{} ({})", m.id, state_name(m, *c)))
            .collect();
        format!(
            "no machine that can run {capability} is online: {}",
            names.join(", ")
        )
    })
}

impl Core {
    // -------------------------------------------------------------- checks

    pub(super) async fn on_check_done(
        &self,
        eng: &mut Engine,
        t: &TaskRow,
        r: &TaskResult,
        now: Ts,
    ) -> Result<()> {
        let job = t.spec.job.clone();
        let leg = t.meta.leg.clone();
        if r.outcome == TaskOutcome::Completed && r.rc == Some(0) {
            return self
                .finish_leg(eng, &job, &leg, Verdict::Pass, None, now)
                .await;
        }
        if r.outcome == TaskOutcome::Completed && r.rc.is_some() {
            // The runner's last line names the first error.
            let note = format!(
                "failed on {} ({}), task {}{}",
                r.machine,
                outcome_text(r),
                t.id(),
                self.log_tail(t.id(), 1).await
            );
            if let Some(l) = eng.jobs.get_mut(&job).and_then(|j| j.legs.get_mut(&leg)) {
                l.failed = vec![format!("check:{}", l.check.clone().unwrap_or_default())];
            }
            self.finish_leg(eng, &job, &leg, Verdict::Fail, Some(note), now)
                .await?;
            return self.fail_fast(eng, &job, &leg).await;
        }
        let capability = t.spec.capability().unwrap_or_default();
        let eligible: Vec<MachineId> = self
            .machines()
            .await
            .iter()
            .filter(|m| can(m, &capability, None))
            .map(|m| m.id.clone())
            .collect();
        if let Err(why) = self.retry_infra(eng, t, &eligible, now).await? {
            let note = format!("the check: {why}; last: {}", outcome_text(r));
            return self
                .finish_leg(eng, &job, &leg, Verdict::InfraError, Some(note), now)
                .await;
        }
        Ok(())
    }

    /// Ends a job whose leg `cause` has failed, if other legs still run.
    pub(super) async fn fail_fast(&self, eng: &mut Engine, job: &JobId, cause: &str) -> Result<()> {
        let Some(rec) = eng.jobs.get_mut(job) else {
            return Ok(()); // it was the last leg
        };
        let mut stopped = Vec::new();
        for l in rec.legs.values_mut() {
            if l.state != LegState::Done {
                l.state = LegState::Done;
                l.verdict = Some(Verdict::Cancelled);
                l.note = Some(format!("stopped, {cause} failed"));
                stopped.push(l.leg.clone());
            }
        }
        for l in &stopped {
            self.save_l(eng, job, l).await?;
        }
        self.emit_full(
            "job.fail-fast",
            None,
            Some(job),
            None,
            "scheduler",
            json!({"leg": cause, "stopped": stopped}),
        )
        .await?;
        self.finish_job(eng, job, Verdict::Fail, None, "scheduler")
            .await?;
        Ok(())
    }

    // -------------------------------------------------- legs nobody can run

    /// Why no machine may take a waiting test shard now, `None` while one is
    /// online for it. A machine that has just gone may be back in a moment.
    fn nobody_takes(
        &self,
        eng: &Engine,
        t: &TaskRow,
        machines: &[(MachineView, bool)],
        now: Ts,
    ) -> Option<String> {
        if t.spec.kind != TaskKind::TestShard {
            return None;
        }
        let r = &t.spec.requirements;
        let only = eng.jobs.get(&t.spec.job)?.job.spec.machine.as_ref();
        let mut names = Vec::new();
        for (m, connected) in machines {
            let Some(mc) = self.cfg.machine(&m.id) else {
                continue;
            };
            let class = mc.host_class();
            let barred = |c: &PlannedCommand| {
                eng.skips
                    .skip_reason(&c.name, &class, Some(&m.id))
                    .is_some()
            };
            if !m.tags.contains(&tester_tag(r.arch))
                || only.is_some_and(|o| o != &m.id)
                || t.spec.commands.iter().any(barred)
            {
                continue;
            }
            let why = if t.meta.skipped_on.contains(&m.id) {
                "skipped itself there".to_string()
            } else if t.meta.excluded.contains(&m.id) {
                "failed there too often".to_string()
            } else if t.spec.board.is_none()
                && eng
                    .failed_on(t.spec.key.as_ref(), r.arch)
                    .any(|f| f == &m.id)
            {
                "its build failed there".to_string()
            } else if *connected && m.state == MachineState::Online
                || m.last_seen.is_some_and(|s| now - s < STUCK_ALERT_S)
            {
                return None;
            } else {
                state_name(m, *connected)
            };
            names.push(format!("{} ({why})", m.id));
        }
        Some(if names.is_empty() {
            "no machine may run it".to_string()
        } else {
            format!("no machine may take it now: {}", names.join(", "))
        })
    }

    /// Waiting tasks that need something no online machine offers, that wait
    /// beside an empty machine that cannot take them, or test shards that no
    /// machine may take. They stay queued: that is no fault of the commit.
    pub(crate) async fn stuck_tasks(&self) -> Vec<Stuck> {
        let machines = self.machine_states().await;
        let now = self.clock.now();
        let eng = self.engine.lock().await;
        eng.all_tasks()
            .filter(|t| t.state == TaskState::Queued && now - t.created >= STUCK_ALERT_S)
            .filter_map(|t| {
                let missing = t.spec.capability().and_then(|c| {
                    nobody_can(
                        &machines,
                        &c,
                        builder_arch(&t.spec),
                        t.spec.requirements.pin.as_ref(),
                    )
                });
                // Or: beside an empty machine that cannot take it.
                let why = missing.or_else(|| {
                    let (_, on) = eng.stalled.iter().find(|(x, _)| x == t.id())?;
                    let w = eng.waiting.get(t.id())?;
                    let (_, why) = w.why.iter().find(|(m, _)| m == on)?;
                    Some(format!("{on} {why}"))
                });
                let why = why.or_else(|| self.nobody_takes(&eng, t, &machines, now))?;
                Some(Stuck {
                    task: t.id().clone(),
                    job: t.spec.job.clone(),
                    leg: t.meta.leg.clone(),
                    why: format!("waits: {why}"),
                })
            })
            .collect()
    }

    /// Why each waiting task of a job does not start: per task one line for
    /// each reason, naming the machines it holds for.
    pub(crate) async fn waits_of(
        &self,
        rec: &super::types::JobRec,
    ) -> BTreeMap<TaskId, Vec<String>> {
        let eng = self.engine.lock().await;
        let held = self.held_jobs(&eng);
        let mut out = BTreeMap::new();
        for t in rec.tasks.values().filter(|t| t.is_open() && !t.is_active()) {
            let mut lines = Vec::new();
            if let (Some(on), Some(prep)) = (&t.meta.bound, &t.meta.wait_for) {
                lines.push(format!("its images on {on} ({prep})"));
            } else if t.state == TaskState::Blocked {
                let on: Vec<&str> = t.spec.depends_on.iter().map(|d| d.as_str()).collect();
                lines.push(format!("{} to end", on.join(", ")));
            } else if let Some(why) = held.get(rec.id()) {
                lines.push(why.clone());
            } else if let Some(why) = self.uploads_stopped().filter(|_| t.spec.upload) {
                lines.push(format!("room on the server's disk: {why}"));
            } else if let Some(why) = super::perf::why_waits(self, &eng, rec, self.clock.now())
                .filter(|_| t.spec.kind == TaskKind::PerfRun)
            {
                // "waits for" is said before it.
                lines.push(why.trim_start_matches("waits for ").to_string());
            } else if let Some(w) = eng.waiting.get(t.id()) {
                let mut by_reason: Vec<(String, Vec<&str>)> = Vec::new();
                for (m, why) in &w.why {
                    let text = why.to_string();
                    match by_reason.iter_mut().find(|(r, _)| *r == text) {
                        Some((_, ms)) => ms.push(m.as_str()),
                        None => by_reason.push((text, vec![m.as_str()])),
                    }
                }
                // The machine it waits for first.
                by_reason.sort_by_key(|(_, ms)| {
                    !w.intended
                        .as_ref()
                        .is_some_and(|i| ms.contains(&i.as_str()))
                });
                lines.extend(
                    by_reason
                        .into_iter()
                        .map(|(why, ms)| format!("{}: {why}", ms.join(", "))),
                );
            } else {
                lines.push("the next scheduling pass".to_string());
            }
            out.insert(t.id().clone(), lines);
        }
        out
    }

    /// One event per task that got stuck.
    pub(crate) async fn tell_stuck_tasks(&self) -> Result<()> {
        let stuck = self.stuck_tasks().await;
        let new: Vec<&Stuck> = {
            let mut eng = self.engine.lock().await;
            eng.stuck_told
                .retain(|t| stuck.iter().any(|s| &s.task == t));
            stuck
                .iter()
                .filter(|s| eng.stuck_told.insert(s.task.clone()))
                .collect()
        };
        for s in new {
            self.emit_full(
                "alert.leg-waits",
                None,
                Some(&s.job),
                Some(&s.task),
                "scheduler",
                json!({"leg": s.leg, "why": s.why}),
            )
            .await?;
        }
        Ok(())
    }

    /// The alerts of this module, for `/health` and the UI banner.
    pub(crate) async fn leg_alerts(&self) -> Vec<Alert> {
        let alert = |level, text| Alert {
            level,
            machine: None,
            text,
        };
        let mut out: Vec<Alert> = self
            .stuck_tasks()
            .await
            .into_iter()
            .map(|s| alert(AlertLevel::Bad, format!("{} {} {}", s.job, s.leg, s.why)))
            .collect();
        if self.cfg.queue.warm_check_hours > 0 {
            for (what, c) in self.warm_checks().await.unwrap_or_default() {
                if let Some(d) = c.found {
                    let short = |s: &str| s[..s.len().min(10)].to_string();
                    let mut text = format!(
                        "warm build on {what} at {} ({}): {}",
                        short(&d.sha),
                        d.job,
                        d.why
                    );
                    if d.job != c.job {
                        let state = if c.judged { "gave no answer" } else { "runs" };
                        let (at, job) = (short(&c.sha), &c.job);
                        text += &format!("; the check of {at} ({job}) {state}");
                    }
                    out.push(alert(AlertLevel::Bad, text));
                }
            }
        }
        out.extend(self.main_test_alerts().await.unwrap_or_default());
        out.extend(self.never_alerts().await.unwrap_or_default());
        if self.cfg.queue.rpi5_nightly_hours == 0 {
            return out;
        }
        if let Some(why) = self.engine.lock().await.nightly_waits.clone() {
            out.push(alert(AlertLevel::Warn, why));
        }
        // Until a later full build passes.
        if let Ok(st) = self.rpi5_state().await {
            if let (Some(t), Some(why)) = (&st.last_try, &st.failed) {
                if st.last_ok.as_ref().is_none_or(|ok| ok.at < t.at) {
                    out.push(alert(
                        AlertLevel::Bad,
                        format!(
                            "nightly Pi 5 image build of main {} did not pass: {why} ({})",
                            &t.sha[..t.sha.len().min(10)],
                            t.job
                        ),
                    ));
                }
            }
        }
        out
    }

    // ------------------------------------------------- the nightly Pi build

    async fn rpi5_state(&self) -> Result<Rpi5Full> {
        Ok(match self.db.kv_get(KV_RPI5).await? {
            Some(s) => serde_json::from_str(&s).unwrap_or_default(),
            None => Rpi5Full::default(),
        })
    }

    async fn save_rpi5_state(&self, st: &Rpi5Full) -> Result<()> {
        self.db.kv_set(KV_RPI5, &serde_json::to_string(st)?).await
    }

    /// A full Pi 5 build passed, in whatever job. The caller holds the
    /// engine lock, as the nightly step does when it writes the same record.
    pub(super) async fn note_rpi5_pass(&self, eng: &Engine, job: &JobId, now: Ts) -> Result<()> {
        let Some(sha) = eng.jobs.get(job).map(|j| j.job.spec.sha.to_string()) else {
            return Ok(());
        };
        let mut st = self.rpi5_state().await?;
        st.last_ok = Some(FullBuild {
            sha,
            job: job.clone(),
            at: now,
        });
        self.save_rpi5_state(&st).await
    }

    /// Builds the full Pi 5 image of main when none passed or was tried for
    /// the configured time, the commit has no such build yet and no other
    /// work waits. A failure is an alert and never touches the queue.
    pub async fn nightly_pump(&self) -> Result<()> {
        let hours = i64::from(self.cfg.queue.rpi5_nightly_hours);
        if hours == 0 || self.cfg.queue.git_dir.is_none() {
            return Ok(());
        }
        let now = self.clock.now();
        self.judge_nightly().await?;
        let main = self.main_sha().await?;
        let machines = self.machine_states().await;
        {
            let mut eng = self.engine.lock().await;
            let st = self.rpi5_state().await?;
            let builds = [&st.last_ok, &st.last_try];
            let recent = |b: &FullBuild| b.sha == main.as_str() || now - b.at < hours * 3600;
            eng.nightly_waits = None;
            if builds.into_iter().flatten().any(recent) {
                return Ok(());
            }
            if let Some(why) = nobody_can(
                &machines,
                &board_capability("rpi5"),
                Some(Arch::Aarch64),
                None,
            ) {
                eng.nightly_waits = Some(format!("the nightly Pi 5 image build is due: {why}"));
                return Ok(());
            }
            let busy = eng.jobs.values().any(|j| {
                j.job.spec.kind == JobKind::QueueBatch
                    || j.tasks
                        .values()
                        .any(|t| matches!(t.state, TaskState::Queued | TaskState::Blocked))
            });
            if busy {
                return Ok(());
            }
        }
        // A restart between the start of a job and its record must not
        // build the same main twice.
        let mine = self
            .db
            .list_jobs(&JobFilter {
                kind: Some("build".to_string()),
                sha: Some(main.to_string()),
                limit: 50,
                ..Default::default()
            })
            .await?
            .into_iter()
            .map(|(j, _)| j)
            .find(|j| j.requested_by == NIGHTLY_ACTOR);
        let job = match mine {
            Some(j) => j,
            None => {
                let spec = JobSpec {
                    kind: JobKind::Build,
                    sha: main.clone(),
                    suites: vec![],
                    arches: vec![Arch::Aarch64],
                    kcfg: None,
                    board: Some("rpi5".to_string()),
                    cmdline: None,
                    machine: None,
                    checks: vec![],
                    env: BTreeMap::new(),
                    priority: NIGHTLY_PRIORITY,
                    card_key: None,
                    lane: None,
                    full: false,
                    fresh: false,
                    keep: false,
                    keep_output: false,
                    perf: None,
                };
                self.create_job(spec, NIGHTLY_ACTOR, JobMeta::default())
                    .await
                    .map_err(|e| anyhow::anyhow!("starting {LEG_RPI5_BUILD}: {e}"))?
            }
        };
        let _eng = self.engine.lock().await;
        let mut st = self.rpi5_state().await?;
        st.last_try = Some(FullBuild {
            sha: main.to_string(),
            job: job.id,
            at: job.created,
        });
        st.failed = None;
        st.judged = false;
        self.save_rpi5_state(&st).await
    }

    /// Starts the comparison of a warm and a cold build that is due, one at a
    /// time, and looks at how the last one ended.
    pub async fn warm_check_pump(&self) -> Result<()> {
        let hours = i64::from(self.cfg.queue.warm_check_hours);
        if hours == 0 || self.cfg.queue.git_dir.is_none() {
            return Ok(());
        }
        let now = self.clock.now();
        let mut st = self.warm_checks().await?;
        let mut open = false;
        for (what, c) in st.iter_mut().filter(|(_, c)| !c.judged) {
            let (verdict, how) = match self.job_rec(&c.job).await {
                Ok(rec) => {
                    let how = rec
                        .tasks
                        .values()
                        .filter_map(|t| t.result.as_ref()?.how.clone());
                    (rec.job.verdict, how.last().or(rec.job.note))
                }
                Err(_) => (Some(Verdict::Cancelled), None),
            };
            let Some(v) = verdict else {
                open = true;
                continue;
            };
            c.judged = true;
            match v {
                Verdict::Pass => c.found = None,
                Verdict::Fail => {
                    let why = how.unwrap_or_else(|| "see its log".to_string());
                    self.emit_full(
                        "alert.warm-build",
                        None,
                        Some(&c.job),
                        None,
                        NIGHTLY_ACTOR,
                        json!({"builder": what, "sha": c.sha, "why": why}),
                    )
                    .await?;
                    c.found = Some(WarmFinding {
                        sha: c.sha.clone(),
                        job: c.job.clone(),
                        why,
                    });
                }
                // Nothing is known; the next one says more.
                Verdict::InfraError | Verdict::Cancelled | Verdict::Inconclusive => {}
            }
        }
        let machines = self.machine_states().await;
        let due = machines.iter().find_map(|(m, connected)| {
            let online = *connected && m.state == MachineState::Online;
            let arch = [Arch::X86_64, Arch::Aarch64].into_iter().find(|a| {
                let last = st.get(&format!("{} {}", m.id, a.as_str()));
                online
                    && can(m, fleet_proto::WARM_CAPABILITY, Some(*a))
                    && last.is_none_or(|c| now - c.at >= hours * 3600)
            })?;
            Some((m.id.clone(), arch))
        });
        if let (Some((machine, arch)), false) = (due, open || self.work_waits().await) {
            let main = self.main_sha().await?;
            let spec = JobSpec {
                kind: JobKind::Build,
                sha: main.clone(),
                suites: vec![],
                arches: vec![arch],
                kcfg: None,
                board: None,
                cmdline: None,
                machine: Some(machine.clone()),
                checks: vec![],
                env: BTreeMap::from([(fleet_proto::ENV_COMPARE.to_string(), "1".to_string())]),
                priority: NIGHTLY_PRIORITY,
                card_key: None,
                lane: None,
                full: false,
                fresh: false,
                keep: false,
                keep_output: false,
                perf: None,
            };
            let job = self
                .create_job(spec, NIGHTLY_ACTOR, JobMeta::default())
                .await
                .map_err(|e| anyhow::anyhow!("starting it: {e}"))?;
            let what = format!("{machine} {}", arch.as_str());
            let found = st.remove(&what).and_then(|c| c.found);
            st.insert(
                what,
                WarmCheck {
                    at: now,
                    sha: main.to_string(),
                    job: job.id,
                    judged: false,
                    found,
                    differs: None,
                },
            );
        }
        let text = serde_json::to_string(&st)?;
        if self.db.kv_get(KV_WARM).await?.as_deref() != Some(&text) {
            self.db.kv_set(KV_WARM, &text).await?;
        }
        Ok(())
    }

    async fn warm_checks(&self) -> Result<BTreeMap<String, WarmCheck>> {
        let s = self.db.kv_get(KV_WARM).await?;
        let mut all: BTreeMap<String, WarmCheck> = s
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();
        for c in all.values_mut() {
            // Known to be of this very check only if that has ended.
            if let (Some(why), true) = (c.differs.take(), c.judged) {
                c.found = Some(WarmFinding {
                    sha: c.sha.clone(),
                    job: c.job.clone(),
                    why,
                });
            }
        }
        Ok(all)
    }

    /// A batch is open, or a task waits: no time for work of our own.
    async fn work_waits(&self) -> bool {
        let eng = self.engine.lock().await;
        let waits = |t: &TaskRow| matches!(t.state, TaskState::Queued | TaskState::Blocked);
        eng.jobs
            .values()
            .any(|j| j.job.spec.kind == JobKind::QueueBatch || j.tasks.values().any(waits))
    }

    /// Looks at the end of the last nightly build, once.
    async fn judge_nightly(&self) -> Result<()> {
        let st = self.rpi5_state().await?;
        let Some(t) = st.last_try.as_ref().filter(|_| !st.judged) else {
            return Ok(());
        };
        let why = match self.job_rec(&t.job).await {
            Ok(rec) => match rec.job.verdict {
                None => return Ok(()), // it runs
                Some(Verdict::Pass) => None,
                Some(v) => Some(format!(
                    "{}{}",
                    super::types::wire_name(&v),
                    rec.job.note.map(|n| format!(": {n}")).unwrap_or_default()
                )),
            },
            Err(_) => Some("its job is gone".to_string()),
        };
        if let Some(why) = &why {
            self.emit_full(
                "alert.rpi5-nightly",
                None,
                Some(&t.job),
                None,
                NIGHTLY_ACTOR,
                json!({"sha": t.sha, "why": why}),
            )
            .await?;
        }
        let _eng = self.engine.lock().await;
        let mut st = self.rpi5_state().await?;
        st.failed = why;
        st.judged = true;
        self.save_rpi5_state(&st).await
    }
}
