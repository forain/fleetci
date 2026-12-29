//! Speed tests: a job of the kind `perf` compares a commit with its base on
//! one machine with the role `perf-host`.
//!
//! Each scheduling pass takes every such job one step further; what is
//! missing is read off its tasks:
//!
//! 1. a plan for each commit, for its build key;
//! 2. both image sets on the machine, made by one builder. A machine that
//!    receives no images builds both. For one that does, images in the store
//!    are used when both come from the same builder; else one builder makes
//!    both again, under keys of their own ([`fleet_perf::salted`]), so that
//!    nothing is ever mixed;
//! 3. only then the measuring task, which runs alone. It takes the machine as
//!    the shards that run alone do: below the merge queue, and not for longer
//!    than `[perf]` allows, neither while it empties nor while it measures.
//!
//! The task sends its samples; the verdict is made here
//! ([`fleet_perf::judge`]).
//!
//! When something is slower, the reason can be that the change moved code it
//! did not touch. Then the builder of both makes a placement control, the
//! base's code at the addresses of the commit's kernel, and the commit is
//! measured against that as well ([`Core::perf_control`]). What is not slower
//! than the control is no fault of the commit.

use super::types::{JobMeta, JobRec, LegState, TaskRow};
use super::{builder_tag, Engine, EngineError};
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    Accel, Arch, BuildKey, Exclusive, ImagePolicy, JobId, JobKind, JobSpec, MachineId,
    MachineState, MachineTag, MachineView, PerfNote, PerfReport, PerfSide, PerfTask, PerfVerdict,
    Sha, TaskId, TaskKind, TaskOutcome, TaskState, Ts, Verdict, BAD_SETUP, ENV_KEY_ONLY,
    ENV_KEY_SALT, ENV_PERF_SIDE, ENV_PLACE_LIKE, NO_CONTROL, PERF_CAPABILITY, PLACE_CAPABILITY,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

/// The only leg of such a job.
pub const LEG: &str = "perf";
/// Tries of one step that end for reasons of the machine.
const TRIES: usize = 3;
/// A machine that could not be emptied in time is left alone for this long.
const LEAVE_S: i64 = 1800;
const MAX_PAIRS: u32 = 60;
/// Steps in one scheduling pass, more than there are.
const STEPS: usize = 8;

/// `[perf]` of the server config.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PerfSettings {
    /// A commit may be slower than its base by this much: 0.02 is 2 %.
    pub limit: f64,
    /// A measurement ends after this many seconds, with what it has.
    pub max_s: u64,
    /// A machine is kept from other work for at most this long before the
    /// measurement starts.
    pub drain_max_s: i64,
    /// Drop a waiting speed test whose lane has moved on to another commit
    /// or is gone. One that measures already goes on.
    pub drop_superseded: bool,
    /// When something is slower, find out whether that is only because the
    /// code lies elsewhere. Needs `placement_script` in the `worker.toml` of
    /// the builders; without it the report says that there was no control.
    pub placement_control: bool,
}

impl Default for PerfSettings {
    fn default() -> Self {
        Self {
            limit: fleet_perf::LIMIT,
            max_s: 3 * 3600,
            drain_max_s: 2700,
            drop_superseded: false,
            placement_control: true,
        }
    }
}

/// What is settled about such a job so far.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PerfLeg {
    pub machine: Option<MachineId>,
    /// Set when both image sets are built only for this test.
    pub builder: Option<MachineId>,
    /// The images it uses, base first: they stay in the store.
    pub keys: Vec<BuildKey>,
    /// Why nothing happens right now.
    pub waits: Option<String>,
    pub report: Option<PerfReport>,
    /// Something was slower: what is known until the control has run.
    pub slower: Option<Slower>,
    /// Since when a machine that the control needs is away.
    pub away: Option<Ts>,
}

/// A finished comparison that waits for its placement control.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Slower {
    pub report: PerfReport,
    /// The images it compared.
    pub base: BuildKey,
    pub commit: BuildKey,
}

/// The side of the tasks for the placement control ([`ENV_PERF_SIDE`]).
const CONTROL: &str = "control";
/// The control waits this long for a machine that is away.
const CONTROL_AWAY_S: i64 = 900;

/// Images that the placement control needs, and how to get them.
struct Image<'a> {
    kind: TaskKind,
    side: &'a str,
    sha: &'a Sha,
    key: &'a BuildKey,
    /// A build also goes into the store.
    upload: bool,
    env: Vec<(&'static str, String)>,
}

/// The number of a task in its job: later ones have higher ones.
fn number(t: &TaskId) -> u32 {
    let n = t.as_str().rsplit(".t").next();
    n.and_then(|n| n.parse().ok()).unwrap_or(0)
}

/// Where a step of one side stands.
enum Step {
    /// Never tried, or to be tried again.
    Todo,
    Open,
    Done(Box<TaskRow>),
    Failed(String),
    GaveUp(String),
}

/// The tasks of one side of a speed test.
fn of_side<'a>(
    rec: &'a JobRec,
    kind: TaskKind,
    side: &'a str,
) -> impl Iterator<Item = &'a TaskRow> {
    rec.tasks.values().filter(move |t| {
        t.spec.kind == kind && t.spec.env.get(ENV_PERF_SIDE).is_some_and(|s| s == side)
    })
}

/// Whether a machine can run speed tests of `arch` now.
fn can_measure(v: &MachineView, connected: bool, arch: Arch, capability: &str) -> bool {
    let kvm = |i: &fleet_proto::MachineInfo| {
        i.capabilities.iter().any(|c| c == capability)
            && i.guest_caps
                .iter()
                .any(|c| c.arch == arch && c.accel == Accel::Kvm)
    };
    connected
        && v.state == MachineState::Online
        && v.tags.contains(&MachineTag::PerfHost)
        && v.info.as_ref().is_some_and(kvm)
}

fn step(rec: &JobRec, kind: TaskKind, side: Option<&str>) -> Step {
    let mut all: Vec<&TaskRow> = rec
        .tasks
        .values()
        .filter(|t| t.spec.kind == kind)
        .filter(|t| {
            side.is_none_or(|s| t.spec.env.get(ENV_PERF_SIDE).map(String::as_str) == Some(s))
        })
        .collect();
    all.sort_by_key(|t| number(t.id()));
    let Some(last) = all.last() else {
        return Step::Todo;
    };
    if last.is_open() {
        return Step::Open;
    }
    let Some(r) = &last.result else {
        return if all.len() < TRIES {
            Step::Todo
        } else {
            Step::GaveUp("cancelled".into())
        };
    };
    match (&r.outcome, r.rc) {
        (TaskOutcome::Completed, Some(0)) => Step::Done(Box::new((*last).clone())),
        (TaskOutcome::Completed, Some(rc)) => {
            Step::Failed(format!("{} ended with {rc}", last.id()))
        }
        (TaskOutcome::Completed, None) => Step::GaveUp(format!("{} ran out of time", last.id())),
        (TaskOutcome::Infra { detail, .. }, _)
            if detail.contains(BAD_SETUP) || detail.contains(NO_CONTROL) =>
        {
            Step::GaveUp(format!("{} on {}: {detail}", last.id(), r.machine))
        }
        _ if all.len() < TRIES => Step::Todo,
        _ => Step::GaveUp(format!("{}: {}", last.id(), super::flow::outcome_text(r))),
    }
}

/// Refuses a request that cannot give an answer.
pub(super) fn check(core: &Core, spec: &JobSpec) -> std::result::Result<(), EngineError> {
    let no = |m: String| Err(EngineError::Usage(m));
    let Some(p) = &spec.perf else {
        return no("a speed test needs its base and command".into());
    };
    if !p.base.is_full() {
        return no("the base: a full 40-hex sha is needed".into());
    }
    if p.base == spec.sha && !p.cmdlines_differ() {
        return no(
            "the base and the commit are the same: give them different --base-cmdline and --commit-cmdline"
                .into(),
        );
    }
    for c in [&p.base_cmdline, &p.commit_cmdline].into_iter().flatten() {
        if c.trim().is_empty() || c.chars().any(char::is_control) {
            return no(format!("not a kernel command line: {c:?}"));
        }
    }
    let [arch] = spec.arches[..] else {
        return no("a speed test is for one architecture: --arch x86_64 or aarch64".into());
    };
    if !(fleet_perf::MIN_PAIRS..=MAX_PAIRS).contains(&p.pairs) {
        return no(format!(
            "{} pairs: want {} to {MAX_PAIRS}",
            p.pairs,
            fleet_perf::MIN_PAIRS
        ));
    }
    if !(3..=20).contains(&p.control_pairs) {
        return no(format!("{} control pairs: want 3 to 20", p.control_pairs));
    }
    let c = p.command.trim();
    if c.is_empty() || c.starts_with('-') || c.chars().any(char::is_control) {
        return no(format!("not a guest command: {:?}", p.command));
    }
    if let Some(e) = p.lines.as_deref().and_then(fleet_perf::bad_pattern) {
        return no(format!("--lines: {e}"));
    }
    let hosts: Vec<&str> = core
        .config()
        .machines
        .iter()
        .filter(|m| {
            m.tags.contains(&MachineTag::PerfHost) && m.tags.contains(&super::tester_tag(arch))
        })
        .map(|m| m.name.as_str())
        .collect();
    let named = spec.machine.as_ref().map(MachineId::as_str);
    if hosts.is_empty() || named.is_some_and(|m| !hosts.contains(&m)) {
        return no(format!(
            "no speed tests for {} {}: machines with the role perf-host: {}",
            arch.as_str(),
            named.map_or("here".into(), |m| format!("on {m}")),
            if hosts.is_empty() {
                "none".into()
            } else {
                hosts.join(", ")
            }
        ));
    }
    Ok(())
}

/// The measuring task that waits for its machine.
fn waiting_run(rec: &JobRec) -> Option<&TaskRow> {
    rec.tasks
        .values()
        .find(|t| t.spec.kind == TaskKind::PerfRun && t.state == TaskState::Queued)
}

/// Why the measuring task of `rec` does not run yet, and since when.
pub(super) fn why_waits(core: &Core, eng: &Engine, rec: &JobRec, now: Ts) -> Option<String> {
    let t = waiting_run(rec)?;
    let on = t.spec.requirements.pin.as_ref()?;
    let min = |s: i64| (s.max(0) + 59) / 60;
    let head = format!("waits for {on} since {} min", min(now - t.created));
    let until = t.meta.refused.iter().filter(|(m, u)| m == on && *u > now);
    if let Some(u) = until.map(|(_, u)| *u).max() {
        return Some(format!(
            "{head}: it did not get empty in {} min, so other work has it for {} min more",
            min(core.config().perf.drain_max_s),
            min(u - now)
        ));
    }
    if !eng.measure_ready(t) {
        return Some(format!(
            "{head}: its images are not there any more, they come again"
        ));
    }
    let active = |t: &&TaskRow| t.is_active() && t.machine.as_ref() == Some(on);
    let runs: Vec<&TaskRow> = eng.all_tasks().filter(active).collect();
    if let Some(r) = runs.iter().find(|r| r.spec.kind == TaskKind::PerfRun) {
        return Some(format!("{head}: the speed test {} runs there", r.spec.job));
    }
    let wait = eng.waiting.get(t.id());
    if runs.is_empty() {
        let why = wait.and_then(|w| w.why.iter().find(|(m, _)| m == on));
        return Some(match why {
            Some((_, why)) => format!("{head}: it {why}"),
            None => head,
        });
    }
    let ids: Vec<&str> = runs.iter().map(|r| r.id().as_str()).collect();
    let mut line = format!("{head}: {} still runs there", ids.join(", "));
    if let Some(s) = wait.and_then(|w| w.est_start_s) {
        line += &format!(", {}", super::shown::about(s));
    }
    // Who may still start there before it.
    let since = eng.measure_waits(on, now).unwrap_or(now);
    let left = since + fleet_sched::placement::QUEUE_FIRST_S - now;
    line += &match left > 0 {
        true => format!("; the merge queue goes first for {} min more", min(left)),
        false => "; nothing else starts there before it".to_string(),
    };
    Some(line)
}

/// An older speed test that still needs `on`.
fn before_on(eng: &Engine, id: &JobId, on: &MachineId) -> Option<JobId> {
    let before = eng.jobs.values().find(|j| {
        j.id() < id
            && j.legs
                .get(LEG)
                .and_then(|l| l.perf.as_ref())
                .is_some_and(|p| {
                    p.machine.as_ref() == Some(on) && p.waits.is_none() && p.report.is_none()
                })
    });
    before.map(|j| j.id().clone())
}

/// The last word: the job's verdict and note, and the report in its leg.
fn end(leg: &mut PerfLeg, report: PerfReport) -> (Verdict, String) {
    let (v, rows) = (report.verdict, &report.rows);
    let mut note = format!("{}: {}", v.as_str(), fleet_perf::summary(rows));
    if let Some(o) = report.options() {
        note += &format!("; {o}");
    }
    if let Some(why) = &report.stopped {
        note += &format!("; it ended early: {why}");
    }
    if let Some(p) = &report.placement {
        note += &format!("; {p}");
    }
    leg.slower = None;
    leg.report = Some(report);
    let verdict = match v {
        PerfVerdict::Pass => Verdict::Pass,
        PerfVerdict::Fail => Verdict::Fail,
        PerfVerdict::Inconclusive => Verdict::Inconclusive,
    };
    (verdict, note)
}

impl Core {
    /// The lane a speed test is for, to be shown there.
    pub(super) async fn name_perf_lane(&self, spec: &JobSpec, meta: &mut JobMeta) {
        if spec.kind != JobKind::Perf || meta.lane.is_some() {
            return;
        }
        meta.lane = spec.lane.clone().or_else(|| spec.card_key.clone());
        if let (None, Ok(git)) = (&meta.lane, self.git()) {
            let prefix = self.config().queue.lane_ref_prefix.clone();
            let sha = spec.sha.clone();
            let find = move || git.branch_of(&prefix, &sha);
            meta.lane = tokio::task::spawn_blocking(find).await.unwrap_or(None);
        }
    }

    /// Cancels waiting speed tests of commits their lanes have left behind.
    pub async fn drop_superseded_perf(&self) -> Result<()> {
        if !self.cfg.perf.drop_superseded {
            return Ok(());
        }
        let Ok(git) = self.git() else {
            return Ok(());
        };
        let waiting: Vec<(JobId, String, fleet_proto::Sha)> = {
            let eng = self.engine.lock().await;
            // One that has measured and waits for its placement control only
            // needs its last answer.
            let measures = |j: &JobRec| {
                let leg = j.legs.get(LEG).and_then(|l| l.perf.as_ref());
                leg.is_some_and(|p| p.slower.is_some())
                    || j.tasks
                        .values()
                        .any(|t| t.spec.kind == TaskKind::PerfRun && t.is_active())
            };
            eng.jobs
                .values()
                .filter(|j| j.job.spec.kind == JobKind::Perf && !measures(j))
                // Only what is known to be the lane's own commit.
                .filter(|j| j.job.spec.lane.is_none() || j.job.spec.lane == j.meta.lane)
                .filter_map(|j| {
                    Some((
                        j.job.id.clone(),
                        j.meta.lane.clone()?,
                        j.job.spec.sha.clone(),
                    ))
                })
                .collect()
        };
        if waiting.is_empty() {
            return Ok(());
        }
        let prefix = self.cfg.queue.lane_ref_prefix.clone();
        let gone = tokio::task::spawn_blocking(move || {
            let mut gone = Vec::new();
            for (job, lane, sha) in waiting {
                // A lane name that is no branch (a card key) says nothing.
                match git.rev_parse(&format!("{prefix}{lane}"))? {
                    Some(tip) if tip != sha && git.is_ancestor(&sha, &tip)? => {
                        gone.push((job, format!("its lane {lane} is at {} now", tip.short())))
                    }
                    _ => {}
                }
            }
            anyhow::Ok(gone)
        })
        .await??;
        for (job, why) in gone {
            // It may have ended since.
            if let Err(e) = self.cancel_job(&job, "scheduler", true, &why).await {
                tracing::info!("{job} is not dropped: {e}");
            }
        }
        Ok(())
    }

    /// Takes the speed tests further.
    pub(super) async fn perf_upkeep(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        let jobs: Vec<JobId> = eng
            .jobs
            .values()
            .filter(|j| j.job.spec.kind == JobKind::Perf && j.legs.contains_key(LEG))
            .map(|j| j.job.id.clone())
            .collect();
        for id in jobs {
            // Until there is nothing to do but wait.
            for _ in 0..STEPS {
                let before = eng.jobs[&id].legs[LEG].perf.clone().unwrap_or_default();
                let tasks = eng.jobs[&id].tasks.len();
                let mut leg = before.clone();
                leg.waits = None;
                let end = self.perf_step(eng, &id, &mut leg, now).await?;
                let moved = leg != before || eng.jobs[&id].tasks.len() != tasks;
                if let Some(l) = eng.jobs.get_mut(&id).and_then(|j| j.legs.get_mut(LEG)) {
                    if leg != before {
                        l.perf = Some(leg);
                        self.save_l(eng, &id, LEG).await?;
                    }
                }
                if let Some((verdict, note)) = end {
                    self.finish_leg(eng, &id, LEG, verdict, Some(note), now)
                        .await?;
                    break;
                }
                if !moved {
                    break;
                }
            }
        }
        Ok(())
    }

    /// One step. The verdict when that was the last.
    async fn perf_step(
        &self,
        eng: &mut Engine,
        id: &JobId,
        leg: &mut PerfLeg,
        now: Ts,
    ) -> Result<Option<(Verdict, String)>> {
        let rec = eng.jobs[id].clone();
        let arch = rec.legs[LEG].arch;
        let spec = rec.job.spec.perf.clone().expect("checked at creation");
        let sides = [("base", &spec.base), ("commit", &rec.job.spec.sha)];
        let infra = |note: String| Ok(Some((Verdict::InfraError, note)));

        if leg.slower.is_none() {
            if let Some(why) = self.perf_cache_too_small(eng, &rec, arch).await {
                return infra(why);
            }
        }

        // The keys.
        let mut keys = Vec::new();
        for (name, sha) in sides {
            match step(&rec, TaskKind::Plan, Some(name)) {
                Step::Todo => {
                    let t = self.perf_task(eng, id, TaskKind::Plan, name, sha, now);
                    self.add_task(eng, t).await?;
                }
                Step::Open => {}
                Step::Done(t) => match t.result.and_then(|r| Some((r.key?, r.key_inputs))) {
                    Some((k, inputs)) => {
                        if self
                            .db
                            .build_key_inputs(&k)
                            .await?
                            .is_none_or(|i| i.is_empty())
                        {
                            self.db.save_build_key(&k, &inputs, now).await?;
                        }
                        keys.push(k);
                    }
                    None => return infra(format!("the plan of the {name} reported no build key")),
                },
                Step::Failed(why) | Step::GaveUp(why) => {
                    return infra(format!("the plan of the {name}: {why}"))
                }
            }
        }
        let [a, b] = &keys[..] else {
            return Ok(None);
        };
        if a == b && !spec.cmdlines_differ() {
            let note = "both commits give the same images: there is nothing to compare";
            return Ok(Some((Verdict::Pass, note.into())));
        }

        if let Some(first) = leg.slower.clone() {
            return self.perf_control(eng, &rec, leg, a, first, now).await;
        }

        // The machine.
        let states = self.machine_states().await;
        let usable = |m: &MachineId| {
            states.iter().any(|(v, connected)| {
                &v.id == m && can_measure(v, *connected, arch, spec.capability())
            })
        };
        let running = matches!(step(&rec, TaskKind::PerfRun, None), Step::Open)
            && rec
                .tasks
                .values()
                .any(|t| t.spec.kind == TaskKind::PerfRun && t.is_active());
        if !running && !leg.machine.as_ref().is_some_and(usable) {
            let busy = |m: &MachineId| {
                eng.all_tasks()
                    .filter(|t| t.is_active() && t.machine.as_ref() == Some(m))
                    .count()
            };
            let named = rec.job.spec.machine.as_ref();
            let has = |m: &MachineId| keys.iter().all(|k| eng.has_artifact(m, k, arch, None));
            let best = states
                .iter()
                .map(|(v, _)| &v.id)
                .filter(|m| usable(m) && named.is_none_or(|n| n == *m))
                .min_by_key(|m| (!has(m), busy(m)))
                .cloned();
            let Some(best) = best else {
                leg.waits = Some(format!(
                    "no machine can measure {} now: it must be online, have the role perf-host, KVM, and [runner.perf] in its worker.toml{}",
                    arch.as_str(),
                    match spec.capability() == PERF_CAPABILITY {
                        true => "",
                        false => ", and a worker new enough for boot options",
                    }
                ));
                return Ok(None);
            };
            if leg.machine.as_ref() != Some(&best) {
                // What was on its way to the other machine is of no use.
                for t in rec
                    .tasks
                    .values()
                    .filter(|t| t.is_open() && !matches!(t.spec.kind, TaskKind::Plan))
                {
                    self.cancel_task(eng, t.id(), "the speed test moves", now)
                        .await?;
                }
                leg.machine = Some(best);
                leg.builder = None;
                return Ok(None);
            }
        }
        let on = leg.machine.clone().expect("chosen above");
        let receives = self
            .config()
            .machine(&on)
            .is_some_and(|m| m.policy.receives_images);

        // Whose images.
        let mut stored = self.perf_stored(a, b, arch).await?;
        let builds = |v: &MachineView| self.may_build(v, arch);
        // Measured with what the machine has, or about to be: also when it
        // built that itself and has become one that receives since.
        let has =
            |eng: &Engine, k: &[BuildKey]| k.iter().all(|k| eng.has_artifact(&on, k, arch, None));
        let settled = leg.keys.len() == 2 && (running || has(eng, &leg.keys));
        if let Some(x) = leg.builder.clone().filter(|_| receives && !settled) {
            // It may have stopped being a builder: then another one makes
            // both, unless its images are all stored.
            if states.iter().any(|(v, _)| v.id == x && !builds(v)) {
                let own = [a, b].map(|k| fleet_perf::salted(k, x.as_str()));
                if !self.perf_stored(&own[0], &own[1], arch).await?.0 {
                    leg.builder = None;
                }
            }
        }
        if !receives {
            leg.builder = None;
        } else if leg.builder.is_none() && !stored.0 && !(settled && leg.keys == keys) {
            let load = |m: &MachineId| {
                eng.all_tasks()
                    .filter(|t| t.is_open() && t.spec.kind == TaskKind::Build)
                    .filter(|t| {
                        t.machine.as_ref() == Some(m) || t.spec.requirements.pin.as_ref() == Some(m)
                    })
                    .count()
            };
            leg.builder = states
                .iter()
                .filter(|(v, c)| *c && v.state == MachineState::Online && builds(v))
                .map(|(v, _)| &v.id)
                .min_by_key(|m| load(m))
                .cloned();
            if leg.builder.is_none() {
                leg.waits = Some(format!("no builder for {} is online", arch.as_str()));
                return Ok(None);
            }
        }
        if let Some(x) = &leg.builder {
            keys = vec![
                fleet_perf::salted(a, x.as_str()),
                fleet_perf::salted(b, x.as_str()),
            ];
            stored = self.perf_stored(&keys[0], &keys[1], arch).await?;
        }
        leg.keys = keys.clone();

        // The images on the machine. One test after the other: the images of
        // all of them might not have room there, and nothing can be made or
        // sent while one runs.
        let before = before_on(eng, id, &on);
        let mut ready = true;
        for (i, (name, sha)) in sides.into_iter().enumerate() {
            let key = &keys[i];
            // The same images for both (a boot option is measured): once.
            if eng.has_artifact(&on, key, arch, None) || keys[..i].contains(key) {
                continue;
            }
            ready = false;
            let in_store = receives && stored.1[i];
            let kind = if in_store {
                TaskKind::FetchArtifact
            } else {
                TaskKind::Build
            };
            let there = !(receives && kind == TaskKind::Build);
            // A build that waits for a machine which was to make it before
            // the settings changed never starts: planned again.
            if let Some(t) = of_side(&rec, TaskKind::Build, name).find(|t| {
                let at = leg.builder.as_ref().unwrap_or(&on);
                let other = t.spec.key.as_ref() != Some(key)
                    || t.spec.requirements.pin.as_ref() != Some(at);
                t.is_open() && !t.is_active() && other
            }) {
                self.cancel_task(eng, t.id(), "its images are made elsewhere now", now)
                    .await?;
                // The next pass sees it cancelled.
                continue;
            }
            match step(&rec, kind, Some(name)) {
                Step::Open => {}
                Step::Todo | Step::Done(_) if there && before.is_some() => {
                    let first = before.as_ref().expect("just checked");
                    leg.waits = Some(format!("{first} measures on {on} first"));
                }
                // It was good, and the images are gone again.
                Step::Todo | Step::Done(_) => {
                    let n = rec.tasks.values().filter(|t| {
                        t.spec.kind == kind
                            && t.spec.env.get(ENV_PERF_SIDE).is_some_and(|s| s == name)
                    });
                    if n.count() >= 2 * TRIES {
                        return infra(format!("the images of the {name} do not stay on {on}"));
                    }
                    let mut t = self.perf_task(eng, id, kind, name, sha, now);
                    t.spec.key = Some(key.clone());
                    let builds = kind == TaskKind::Build;
                    let at = leg.builder.clone().filter(|_| builds).unwrap_or(on.clone());
                    t.spec.requirements.pin = Some(at);
                    t.spec.upload = builds && receives;
                    if let Some(x) = &leg.builder {
                        t.spec.env.insert(ENV_KEY_SALT.into(), x.to_string());
                    }
                    self.add_task(eng, t).await?;
                }
                Step::Failed(why) => {
                    let verdict = match name {
                        "commit" => Verdict::Fail,
                        _ => Verdict::InfraError,
                    };
                    return Ok(Some((verdict, format!("the {name} does not build: {why}"))));
                }
                Step::GaveUp(why) => return infra(format!("the images of the {name}: {why}")),
            }
        }
        if !ready {
            return Ok(None);
        }
        self.perf_measure(eng, &rec, leg, &on, &keys, now).await
    }

    /// Why no machine this test may use can hold both images, if that is
    /// known.
    async fn perf_cache_too_small(&self, eng: &Engine, rec: &JobRec, arch: Arch) -> Option<String> {
        // What they take on the machine itself, else at least elsewhere.
        let need_on = |m: &MachineId| {
            let all = eng.image_mb.iter().filter(|((_, a), _)| *a == arch);
            let own = eng.image_mb.get(&(m.clone(), arch));
            own.or(all.map(|(_, mb)| mb).min()).map(|mb| 2 * mb)
        };
        let named = rec.job.spec.machine.as_ref();
        let mut why = None;
        for m in self.machines().await {
            if !m.tags.contains(&MachineTag::PerfHost)
                || !m.tags.contains(&super::tester_tag(arch))
                || named.is_some_and(|n| n != &m.id)
            {
                continue;
            }
            let limit = m.info.as_ref()?.image_cache_mb?;
            let need = need_on(&m.id)?;
            if limit >= need {
                return None;
            }
            let gb = |mb: u64| mb as f64 / 1024.0;
            let text = fleet_proto::cache_too_small(gb(limit), gb(need));
            why = Some(format!("{}: {text}", m.id));
        }
        why
    }

    /// The images on `m` that the next speed test there needs.
    pub(super) fn perf_images(eng: &Engine, m: &MachineId) -> Vec<BuildKey> {
        let legs = eng.jobs.values().filter_map(|j| j.legs.get(LEG));
        legs.filter_map(|l| l.perf.as_ref())
            .find(|p| p.machine.as_ref() == Some(m) && !p.keys.is_empty() && p.report.is_none())
            .map_or(vec![], |p| p.keys.clone())
    }

    /// The measuring task, and what it found.
    async fn perf_measure(
        &self,
        eng: &mut Engine,
        rec: &JobRec,
        leg: &mut PerfLeg,
        on: &MachineId,
        keys: &[BuildKey],
        now: Ts,
    ) -> Result<Option<(Verdict, String)>> {
        let id = rec.id();
        let spec = rec.job.spec.perf.clone().expect("checked at creation");
        let set = self.config().perf.clone();
        let done = match step(rec, TaskKind::PerfRun, None) {
            Step::Open => {
                // Queued for images that are no longer the ones to compare.
                let old = rec.tasks.values().find(|t| {
                    let p = t.spec.perf.as_ref();
                    t.is_open()
                        && !t.is_active()
                        && p.is_some_and(|p| [&p.a.key, &p.b.key] != [&keys[0], &keys[1]])
                });
                if let Some(t) = old {
                    self.cancel_task(eng, t.id(), "its images are made anew", now)
                        .await?;
                    return Ok(None);
                }
                self.perf_let_go(eng, rec, on, now).await?;
                return Ok(None);
            }
            Step::Todo => {
                let last = rec
                    .tasks
                    .values()
                    .filter(|t| t.spec.kind == TaskKind::PerfRun && t.state == TaskState::Done)
                    .max_by_key(|t| number(t.id()));
                // Its images were gone, or not from one builder: get them
                // again before the next try.
                if let Some(t) = last.filter(|t| {
                    t.result.as_ref().is_some_and(super::flow::images_gone)
                        && !rec.tasks.values().any(|o| {
                            matches!(o.spec.kind, TaskKind::Build | TaskKind::FetchArtifact)
                                && number(o.id()) > number(t.id())
                        })
                }) {
                    for k in keys {
                        let mut gone = t.clone();
                        gone.spec.key = Some(k.clone());
                        self.forget_artifact(eng, &gone, on).await?;
                    }
                    return Ok(None);
                }
                let mut t = self.perf_run(eng, rec, on, (&spec.base, &keys[0]), &keys[1], now);
                t.spec.env.remove(ENV_PERF_SIDE);
                self.add_task(eng, t).await?;
                if let Some(l) = eng.jobs.get_mut(id).and_then(|j| j.legs.get_mut(LEG)) {
                    l.state = LegState::Testing;
                }
                self.save_l(eng, id, LEG).await?;
                return Ok(None);
            }
            Step::Failed(why) | Step::GaveUp(why) => {
                return Ok(Some((
                    Verdict::InfraError,
                    format!("the measurement: {why}"),
                )))
            }
            Step::Done(t) => t,
        };
        let Some(samples) = done.result.and_then(|r| r.perf) else {
            let note = "the measurement sent no samples".to_string();
            return Ok(Some((Verdict::InfraError, note)));
        };
        let rows = fleet_perf::judge(&samples.boots, set.limit);
        let verdict = fleet_perf::overall(&rows);
        let dropped = samples.boots.iter().filter(|b| b.dropped.is_some()).count();
        let report = PerfReport {
            base: spec.base.clone(),
            commit: rec.job.spec.sha.clone(),
            command: spec.command.clone(),
            base_cmdline: spec.base_cmdline.clone(),
            commit_cmdline: spec.commit_cmdline.clone(),
            machine: on.clone(),
            built_on: samples.built_on,
            limit: set.limit,
            verdict,
            rows,
            dropped: dropped as u32,
            boots: samples.boots,
            stopped: samples.stopped,
            placement: None,
        };
        // The same images on both sides: nothing moved, so there is nothing
        // to place differently.
        if verdict == PerfVerdict::Fail && set.placement_control && keys[0] != keys[1] {
            leg.slower = Some(Slower {
                report,
                base: keys[0].clone(),
                commit: keys[1].clone(),
            });
            return Ok(None);
        }
        Ok(Some(end(leg, report)))
    }

    /// The measuring task for the commit against `a`.
    fn perf_run(
        &self,
        eng: &mut Engine,
        rec: &JobRec,
        on: &MachineId,
        (sha, a): (&Sha, &BuildKey),
        b: &BuildKey,
        now: Ts,
    ) -> TaskRow {
        let set = &self.config().perf;
        let td = &self.config().tasks;
        let commit = &rec.job.spec.sha;
        let mut t = self.perf_task(eng, rec.id(), TaskKind::PerfRun, CONTROL, commit, now);
        t.spec.key = Some(b.clone());
        t.spec.timeout_s = set.max_s;
        t.spec.perf = Some(PerfTask {
            a: PerfSide {
                sha: sha.clone(),
                key: a.clone(),
            },
            b: PerfSide {
                sha: commit.clone(),
                key: b.clone(),
            },
            spec: rec.job.spec.perf.clone().expect("checked at creation"),
            limit: set.limit,
        });
        let r = &mut t.spec.requirements;
        r.pin = Some(on.clone());
        r.accel = vec![Accel::Kvm];
        r.guests = 1;
        r.cpus = td.shard_cpus;
        r.mem_mb = td.shard_mem_mb;
        r.disk_mb = 2 * td.shard_disk_mb;
        r.exclusive = Exclusive::Quiet;
        r.image_policy = ImagePolicy::NoImages;
        r.needs_cargo = false;
        t
    }

    /// True when the settings let this machine build for `arch`.
    fn may_build(&self, v: &MachineView, arch: Arch) -> bool {
        let cfg = self.config();
        v.tags.contains(&builder_tag(arch))
            && cfg
                .machine(&v.id)
                .is_some_and(|m| m.policy.max_parallel_builds > 0)
    }

    /// Something was slower: takes the placement control one step further.
    /// Whatever goes wrong with it, the first verdict stands and says so.
    async fn perf_control(
        &self,
        eng: &mut Engine,
        rec: &JobRec,
        leg: &mut PerfLeg,
        base: &BuildKey,
        first: Slower,
        now: Ts,
    ) -> Result<Option<(Verdict, String)>> {
        let arch = rec.legs[LEG].arch;
        let mut report = first.report;
        let on = report.machine.clone();
        let from = report.built_on.clone();
        // The same words again when the base, the commit or the builder is
        // the same: then so are the images.
        let salt = format!("{from}, placed like {}", first.commit);
        let key = fleet_perf::salted(base, &salt);
        // What has to stay on the machine: the base's kernel is read when the
        // control is built there.
        let there = eng.has_artifact(&on, &key, arch, None);
        let keep = if there || from != on {
            &key
        } else {
            &first.base
        };
        leg.keys = vec![keep.clone(), first.commit.clone()];
        let without = |leg: &mut PerfLeg, mut r: PerfReport, why: String| {
            r.placement = Some(format!("no placement control: {why}"));
            Ok(Some(end(leg, r)))
        };

        match step(rec, TaskKind::PerfRun, Some(CONTROL)) {
            Step::Open | Step::Todo => {}
            Step::Failed(why) | Step::GaveUp(why) => return without(leg, report, why),
            Step::Done(t) => {
                let Some(samples) = t.result.and_then(|r| r.perf) else {
                    return without(leg, report, "its run sent no samples".into());
                };
                let slower = |r: &[fleet_proto::PerfRow]| {
                    let bad = r.iter().filter(|r| r.verdict == PerfVerdict::Fail);
                    bad.count()
                };
                let was = slower(&report.rows);
                let rows = fleet_perf::judge(&samples.boots, report.limit);
                fleet_perf::with_placement(&mut report.rows, &rows);
                report.verdict = fleet_perf::overall(&report.rows);
                report.placement = Some(format!(
                    "{} of {was} slower only because the code lies elsewhere",
                    was - slower(&report.rows)
                ));
                return Ok(Some(end(leg, report)));
            }
        }
        // What runs ends by itself: with its machine its lease runs out.
        let open: Vec<&TaskRow> = rec.tasks.values().filter(|t| t.is_open()).collect();
        if open.iter().any(|t| t.is_active()) {
            leg.away = None;
            return Ok(None);
        }

        // All of it is tied to two machines, and one of them may not come
        // back.
        let states = self.machine_states().await;
        // Or it is no builder any more.
        let retired = states
            .iter()
            .any(|(v, _)| v.id == from && !self.may_build(v, arch));
        let no_builder = format!("{from}, which built both, builds no more");
        if retired && open.iter().any(|t| t.spec.kind == TaskKind::Build) {
            for t in &open {
                self.cancel_task(eng, t.id(), &no_builder, now).await?;
            }
            return without(leg, report, no_builder);
        }
        let online = |m: &MachineId| {
            states
                .iter()
                .any(|(v, connected)| &v.id == m && *connected && v.state == MachineState::Online)
        };
        let measures = states.iter().any(|(v, connected)| {
            let spec = rec.job.spec.perf.as_ref().expect("checked at creation");
            v.id == on && can_measure(v, *connected, arch, spec.capability())
        });
        let builds = open.iter().any(|t| t.spec.kind == TaskKind::Build);
        let away = if !measures {
            Some(&on)
        } else if builds && !online(&from) {
            Some(&from)
        } else {
            None
        };
        if let Some(m) = away {
            let min = CONTROL_AWAY_S / 60;
            if now - *leg.away.get_or_insert(now) < CONTROL_AWAY_S {
                leg.waits = Some(format!(
                    "{m} is away: after {min} min the result stands without a placement control"
                ));
                return Ok(None);
            }
            for t in &open {
                self.cancel_task(eng, t.id(), &format!("{m} is away"), now)
                    .await?;
            }
            return without(leg, report, format!("{m} was away for {min} min"));
        }
        leg.away = None;

        // Images that a task did not find where they should be: forgotten,
        // so that they come again.
        for (kind, keys, at) in [
            (TaskKind::PerfRun, [&key, &first.commit], &on),
            (TaskKind::Build, [&first.base, &first.commit], &from),
        ] {
            let last = of_side(rec, kind, CONTROL).max_by_key(|t| number(t.id()));
            let Some(t) = last.filter(|t| {
                let newer = rec.tasks.values().any(|o| {
                    matches!(o.spec.kind, TaskKind::Build | TaskKind::FetchArtifact)
                        && number(o.id()) > number(t.id())
                });
                !newer && t.result.as_ref().is_some_and(super::flow::images_gone)
            }) else {
                continue;
            };
            let mut any = false;
            for k in keys {
                if eng.has_artifact(at, k, arch, None) {
                    any = true;
                    let mut gone = t.clone();
                    gone.spec.key = Some(k.clone());
                    self.forget_artifact(eng, &gone, at).await?;
                }
            }
            if any {
                return Ok(None);
            }
        }

        // The images on the machine, the control made by the builder of the
        // others. These may have gone since they were measured.
        let receives = self
            .config()
            .machine(&on)
            .is_some_and(|m| m.policy.receives_images);
        let shas = [report.base.clone(), rec.job.spec.sha.clone()];
        let not_online = format!("{from}, which built both, is not online");
        let get = if !eng.has_artifact(&on, &first.commit, arch, None) {
            let stored = receives
                && self
                    .perf_stored(&first.commit, &first.commit, arch)
                    .await?
                    .0;
            if !stored && retired {
                return without(leg, report, no_builder);
            }
            if !stored && !online(&from) {
                return without(leg, report, not_online);
            }
            Some(Image {
                kind: match stored {
                    true => TaskKind::FetchArtifact,
                    false => TaskKind::Build,
                },
                side: "commit",
                sha: &shas[1],
                key: &first.commit,
                upload: receives,
                env: vec![],
            })
        } else if !there {
            let stored = receives && self.perf_stored(&key, &key, arch).await?.0;
            let places = states.iter().any(|(v, _)| {
                let can = |i: &fleet_proto::MachineInfo| {
                    i.capabilities.iter().any(|c| c == PLACE_CAPABILITY)
                };
                v.id == from && v.info.as_ref().is_some_and(can)
            });
            if !stored && retired {
                return without(leg, report, no_builder);
            }
            if !(stored || online(&from) && places) {
                let why = format!("{not_online} or has no placement_script in its worker.toml");
                return without(leg, report, why);
            }
            // It reads the addresses from both.
            let gone = [
                ("base", &shas[0], &first.base),
                ("commit", &shas[1], &first.commit),
            ]
            .into_iter()
            .find(|(_, _, k)| !stored && !eng.has_artifact(&from, k, arch, None));
            Some(match gone {
                Some((side, sha, key)) => Image {
                    kind: TaskKind::Build,
                    side,
                    sha,
                    key,
                    upload: false,
                    env: vec![],
                },
                None if stored => Image {
                    kind: TaskKind::FetchArtifact,
                    side: CONTROL,
                    sha: &shas[0],
                    key: &key,
                    upload: false,
                    env: vec![(ENV_KEY_SALT, salt)],
                },
                None => Image {
                    kind: TaskKind::Build,
                    side: CONTROL,
                    sha: &shas[0],
                    key: &key,
                    upload: receives,
                    env: vec![
                        (ENV_KEY_SALT, salt),
                        (
                            ENV_PLACE_LIKE,
                            format!("{} {} {}", shas[1], first.commit, first.base),
                        ),
                    ],
                },
            })
        } else {
            None
        };
        if let Some(image) = get {
            let at = match image.kind {
                TaskKind::Build => &from,
                _ => &on,
            };
            return match self
                .perf_image(eng, rec, leg, image, (at, &on), now)
                .await?
            {
                Some(why) => without(leg, report, why),
                None => Ok(None),
            };
        }
        if open.iter().any(|t| t.spec.kind == TaskKind::PerfRun) {
            self.perf_let_go(eng, rec, &on, now).await?;
            return Ok(None);
        }
        let t = self.perf_run(eng, rec, &on, (&shas[0], &key), &first.commit, now);
        self.add_task(eng, t).await?;
        Ok(None)
    }

    /// Has an image set for the placement control made or sent at `at`; `on`
    /// is the machine that measures. The reason when it cannot be had.
    async fn perf_image(
        &self,
        eng: &mut Engine,
        rec: &JobRec,
        leg: &mut PerfLeg,
        i: Image<'_>,
        (at, on): (&MachineId, &MachineId),
        now: Ts,
    ) -> Result<Option<String>> {
        match step(rec, i.kind, Some(i.side)) {
            Step::Open => return Ok(None),
            Step::Failed(why) | Step::GaveUp(why) => return Ok(Some(why)),
            // It was good, and the images are gone again.
            Step::Todo | Step::Done(_) => {}
        }
        // Nothing can be made or sent where another one measures.
        if at == on {
            if let Some(first) = before_on(eng, rec.id(), on) {
                leg.waits = Some(format!("{first} measures on {on} first"));
                return Ok(None);
            }
        }
        // Those for the first comparison do not count.
        let compared = rec
            .tasks
            .values()
            .filter(|t| t.spec.kind == TaskKind::PerfRun)
            .filter(|t| !t.spec.env.contains_key(ENV_PERF_SIDE))
            .map(|t| number(t.id()))
            .max();
        let tried = of_side(rec, i.kind, i.side).filter(|t| Some(number(t.id())) > compared);
        if tried.count() >= TRIES {
            return Ok(Some(format!("its images do not stay on {at}")));
        }
        let mut t = self.perf_task(eng, rec.id(), i.kind, i.side, i.sha, now);
        t.spec.key = Some(i.key.clone());
        t.spec.requirements.pin = Some(at.clone());
        t.spec.upload = i.upload && i.kind == TaskKind::Build;
        if let Some(x) = &leg.builder {
            t.spec.env.insert(ENV_KEY_SALT.into(), x.to_string());
        }
        for (k, v) in i.env {
            t.spec.env.insert(k.into(), v);
        }
        self.add_task(eng, t).await?;
        Ok(None)
    }

    /// A machine that is emptied for a speed test and does not get empty is
    /// given back to the others for a while.
    async fn perf_let_go(
        &self,
        eng: &mut Engine,
        rec: &JobRec,
        on: &MachineId,
        now: Ts,
    ) -> Result<()> {
        let Some(t) = waiting_run(rec) else {
            return Ok(());
        };
        let Some(since) = eng.measure_waits(on, now) else {
            return Ok(());
        };
        let refused = t.meta.refused.iter().any(|(m, u)| m == on && *u > now);
        // Time counts from when the last thing began there: what went first
        // by right does not take from it, nor does another speed test.
        let runs: Vec<&TaskRow> = eng
            .all_tasks()
            .filter(|t| t.is_active() && t.machine.as_ref() == Some(on))
            .collect();
        let began = runs.iter().filter_map(|t| t.started).max();
        // Nor does the time for which it was given back.
        let back = t.meta.refused.iter().filter(|(m, _)| m == on);
        let back = back.map(|(_, u)| *u).max();
        let since = [Some(since), Some(t.created), began, back];
        let since = since.into_iter().flatten().max().unwrap_or(now);
        let measures = runs.iter().any(|t| t.spec.kind == TaskKind::PerfRun);
        if refused || measures || now - since < self.config().perf.drain_max_s {
            return Ok(());
        }
        let id: TaskId = t.id().clone();
        if let Some(t) = eng.task_mut(&id) {
            t.meta.refused.push((on.clone(), now + LEAVE_S));
        }
        self.save_t(eng, &id).await?;
        self.emit_full(
            "perf.let-go",
            Some(on),
            Some(rec.id()),
            Some(&id),
            "scheduler",
            json!({"held_s": self.config().perf.drain_max_s, "again_in_s": LEAVE_S}),
        )
        .await?;
        Ok(())
    }

    fn perf_task(
        &self,
        eng: &mut Engine,
        id: &JobId,
        kind: TaskKind,
        side: &str,
        sha: &Sha,
        now: Ts,
    ) -> TaskRow {
        let job = eng.jobs.get_mut(id).expect("the caller has it");
        let mut t = self.new_task(job, kind, LEG, now);
        t.spec.sha = sha.clone();
        t.spec.key = None;
        t.spec.env.remove("FLEET_MAIN");
        t.spec.env.insert(ENV_PERF_SIDE.into(), side.into());
        if kind == TaskKind::Plan {
            t.spec.env.insert(ENV_KEY_ONLY.into(), "1".into());
        }
        t
    }

    /// Whether the store has both, from one builder; and each by itself.
    async fn perf_stored(
        &self,
        a: &BuildKey,
        b: &BuildKey,
        arch: Arch,
    ) -> Result<(bool, [bool; 2])> {
        let mut by = Vec::new();
        for k in [a, b] {
            let all = self
                .db
                .artifacts(Some(k.as_str()), Some(arch.as_str()))
                .await?;
            by.push(all.into_iter().find_map(|x| {
                let ok = &x.view.key == k && x.view.board.is_none() && x.view.gc_state != "evicted";
                x.record.filter(|_| ok).map(|r| r.built_on)
            }));
        }
        let has = [by[0].is_some(), by[1].is_some()];
        Ok((has[0] && by[0] == by[1], has))
    }

    /// The last speed test of each architecture for these lanes.
    pub(crate) async fn perf_notes(
        &self,
        lanes: &[String],
    ) -> Result<BTreeMap<String, Vec<PerfNote>>> {
        let mut out: BTreeMap<String, Vec<PerfNote>> = BTreeMap::new();
        if lanes.is_empty() {
            return Ok(out);
        }
        for (job, meta) in self.db.perf_jobs().await? {
            let Some(lane) = meta.lane.filter(|l| lanes.contains(l)) else {
                continue;
            };
            let notes = out.entry(lane).or_default();
            let arch = job.spec.effective_arches()[0];
            if notes.iter().any(|n| n.arch == arch) {
                continue;
            }
            let verdict = match job.verdict {
                Some(Verdict::Pass) => Some(PerfVerdict::Pass),
                Some(Verdict::Fail) => Some(PerfVerdict::Fail),
                Some(Verdict::Inconclusive) => Some(PerfVerdict::Inconclusive),
                _ => None,
            };
            let text = match (&job.verdict, job.note) {
                (None, _) => "not finished".to_string(),
                (_, Some(n)) => n.trim_start_matches("perf: ").to_string(),
                (Some(v), None) => super::types::wire_name(v),
            };
            notes.push(PerfNote {
                job: job.id,
                commit: job.spec.sha,
                arch,
                verdict,
                text,
            });
        }
        Ok(out)
    }
}
