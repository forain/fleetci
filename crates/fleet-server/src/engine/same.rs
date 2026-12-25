//! Same images, same test: no need to run it again.
//!
//! Two commits with the same build key have the same images. That says
//! nothing about the tests: the key leaves out what no build reads, and the
//! tests are kept there. So the files of the test have to be the same too
//! ([`TestFiles`]): for a command in the guest those in
//! `tasks.guest_test_paths`, for any other the whole tree.
//!
//! When a lane run is planned, each such command that passed before is taken over,
//! with where it ran, and one that runs right now in another job is waited
//! for. Commands that failed are run. The merge queue is stricter: it takes
//! over a whole leg, and only from a leg that had the same plan, was judged
//! by the same rules ([`rules`]) and passed without a failure; else only
//! single results of earlier batches of the very same tip.
//!
//! Not for jobs whose point is to run again: `--fresh`, `--keep-output`, a retry, a
//! comparison, and what the queue runs on its base.

use super::base::{class_of, rows};
use super::types::{JobMeta, JobRec, Leg, LegState, TaskRow};
use super::Engine;
use crate::config::ServerConfig;
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    CommandResult, CommandStatus, JobId, PlannedCommand, PriorityClass, Sha, TakenOver, TaskId,
    TaskKind, TaskOutcome, TaskResult, TaskState, Ts, Verdict,
};
use fleet_sched::ledger::expected_boots;
use serde_json::json;
use std::collections::BTreeMap;

/// Results older than this are not taken over.
const KEEP_S: i64 = 7 * 24 * 3600;
/// Raised when a change of the server makes older verdicts incomparable.
/// 2: results before it may have been taken over although the test differed.
const RULES_VERSION: u32 = 2;
/// Commits whose [`TestFiles`] are kept in memory.
const KNOWN_COMMITS: usize = 500;

/// What the tests of a commit consist of beside the images, as git ids.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TestFiles {
    tree: String,
    /// Those of `tasks.guest_test_paths`. `None`: not configured, or one of
    /// the paths is not in this commit.
    guest: Option<String>,
}

impl TestFiles {
    /// The id of all the command can read. Only a program by its path in the
    /// guest is known to read nothing of the tree; what is not surely that
    /// (`host:` scripts, a VM of its own, cargo) can read all of it.
    fn of(&self, c: &PlannedCommand) -> &str {
        let in_guest = c.name.starts_with('/') && !c.self_boots && !c.needs_cargo;
        self.guest
            .as_deref()
            .filter(|_| in_guest)
            .unwrap_or(&self.tree)
    }
}

/// The command is the same test in both commits. Not known is no.
pub(super) fn same_test(
    a: &Option<TestFiles>,
    b: &Option<TestFiles>,
    command: &PlannedCommand,
) -> bool {
    matches!((a, b), (Some(a), Some(b)) if a.of(command) == b.of(command))
}

/// What a verdict was judged by, beside the plan: a checksum.
pub(crate) fn rules(cfg: &ServerConfig) -> String {
    use sha2::Digest;
    let t = &cfg.tasks;
    let text = serde_json::to_string(&(
        RULES_VERSION,
        &t.exclusive_commands,
        &t.accepted_skips,
        &t.guest_test_paths,
        &cfg.skip,
        cfg.admission.flaky_max_reruns,
    ))
    .unwrap_or_default();
    hex::encode(sha2::Sha256::digest(text))[..16].to_string()
}

fn may_share(rec: &JobRec) -> bool {
    let m: &JobMeta = &rec.meta;
    !(rec.job.spec.fresh
        || rec.job.spec.keep_output
        || m.retry_of.is_some()
        || m.compare_of.is_some()
        || m.base_of.is_some())
}

/// Tests of `b` say the same as tests of `a` would.
fn alike(a: &JobRec, b: &JobRec) -> bool {
    a.job.id != b.job.id
        && a.meta.rules == b.meta.rules
        && a.job.spec.cmdline == b.job.spec.cmdline
        && a.job.spec.env == b.job.spec.env
}

fn same_plan(a: &[PlannedCommand], b: &[PlannedCommand]) -> bool {
    let key = |c: &PlannedCommand| {
        (
            c.name.clone(),
            c.repeat,
            c.not_applicable.is_some(),
            c.no_retry,
        )
    };
    let (mut a, mut b): (Vec<_>, Vec<_>) =
        (a.iter().map(key).collect(), b.iter().map(key).collect());
    a.sort();
    b.sort();
    a == b
}

/// Another job with the trusted results of its legs of one key.
struct Old {
    rec: JobRec,
    files: Option<TestFiles>,
    legs: Vec<(String, BTreeMap<String, Vec<CommandResult>>)>,
}

impl Old {
    fn new(rec: JobRec, files: Option<TestFiles>, leg: &Leg) -> Self {
        let same = rec
            .legs
            .values()
            .filter(|l| l.key == leg.key && l.arch == leg.arch);
        let legs = same
            .map(|l| {
                let mut by: BTreeMap<String, Vec<CommandResult>> = BTreeMap::new();
                for r in rows(&rec, l) {
                    by.entry(r.name.clone()).or_default().push(r);
                }
                (l.leg.clone(), by)
            })
            .collect();
        Self { rec, files, legs }
    }
}

/// The job a task was made for.
pub(super) fn job_of(task: &TaskId) -> JobId {
    let id = task.as_str();
    JobId::new(id.rsplit_once(".t").map_or(id, |(job, _)| job))
}

/// A command waited for in another job, or its result there.
enum Found {
    Passed(TaskId, CommandResult),
    Runs(JobId),
}

impl Core {
    /// `None` when the commit is not in the git dir, or there is none.
    pub(super) async fn test_files(&self, sha: &Sha) -> Option<TestFiles> {
        if let Some(f) = self.test_files.lock().expect("not poisoned").get(sha) {
            return Some(f.clone());
        }
        let git = self.git().ok()?;
        let (commit, paths) = (sha.clone(), self.cfg.tasks.guest_test_paths.clone());
        let found = tokio::task::spawn_blocking(move || -> Result<Option<TestFiles>> {
            let Some(tree) = git.content_id(&commit, "")? else {
                return Ok(None);
            };
            let mut ids = Vec::new();
            for p in &paths {
                ids.push(git.content_id(&commit, p)?);
            }
            let ids: Option<Vec<String>> = ids.into_iter().collect();
            let guest = ids.filter(|i| !i.is_empty()).map(|i| i.join(" "));
            Ok(Some(TestFiles { tree, guest }))
        })
        .await;
        let files = match found {
            Ok(Ok(f)) => f?,
            Ok(Err(e)) => {
                tracing::warn!("the test files of {}: {e:#}", sha.short());
                return None;
            }
            Err(_) => return None,
        };
        let mut known = self.test_files.lock().expect("not poisoned");
        if known.len() >= KNOWN_COMMITS {
            known.clear();
        }
        known.insert(sha.clone(), files.clone());
        Some(files)
    }

    /// Jobs with a leg of this key, newest first; open ones as they are now.
    async fn jobs_of_key(&self, eng: &Engine, leg: &Leg, now: Ts) -> Result<Vec<JobRec>> {
        let Some(key) = &leg.key else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for id in self.db.jobs_with_key(key, now - KEEP_S).await? {
            match eng.jobs.get(&id) {
                Some(r) => out.push(r.clone()),
                None => out.extend(self.db.load_job(&id).await?),
            }
        }
        Ok(out)
    }

    /// A leg of an earlier job that stands for this one of a queue batch.
    async fn same_leg(
        &self,
        eng: &Engine,
        rec: &JobRec,
        leg: &Leg,
        now: Ts,
    ) -> Result<Option<(JobId, String)>> {
        let files = self.test_files(&rec.job.spec.sha).await;
        for old in self.jobs_of_key(eng, leg, now).await? {
            let theirs = self.test_files(&old.job.spec.sha).await;
            let same = |c: &PlannedCommand| same_test(&files, &theirs, c);
            if !leg.planned.iter().all(same) {
                continue;
            }
            if !alike(rec, &old) || !old.meta.only.is_empty() || old.job.spec.machine.is_some() {
                continue;
            }
            let good = |l: &&Leg| {
                l.key == leg.key
                    && l.arch == leg.arch
                    && l.verdict == Some(Verdict::Pass)
                    && l.failed.is_empty()
                    && l.same_as.is_none()
                    && same_plan(&l.planned, &leg.planned)
            };
            if let Some(l) = old.legs.values().find(good) {
                return Ok(Some((old.job.id.clone(), l.leg.clone())));
            }
        }
        Ok(None)
    }

    fn look_for(
        rec: &JobRec,
        files: &Option<TestFiles>,
        command: &PlannedCommand,
        old: &Old,
    ) -> Option<Found> {
        if !alike(rec, &old.rec) || !same_test(files, &old.files, command) {
            return None;
        }
        let only = rec.job.spec.machine.as_ref();
        for (leg, results) in &old.legs {
            let here = |m: &fleet_proto::MachineId| only.is_none_or(|o| o == m);
            let shard = |t: &&TaskRow| {
                t.spec.kind == TaskKind::TestShard
                    && &t.meta.leg == leg
                    && t.meta.taken_from.is_none()
                    && t.spec.commands.iter().any(|c| c == command)
            };
            let mine = results.get(&command.name).map_or(&[][..], Vec::as_slice);
            // One that failed and then passed is run again: once more says
            // more about it than the same tries counted twice.
            let clean = mine
                .iter()
                .all(|r| r.status == CommandStatus::Ok && r.prior_failures == 0 && !r.unproven());
            if let (true, Some(r)) = (clean, mine.iter().find(|r| here(&r.ran_host))) {
                // Where it ran, not where it was taken over before.
                let row = old.rec.tasks.get(&r.task);
                // In company it does not say what it would do alone.
                let as_here = |t: &TaskRow| t.spec.commands.iter().any(|c| c == command);
                if super::alone::runs_alone(command) && !row.is_some_and(as_here) {
                    continue;
                }
                let ran = row.and_then(|t| t.meta.taken_from.clone());
                return Some(Found::Passed(ran.unwrap_or(r.task.clone()), r.clone()));
            }
            let first_try = mine.is_empty();
            let queue = class_of(&old.rec) == PriorityClass::Queue;
            let runs = old.rec.tasks.values().filter(shard).any(|t| {
                (t.is_active() || (queue && t.is_open()))
                    && t.machine.as_ref().is_none_or(here)
                    && (only.is_none() || t.machine.is_some())
            });
            if first_try && runs {
                return Some(Found::Runs(old.rec.job.id.clone()));
            }
        }
        None
    }

    /// Takes over what is known about the planned commands of a leg. Returns
    /// those that are left to run; `None` when the leg has ended with it.
    pub(super) async fn share_results(
        &self,
        eng: &mut Engine,
        job: &JobId,
        leg_name: &str,
        planned: Vec<PlannedCommand>,
        now: Ts,
    ) -> Result<Option<Vec<PlannedCommand>>> {
        let on = self.cfg.lanes.share_results;
        let Some(rec) = eng.jobs.get(job).filter(|r| on && may_share(r)).cloned() else {
            return Ok(Some(planned));
        };
        let leg = rec.legs[leg_name].clone();
        let queue = class_of(&rec) == PriorityClass::Queue;
        if queue {
            if let Some((old, old_leg)) = self.same_leg(eng, &rec, &leg, now).await? {
                self.take_leg(eng, job, leg_name, (old, old_leg), now)
                    .await?;
                return Ok(None);
            }
        }
        let files = self.test_files(&rec.job.spec.sha).await;
        let mut others: Vec<Old> = Vec::new();
        for o in self.jobs_of_key(eng, &leg, now).await? {
            // A batch whose leg did not end whole (a machine lost, a command
            // skipped everywhere) is tested again as a whole, but what has
            // its result from an earlier batch of the very same tip keeps it.
            if queue && (class_of(&o) != PriorityClass::Queue || o.job.spec.sha != rec.job.spec.sha)
            {
                continue;
            }
            let theirs = self.test_files(&o.job.spec.sha).await;
            others.push(Old::new(o, theirs, &leg));
        }
        let mut left = Vec::new();
        let mut passed: BTreeMap<TaskId, Vec<CommandResult>> = BTreeMap::new();
        let mut waits: BTreeMap<String, JobId> = BTreeMap::new();
        for c in planned {
            let found = others
                .iter()
                .find_map(|o| Self::look_for(&rec, &files, &c, o));
            match found {
                Some(Found::Passed(t, r)) => passed.entry(t).or_default().push(r),
                Some(Found::Runs(j)) => {
                    waits.insert(c.name.clone(), j);
                }
                None => left.push(c),
            }
        }
        if !passed.is_empty() || !waits.is_empty() {
            let n: usize = passed.values().map(Vec::len).sum();
            self.emit_full(
                "job.shared",
                None,
                Some(job),
                None,
                "scheduler",
                json!({"leg": leg_name, "taken_over": n, "waits": waits, "runs": left.len()}),
            )
            .await?;
        }
        if let Some(l) = eng.jobs.get_mut(job).and_then(|j| j.legs.get_mut(leg_name)) {
            l.awaits = waits;
        }
        self.save_l(eng, job, leg_name).await?;
        for (from, results) in passed {
            self.take_over(eng, job, leg_name, from, results, now)
                .await?;
        }
        Ok(Some(left))
    }

    /// A leg of a queue batch that an earlier job already passed whole.
    async fn take_leg(
        &self,
        eng: &mut Engine,
        job: &JobId,
        leg_name: &str,
        (old, old_leg): (JobId, String),
        now: Ts,
    ) -> Result<()> {
        let from = self.job_rec_in(eng, &old).await?;
        if let (Some(l), Some(from)) = (
            eng.jobs.get_mut(job).and_then(|j| j.legs.get_mut(leg_name)),
            from.as_ref().and_then(|r| r.legs.get(&old_leg)),
        ) {
            l.same_as = Some((old.clone(), old_leg));
            l.summary = from.summary;
            l.summary.taken_over = from.summary.passed();
            l.skipped = from.skipped.clone();
        }
        let note = format!("same images and the same tests as in {old}, which passed");
        self.finish_leg(eng, job, leg_name, Verdict::Pass, Some(note), now)
            .await
    }

    async fn job_rec_in(&self, eng: &Engine, id: &JobId) -> Result<Option<JobRec>> {
        match eng.jobs.get(id) {
            Some(r) => Ok(Some(r.clone())),
            None => self.db.load_job(id).await,
        }
    }

    /// What a leg took over instead of running it, by the job that ran it.
    pub(super) fn taken_over(rec: &JobRec, leg: &Leg) -> Vec<TakenOver> {
        let mut by: BTreeMap<JobId, Vec<String>> = BTreeMap::new();
        if let Some((job, _)) = &leg.same_as {
            let ran = |c: &&PlannedCommand| {
                c.not_applicable.is_none() && !leg.skipped.contains_key(&c.name)
            };
            let names = leg.planned.iter().filter(ran).map(|c| c.name.clone());
            by.insert(job.clone(), names.collect());
        }
        for t in rec.tasks.values().filter(|t| t.meta.leg == leg.leg) {
            let (Some(from), Some(r)) = (&t.meta.taken_from, &t.result) else {
                continue;
            };
            let names = r.commands.iter().map(|c| c.name.clone());
            by.entry(job_of(from)).or_default().extend(names);
        }
        by.into_iter()
            .map(|(from, commands)| TakenOver { from, commands })
            .collect()
    }

    /// Puts results of another job's task into a leg, as a task that has
    /// ended and used no machine.
    async fn take_over(
        &self,
        eng: &mut Engine,
        job: &JobId,
        leg: &str,
        from: TaskId,
        mut results: Vec<CommandResult>,
        now: Ts,
    ) -> Result<()> {
        let Some(rec) = eng.jobs.get_mut(job) else {
            return Ok(());
        };
        let mut t = self.new_task(rec, TaskKind::TestShard, leg, now);
        let planned = &rec.legs[leg].planned;
        t.spec.commands = planned
            .iter()
            .filter(|c| results.iter().any(|r| r.name == c.name))
            .cloned()
            .collect();
        results.iter_mut().for_each(|r| r.task = t.spec.id.clone());
        let machine = results[0].ran_host.clone();
        t.state = TaskState::Done;
        t.finished = Some(now);
        t.meta.taken_from = Some(from);
        t.result = Some(TaskResult {
            task: t.spec.id.clone(),
            machine: machine.clone(),
            outcome: TaskOutcome::Completed,
            rc: Some(0),
            started: now,
            finished: now,
            commands: results.clone(),
            final_lines_seen: true,
            boots_seen: expected_boots(&t.spec.commands),
            planned: vec![],
            key: None,
            key_inputs: vec![],
            artifact: None,
            how: None,
            copy_failed: None,
            failed_checks: vec![],
            perf: None,
        });
        if let (Some(r), Some(from)) = (&mut t.result, &t.meta.taken_from) {
            r.how = Some(format!("not run here: taken over from {from}"));
        }
        t.machine = Some(machine);
        let row = t.clone();
        self.add_task(eng, t).await?;
        for r in &results {
            self.store_command(&row, r).await?;
        }
        Ok(())
    }

    /// Looks after commands waited for in other jobs: takes over what has
    /// passed there, and runs what will not come.
    pub(super) async fn serve_waiting(&self, eng: &mut Engine, now: Ts) -> Result<()> {
        let waiting: Vec<(JobId, String)> = eng
            .jobs
            .values()
            .flat_map(|j| j.legs.values().map(move |l| (j, l)))
            .filter(|(_, l)| l.state == LegState::Testing && !l.awaits.is_empty())
            .map(|(j, l)| (j.job.id.clone(), l.leg.clone()))
            .collect();
        for (job, leg_name) in waiting {
            let Some(rec) = eng.jobs.get(&job).cloned() else {
                continue;
            };
            let leg = &rec.legs[&leg_name];
            let files = self.test_files(&rec.job.spec.sha).await;
            let mut awaits = leg.awaits.clone();
            let mut passed: BTreeMap<TaskId, Vec<CommandResult>> = BTreeMap::new();
            let mut left = Vec::new();
            for (name, from) in &leg.awaits {
                let Some(c) = leg.planned.iter().find(|c| &c.name == name) else {
                    continue;
                };
                let old = match self.job_rec_in(eng, from).await? {
                    Some(o) => {
                        let theirs = self.test_files(&o.job.spec.sha).await;
                        Some(Old::new(o, theirs, leg))
                    }
                    None => None,
                };
                match old.and_then(|o| Self::look_for(&rec, &files, c, &o)) {
                    Some(Found::Runs(_)) => continue,
                    Some(Found::Passed(t, r)) => passed.entry(t).or_default().push(r),
                    None => left.push(c.clone()),
                }
                awaits.remove(name);
            }
            if awaits.len() == leg.awaits.len() {
                continue;
            }
            if let Some(l) = eng
                .jobs
                .get_mut(&job)
                .and_then(|j| j.legs.get_mut(&leg_name))
            {
                l.awaits = awaits;
            }
            self.save_l(eng, &job, &leg_name).await?;
            for (from, results) in passed {
                self.take_over(eng, &job, &leg_name, from, results, now)
                    .await?;
            }
            if !left.is_empty() {
                self.make_shards(
                    eng,
                    &job,
                    &leg_name,
                    left,
                    (vec![], vec![]),
                    None,
                    false,
                    now,
                )
                .await?;
            }
            self.eval_leg(eng, &job, &leg_name, now).await?;
        }
        Ok(())
    }
}
