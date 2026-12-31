//! Every test of main has an age: a scheduled run of the suites that no
//! merge queue batch runs.
//!
//! A plan task asks the harness at main for all its suites. Those with a
//! command that a batch does not run are run here, one job for each suite
//! and architecture, because the harness sets the boot up by suite. The
//! longest untested goes first. Until a suite is overdue (twice
//! `every_hours`) it only gets a machine nobody else wants, and gives it
//! back at once; an overdue one runs beside other work, one at a time, on
//! the machine with the least to do.
//!
//! A failure counts against main only when the machine cannot be the cause:
//! the suite has passed there before, or it fails on two machines. Nothing
//! here touches the queue or gives a strike.

use super::types::{JobMeta, JobRec, LegState};
use super::{tester_tag, Engine};
use crate::hub::Core;
use anyhow::{anyhow, Result};
use fleet_proto::{
    Arch, JobId, JobKind, JobSpec, MachineId, MachineState, MachineView, MainTestView,
    PlannedCommand, Sha, TaskState, Ts, Verdict, ENV_LIST_SUITES,
};
use fleet_web::{Alert, AlertLevel};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// The requester recorded for these jobs.
pub const ACTOR: &str = "main-tests";
const KV: &str = "main_tests";
/// Overdue after so many times `every_hours`.
const LATE: i64 = 2;
const DAY_S: i64 = 86_400;
/// Below everything else of its class.
const IDLE_PRIORITY: i32 = -100;

/// `[main_tests]`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MainTests {
    /// Each suite outside the queue's run is run on main this often. 0: only
    /// those whose options say how often.
    pub every_hours: u32,
    /// An alert for tests that have not passed on main for so long.
    pub alert_days: u32,
    /// What a suite may need, and the machines that have it.
    pub offers: BTreeMap<String, Vec<MachineId>>,
    pub options: Vec<SuiteOptions>,
}

impl Default for MainTests {
    fn default() -> Self {
        Self {
            every_hours: 0,
            alert_days: 7,
            offers: BTreeMap::new(),
            options: Vec::new(),
        }
    }
}

/// How some suites are run.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SuiteOptions {
    pub suites: Vec<String>,
    /// Only on these architectures. Empty: on both.
    pub arches: Vec<Arch>,
    /// Kernel configuration, as `fleet run --kcfg`.
    pub kcfg: Option<String>,
    /// Environment of the harness.
    pub env: BTreeMap<String, String>,
    /// Names from `offers`.
    pub needs: Vec<String>,
    /// In place of `main_tests.every_hours`.
    pub every_hours: Option<u32>,
    /// A command of it may take at least this long, whatever is known about
    /// it. The first run of a long test has no other way to end well.
    pub limit_s: Option<u64>,
    /// Memory a test shard with such a suite needs, in MB, when that is more
    /// than `tasks.shard_mem_mb`: its guest is a large one. Whoever asks for
    /// the run, it starts only where so much is free.
    pub mem_mb: Option<u64>,
    /// Not run at all, for this reason. It is still listed.
    pub leave_out: Option<String>,
}

/// A test's command can be a whole script: enough of it to know it by.
fn clip(s: &str, max: usize) -> String {
    match s.char_indices().nth(max) {
        Some((at, _)) => format!("{}…", &s[..at]),
        None => s.to_string(),
    }
}

impl SuiteOptions {
    /// What of it can change the result of a run.
    fn how(&self) -> String {
        format!("{:?} {:?} {:?}", self.kcfg, self.env, self.needs)
    }
}

impl MainTests {
    pub fn validate(&self, machine: impl Fn(&MachineId) -> bool) -> Result<()> {
        for (what, on) in &self.offers {
            if let Some(m) = on.iter().find(|m| !machine(m)) {
                return Err(anyhow!("main_tests.offers.{what}: unknown machine {m}"));
            }
        }
        let mut seen = BTreeSet::new();
        for o in &self.options {
            if o.suites.is_empty() {
                return Err(anyhow!("a [[main_tests.options]] entry names no suite"));
            }
            for s in &o.suites {
                let arches = if o.arches.is_empty() {
                    &Arch::ALL[..]
                } else {
                    &o.arches
                };
                for a in arches {
                    if !seen.insert((s.clone(), *a)) {
                        return Err(anyhow!("main_tests.options: suite {s:?} is there twice"));
                    }
                }
            }
            if let Some(n) = o.needs.iter().find(|n| !self.offers.contains_key(*n)) {
                return Err(anyhow!(
                    "main_tests.options: {n:?} is not in main_tests.offers"
                ));
            }
            if o.every_hours == Some(0) {
                return Err(anyhow!(
                    "main_tests.options: every_hours cannot be 0; leave_out takes a suite out"
                ));
            }
            if o.mem_mb == Some(0) {
                return Err(anyhow!("main_tests.options: mem_mb cannot be 0"));
            }
            if o.leave_out.as_ref().is_some_and(|r| r.trim().is_empty()) {
                return Err(anyhow!("main_tests.options: leave_out needs a reason"));
            }
        }
        Ok(())
    }

    /// Whether anything is run at all.
    pub fn on(&self) -> bool {
        self.shortest_s() > 0
    }

    /// The shortest time between two runs of a suite, in seconds. 0: none is run.
    fn shortest_s(&self) -> i64 {
        let own = self.options.iter().filter_map(|o| o.every_hours);
        let all = own.chain([self.every_hours]).filter(|h| *h > 0);
        all.min().map_or(0, |h| i64::from(h) * 3600)
    }

    /// Seconds between two runs of a suite. `None`: it is not run.
    fn every_s(&self, suite: &str, arch: Arch) -> Option<i64> {
        let own = self.of(suite, arch).ok()?.every_hours;
        let hours = own.unwrap_or(self.every_hours);
        (hours > 0).then_some(i64::from(hours) * 3600)
    }

    /// See [`SuiteOptions::limit_s`].
    pub(super) fn limit_s(&self, suite: &str, arch: Arch) -> u64 {
        let o = self.of(suite, arch).ok();
        o.and_then(|o| o.limit_s).unwrap_or(0)
    }

    /// See [`SuiteOptions::mem_mb`]; 0: the usual. Also of a suite that is
    /// left out here: a lane may still run it.
    pub(super) fn mem_mb(&self, suite: &str, arch: Arch) -> u64 {
        let mine = self.options.iter().find(|o| {
            o.suites.iter().any(|s| s == suite) && (o.arches.is_empty() || o.arches.contains(&arch))
        });
        mine.and_then(|o| o.mem_mb).unwrap_or(0)
    }

    /// The options of a suite; `Err` with the reason when it is not run.
    fn of(&self, suite: &str, arch: Arch) -> Result<SuiteOptions, String> {
        let mine: Vec<&SuiteOptions> = self
            .options
            .iter()
            .filter(|o| o.suites.iter().any(|s| s == suite))
            .collect();
        match mine
            .iter()
            .find(|o| o.arches.is_empty() || o.arches.contains(&arch))
        {
            Some(o) => match &o.leave_out {
                Some(why) => Err(format!("left out: {why}")),
                None => Ok((*o).clone()),
            },
            None if mine.is_empty() => Ok(SuiteOptions::default()),
            None => Err("only for the other architecture".into()),
        }
    }
}

/// A suite that fails on main is due this many times sooner once main has moved.
const BROKEN_SOONER: i64 = 8;
const NONE_ONLINE: &str = "none of its machines is online";
/// The starts of the notes of a suite that no machine can take.
const NONE_HAS: &str = "no machine has: ";
const NONE_MAY: &str = "no machine may run it: ";

/// A note that holds only until a machine is found.
fn no_machine(note: &str) -> bool {
    note == NONE_ONLINE || note.starts_with(NONE_HAS) || note.starts_with(NONE_MAY)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct State {
    /// By architecture: what the harness lists.
    listed: BTreeMap<String, Listed>,
    list_job: Option<JobId>,
    list_tried: Ts,
    /// By `<arch> <suite>`.
    runs: BTreeMap<String, Run>,
    /// By `<arch>\t<suite>\t<command>`.
    tests: BTreeMap<String, Test>,
    stale_told: Ts,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Listed {
    sha: String,
    at: Ts,
    /// The commands of each suite, with why one does not apply here.
    suites: BTreeMap<String, Vec<(String, Option<String>)>>,
}

/// The runs of one suite. A round ends with a pass, or when no machine is
/// left to try.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Run {
    job: Option<JobId>,
    sha: String,
    /// When the last round ended.
    done: Ts,
    /// This round: the machines that did not pass it, why, and whether the
    /// tests ran and failed.
    tried: BTreeMap<MachineId, (String, bool)>,
    /// Where it has ever passed.
    passed_on: BTreeSet<MachineId>,
    /// Main is at fault, as far as anybody can tell: the job, and why.
    broken: Option<(JobId, String)>,
    note: Option<String>,
    /// The settings it was last started with, see [`SuiteOptions::how`].
    how: String,
}

impl Run {
    /// Whether it is time for another round. One that fails on main does not
    /// wait its whole period when its settings or main have changed since.
    fn due(&self, how: &str, main: &str, every: i64, now: Ts) -> bool {
        let broken = self.broken.is_some();
        let every = match broken && self.sha != main {
            true => every / BROKEN_SOONER,
            false => every,
        };
        (broken && self.how != how) || now - self.done >= every
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
struct Test {
    seen: Ts,
    last_run: Ts,
    last_pass: Ts,
    result: String,
    job: Option<JobId>,
}

/// What one job said about a suite on a machine.
enum Said {
    Pass,
    /// The tests failed.
    Fail(String),
    /// They did not run, or not all.
    NotRun(String),
}

fn run_key(arch: Arch, suite: &str) -> String {
    format!("{} {suite}", arch.as_str())
}

fn test_key(arch: Arch, suite: &str, command: &str) -> String {
    format!("{}\t{suite}\t{command}", arch.as_str())
}

impl State {
    /// Takes back that main is at fault where every test of the suite has
    /// passed since, in whatever job.
    fn mend(&mut self, arch: Arch) {
        let Some(listed) = self.listed.get(arch.as_str()) else {
            return;
        };
        for (suite, commands) in &listed.suites {
            let Some(run) = self.runs.get_mut(&run_key(arch, suite)) else {
                continue;
            };
            let mut apply = commands.iter().filter(|(_, na)| na.is_none()).peekable();
            if run.broken.is_none() || apply.peek().is_none() {
                continue;
            }
            let passed = |c: &str| {
                let t = self.tests.get(&test_key(arch, suite, c));
                t.is_some_and(|t| t.result == "passed" && t.last_pass > run.done)
            };
            if apply.all(|(c, _)| passed(c)) {
                run.broken = None;
                run.note = None;
            }
        }
    }

    /// Closes the running job of a suite. True when main is newly at fault.
    fn judge(
        &mut self,
        key: &str,
        on: &MachineId,
        said: Said,
        others: &[MachineId],
        now: Ts,
    ) -> bool {
        let run = self.runs.entry(key.to_string()).or_default();
        let Some(job) = run.job.take() else {
            return false;
        };
        match said {
            Said::Pass => {
                run.passed_on.insert(on.clone());
                run.note = (!run.tried.is_empty()).then(|| {
                    let bad: Vec<String> = run
                        .tried
                        .iter()
                        .map(|(m, (why, _))| format!("not on {m}: {why}"))
                        .collect();
                    format!("passes on {on}, {}", bad.join("; "))
                });
                run.broken = None;
                run.tried.clear();
                run.done = now;
                return false;
            }
            Said::Fail(why) => run.tried.insert(on.clone(), (why, true)),
            Said::NotRun(why) => run.tried.insert(on.clone(), (why, false)),
        };
        let left = others.iter().any(|m| !run.tried.contains_key(m));
        let failed: Vec<&MachineId> = run
            .tried
            .iter()
            .filter(|(_, (_, ran))| *ran)
            .map(|(m, _)| m)
            .collect();
        let known = failed.iter().any(|m| run.passed_on.contains(*m));
        let mut new = false;
        if known || failed.len() > 1 {
            let why = &run.tried[failed[failed.len() - 1]].0;
            new = run.broken.is_none();
            run.broken = Some((job, why.clone()));
        } else if left {
            return false; // another machine is asked at once
        }
        let all: Vec<String> = run
            .tried
            .iter()
            .map(|(m, (why, _))| format!("{m}: {why}"))
            .collect();
        run.note = Some(match failed.first() {
            Some(m) if run.broken.is_none() => format!(
                "never passed on {m}, where it is the only one tried: the machine or the test; {}",
                all.join("; ")
            ),
            _ => all.join("; "),
        });
        run.tried.clear();
        run.done = now;
        new
    }
}

/// The suites to run: those with a command that a batch does not run. A
/// collection of several is left out when suites that are run anyway have
/// all of its missing commands.
fn wanted<'a>(
    listed: &'a Listed,
    of_queue: &BTreeSet<&str>,
    cfg: &MainTests,
    arch: Arch,
) -> Vec<&'a str> {
    let missing = |suite: &str| -> BTreeSet<&'a str> {
        listed.suites[suite]
            .iter()
            .filter(|(c, na)| na.is_none() && !of_queue.contains(c.as_str()))
            .map(|(c, _)| c.as_str())
            .collect()
    };
    let special = |suite: &str| {
        cfg.options
            .iter()
            .any(|o| o.suites.iter().any(|s| s == suite))
    };
    let mut kept: Vec<(&str, BTreeSet<&str>)> = listed
        .suites
        .keys()
        .map(|s| (s.as_str(), missing(s)))
        .filter(|(s, m)| !m.is_empty() && cfg.every_s(s, arch).is_some())
        .collect();
    kept.sort_by_key(|(s, m)| (std::cmp::Reverse(m.len()), *s));
    let mut i = 0;
    while i < kept.len() {
        let (suite, m) = &kept[i];
        let covered = m.len() > 1
            && !special(suite)
            && m.iter().all(|c| {
                kept.iter()
                    .enumerate()
                    .any(|(j, (s, o))| j != i && !special(s) && o.contains(c))
            });
        if covered {
            kept.remove(i);
        } else {
            i += 1;
        }
    }
    kept.into_iter().map(|(s, _)| s).collect()
}

impl Core {
    fn queue_suites(&self) -> &Vec<String> {
        match self.cfg.queue.suites.is_empty() {
            true => &self.cfg.tasks.default_suites,
            false => &self.cfg.queue.suites,
        }
    }

    fn of_queue<'a>(&'a self, listed: &'a Listed) -> BTreeSet<&'a str> {
        let suites = self.queue_suites();
        suites
            .iter()
            .filter_map(|s| listed.suites.get(s))
            .flatten()
            .map(|(c, _)| c.as_str())
            .collect()
    }

    async fn main_tests_state(&self) -> Result<State> {
        let s = self.db.kv_get(KV).await?;
        Ok(s.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default())
    }

    async fn save_main_tests(&self, st: &State) -> Result<()> {
        self.db.kv_set(KV, &serde_json::to_string(st)?).await
    }

    /// The harness's suites as a plan task has listed them.
    fn take_suites(st: &mut State, arch: Arch, sha: &str, planned: &[PlannedCommand], now: Ts) {
        let mut suites: BTreeMap<String, Vec<(String, Option<String>)>> = BTreeMap::new();
        for p in planned {
            let c = (p.name.clone(), p.not_applicable.clone());
            suites.entry(p.suite.clone()).or_default().push(c);
            let key = test_key(arch, &p.suite, &p.name);
            let t = st.tests.entry(key).or_default();
            if t.seen == 0 {
                t.seen = now;
            }
        }
        // What the harness no longer has goes.
        let mine = format!("{}\t", arch.as_str());
        st.tests.retain(|k, _| {
            let Some(rest) = k.strip_prefix(&mine) else {
                return true;
            };
            let (suite, command) = rest.split_once('\t').unwrap_or((rest, ""));
            suites
                .get(suite)
                .is_some_and(|l| l.iter().any(|(c, _)| c == command))
        });
        let mine = format!("{} ", arch.as_str());
        st.runs.retain(|k, r| {
            let suite = k.strip_prefix(&mine);
            r.job.is_some() || suite.is_none_or(|s| suites.contains_key(s))
        });
        let l = Listed {
            sha: sha.to_string(),
            at: now,
            suites,
        };
        st.listed.insert(arch.as_str().to_string(), l);
    }

    /// A job has ended whose commit is main's, or becomes it. Kept until the
    /// next step: the caller holds the engine, which that step asks.
    pub(super) fn note_main_results(&self, rec: &JobRec) {
        if self.cfg.main_tests.on() && self.is_of_main(rec) {
            let mut inbox = self.main_results.lock().expect("not poisoned");
            inbox.push(rec.clone());
        }
    }

    /// Takes the results of a job into the tests' ages.
    fn take_results(&self, st: &mut State, rec: &JobRec) {
        let now = rec.job.finished.unwrap_or(rec.job.created);
        for leg in rec.legs.values().filter(|l| l.leg == l.arch.as_str()) {
            let whole = matches!(leg.verdict, Some(Verdict::Pass | Verdict::Fail))
                && leg.summary.pending == 0;
            for p in leg.planned.iter().filter(|p| p.not_applicable.is_none()) {
                let result = if leg.failed.contains(&p.name) {
                    "failed"
                } else if leg.skipped.contains_key(&p.name) {
                    "skipped"
                } else if whole {
                    "passed"
                } else {
                    continue;
                };
                // A plan names a command once, for the first of its suites.
                let queue = self.queue_suites();
                let same = queue.contains(&p.suite) && rec.job.requested_by != ACTOR;
                let others = queue.iter().filter(|s| same && **s != p.suite);
                let others: Vec<String> = others
                    .map(|s| test_key(leg.arch, s, &p.name))
                    .filter(|k| st.tests.contains_key(k))
                    .collect();
                let key = test_key(leg.arch, &p.suite, &p.name);
                for key in others.into_iter().chain([key]) {
                    let t = st.tests.entry(key).or_default();
                    if t.seen == 0 {
                        t.seen = now;
                    }
                    t.result = result.to_string();
                    t.job = Some(rec.job.id.clone());
                    if result != "skipped" {
                        t.last_run = now;
                    }
                    if result == "passed" {
                        t.last_pass = now;
                    }
                }
            }
        }
    }

    /// Lists, judges and starts what is due.
    pub async fn main_tests_pump(&self) -> Result<()> {
        let shortest = self.cfg.main_tests.shortest_s();
        if shortest == 0 || self.cfg.queue.git_dir.is_none() {
            return Ok(());
        }
        let now = self.clock.now();
        let main = self.main_sha().await?;
        let _one = self.main_tests.lock().await;
        let before = self.main_tests_state().await?;
        let mut st = before.clone();
        let ended = std::mem::take(&mut *self.main_results.lock().expect("not poisoned"));
        for rec in &ended {
            self.take_results(&mut st, rec);
        }
        if !ended.is_empty() {
            Arch::ALL.into_iter().for_each(|a| st.mend(a));
        }
        self.main_tests_judge(&mut st, now).await?;
        self.main_tests_list(&mut st, &main, shortest, now).await?;
        self.main_tests_start(&mut st, &main, now).await?;
        self.main_tests_stale(&mut st, now).await?;
        if st != before {
            self.save_main_tests(&st).await?;
        }
        Ok(())
    }

    /// Machines that could run a suite, online or not. One that has said it
    /// has less than `mem_mb` of memory in all is none of them.
    fn machines_for(
        &self,
        arch: Arch,
        needs: &[String],
        mem_mb: u64,
        states: &[(MachineView, bool)],
    ) -> Vec<MachineId> {
        let tag = tester_tag(arch);
        let offers = &self.cfg.main_tests.offers;
        let has = |m: &MachineId| {
            needs
                .iter()
                .all(|n| offers.get(n).is_some_and(|l| l.contains(m)))
        };
        let small = |m: &MachineId| {
            let info = states.iter().find(|(v, _)| &v.id == m);
            info.and_then(|(v, _)| v.info.as_ref())
                .is_some_and(|i| i.mem_mb < mem_mb)
        };
        self.cfg
            .machines
            .iter()
            .filter(|m| m.tags.contains(&tag) && has(&m.name) && !small(&m.name))
            .map(|m| m.name.clone())
            .collect()
    }

    /// Those of `machines` that `only_on` leaves the most commands of a
    /// suite, and none that it leaves nothing.
    fn allowed(
        &self,
        listed: Option<&Listed>,
        suite: &str,
        machines: Vec<MachineId>,
    ) -> Vec<MachineId> {
        let commands: Vec<&str> = listed
            .and_then(|l| l.suites.get(suite))
            .into_iter()
            .flatten()
            .filter(|(_, not_applicable)| not_applicable.is_none())
            .map(|(c, _)| c.as_str())
            .collect();
        if commands.is_empty() {
            return machines;
        }
        let runs = |m: &MachineId| {
            let barred = |c: &str| {
                self.cfg
                    .skip
                    .iter()
                    .any(|s| s.command == c && !s.only_on.is_empty() && !s.only_on.contains(m))
            };
            commands.iter().filter(|c| !barred(c)).count()
        };
        let most = machines.iter().map(runs).max().unwrap_or(0);
        machines
            .into_iter()
            .filter(|m| most > 0 && runs(m) == most)
            .collect()
    }

    async fn main_tests_judge(&self, st: &mut State, now: Ts) -> Result<()> {
        let open: Vec<(String, JobId)> = st
            .runs
            .iter()
            .filter_map(|(k, r)| Some((k.clone(), r.job.clone()?)))
            .collect();
        let states = self.machine_states().await;
        for (key, id) in open {
            let Ok(rec) = self.job_rec(&id).await else {
                st.runs.get_mut(&key).expect("listed above").job = None;
                continue;
            };
            let (Some(verdict), Some(on)) = (rec.job.verdict, rec.job.spec.machine.clone()) else {
                continue;
            };
            self.take_results(st, &rec);
            let (arch, suite) = key.split_once(' ').unwrap_or((&key, ""));
            let Ok(arch) = arch.parse::<Arch>() else {
                continue;
            };
            let note = rec.job.note.clone().unwrap_or_default();
            let note: String = note.chars().take(300).collect();
            let failed: Vec<&str> = rec
                .legs
                .values()
                .flat_map(|l| l.failed.iter().map(String::as_str))
                .collect();
            let skipped: Vec<&str> = rec
                .legs
                .values()
                .flat_map(|l| l.skipped.keys().map(String::as_str))
                .collect();
            let said = match verdict {
                // Somebody wanted it gone: due again, and nothing learnt.
                Verdict::Cancelled => {
                    st.runs.get_mut(&key).expect("listed above").job = None;
                    continue;
                }
                Verdict::Pass if skipped.is_empty() => Said::Pass,
                // Without a failed test it was the build, or the harness.
                Verdict::Fail if !failed.is_empty() => {
                    Said::Fail(format!("{} ({id})", failed.join(", ")))
                }
                _ if !skipped.is_empty() => {
                    Said::NotRun(format!("skips itself: {} ({id})", skipped.join(", ")))
                }
                _ => Said::NotRun(format!(
                    "{} ({id}) {note}",
                    super::types::wire_name(&verdict)
                )),
            };
            let needs = self
                .cfg
                .main_tests
                .of(suite, arch)
                .unwrap_or_default()
                .needs;
            let mem = self.cfg.main_tests.mem_mb(suite, arch);
            let others = self.machines_for(arch, &needs, mem, &states);
            let others = self.allowed(st.listed.get(arch.as_str()), suite, others);
            let new = st.judge(&key, &on, said, &others, now);
            if new {
                let run = &st.runs[&key];
                let why = run.broken.as_ref().map(|(_, w)| w.clone());
                self.emit_full(
                    "alert.main-test",
                    Some(&on),
                    Some(&id),
                    None,
                    ACTOR,
                    json!({"suite": suite, "arch": arch, "sha": run.sha, "why": why,
                           "message": format!("suite {suite} fails on main ({}): {}",
                                              arch.as_str(), run.note.clone().unwrap_or_default())}),
                )
                .await?;
            }
        }
        Ok(())
    }

    fn main_tests_job(&self, kind: JobKind, sha: &Sha, arches: Vec<Arch>) -> JobSpec {
        JobSpec {
            kind,
            sha: sha.clone(),
            suites: vec![],
            arches,
            kcfg: None,
            board: None,
            cmdline: None,
            machine: None,
            checks: vec![],
            env: BTreeMap::new(),
            priority: if kind == JobKind::Soak {
                IDLE_PRIORITY
            } else {
                0
            },
            card_key: None,
            lane: None,
            full: false,
            // The point is to run it again.
            fresh: true,
            keep: false,
            keep_output: false,
            perf: None,
        }
    }

    /// Asks the harness for its suites, once per main and period. It takes
    /// no guest and hardly any time.
    async fn main_tests_list(&self, st: &mut State, main: &Sha, every: i64, now: Ts) -> Result<()> {
        if let Some(id) = &st.list_job {
            let rec = self.job_rec(id).await.ok();
            if rec.as_ref().is_some_and(|r| r.job.verdict.is_none()) {
                return Ok(());
            }
            st.list_job = None;
            for t in rec.iter().flat_map(|r| r.tasks.values()) {
                let listed = t.result.as_ref().filter(|r| !r.planned.is_empty());
                if let Some(r) = listed {
                    let arch = t.spec.requirements.arch;
                    Self::take_suites(st, arch, t.spec.sha.as_str(), &r.planned, now);
                }
            }
        }
        let fresh = |a: &Arch| {
            st.listed
                .get(a.as_str())
                .is_some_and(|l| l.sha == main.as_str() || now - l.at < every)
        };
        // An hour after one that did not work.
        if Arch::ALL.iter().all(fresh) || now - st.list_tried < 3600 {
            return Ok(());
        }
        let mut spec = self.main_tests_job(JobKind::LaneRun, main, Arch::ALL.to_vec());
        spec.suites = self.cfg.tasks.default_suites.clone();
        spec.env.insert(ENV_LIST_SUITES.into(), "1".into());
        st.list_tried = now;
        st.list_job = Some(self.start_main_test(spec).await?);
        Ok(())
    }

    async fn start_main_test(&self, spec: JobSpec) -> Result<JobId> {
        let job = self.create_job(spec, ACTOR, JobMeta::default()).await;
        Ok(job.map_err(|e| anyhow!("starting it: {e}"))?.id)
    }

    async fn main_tests_start(&self, st: &mut State, main: &Sha, now: Ts) -> Result<()> {
        let states = self.machine_states().await;
        let online: BTreeSet<MachineId> = states
            .iter()
            .filter(|(m, connected)| *connected && m.state == MachineState::Online)
            .map(|(m, _)| m.id.clone())
            .collect();
        // What each machine has to do, and whether work of others waits.
        let (mut load, others_wait, idle_jobs, late_open) = {
            let eng = self.engine.lock().await;
            let load: BTreeMap<MachineId, usize> = online
                .iter()
                .map(|m| (m.clone(), load_of(&eng, m)))
                .collect();
            let mine = |j: &&JobRec| j.job.requested_by == ACTOR;
            let wait = eng.jobs.values().filter(|j| !mine(j)).any(|j| {
                j.job.spec.kind == JobKind::QueueBatch
                    || j.tasks
                        .values()
                        .any(|t| matches!(t.state, TaskState::Queued | TaskState::Blocked))
            });
            // Its own that wait for a machine.
            let idle: Vec<JobId> = eng
                .jobs
                .values()
                .filter(mine)
                .filter(|j| j.job.spec.kind == JobKind::Soak)
                .filter(|j| !j.tasks.values().any(|t| t.is_active()))
                .map(|j| j.job.id.clone())
                .collect();
            let late = eng.jobs.values().filter(mine).any(|j| {
                j.job.spec.kind == JobKind::LaneRun && !j.job.spec.env.contains_key(ENV_LIST_SUITES)
            });
            (load, wait, idle, late)
        };
        let mut due: Vec<(Ts, Arch, String, i64)> = Vec::new();
        for arch in Arch::ALL {
            let Some(listed) = st.listed.get(arch.as_str()) else {
                continue;
            };
            for suite in wanted(listed, &self.of_queue(listed), &self.cfg.main_tests, arch) {
                let cfg = &self.cfg.main_tests;
                let (Some(every), Ok(opts)) = (cfg.every_s(suite, arch), cfg.of(suite, arch))
                else {
                    continue;
                };
                let run = st.runs.get(&run_key(arch, suite));
                if run.is_none_or(|r| r.due(&opts.how(), main.as_str(), every, now)) {
                    let done = run.map_or(0, |r| r.done);
                    due.push((done, arch, suite.to_string(), every));
                }
            }
        }
        due.sort();
        let mut late_open = late_open;
        for (done, arch, suite, every) in due {
            // One that never ran has waited since it was first listed.
            let seen = |c: &(String, _)| st.tests.get(&test_key(arch, &suite, &c.0));
            let first = st.listed[arch.as_str()].suites[&suite].iter();
            let first = first.filter_map(seen).map(|t| t.seen).min().unwrap_or(now);
            let late = now - done.max(first) >= LATE * every;
            let key = run_key(arch, &suite);
            if let Some(job) = st.runs.get(&key).and_then(|r| r.job.clone()) {
                // It waits for an idle machine and there is none: now it is
                // one of those that do not wait for that.
                if late && !late_open && others_wait && idle_jobs.contains(&job) {
                    let why = "overdue: it runs beside other work now";
                    let _ = self.cancel_job(&job, ACTOR, true, why).await;
                    st.runs.get_mut(&key).expect("just read").job = None;
                } else {
                    continue;
                }
            }
            let Ok(opts) = self.cfg.main_tests.of(&suite, arch) else {
                continue;
            };
            let mem = self.cfg.main_tests.mem_mb(&suite, arch);
            let fit = self.machines_for(arch, &opts.needs, mem, &states);
            let none_fits = fit.is_empty();
            let able = self.allowed(st.listed.get(arch.as_str()), &suite, fit);
            let run = st.runs.entry(key).or_default();
            if able.is_empty() && !none_fits {
                run.note = Some(format!(
                    "{NONE_MAY}`only_on` of its commands names none that could"
                ));
                continue;
            }
            if able.is_empty() {
                let mut lack = opts.needs.clone();
                if mem > 0 {
                    lack.push(format!("{mem} MB of memory"));
                }
                run.note = Some(format!("{NONE_HAS}{}", lack.join(", ")));
                continue;
            }
            let on = able
                .iter()
                .filter(|m| online.contains(*m) && !run.tried.contains_key(*m))
                .min_by_key(|m| (load[*m], !run.passed_on.contains(*m), (*m).clone()));
            let Some(on) = on.cloned() else {
                if run.tried.is_empty() {
                    run.note = Some(NONE_ONLINE.into());
                }
                continue;
            };
            // Not true any more, and nothing else takes it away before the
            // run has ended.
            if run.note.as_deref().is_some_and(no_machine) {
                run.note = None;
            }
            let kind = if !others_wait && load[&on] == 0 {
                JobKind::Soak
            } else if late && !late_open {
                late_open = true;
                JobKind::LaneRun
            } else {
                continue;
            };
            let mut spec = self.main_tests_job(kind, main, vec![arch]);
            spec.suites = vec![suite];
            run.how = opts.how();
            spec.kcfg = opts.kcfg;
            spec.env = opts.env;
            spec.machine = Some(on.clone());
            run.sha = main.to_string();
            run.job = Some(self.start_main_test(spec).await?);
            *load.get_mut(&on).expect("online") += 1;
        }
        Ok(())
    }

    /// Tests without a pass for `alert_days`: suite, command, days.
    fn stale<'a>(&self, st: &'a State, now: Ts) -> Vec<(&'a str, &'a str, &'a str, i64)> {
        let limit = i64::from(self.cfg.main_tests.alert_days) * DAY_S;
        if limit == 0 {
            return Vec::new();
        }
        let mut out: Vec<_> = st
            .tests
            .iter()
            .filter_map(|(k, t)| {
                let mut p = k.splitn(3, '\t');
                let (arch, suite, command) = (p.next()?, p.next()?, p.next()?);
                let a = arch.parse::<Arch>().ok()?;
                let listed = st.listed.get(arch)?;
                let shown = self.shown(listed, a);
                let na = listed
                    .suites
                    .get(suite)?
                    .iter()
                    .any(|(c, na)| c == command && na.is_some());
                let age = now - t.last_pass.max(t.seen);
                // Nothing merges without it, however long ago that was.
                let gate = t.result == "passed" && self.of_queue(listed).contains(command);
                (shown.contains(suite)
                    && !na
                    && !gate
                    && age >= limit
                    && self.cfg.main_tests.every_s(suite, a).is_some())
                .then_some((arch, suite, command, age / DAY_S))
            })
            .collect();
        out.sort_by_key(|t| std::cmp::Reverse(t.3));
        out
    }

    /// The suites whose tests are listed: the queue's and those run here.
    /// Others only repeat them.
    fn shown<'a>(&'a self, listed: &'a Listed, arch: Arch) -> BTreeSet<&'a str> {
        let of_queue = self.queue_suites();
        let left_out = listed
            .suites
            .keys()
            .filter(|s| self.cfg.main_tests.of(s, arch).is_err());
        wanted(listed, &self.of_queue(listed), &self.cfg.main_tests, arch)
            .into_iter()
            .chain(of_queue.iter().map(String::as_str))
            .chain(left_out.map(String::as_str))
            .collect()
    }

    async fn main_tests_stale(&self, st: &mut State, now: Ts) -> Result<()> {
        if now - st.stale_told < DAY_S {
            return Ok(());
        }
        let Some(text) = self.stale_text(st, now) else {
            return Ok(());
        };
        st.stale_told = now;
        self.emit_full(
            "alert.main-tests-stale",
            None,
            None,
            None,
            ACTOR,
            json!({"message": text}),
        )
        .await?;
        Ok(())
    }

    fn stale_text(&self, st: &State, now: Ts) -> Option<String> {
        let old = self.stale(st, now);
        let (first, more) = (old.iter().take(4), old.len().saturating_sub(4));
        let names: Vec<String> = first
            .map(|(a, s, c, d)| format!("{c} ({s}, {a}, {d} days)"))
            .collect();
        (!old.is_empty()).then(|| {
            format!(
                "{} test(s) have not passed on main for {} days: {}{}",
                old.len(),
                self.cfg.main_tests.alert_days,
                names.join(", "),
                if more > 0 {
                    format!(" and {more} more")
                } else {
                    String::new()
                }
            )
        })
    }

    pub(super) async fn main_test_alerts(&self) -> Result<Vec<Alert>> {
        if !self.cfg.main_tests.on() {
            return Ok(Vec::new());
        }
        let st = self.main_tests_state().await?;
        let alert = |level, text| Alert {
            level,
            machine: None,
            text,
        };
        let mut out: Vec<Alert> = st
            .runs
            .iter()
            .filter_map(|(k, r)| {
                let (_, why) = r.broken.as_ref()?;
                let (arch, suite) = k.split_once(' ')?;
                // One that is no longer run could never take it back.
                self.cfg.main_tests.every_s(suite, arch.parse().ok()?)?;
                Some(alert(
                    AlertLevel::Bad,
                    format!("suite {suite} fails on main ({arch}): {}", clip(why, 160)),
                ))
            })
            .collect();
        out.extend(
            self.stale_text(&st, self.clock.now())
                .map(|t| alert(AlertLevel::Warn, t)),
        );
        Ok(out)
    }

    /// Every test of main with its age, the oldest pass first.
    pub async fn main_tests_view(&self) -> Result<Vec<MainTestView>> {
        let st = self.main_tests_state().await?;
        let mut out = Vec::new();
        for (arch, listed) in &st.listed {
            let Ok(a) = arch.parse::<Arch>() else {
                continue;
            };
            let shown = self.shown(listed, a);
            let of_queue = self.of_queue(listed);
            for (suite, commands) in listed
                .suites
                .iter()
                .filter(|(s, _)| shown.contains(s.as_str()))
            {
                let run = st.runs.get(&run_key(a, suite));
                let options = self.cfg.main_tests.of(suite, a);
                let mut seen = BTreeSet::new();
                for (command, na) in commands.iter().filter(|(c, _)| seen.insert(c.clone())) {
                    let t = st
                        .tests
                        .get(&test_key(a, suite, command))
                        .cloned()
                        .unwrap_or_default();
                    let in_queue = of_queue.contains(command.as_str());
                    let note = match (na, &options) {
                        (Some(why), _) => Some(why.clone()),
                        (None, _) if in_queue => None,
                        (None, Err(why)) => Some(why.clone()),
                        (None, Ok(_)) => run.and_then(|r| r.note.clone()),
                    };
                    out.push(MainTestView {
                        arch: a,
                        suite: suite.clone(),
                        command: command.clone(),
                        in_queue,
                        last_run: (t.last_run > 0).then_some(t.last_run),
                        last_pass: (t.last_pass > 0).then_some(t.last_pass),
                        result: t.result,
                        job: t.job,
                        running: run.and_then(|r| r.job.clone()),
                        applies: na.is_none() && options.is_ok(),
                        note,
                    });
                }
            }
        }
        out.sort_by(|x, y| {
            let key = |t: &MainTestView| (!t.applies, t.last_pass.unwrap_or(0));
            key(x)
                .cmp(&key(y))
                .then_with(|| (&x.suite, &x.command, x.arch).cmp(&(&y.suite, &y.command, y.arch)))
        });
        Ok(out)
    }

    /// Refuses a run with a suite its commit does not have, before anything
    /// is planned. The harness is only read as text: a suite is known when
    /// its name stands there in quotes. If that is not so for the default
    /// suites either, nothing can be said and the plan step decides.
    pub(crate) async fn known_suites(&self, spec: &JobSpec) -> Result<(), super::EngineError> {
        let paths = self.cfg.tasks.guest_test_paths.clone();
        let git = match self.git() {
            Ok(g) if !paths.is_empty() && !spec.suites.is_empty() => g,
            _ => return Ok(()),
        };
        let sha = spec.sha.clone();
        let read = move || git.all_text(&sha, &paths);
        let Ok(Ok(text)) = tokio::task::spawn_blocking(read).await else {
            return Ok(());
        };
        let has =
            |s: &String| text.contains(&format!("\"{s}\"")) || text.contains(&format!("'{s}'"));
        let defaults = &self.cfg.tasks.default_suites;
        let unknown: Vec<&str> = spec
            .suites
            .iter()
            .filter(|s| !has(s))
            .map(String::as_str)
            .collect();
        if unknown.is_empty() || defaults.is_empty() || !defaults.iter().all(has) {
            return Ok(());
        }
        Err(super::EngineError::Usage(format!(
            "no suite {} at {}: the harness's list mode names those it has",
            unknown.join(", "),
            spec.sha.short()
        )))
    }

    /// Whether a job tested main as it is, or as it becomes.
    fn is_of_main(&self, rec: &JobRec) -> bool {
        let main = self.main_now.lock().expect("not poisoned").clone();
        let legs_ran = rec
            .legs
            .values()
            .any(|l| l.state == LegState::Done && !l.planned.is_empty());
        let whole = rec.job.spec.cmdline.is_none() && rec.meta.only.is_empty();
        let merges =
            rec.job.spec.kind == JobKind::QueueBatch && rec.job.verdict == Some(Verdict::Pass);
        // Its own are looked at one by one.
        let mine = rec.job.requested_by == ACTOR;
        legs_ran && whole && !mine && (merges || main.as_ref() == Some(&rec.job.spec.sha))
    }
}

/// Tasks that run on a machine or wait for it.
fn load_of(eng: &Engine, m: &MachineId) -> usize {
    eng.all_tasks()
        .filter(|t| t.is_open())
        .filter(|t| {
            t.machine.as_ref() == Some(m)
                || t.spec.requirements.pin.as_ref() == Some(m)
                || eng
                    .waiting
                    .get(t.id())
                    .is_some_and(|w| w.intended.as_ref() == Some(m))
        })
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(suites: &[(&str, &[&str])]) -> Listed {
        Listed {
            suites: suites
                .iter()
                .map(|(s, c)| {
                    (
                        s.to_string(),
                        c.iter().map(|c| (c.to_string(), None)).collect(),
                    )
                })
                .collect(),
            ..Default::default()
        }
    }

    fn cfg(options: Vec<SuiteOptions>) -> MainTests {
        MainTests {
            every_hours: 24,
            offers: [("gpu".to_string(), vec!["desk".into()])].into(),
            options,
            ..Default::default()
        }
    }

    #[test]
    fn a_suite_can_have_a_period_of_its_own() {
        let nightly = SuiteOptions {
            suites: vec!["long".into()],
            arches: vec![Arch::X86_64],
            every_hours: Some(24),
            limit_s: Some(7200),
            ..Default::default()
        };
        let l = listed(&[("boot", &["b"]), ("long", &["l"]), ("other", &["o"])]);
        let of_queue = BTreeSet::from(["b"]);
        let (x64, a64) = (Arch::X86_64, Arch::Aarch64);
        // Nothing else is run, or everything else less often.
        let mut c = cfg(vec![nightly.clone()]);
        c.every_hours = 0;
        assert!(c.on() && c.validate(|_| true).is_ok());
        assert_eq!(c.shortest_s(), 24 * 3600);
        assert_eq!(wanted(&l, &of_queue, &c, x64), ["long"]);
        assert!(wanted(&l, &of_queue, &c, a64).is_empty());
        c.every_hours = 168;
        assert_eq!(wanted(&l, &of_queue, &c, x64), ["long", "other"]);
        assert_eq!(c.every_s("long", x64), Some(24 * 3600));
        assert_eq!(c.every_s("other", x64), Some(168 * 3600));
        assert_eq!((c.limit_s("long", x64), c.limit_s("other", x64)), (7200, 0));
        let mut never = nightly;
        never.every_hours = Some(0);
        assert!(cfg(vec![never]).validate(|_| true).is_err());
        c = cfg(vec![]);
        c.every_hours = 0;
        assert!(!c.on());
    }

    #[test]
    fn suites_outside_the_queue_are_wanted_and_collections_only_if_needed() {
        let l = listed(&[
            ("regress", &["/bin/a", "/bin/b"]),
            ("b5", &["/bin/b", "/bin/b"]),
            ("one", &["host:one"]),
            ("two", &["host:two"]),
            ("all", &["/bin/a", "host:one", "host:two"]),
            ("some", &["host:one", "host:three"]),
            // The same command in another boot is another test.
            ("two-gpu", &["host:two"]),
            ("off", &["host:off"]),
        ]);
        let left_out = SuiteOptions {
            suites: vec!["off".into()],
            leave_out: Some("needs a board".into()),
            ..Default::default()
        };
        let c = cfg(vec![left_out]);
        let queue = BTreeSet::from(["/bin/a", "/bin/b"]);
        let mut got = wanted(&l, &queue, &c, Arch::X86_64);
        got.sort();
        assert_eq!(got, ["one", "some", "two", "two-gpu"]);
        assert_eq!(
            c.of("off", Arch::X86_64),
            Err("left out: needs a board".into())
        );
    }

    #[test]
    fn a_collection_does_not_hide_behind_a_suite_with_options() {
        let l = listed(&[
            ("gpu", &["host:one", "host:two"]),
            ("both", &["host:one", "host:two"]),
        ]);
        let c = cfg(vec![SuiteOptions {
            suites: vec!["gpu".into()],
            needs: vec!["gpu".into()],
            ..Default::default()
        }]);
        let mut got = wanted(&l, &BTreeSet::new(), &c, Arch::X86_64);
        got.sort();
        assert_eq!(got, ["both", "gpu"]);
    }

    fn run(st: &mut State, on: &str, said: Said, now: Ts) -> bool {
        st.runs.entry("x86_64 s".into()).or_default().job = Some(JobId::new("j-1"));
        let all = ["a".into(), "b".into()];
        st.judge("x86_64 s", &on.into(), said, &all, now)
    }

    #[test]
    fn a_failure_of_one_machine_is_not_one_of_main() {
        let mut st = State::default();
        // Never passed on a: b is asked in the same round.
        assert!(!run(&mut st, "a", Said::Fail("boom".into()), 10));
        assert_eq!(st.runs["x86_64 s"].done, 0);
        assert!(!run(&mut st, "b", Said::Pass, 20));
        let r = &st.runs["x86_64 s"];
        assert_eq!((r.done, r.broken.is_none()), (20, true));
        assert_eq!(r.note.as_deref(), Some("passes on b, not on a: boom"));
        // It passed on b before: now main is at fault, told once.
        assert!(run(&mut st, "b", Said::Fail("boom".into()), 30));
        assert!(!run(&mut st, "b", Said::Fail("boom".into()), 40));
        assert!(st.runs["x86_64 s"].broken.is_some());
        assert!(!run(&mut st, "b", Said::Pass, 50));
        assert!(st.runs["x86_64 s"].broken.is_none());
    }

    #[test]
    fn a_later_pass_of_any_job_takes_a_failure_back() {
        let mut st = State::default();
        run(&mut st, "a", Said::Fail("x".into()), 10);
        assert!(run(&mut st, "b", Said::Fail("x".into()), 20));
        st.listed
            .insert("x86_64".into(), listed(&[("s", &["c", "d"])]));
        let mut pass = |st: &mut State, c: &str, at: Ts| {
            let t = st.tests.entry(test_key(Arch::X86_64, "s", c)).or_default();
            (t.result, t.last_pass) = ("passed".into(), at);
            st.mend(Arch::X86_64);
            st.runs["x86_64 s"].broken.is_none()
        };
        // Not by an old pass, nor by one of only some of its tests.
        assert!(!pass(&mut st, "d", 20));
        assert!(!pass(&mut st, "c", 30));
        assert!(pass(&mut st, "d", 30));
    }

    #[test]
    fn long_commands_are_cut() {
        assert_eq!(clip("äbc", 3), "äbc");
        assert_eq!(clip("äbc", 1), "ä…");
    }

    #[test]
    fn a_broken_suite_is_run_again_when_something_changed() {
        let mut r = Run {
            sha: "m1".into(),
            done: 1000,
            how: "h1".into(),
            ..Default::default()
        };
        let day = 86400;
        assert!(!r.due("h2", "m2", day, 1000 + day / 2));
        assert!(r.due("h1", "m1", day, 1000 + day));
        r.broken = Some((JobId::new("j-1"), "x".into()));
        assert!(!r.due("h1", "m1", day, 1000 + day / 2));
        assert!(r.due("h2", "m1", day, 1001));
        assert!(r.due("h1", "m2", day, 1000 + day / 2));
        assert!(!r.due("h1", "m2", day, 1001));
    }

    #[test]
    fn two_machines_are_enough_and_a_skip_is_no_failure() {
        let mut st = State::default();
        assert!(!run(&mut st, "a", Said::Fail("x".into()), 10));
        assert!(run(&mut st, "b", Said::Fail("x".into()), 20));
        let mut st = State::default();
        assert!(!run(&mut st, "a", Said::NotRun("skips itself".into()), 10));
        assert!(!run(&mut st, "b", Said::Fail("x".into()), 20));
        let r = &st.runs["x86_64 s"];
        assert!(r.broken.is_none() && r.done == 20);
        assert!(r.note.as_ref().unwrap().starts_with("never passed on b"));
    }

    #[test]
    fn settings_with_a_mistake_are_refused() {
        let known = |m: &MachineId| m.as_str() == "desk";
        let opt = |o: SuiteOptions| cfg(vec![o]).validate(known).is_err();
        assert!(cfg(vec![]).validate(known).is_ok());
        assert!(cfg(vec![]).validate(|_| false).is_err());
        assert!(opt(SuiteOptions::default()));
        let s = || SuiteOptions {
            suites: vec!["s".into()],
            ..Default::default()
        };
        assert!(!opt(s()));
        assert!(opt(SuiteOptions {
            needs: vec!["net".into()],
            ..s()
        }));
        assert!(opt(SuiteOptions {
            leave_out: Some(" ".into()),
            ..s()
        }));
        assert!(cfg(vec![s(), s()]).validate(known).is_err());
    }
}
