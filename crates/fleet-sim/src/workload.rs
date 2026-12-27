//! What a simulation runs: jobs, queue entries, the true durations, and
//! the faults to inject.

use crate::fleet::FleetModel;
use crate::history::{AvailEvent, DurationSample, History, RecordedOutcome};
use crate::prng::{synth_sha, SplitMix64};
use fleet_proto::{Accel, Arch, JobKind, PlannedCommand, Ts};
use fleet_sched::median;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// A planned command the way the simulator models one.
///
/// Every command is its own boot group: the scheduler keeps a boot group in
/// one shard, and real suites that share a kernel command line are still
/// spread over many shards (and boots) by the runner.
pub fn command(name: &str) -> PlannedCommand {
    PlannedCommand {
        name: name.to_string(),
        suite: name.split_whitespace().next().unwrap_or(name).to_string(),
        boot_group: name.to_string(),
        self_boots: false,
        needs_cargo: false,
        not_applicable: None,
        repeat: 1,
        no_retry: false,
        limit_s: None,
    }
}

/// One job to simulate, with its ground truth.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobInput {
    pub name: String,
    pub arrival: Ts,
    pub kind: JobKind,
    pub arches: Vec<Arch>,
    /// What `runtests --list` gives at the job's sha, per architecture.
    pub commands: BTreeMap<Arch, Vec<PlannedCommand>>,
    /// Commands that run while nothing else runs on their machine.
    #[serde(default)]
    pub exclusive: BTreeSet<String>,
    /// Ground truth: commands that fail every time.
    pub failing: BTreeSet<(Arch, String)>,
    /// Ground truth: commands that fail their first `n` runs, then pass.
    pub flaky: BTreeMap<(Arch, String), u32>,
    /// A synthetic full sha; jobs with the same sha share builds.
    pub sha: String,
    pub priority: i32,
    pub recorded_wall_s: Option<f64>,
    pub recorded_host: Option<String>,
    /// The lane the job is for.
    #[serde(default)]
    pub lane: Option<String>,
    /// Its owner gives up on it then.
    #[serde(default)]
    pub cancel_at: Option<Ts>,
}

impl JobInput {
    /// A job that runs the same `commands` on each of `arches`.
    pub fn new(name: &str, arrival: Ts, kind: JobKind, arches: &[Arch], commands: &[&str]) -> Self {
        let list: Vec<PlannedCommand> = commands.iter().map(|c| command(c)).collect();
        JobInput {
            name: name.to_string(),
            arrival,
            kind,
            arches: arches.to_vec(),
            commands: arches.iter().map(|a| (*a, list.clone())).collect(),
            exclusive: BTreeSet::new(),
            failing: BTreeSet::new(),
            flaky: BTreeMap::new(),
            sha: synth_sha(name),
            priority: 0,
            recorded_wall_s: None,
            recorded_host: None,
            lane: None,
            cancel_at: None,
        }
    }
}

/// One merge-queue entry to simulate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EntryInput {
    pub lane: String,
    /// A synthetic full sha.
    pub sha: String,
    pub arrival: Ts,
    /// Ground truth: a batch that holds this entry fails.
    pub bad: bool,
    pub recorded_merge: Option<Ts>,
}

/// True seconds per command and host class.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Truth {
    /// (command, arch) -> measured median seconds per (class, accel).
    table: BTreeMap<(String, Arch), Vec<(String, Accel, f64)>>,
    /// Seconds on a speed-1.0 host for a command nothing is known about.
    pub default_command_s: f64,
    /// Seconds of a cold build on a speed-1.0 builder.
    pub build_s: BTreeMap<Arch, f64>,
}

impl Truth {
    pub fn new(default_command_s: f64) -> Self {
        Truth {
            table: BTreeMap::new(),
            default_command_s,
            build_s: BTreeMap::new(),
        }
    }

    /// Sets the measured seconds of a command on one class.
    pub fn set(&mut self, command: &str, arch: Arch, class: &str, accel: Accel, seconds: f64) {
        let row = self.table.entry((command.to_string(), arch)).or_default();
        row.retain(|(c, a, _)| !(c == class && *a == accel));
        row.push((class.to_string(), accel, seconds));
    }

    /// True seconds of `command` on a host of `class` with speed `factor`:
    /// the recorded seconds on that class where known, else the recorded
    /// seconds elsewhere scaled by the speeds, else the default divided by
    /// the speed. `class_factor` gives the true speed of another class.
    pub fn seconds(
        &self,
        command: &str,
        arch: Arch,
        class: &str,
        accel: Accel,
        factor: f64,
        class_factor: &dyn Fn(&str, Accel) -> f64,
    ) -> f64 {
        let Some(row) = self.table.get(&(command.to_string(), arch)) else {
            return self.default_command_s / factor;
        };
        if let Some((_, _, s)) = row.iter().find(|(c, a, _)| c == class && *a == accel) {
            return *s;
        }
        let refs: Vec<f64> = row
            .iter()
            .map(|(c, a, s)| s * class_factor(c, *a))
            .collect();
        median(&refs).unwrap_or(self.default_command_s) / factor
    }

    pub fn build_seconds(&self, arch: Arch) -> f64 {
        self.build_s.get(&arch).copied().unwrap_or(450.0)
    }
}

/// What the recorded history achieved, for comparison.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Recorded {
    pub merges: usize,
    pub span_s: f64,
    pub mean_add_to_merge_s: Option<f64>,
    pub batches: usize,
    pub mean_batch_total_s: Option<f64>,
    /// Entries the ledger mentions that were never part of a tested batch;
    /// they are not simulated.
    pub untested_entries: usize,
    /// Lane runs too short to be real runs; they are not simulated.
    pub aborted_jobs: usize,
}

/// Everything one simulation runs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Workload {
    /// Commands of queue batches that run while nothing else runs on their
    /// machine.
    #[serde(default)]
    pub queue_exclusive: BTreeSet<String>,
    pub jobs: Vec<JobInput>,
    pub entries: Vec<EntryInput>,
    /// The command set of a queue batch job, per architecture.
    pub queue_commands: BTreeMap<Arch, Vec<PlannedCommand>>,
    pub truth: Truth,
    /// Past runs the scheduler knows from the start.
    pub samples: Vec<DurationSample>,
    /// Image sets already on a machine: (machine, sha, arch).
    pub warm: Vec<(String, String, Arch)>,
    pub availability: Vec<AvailEvent>,
    pub recorded: Recorded,
}

fn mean(xs: &[f64]) -> Option<f64> {
    if xs.is_empty() {
        None
    } else {
        Some(xs.iter().sum::<f64>() / xs.len() as f64)
    }
}

impl Workload {
    /// The first arrival, or 0 for an empty workload.
    pub fn start(&self) -> Ts {
        self.jobs
            .iter()
            .map(|j| j.arrival)
            .chain(self.entries.iter().map(|e| e.arrival))
            .min()
            .unwrap_or(0)
    }

    /// Builds the workload a recorded history describes.
    ///
    /// - Lane runs become lane jobs of as many commands as the history says
    ///   (4 where it does not), drawn from the recorded command list.
    /// - Each tested queue entry becomes an entry that arrives at its first
    ///   mention; it is bad when it failed alone and never merged.
    /// - A queue batch job runs the whole recorded command list on both
    ///   architectures.
    pub fn from_history(h: &History, fleet: &FleetModel, seed: u64) -> Self {
        let mut rng = SplitMix64::new(seed ^ 0x5eed_0f_a_10ad);
        let mut w = Workload {
            truth: Truth::new(30.0),
            ..Default::default()
        };
        // True seconds: the median per (command, arch, class, accel).
        let mut by: BTreeMap<(String, Arch, String, Accel), Vec<f64>> = BTreeMap::new();
        for s in h.samples.iter().filter(|s| s.ok) {
            by.entry((s.command.clone(), s.arch, s.class.clone(), s.accel))
                .or_default()
                .push(s.seconds);
        }
        for ((cmd, arch, class, accel), secs) in &by {
            if let Some(m) = median(secs) {
                w.truth.set(cmd, *arch, class, *accel, m);
            }
        }
        w.samples = h.samples.iter().filter(|s| s.ok).cloned().collect();
        // Cold builds: cache hits take a second or two and say nothing.
        let cold =
            |xs: Vec<f64>| median(&xs.into_iter().filter(|s| *s >= 30.0).collect::<Vec<_>>());
        if let Some(s) = cold(h.batches.iter().filter_map(|b| b.build_x86_s).collect()) {
            w.truth.build_s.insert(Arch::X86_64, s);
        }
        if let Some(s) = cold(h.batches.iter().filter_map(|b| b.build_a64_s).collect()) {
            w.truth.build_s.insert(Arch::Aarch64, s);
        }
        // The command pools.
        let fallback: Vec<String> = h
            .plans
            .values()
            .max_by_key(|p| p.len())
            .cloned()
            .unwrap_or_else(|| (0..40).map(|i| format!("suite-{i:02}")).collect());
        for arch in Arch::ALL {
            let names = h.plans.get(&arch).unwrap_or(&fallback);
            w.queue_commands
                .insert(arch, names.iter().map(|n| command(n)).collect());
        }
        // Lane runs.
        for (i, j) in h.jobs.iter().enumerate() {
            if j.wall_s < 5.0 {
                w.recorded.aborted_jobs += 1;
                continue;
            }
            let pool = &w.queue_commands[&j.arch];
            let n = (j.suites.unwrap_or(4).max(1) as usize).min(pool.len());
            let mut picked: BTreeSet<usize> = BTreeSet::new();
            while picked.len() < n {
                picked.insert(rng.below(pool.len()));
            }
            let name = format!("lane-{}-{i:04}", j.arch.as_str());
            w.jobs.push(JobInput {
                sha: synth_sha(&name),
                name,
                arrival: j.arrival,
                kind: JobKind::LaneRun,
                arches: vec![j.arch],
                commands: [(j.arch, picked.iter().map(|&k| pool[k].clone()).collect())].into(),
                exclusive: BTreeSet::new(),
                failing: BTreeSet::new(),
                flaky: BTreeMap::new(),
                priority: 0,
                recorded_wall_s: Some(j.wall_s),
                recorded_host: j.host.clone(),
                lane: None,
                cancel_at: None,
            });
        }
        // Queue entries.
        let mut waits = Vec::new();
        for (i, e) in h.entries.iter().enumerate() {
            if !e.tested {
                w.recorded.untested_entries += 1;
                continue;
            }
            if let Some(m) = e.merged_at {
                waits.push((m - e.arrival) as f64);
            }
            w.entries.push(EntryInput {
                lane: e.lane.clone(),
                sha: synth_sha(&format!("{}#{i}", e.lane)),
                arrival: e.arrival,
                bad: e.outcome == RecordedOutcome::Failed,
                recorded_merge: e.merged_at,
            });
        }
        w.entries.sort_by(|a, b| a.arrival.cmp(&b.arrival));
        w.recorded.merges = waits.len();
        w.recorded.mean_add_to_merge_s = mean(&waits);
        let first = w.entries.first().map(|e| e.arrival);
        let last = h
            .entries
            .iter()
            .filter_map(|e| e.merged_at.or(e.removed_at))
            .chain(h.batches.iter().map(|b| b.start))
            .max();
        if let (Some(a), Some(b)) = (first, last) {
            w.recorded.span_s = (b - a).max(0) as f64;
        }
        w.recorded.batches = h.batches.len();
        w.recorded.mean_batch_total_s = mean(
            &h.batches
                .iter()
                .filter_map(|b| b.total_s)
                .collect::<Vec<_>>(),
        );
        w.availability = h.availability.clone();
        w.availability.extend(fleet.availability.iter().cloned());
        w
    }
}

/// A fault the simulator injects.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum FaultKind {
    /// A shard does not run one of its commands and reports nothing for it.
    DropCommand,
    /// A shard's final `overall:` / `runtests rc=` lines are missing.
    OmitFinal,
    /// A shard reports one guest boot too many.
    WrongBoots,
    /// The worker's machine dies while the shard runs.
    WorkerDeath,
    /// The shard ends with an infrastructure failure.
    Infra,
    /// One command of a job fails its first run and passes afterwards.
    Flaky,
    /// The plan step returns an empty command list.
    EmptyPlan,
    /// One command of a job fails every time (ground truth: the job is bad).
    FailCommand,
}

impl FaultKind {
    pub const ALL: [FaultKind; 8] = [
        FaultKind::DropCommand,
        FaultKind::OmitFinal,
        FaultKind::WrongBoots,
        FaultKind::WorkerDeath,
        FaultKind::Infra,
        FaultKind::Flaky,
        FaultKind::EmptyPlan,
        FaultKind::FailCommand,
    ];

    pub fn name(self) -> &'static str {
        match self {
            FaultKind::DropCommand => "drop-command",
            FaultKind::OmitFinal => "omit-final",
            FaultKind::WrongBoots => "wrong-boots",
            FaultKind::WorkerDeath => "worker-death",
            FaultKind::Infra => "infra",
            FaultKind::Flaky => "flaky",
            FaultKind::EmptyPlan => "empty-plan",
            FaultKind::FailCommand => "fail-command",
        }
    }

    /// True for faults that hit one shard; the others hit a whole job.
    pub fn per_shard(self) -> bool {
        matches!(
            self,
            FaultKind::DropCommand
                | FaultKind::OmitFinal
                | FaultKind::WrongBoots
                | FaultKind::WorkerDeath
                | FaultKind::Infra
        )
    }
}

/// A fault with how often it strikes.
///
/// Text form: `<kind>[:always][@<rate>]`, for example `drop-command`,
/// `omit-final@0.2` or `drop-command:always`.
///
/// - A per-shard fault hits first attempts only, each with probability
///   `rate`; the re-planned shard is clean, so the job can still reach its
///   true verdict. With `:always` it hits every attempt, so no shard ever
///   reports properly.
/// - A per-job fault hits each job with probability `rate`. `flaky:always`
///   fails the command twice (the most the flaky rule forgives).
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Fault {
    pub kind: FaultKind,
    pub rate: f64,
    pub persistent: bool,
}

impl Fault {
    pub fn new(kind: FaultKind) -> Self {
        Fault {
            kind,
            rate: 1.0,
            persistent: false,
        }
    }

    pub fn always(kind: FaultKind) -> Self {
        Fault {
            kind,
            rate: 1.0,
            persistent: true,
        }
    }

    pub fn rate(mut self, rate: f64) -> Self {
        self.rate = rate;
        self
    }
}

impl std::str::FromStr for Fault {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let (head, rate) = match s.split_once('@') {
            Some((h, r)) => {
                let rate: f64 = r.parse().map_err(|_| format!("bad fault rate {r:?}"))?;
                if !(0.0..=1.0).contains(&rate) {
                    return Err(format!("fault rate {rate} is not in 0..=1"));
                }
                (h, rate)
            }
            None => (s, 1.0),
        };
        let (name, persistent) = match head.strip_suffix(":always") {
            Some(n) => (n, true),
            None => (head, false),
        };
        let kind = FaultKind::ALL
            .into_iter()
            .find(|k| k.name() == name)
            .ok_or_else(|| {
                let names: Vec<&str> = FaultKind::ALL.iter().map(|k| k.name()).collect();
                format!("unknown fault {name:?} (want one of: {})", names.join(", "))
            })?;
        Ok(Fault {
            kind,
            rate,
            persistent,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::{parse_batchq, parse_lanes, parse_runtests};

    #[test]
    fn fault_text_form() {
        assert_eq!(
            "drop-command".parse(),
            Ok(Fault::new(FaultKind::DropCommand))
        );
        assert_eq!(
            "omit-final@0.25".parse(),
            Ok(Fault::new(FaultKind::OmitFinal).rate(0.25))
        );
        assert_eq!(
            "wrong-boots:always".parse(),
            Ok(Fault::always(FaultKind::WrongBoots))
        );
        assert!("nonsense".parse::<Fault>().is_err());
        assert!("infra@2".parse::<Fault>().is_err());
        for k in FaultKind::ALL {
            assert_eq!(k.name().parse::<Fault>().unwrap().kind, k);
        }
    }

    #[test]
    fn truth_prefers_the_recorded_class() {
        let mut t = Truth::new(30.0);
        t.set("c", Arch::Aarch64, "mac", Accel::Hvf, 10.0);
        let speed = |class: &str, _: Accel| if class == "mac" { 1.0 } else { 0.5 };
        assert_eq!(
            t.seconds("c", Arch::Aarch64, "mac", Accel::Hvf, 1.0, &speed),
            10.0
        );
        // Elsewhere: scaled by the speeds.
        assert_eq!(
            t.seconds("c", Arch::Aarch64, "pi", Accel::Kvm, 0.5, &speed),
            20.0
        );
        // Unknown command: the default over the speed.
        assert_eq!(
            t.seconds("d", Arch::Aarch64, "pi", Accel::Kvm, 0.5, &speed),
            60.0
        );
        assert_eq!(t.build_seconds(Arch::X86_64), 450.0);
    }

    #[test]
    fn workload_from_synthetic_history() {
        let mut h = parse_batchq(
            "\
03-10:00 testing [good bad ] on 11111111 -> 22222222
03-10:30 timing: build x86 300s a64 250s; tests x86 900s/3 shards a64 800s/3 shards; total 1800s
03-10:30 batch of 2 failed, splitting
03-10:31 testing [good ] on 11111111 -> 33333333
03-11:00 MERGED [good ] main=33333333 (tested x86_64+aarch64)
03-11:01 testing [bad ] on 33333333 -> 44444444
03-11:30 FAILED alone: bad abcdef01 (1 of 2)
03-11:31 skip ghost 0123abcd: branch lane/ghost missing
",
            1_000_000,
        );
        h.merge(parse_lanes(
            "1300000 mac 100 2\n1300100 mac 1 2\n",
            Arch::Aarch64,
        ));
        h.merge(parse_runtests(
            "runtests: arch=aarch64 accel=hvf shards=2\n=== /bin/a: RC=0 [ok, 5.0s] fails=0\n=== /bin/b: RC=0 [ok, 7.0s] fails=0\n=== /bin/c: RC=1 [ok, 9.0s] fails=1 x\n",
        ));
        let w = Workload::from_history(&h, &FleetModel::default(), 1);
        assert_eq!(w.entries.len(), 2);
        assert_eq!(w.recorded.untested_entries, 1);
        let bad = w.entries.iter().find(|e| e.lane == "bad").unwrap();
        assert!(bad.bad && bad.recorded_merge.is_none());
        let good = w.entries.iter().find(|e| e.lane == "good").unwrap();
        assert!(!good.bad);
        assert_eq!(w.recorded.merges, 1);
        assert_eq!(w.recorded.mean_add_to_merge_s, Some(3600.0));
        assert_eq!(w.recorded.mean_batch_total_s, Some(1800.0));
        assert_eq!(w.truth.build_seconds(Arch::X86_64), 300.0);
        assert_eq!(w.truth.build_seconds(Arch::Aarch64), 250.0);
        // One real lane run, one aborted.
        assert_eq!(w.jobs.len(), 1);
        assert_eq!(w.recorded.aborted_jobs, 1);
        assert_eq!(w.jobs[0].commands[&Arch::Aarch64].len(), 2);
        assert_eq!(w.jobs[0].recorded_wall_s, Some(100.0));
        // x86_64 has no recorded list of its own: it borrows the other.
        assert_eq!(w.queue_commands[&Arch::X86_64].len(), 3);
        // Only passing runs are duration truth.
        assert_eq!(w.samples.len(), 2);
        assert_eq!(w.start(), 1_000_000 + 2 * 86_400 + 10 * 3600);
    }
}
