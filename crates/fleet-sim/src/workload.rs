//! What a simulation runs: jobs, queue entries, the true durations, and
//! the faults to inject.

use crate::prng::synth_sha;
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

/// One measured run of a command.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DurationSample {
    pub command: String,
    pub arch: Arch,
    pub accel: Accel,
    /// The host class of the machine that ran it.
    pub class: String,
    pub seconds: f64,
    pub ok: bool,
}

/// What happens to a machine for a while.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AvailKind {
    /// A health stall: the machine carries the unhealthy flag, takes nothing
    /// new, and what runs goes on.
    Stall,
    /// The machine is offline; what ran there is lost.
    Outage,
    /// Booted into the device OS for a device job; what ran there is lost.
    Away,
    /// A perf job holds a quiet lease: nothing new starts.
    Quiet,
}

/// A machine availability event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AvailEvent {
    pub machine: String,
    pub kind: AvailKind,
    /// Seconds after the start of the simulation.
    pub start_s: i64,
    pub duration_s: i64,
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
    /// the measured seconds on that class where known, else the measured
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
    fn truth_prefers_the_measured_class() {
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
}
