//! Built-in synthetic scenarios.

use crate::engine::{Sim, SimConfig};
use crate::fleet::FleetModel;
use crate::history::{AvailEvent, AvailKind, DurationSample};
use crate::prng::synth_sha;
use crate::workload::{command, EntryInput, JobInput, Truth, Workload};
use fleet_proto::{Accel, Arch, JobKind, Verdict};

/// A scenario: a fleet, a workload, and what must hold afterwards.
pub struct Scenario {
    pub name: &'static str,
    pub about: &'static str,
    pub fleet: FleetModel,
    pub workload: Workload,
    pub config: SimConfig,
    /// Returns what did not hold; empty means the scenario passed.
    pub check: fn(&Sim) -> Vec<String>,
}

impl Scenario {
    pub const NAMES: [&'static str; 8] = [
        "mac-busy",
        "queue-culprit",
        "faults",
        "availability",
        "exclusives",
        "exclusives-off",
        "queue-exclusives",
        "queue-exclusives-before",
    ];

    pub fn by_name(name: &str, seed: u64) -> Option<Scenario> {
        let mut s = match name {
            "mac-busy" => mac_busy(),
            "mac-alone-busy" => mac_alone_busy(None, false),
            "mac-alone-busy-overflow" => mac_alone_busy(Some(fleet_sched::BuildKind::Warm), true),
            "mac-alone-busy-overflow-cold" => {
                mac_alone_busy(Some(fleet_sched::BuildKind::Cold), true)
            }
            "mac-busy-overflow" => mac_busy_overflow(Some(fleet_sched::BuildKind::Warm)),
            "exclusives" => exclusives(8, true),
            "exclusives-off" => exclusives(8, false),
            "queue-exclusives" => queue_exclusives(false),
            "queue-exclusives-before" => queue_exclusives(true),
            "queue-culprit" => queue_culprit(),
            "faults" => faults(),
            "availability" => availability(),
            _ => return None,
        };
        s.config.seed = seed;
        Some(s)
    }

    /// Runs the scenario to its end.
    pub fn run(&self) -> Sim {
        let mut sim = Sim::new(&self.fleet, self.workload.clone(), self.config.clone());
        sim.run();
        sim
    }
}

/// Makes `names` known to both the ground truth and the scheduler's
/// history: `secs` on the Mac under HVF and on the desktop under KVM.
fn known(w: &mut Workload, names: &[String], secs: f64) {
    for n in names {
        for (arch, class, accel) in [
            (Arch::Aarch64, "mac", Accel::Hvf),
            (Arch::X86_64, "desktop", Accel::Kvm),
        ] {
            w.truth.set(n, arch, class, accel, secs);
            w.samples.push(DurationSample {
                command: n.clone(),
                arch,
                accel,
                class: class.to_string(),
                seconds: secs,
                ok: true,
            });
        }
    }
}

fn names(prefix: &str, n: usize) -> Vec<String> {
    (1..=n).map(|i| format!("{prefix}-{i:02}")).collect()
}

fn job(name: &str, arrival: i64, kind: JobKind, arches: &[Arch], cmds: &[String]) -> JobInput {
    let refs: Vec<&str> = cmds.iter().map(String::as_str).collect();
    JobInput::new(name, arrival, kind, arches, &refs)
}

/// How long the Mac is held in [`mac_busy`], seconds.
pub const MAC_HOLD_S: f64 = 3.0 * 3600.0;
/// When the nine lane runs of [`mac_busy`] arrive, seconds.
pub const MAC_BUSY_ARRIVAL_S: i64 = 600;

/// The 2026-12-21 situation of design section 1: nine aarch64 lane runs
/// arrive while every guest slot of the Mac is taken for hours and both
/// Pis and the laptop are idle. The old farm let all nine wait for the
/// Mac; here they must spread to the Pis.
fn mac_busy() -> Scenario {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let hold = names("hold", 12);
    known(&mut w, &hold, MAC_HOLD_S);
    let tests = names("t", 6);
    known(&mut w, &tests, 200.0);
    let holder = job(
        "mac-holder",
        0,
        JobKind::QueueBatch,
        &[Arch::Aarch64],
        &hold,
    );
    // The Mac already has the holder's images: it starts there at once.
    w.warm
        .push(("mac".to_string(), holder.sha.clone(), Arch::Aarch64));
    w.jobs.push(holder);
    for i in 1..=9 {
        w.jobs.push(job(
            &format!("run-{i}"),
            MAC_BUSY_ARRIVAL_S,
            JobKind::LaneRun,
            &[Arch::Aarch64],
            &tests,
        ));
    }
    Scenario {
        name: "mac-busy",
        about: "9 aarch64 lane runs arrive while the Mac is full; they must spread to the Pis",
        fleet: FleetModel::default(),
        workload: w,
        config: SimConfig::default(),
        check: check_mac_busy,
    }
}

/// `mac-busy` with pi1 as an overflow builder whose every build is of
/// `kind` (warm 372 s, large 1602 s, cold 6535 s: one Pi's measured times).
pub fn mac_busy_overflow(kind: Option<fleet_sched::BuildKind>) -> Scenario {
    use fleet_sched::BuildKind::*;
    let mut s = mac_busy();
    s.name = "mac-busy-overflow";
    s.about = "mac-busy with pi1 as an overflow builder: it builds when that is done sooner";
    let pi = s
        .fleet
        .machines
        .iter_mut()
        .find(|m| m.name == "pi1")
        .expect("the model has a pi1");
    pi.tags.push(fleet_proto::MachineTag::OverflowBuilderA64);
    pi.has_cargo = true;
    s.config.overflow_kind = kind;
    s.config.sched.build_seeds = [(Warm, 372.0), (Large, 1602.0), (Cold, 6535.0)]
        .into_iter()
        .map(|(kind, seconds)| fleet_sched::BuildSeed {
            machine: fleet_proto::MachineId::new("pi1"),
            kind,
            seconds,
        })
        .collect();
    s
}

/// `mac-busy` on a day the desktop builds no aarch64 (drained, or full of
/// x86_64 work): the Mac is the only regular aarch64 builder and it is
/// full. With `overflow`, pi1 is an overflow builder of `kind`.
pub fn mac_alone_busy(kind: Option<fleet_sched::BuildKind>, overflow: bool) -> Scenario {
    let mut s = if overflow {
        mac_busy_overflow(kind)
    } else {
        mac_busy()
    };
    s.name = "mac-alone-busy";
    s.about = "mac-busy without the desktop as an aarch64 builder";
    for m in s.fleet.machines.iter_mut().filter(|m| m.name == "desktop") {
        m.tags.retain(|t| *t != fleet_proto::MachineTag::BuilderA64);
    }
    s.check = |_| Vec::new();
    s
}

fn check_mac_busy(sim: &Sim) -> Vec<String> {
    let mut bad = Vec::new();
    let jobs = sim.jobs();
    let Some(holder) = jobs.iter().find(|j| j.name == "mac-holder") else {
        return vec!["no holder job".to_string()];
    };
    if holder.shards_on.get("mac") != Some(&12) {
        bad.push(format!(
            "the holder should fill the Mac, ran on {:?}",
            holder.shards_on
        ));
    }
    let freed = holder.finished.unwrap_or(i64::MAX);
    let runs: Vec<_> = jobs.iter().filter(|j| j.name.starts_with("run-")).collect();
    let on = |m: &str| -> u32 { runs.iter().filter_map(|j| j.shards_on.get(m)).sum() };
    if on("pi1") == 0 || on("pi2") == 0 {
        bad.push(format!(
            "both Pis should take runs: pi1 {} pi2 {}",
            on("pi1"),
            on("pi2")
        ));
    }
    if on("laptop") != 0 {
        bad.push("the laptop cannot run aarch64 guests".to_string());
    }
    for j in &runs {
        if j.verdict != Some(Verdict::Pass) {
            bad.push(format!("{} ended {:?} ({:?})", j.name, j.verdict, j.note));
        }
        // The old farm: every run waits until the Mac is free.
        match j.first_start {
            Some(t) if t < freed => {}
            other => bad.push(format!(
                "{} waited for the Mac (first shard at {other:?})",
                j.name
            )),
        }
    }
    let v = sim.verdict_report();
    if !v.ok() {
        bad.push(format!(
            "verdicts contradict the truth: {:?} {:?}",
            v.false_pass, v.false_fail
        ));
    }
    bad
}

/// Eight lanes arrive at the queue; one is bad. The queue must find it by
/// splitting, strike it out, and merge the other seven.
fn queue_culprit() -> Scenario {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let cmds = names("q", 12);
    known(&mut w, &cmds, 60.0);
    for arch in Arch::ALL {
        w.queue_commands
            .insert(arch, cmds.iter().map(|c| command(c)).collect());
    }
    for i in 1..=8 {
        let lane = format!("lane{i}");
        w.entries.push(EntryInput {
            sha: synth_sha(&lane),
            lane,
            arrival: i,
            bad: i == 5,
            recorded_merge: None,
        });
    }
    Scenario {
        name: "queue-culprit",
        about: "8 lanes, one bad: the culprit is struck out, the other 7 merge",
        fleet: FleetModel::default(),
        workload: w,
        config: SimConfig::default(),
        check: check_queue_culprit,
    }
}

fn check_queue_culprit(sim: &Sim) -> Vec<String> {
    let q = sim.queue_report();
    let mut bad = Vec::new();
    if q.merged != 7 {
        bad.push(format!("7 lanes should merge, {} did", q.merged));
    }
    if q.culprits != ["lane5"] {
        bad.push(format!(
            "the culprit should be lane5, found {:?}",
            q.culprits
        ));
    }
    if !q.bad_merged.is_empty() || !q.good_struck.is_empty() {
        bad.push(format!(
            "wrong outcomes: bad merged {:?}, good struck {:?}",
            q.bad_merged, q.good_struck
        ));
    }
    if q.paused {
        bad.push(format!("the queue paused: {:?}", q.pause_reason));
    }
    if !sim.verdict_report().ok() {
        bad.push("a batch verdict contradicts the truth".to_string());
    }
    bad
}

/// `n` full lane runs at once, on both architectures, the way they came on
/// 2026-12-22: about 170 minutes of guests per architecture and run, and two
/// short commands that depend on timing. With `alone` these two run while
/// nothing else runs on their machine. Two runs share a commit.
pub fn exclusives(n: usize, alone: bool) -> Scenario {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let tests = names("t", 60);
    known(&mut w, &tests, 170.0);
    let timing = names("timing", 2);
    known(&mut w, &timing, 15.0);
    let all: Vec<String> = timing.iter().chain(&tests).cloned().collect();
    for i in 0..n {
        let mut j = job(
            &format!("run-{}", i + 1),
            i as i64 * 60,
            JobKind::LaneRun,
            &Arch::ALL,
            &all,
        );
        j.sha = synth_sha(&format!("commit-{}", i / 2));
        if alone {
            j.exclusive = timing.iter().cloned().collect();
        }
        w.jobs.push(j);
    }
    Scenario {
        name: "exclusives",
        about: "8 full lane runs at once, each with commands that run alone on their machine",
        fleet: FleetModel::default(),
        workload: w,
        config: SimConfig::default(),
        check: |sim| {
            let mut bad = Vec::new();
            for j in sim.jobs() {
                if j.verdict != Some(Verdict::Pass) {
                    bad.push(format!("{} ended {:?} ({:?})", j.name, j.verdict, j.note));
                }
            }
            let q = sim.quiet_report();
            if q.not_alone > 0 {
                bad.push(format!(
                    "{} starts beside a shard that runs alone",
                    q.not_alone
                ));
            }
            bad
        },
    }
}

/// The merge queue on 2026-12-22: six lanes come in while full lane runs
/// keep every machine busy, each with an aarch64 half the desktop emulates,
/// and with new commands nobody has a time for. A batch has two short x86_64
/// commands that run alone. `before` is the scheduler up to 0.2.6.
pub fn queue_exclusives(before: bool) -> Scenario {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let batch = names("q", 40);
    known(&mut w, &batch, 60.0);
    let timing = names("timing", 2);
    known(&mut w, &timing, 30.0);
    for arch in Arch::ALL {
        let mut all: Vec<String> = batch.clone();
        if arch == Arch::X86_64 {
            all.extend(timing.iter().cloned());
        }
        w.queue_commands
            .insert(arch, all.iter().map(|c| command(c)).collect());
    }
    w.queue_exclusive = timing.into_iter().collect();
    for i in 1..=6 {
        let lane = format!("lane{i}");
        w.entries.push(EntryInput {
            sha: synth_sha(&lane),
            lane,
            arrival: 1800 + i * 600,
            bad: false,
            recorded_merge: None,
        });
    }
    let tests = names("t", 50);
    known(&mut w, &tests, 170.0);
    for i in 0..8 {
        // Estimated at a minute, and they take seven.
        let new = names(&format!("new{i}"), 3);
        for n in &new {
            w.truth.set(n, Arch::X86_64, "desktop", Accel::Kvm, 420.0);
        }
        let all: Vec<String> = tests.iter().chain(&new).cloned().collect();
        w.jobs.push(job(
            &format!("run-{}", i + 1),
            i * 900,
            JobKind::LaneRun,
            &Arch::ALL,
            &all,
        ));
    }
    let mut config = SimConfig::default();
    if before {
        config.sched.before_0_2_7();
    }
    Scenario {
        name: "queue-exclusives",
        about: "6 lanes in the queue beside full lane runs; batches have commands that run alone",
        fleet: FleetModel::default(),
        workload: w,
        config,
        check: |sim| {
            let q = sim.queue_report();
            let mut bad = Vec::new();
            if q.merged != 6 {
                bad.push(format!("6 lanes should merge, {} did", q.merged));
            }
            for j in sim.jobs().iter().filter(|j| j.name.starts_with("run-")) {
                if j.verdict != Some(Verdict::Pass) {
                    bad.push(format!("{} ended {:?} ({:?})", j.name, j.verdict, j.note));
                }
            }
            if sim.quiet_report().not_alone > 0 {
                bad.push("something started beside a shard that runs alone".to_string());
            }
            bad
        },
    }
}

/// Six two-architecture jobs for fault injection (`--inject`).
fn faults() -> Scenario {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let cmds = names("f", 10);
    known(&mut w, &cmds, 120.0);
    for i in 1..=6 {
        w.jobs.push(job(
            &format!("job-{i}"),
            i * 30,
            JobKind::LaneRun,
            &Arch::ALL,
            &cmds,
        ));
    }
    Scenario {
        name: "faults",
        about:
            "6 jobs on both architectures; inject faults and no verdict may contradict the truth",
        fleet: FleetModel::default(),
        workload: w,
        config: SimConfig::default(),
        check: |sim| {
            let v = sim.verdict_report();
            let mut bad = Vec::new();
            if !v.ok() {
                bad.push(format!(
                    "false PASS {:?}, false FAIL {:?}",
                    v.false_pass, v.false_fail
                ));
            }
            if v.unfinished > 0 {
                bad.push(format!("{} job(s) never got a verdict", v.unfinished));
            }
            bad
        },
    }
}

/// Jobs keep arriving while the Mac stalls, the desktop has an outage, the
/// laptop is away for a device job and a perf job holds pi1 quiet.
fn availability() -> Scenario {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let cmds = names("a", 8);
    known(&mut w, &cmds, 150.0);
    for i in 0..12 {
        w.jobs.push(job(
            &format!("job-{:02}", i + 1),
            i * 600,
            JobKind::LaneRun,
            &Arch::ALL,
            &cmds,
        ));
    }
    let ev = |machine: &str, kind, start_s, duration_s| AvailEvent {
        machine: machine.to_string(),
        kind,
        start_s,
        duration_s,
    };
    w.availability = vec![
        ev("mac", AvailKind::Stall, 900, 1800),
        ev("desktop", AvailKind::Outage, 2400, 900),
        ev("laptop", AvailKind::Away, 1200, 2400),
        ev("pi1", AvailKind::Quiet, 300, 3600),
    ];
    Scenario {
        name: "availability",
        about: "a Mac stall, a desktop outage, the laptop away and a quiet lease on pi1",
        fleet: FleetModel::default(),
        workload: w,
        config: SimConfig::default(),
        check: |sim| {
            let v = sim.verdict_report();
            let mut bad = Vec::new();
            if !v.ok() {
                bad.push(format!(
                    "false PASS {:?}, false FAIL {:?}",
                    v.false_pass, v.false_fail
                ));
            }
            if v.pass != v.jobs {
                bad.push(format!(
                    "{} of {} jobs passed; every job should survive the events",
                    v.pass, v.jobs
                ));
            }
            bad
        },
    }
}
