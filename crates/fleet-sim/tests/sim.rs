//! End-to-end tests of the simulator against fleet-sched and fleet-queue.

use fleet_proto::{Arch, JobKind, Verdict};
use fleet_sim::scenario::{MAC_BUSY_ARRIVAL_S, MAC_HOLD_S};
use fleet_sim::workload::command;
use fleet_sim::{
    parse_batchq, parse_lanes, parse_runtests, Fault, FaultKind, FleetModel, JobInput, Scenario,
    Sim, SimConfig, Truth, Workload,
};

fn run_faults(faults: Vec<Fault>, seed: u64) -> Sim {
    let mut s = Scenario::by_name("faults", seed).unwrap();
    s.config.faults = faults;
    s.run()
}

/// A fault that hits first attempts only: the re-planned or re-placed shard
/// is clean, so every job still reaches its true verdict, PASS, and never
/// through the defective report.
#[test]
fn transient_shard_faults_recover_without_a_false_pass() {
    for kind in [
        FaultKind::DropCommand,
        FaultKind::OmitFinal,
        FaultKind::WrongBoots,
        FaultKind::Infra,
    ] {
        let sim = run_faults(vec![Fault::new(kind)], 3);
        let v = sim.verdict_report();
        assert!(v.faults_applied[kind.name()] > 0, "{kind:?} was injected");
        assert!(v.ok(), "{kind:?}: {:?} {:?}", v.false_pass, v.false_fail);
        assert_eq!((v.pass, v.unfinished), (6, 0), "{kind:?}: {v:?}");
        for j in sim.jobs() {
            assert_eq!(j.truth_missing, 0, "{kind:?}: every command really ran");
        }
    }
}

/// A fault on every attempt: no shard ever reports properly, so no job may
/// pass. The ledger gives up with an infra error instead.
#[test]
fn persistent_shard_faults_never_pass() {
    for kind in [
        FaultKind::DropCommand,
        FaultKind::OmitFinal,
        FaultKind::WrongBoots,
        FaultKind::WorkerDeath,
        FaultKind::Infra,
    ] {
        let sim = run_faults(vec![Fault::always(kind)], 3);
        let v = sim.verdict_report();
        assert!(v.ok(), "{kind:?}: {:?}", v.false_pass);
        assert_eq!(v.pass, 0, "{kind:?} must never pass: {v:?}");
        assert_eq!(v.fail, 0, "{kind:?} is no test failure");
        assert_eq!((v.infra_error, v.unfinished), (6, 0), "{kind:?}: {v:?}");
    }
}

#[test]
fn partial_fault_rates_never_give_a_wrong_verdict() {
    for seed in 1..=4 {
        let sim = run_faults(
            vec![
                Fault::new(FaultKind::DropCommand).rate(0.3),
                Fault::new(FaultKind::OmitFinal).rate(0.2),
                Fault::new(FaultKind::WrongBoots).rate(0.2),
                Fault::new(FaultKind::Infra).rate(0.2),
                Fault::new(FaultKind::WorkerDeath).rate(0.05),
                Fault::new(FaultKind::Flaky).rate(0.5),
                Fault::new(FaultKind::FailCommand).rate(0.3),
            ],
            seed,
        );
        let v = sim.verdict_report();
        assert!(v.ok(), "seed {seed}: {:?} {:?}", v.false_pass, v.false_fail);
        assert_eq!(v.unfinished, 0, "seed {seed}");
        for j in sim.jobs() {
            if j.truth_failing {
                assert_ne!(j.verdict, Some(Verdict::Pass), "seed {seed}: {}", j.name);
            }
        }
    }
}

#[test]
fn worker_death_mid_task_is_retried_elsewhere() {
    let sim = run_faults(vec![Fault::new(FaultKind::WorkerDeath).rate(0.1)], 5);
    let v = sim.verdict_report();
    assert!(v.faults_applied["worker-death"] > 0);
    assert!(v.ok(), "{:?}", v.false_pass);
    assert_eq!(v.unfinished, 0);
    assert_eq!(v.fail, 0, "a dead worker is never a test failure");
    assert!(v.pass > 0, "some jobs survive: {v:?}");
}

#[test]
fn flaky_command_passes_as_flaky_ok() {
    for fault in [
        Fault::new(FaultKind::Flaky),
        Fault::always(FaultKind::Flaky),
    ] {
        let sim = run_faults(vec![fault], 2);
        let v = sim.verdict_report();
        assert!(v.ok());
        assert_eq!((v.pass, v.flaky_ok), (6, 6), "{v:?}");
    }
}

#[test]
fn failing_command_fails_with_its_culprit() {
    let sim = run_faults(vec![Fault::new(FaultKind::FailCommand)], 2);
    let v = sim.verdict_report();
    assert!(v.ok());
    assert_eq!(v.fail, 6);
    for j in sim.jobs() {
        assert!(
            !j.culprits.is_empty(),
            "{} names its failing command",
            j.name
        );
        assert!(j.truth_failing);
    }
}

#[test]
fn empty_plan_is_an_error_never_a_pass() {
    let sim = run_faults(vec![Fault::new(FaultKind::EmptyPlan)], 2);
    let v = sim.verdict_report();
    assert!(v.ok());
    assert_eq!((v.pass, v.infra_error), (0, 6));
    for j in sim.jobs() {
        assert!(
            j.note.as_deref().unwrap_or("").contains("empty"),
            "{:?}",
            j.note
        );
        assert!(j.shards_on.is_empty(), "nothing ran");
    }
}

/// Design section 1, 2026-12-21: nine aarch64 runs arrive while the Mac is
/// full. They must spread to the Pis instead of waiting for the Mac.
#[test]
fn mac_busy_runs_spread_to_the_pis() {
    let s = Scenario::by_name("mac-busy", 1).unwrap();
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new());
    let jobs = sim.jobs();
    let holder = jobs.iter().find(|j| j.name == "mac-holder").unwrap();
    let freed = holder.finished.unwrap();
    assert!(
        (freed - holder.created) as f64 > MAC_HOLD_S * 0.8,
        "the Mac stays busy for hours"
    );
    let runs: Vec<_> = jobs.iter().filter(|j| j.name.starts_with("run-")).collect();
    assert_eq!(runs.len(), 9);
    let pi: u32 = runs
        .iter()
        .flat_map(|j| j.shards_on.iter())
        .filter(|(m, _)| m.starts_with("pi"))
        .map(|(_, n)| n)
        .sum();
    assert!(pi >= 4, "the Pis take shards: {pi}");
    for j in &runs {
        let started = j.first_start.unwrap();
        assert!(started < freed, "{} did not wait for the Mac", j.name);
        assert!(started >= sim.start_time() + MAC_BUSY_ARRIVAL_S);
    }
    // The scheduler's own balance flag stays clear.
    assert_eq!(sim.idle_report().flagged_host_seconds, 0.0);
}

#[test]
fn same_seed_same_report() {
    let json = |name: &str, seed: u64, faults: Vec<Fault>| {
        let mut s = Scenario::by_name(name, seed).unwrap();
        s.config.faults = faults;
        serde_json::to_string(&s.run().report()).unwrap()
    };
    let mix = || {
        vec![
            Fault::new(FaultKind::DropCommand).rate(0.3),
            Fault::new(FaultKind::Infra).rate(0.2),
            Fault::new(FaultKind::Flaky).rate(0.5),
        ]
    };
    for name in Scenario::NAMES {
        assert_eq!(json(name, 7, mix()), json(name, 7, mix()), "{name}");
    }
    assert_ne!(json("faults", 7, mix()), json("faults", 8, mix()));
}

#[test]
fn queue_finds_the_one_bad_lane_among_eight() {
    let s = Scenario::by_name("queue-culprit", 1).unwrap();
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new());
    let q = sim.queue_report();
    assert_eq!(q.merged, 7);
    assert_eq!(q.culprits, ["lane5"]);
    assert_eq!(q.waiting, 0);
    let bad = sim
        .entries()
        .into_iter()
        .find(|e| e.lane == "lane5")
        .unwrap();
    assert_eq!(bad.strikes, 2);
    assert!(bad.merged.is_none());
    // Batches that failed blamed a command the bad lane really breaks.
    for j in sim.jobs() {
        if j.verdict == Some(Verdict::Fail) {
            assert!(
                j.name.contains("lane5"),
                "{} failed without the bad lane",
                j.name
            );
        }
    }
    assert!(q.merges_per_day > 0.0 && q.mean_add_to_merge_s.is_some());
}

#[test]
fn queue_survives_shard_faults() {
    let mut s = Scenario::by_name("queue-culprit", 4).unwrap();
    s.config.faults = vec![
        Fault::new(FaultKind::DropCommand).rate(0.3),
        Fault::new(FaultKind::OmitFinal).rate(0.2),
        Fault::new(FaultKind::Infra).rate(0.2),
    ];
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new());
}

#[test]
fn availability_events_cost_time_but_no_verdict() {
    let s = Scenario::by_name("availability", 1).unwrap();
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new());
}

/// The whole path on synthetic logs in the three recorded formats.
#[test]
fn replay_of_synthetic_history() {
    let mut h = parse_lanes("1300400 mac 400 2\n1300900 pi:pi1 300 1\n", Arch::Aarch64);
    h.merge(parse_lanes("1300700 desk 372\n", Arch::X86_64));
    h.merge(parse_batchq(
        "\
16-01:00 testing [one two ] on 11111111 -> 22222222
16-01:40 MERGED [one two ] main=22222222 (tested x86_64+aarch64)
16-01:40 timing: build x86 120s a64 100s; tests x86 600s/2 shards a64 500s/2 shards; total 2400s
16-01:41 testing [three four ] on 22222222 -> 33333333
16-02:20 batch of 2 failed, splitting
16-02:21 testing [three ] on 22222222 -> 44444444
16-03:00 FAILED alone: three abcd1234 (1 of 2)
16-03:01 testing [four ] on 22222222 -> 55555555
16-03:40 MERGED [four ] main=55555555 (tested x86_64+aarch64)
16-03:41 testing [three ] on 55555555 -> 66666666
16-04:20 FAILED alone: three abcd1234 (2 of 2)
16-04:20 skip three abcd1234: 2 strikes
",
        0,
    ));
    for (arch, accel) in [("aarch64", "hvf"), ("x86_64", "kvm")] {
        let mut log = format!("runtests: arch={arch} accel={accel} shards=2\n");
        for i in 0..8 {
            log += &format!("=== /bin/test{i}: RC=0 [ok, {}.5s] fails=0\n", 20 + i);
        }
        log += "boots failed: 0/2; overall: PASS\nruntests rc=0 90s\n";
        h.merge(parse_runtests(&log));
    }
    assert_eq!(h.batchq.unknown + h.lanes.unknown + h.runtests.unknown, 0);
    let fleet = FleetModel::default();
    let w = Workload::from_history(&h, &fleet, 1);
    assert_eq!((w.jobs.len(), w.entries.len()), (3, 4));
    assert_eq!(w.recorded.merges, 3);
    let mut sim = Sim::new(&fleet, w, SimConfig::default());
    sim.run();
    let r = sim.report();
    assert!(r.verdicts.ok(), "{:?}", r.verdicts);
    assert_eq!(r.verdicts.unfinished, 0);
    assert_eq!(r.queue.merged, 3);
    assert_eq!(r.queue.culprits, ["three"]);
    assert_eq!(r.queue.recorded_merges, 3);
    assert!(r.queue.recorded_merges_per_day > 0.0);
    let lanes = r
        .usage
        .makespan
        .iter()
        .find(|m| m.kind == JobKind::LaneRun)
        .unwrap();
    assert_eq!((lanes.jobs, lanes.compared), (3, 3));
    assert!(r.usage.hosts.iter().any(|h| h.shards > 0));
    // The report prints.
    let text = r.to_string();
    assert!(text.contains("(a) verdicts") && text.contains("(c) merge queue"));
}

fn one_aarch64_job() -> Workload {
    let mut w = Workload {
        truth: Truth::new(30.0),
        ..Default::default()
    };
    let names: Vec<String> = (1..=6).map(|i| format!("t-{i:02}")).collect();
    for n in &names {
        w.truth
            .set(n, Arch::Aarch64, "mac", fleet_proto::Accel::Hvf, 200.0);
        w.samples.push(fleet_sim::history::DurationSample {
            command: n.clone(),
            arch: Arch::Aarch64,
            accel: fleet_proto::Accel::Hvf,
            class: "mac".to_string(),
            seconds: 200.0,
            ok: true,
        });
    }
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    w.jobs.push(JobInput::new(
        "run",
        0,
        JobKind::LaneRun,
        &[Arch::Aarch64],
        &refs,
    ));
    assert_eq!(command("t-01 x").suite, "t-01");
    w
}

/// Placement cost (design 7.2.3): one aarch64 job on an idle fleet, no host
/// has its images. A Pi can only receive the images after a builder has
/// built them, so its cost is "build on a builder + transfer + run" and
/// cannot beat the idle Mac, which builds the key anyway. The shards run on
/// the Mac.
#[test]
fn transfer_cost_counts_the_missing_build() {
    let fleet = FleetModel::default();
    let mut sim = Sim::new(&fleet, one_aarch64_job(), SimConfig::default());
    sim.run();
    let job = &sim.jobs()[0];
    assert_eq!(job.verdict, Some(Verdict::Pass));
    assert!(
        job.shards_on.keys().all(|m| m == "mac"),
        "an idle Mac that builds the key anyway should also test it: {:?}",
        job.shards_on
    );
}

/// Default backfill (design 7.2.3 and 7.2.6): with no `backfill_max_slowdown`
/// the scheduler compares finish times (`backfill_tolerance`, default 1.0),
/// so an idle slow host takes a shard only if that does not finish it later
/// than waiting for the best host. In the 2026-12-21 scenario the default
/// must be no worse than an explicit limit of 2.0.
#[test]
fn default_backfill_is_no_worse_than_a_limit() {
    let mean = |limit: Option<f64>| {
        let mut s = Scenario::by_name("mac-busy", 1).unwrap();
        s.config.sched.backfill_max_slowdown = limit;
        let sim = s.run();
        let walls: Vec<f64> = sim
            .jobs()
            .iter()
            .filter(|j| j.name.starts_with("run-"))
            .map(|j| (j.finished.unwrap() - j.created) as f64)
            .collect();
        walls.iter().sum::<f64>() / walls.len() as f64
    };
    let (unlimited, limited) = (mean(None), mean(Some(2.0)));
    assert!(
        unlimited <= limited * 1.05,
        "mean makespan {unlimited:.0} s without a limit, {limited:.0} s with 2.0"
    );
}

/// (mean lane-run makespan, max lane-run makespan, builds on pi1)
fn lane_makespan(name: &str, seed: u64) -> (f64, f64, u64) {
    let s = Scenario::by_name(name, seed).unwrap();
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new(), "{name}");
    let r = sim.usage_report();
    let row = r
        .makespan
        .iter()
        .find(|m| m.kind == fleet_proto::JobKind::LaneRun)
        .unwrap();
    let pi_builds = r
        .hosts
        .iter()
        .find(|h| h.machine == "pi1")
        .map_or(0, |h| h.builds);
    (row.mean_sim_s, row.max_sim_s, pi_builds)
}

#[test]
fn an_overflow_builder_helps_when_warm_and_changes_nothing_when_cold() {
    // The desktop can build aarch64: a regular builder that is mostly free,
    // so the Pi is hardly needed and the runs take no longer. On average:
    // which of two jobs gets a build first moves a single run by up to 10 %.
    let (mut base_sum, mut with_sum) = (0.0, 0.0);
    for seed in 1..=10 {
        let (base_mean, _, base_pi) = lane_makespan("mac-busy", seed);
        let (with_mean, _, with_pi) = lane_makespan("mac-busy-overflow", seed);
        assert_eq!(base_pi, 0);
        assert!(with_pi <= 4, "{with_pi} builds on pi1");
        base_sum += base_mean;
        with_sum += with_mean;
    }
    println!("ten seeds: {base_sum:.0} without an overflow builder, {with_sum:.0} with one");
    assert!(with_sum <= base_sum * 1.01, "{with_sum} against {base_sum}");
    for seed in [1, 2, 3] {
        // The Mac alone, and full: the Pis wait for it, unless one builds.
        let (alone_mean, alone_max, alone_pi) = lane_makespan("mac-alone-busy", seed);
        let (warm_mean, warm_max, warm_pi) = lane_makespan("mac-alone-busy-overflow", seed);
        let (cold_mean, cold_max, cold_pi) = lane_makespan("mac-alone-busy-overflow-cold", seed);
        println!(
            "seed {seed}: lane runs mean/max s: mac alone {alone_mean:.0}/{alone_max:.0}, warm pi1 {warm_mean:.0}/{warm_max:.0} ({warm_pi} builds on pi1), cold pi1 {cold_mean:.0}/{cold_max:.0} ({cold_pi} builds on pi1)"
        );
        assert_eq!(alone_pi, 0, "a Pi without the role never builds");
        assert!(warm_pi > 0, "the warm Pi builds");
        assert!(warm_mean < alone_mean, "{warm_mean} against {alone_mean}");
        // A cold Pi (6535 s a build) builds only where that is still sooner
        // than the Mac, and never makes the runs slower.
        assert!(
            cold_mean <= alone_mean * 1.03,
            "{cold_mean} against {alone_mean}"
        );
    }
}

/// (last job done, mean job, flagged idle host-seconds, quiet report)
fn exclusives(seed: u64, n: usize, alone: bool) -> (f64, f64, f64, fleet_sim::engine::QuietReport) {
    let mut s = fleet_sim::scenario::exclusives(n, alone);
    s.config.seed = seed;
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new());
    let jobs = sim.jobs();
    let end = jobs.iter().map(|j| j.finished.unwrap()).max().unwrap();
    let start = jobs.iter().map(|j| j.created).min().unwrap();
    let walls: f64 = jobs
        .iter()
        .map(|j| (j.finished.unwrap() - j.created) as f64)
        .sum();
    (
        (end - start) as f64,
        walls / jobs.len() as f64,
        sim.idle_report().flagged_host_seconds,
        sim.quiet_report(),
    )
}

/// Before the drains were shared, eight jobs at once ended 16 to 65 % later
/// for their two commands of 15 s that run alone, with 15 to 17 drains.
#[test]
fn commands_that_run_alone_cost_little_with_many_jobs() {
    for (n, seeds) in [(1, 3), (8, 3)] {
        for seed in 1..=seeds {
            let off = exclusives(seed, n, false);
            let on = exclusives(seed, n, true);
            println!(
                "{n} jobs seed {seed}: end {:.0} -> {:.0}, mean {:.0} -> {:.0}, idle {:.0} -> {:.0}, {:?}",
                off.0, on.0, off.1, on.1, off.2, on.2, on.3
            );
            assert!(on.0 <= off.0 * 1.05, "end {} against {}", on.0, off.0);
            assert!(on.1 <= off.1 * 1.05, "mean {} against {}", on.1, off.1);
            assert!(on.2 <= off.2 + 60.0, "machines idle while work waits");
            // The bound of the scheduler's plan(): the longer of patience
            // (3600 s) and pause (1800 s), the longest task that runs then,
            // and the shards that run alone before it.
            let cfg = fleet_sched::SchedConfig::default();
            let bound =
                cfg.quiet_patience_s.max(cfg.quiet_pause_s) as f64 + 900.0 + n as f64 * 60.0;
            assert!(on.3.max_wait_s <= bound, "{:?}", on.3);
            assert!(on.3.drains <= 2 * (1 + on.0 as u32 / 1800), "{:?}", on.3);
        }
    }
}

/// (last merge, mean time to merge, mean lane run, stopped shards)
fn queue_exclusives(seed: u64, before: bool) -> (f64, f64, f64, (u32, f64)) {
    let mut s = fleet_sim::scenario::queue_exclusives(before);
    s.config.seed = seed;
    let sim = s.run();
    assert_eq!((s.check)(&sim), Vec::<String>::new());
    let waits = sim.merge_waits();
    let last = waits.iter().map(|(_, at)| *at).max().unwrap() as f64;
    let mean = waits.iter().map(|(w, _)| *w as f64).sum::<f64>() / waits.len() as f64;
    let runs: Vec<f64> = sim
        .jobs()
        .iter()
        .filter(|j| j.name.starts_with("run-"))
        .map(|j| (j.finished.unwrap() - j.created) as f64)
        .collect();
    let lane = runs.iter().sum::<f64>() / runs.len() as f64;
    (last, mean, lane, sim.stopped)
}

#[test]
fn the_queue_does_not_stand_behind_its_shards_that_run_alone() {
    let (mut old, mut new) = ((0.0, 0.0, 0.0), (0.0, 0.0, 0.0));
    for seed in 1..=2 {
        let (b, a) = (queue_exclusives(seed, true), queue_exclusives(seed, false));
        println!("seed {seed}: before {b:?}, after {a:?}");
        for (sum, x) in [(&mut old, b), (&mut new, a)] {
            *sum = (sum.0 + x.0 / 2.0, sum.1 + x.1 / 2.0, sum.2 + x.2 / 2.0);
        }
    }
    println!("mean: before {old:?}, after {new:?}");
    assert!(new.0 < old.0 && new.1 < old.1, "{old:?} {new:?}");
}
