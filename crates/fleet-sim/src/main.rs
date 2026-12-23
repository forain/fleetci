//! `fleet-sim`: replay recorded history, or run a built-in scenario, against
//! the scheduler and the merge queue, and print the reports.

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use fleet_proto::Arch;
use fleet_sim::{
    lane_arch_from_name, month_start, parse_batchq, parse_lanes, parse_runtests, Fault, FaultKind,
    FleetModel, History, ParseReport, Report, Scenario, Sim, SimConfig, Workload,
};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(name = "fleet-sim", about = "Discrete-event simulator for FleetCI")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Args, Clone)]
struct Common {
    /// Fleet override (TOML): `[[machine]]` and `[[availability]]` tables.
    #[arg(long)]
    fleet: Option<PathBuf>,
    /// Fault to inject: `<kind>[:always][@<rate>]`. Kinds: drop-command,
    /// omit-final, wrong-boots, worker-death, infra, flaky, empty-plan,
    /// fail-command.
    #[arg(long = "inject")]
    inject: Vec<Fault>,
    #[arg(long, default_value_t = 1)]
    seed: u64,
    /// Print the report as JSON.
    #[arg(long)]
    json: bool,
    /// Placement tick while tasks wait, simulated seconds.
    #[arg(long, default_value_t = 10)]
    tick: i64,
    /// Stages the merge queue may test at once.
    #[arg(long, default_value_t = 2)]
    depth: u32,
    /// The scheduler's `backfill_max_slowdown` (default: unlimited).
    #[arg(long)]
    backfill: Option<f64>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Replay recorded history.
    Replay {
        /// The merge-queue ledger.
        #[arg(long)]
        batchq: Option<PathBuf>,
        /// Lane histories. The architecture comes from the file name
        /// (`a64`/`x64`), or from a prefix: `aarch64:<file>`.
        #[arg(long, num_args = 1..)]
        lanes: Vec<String>,
        /// Runner logs: a directory (searched for `runtests-*.log`), a
        /// file, or a glob (`*` within a path component, `**` across).
        #[arg(long)]
        runtests: Option<String>,
        /// Leave the queue entries out of the replay.
        #[arg(long)]
        no_queue: bool,
        /// Leave the lane runs out of the replay.
        #[arg(long)]
        no_lanes: bool,
        #[command(flatten)]
        common: Common,
    },
    /// Replay a recorded stretch of a real fleet (see `night`): the rules up
    /// to 0.2.6, the merge queue first, and lane limits on top.
    Night {
        file: PathBuf,
        #[arg(long, default_value_t = 3)]
        seeds: u64,
        /// One set of rules only: before, queue-first or lane-limits.
        #[arg(long)]
        rules: Option<String>,
        /// Change a scheduler setting: `queue_share=0`.
        #[arg(long = "set", value_name = "KEY=JSON")]
        set: Vec<String>,
        /// Change a merge-queue setting: `search_culprit=true`.
        #[arg(long = "queue", value_name = "KEY=JSON")]
        queue: Vec<String>,
    },
    /// Run a built-in scenario: mac-busy, queue-culprit, faults, availability.
    Scenario {
        name: String,
        #[command(flatten)]
        common: Common,
    },
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut paths: Vec<PathBuf> = rd.filter_map(|e| e.ok()).map(|e| e.path()).collect();
    paths.sort();
    for p in paths {
        if p.is_dir() {
            walk(&p, out);
        } else {
            out.push(p);
        }
    }
}

/// The runner logs a `--runtests` argument names, in path order.
fn runner_logs(arg: &str) -> Vec<PathBuf> {
    let path = Path::new(arg);
    let mut all = Vec::new();
    if path.is_dir() {
        walk(path, &mut all);
        all.retain(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("runtests-") && n.ends_with(".log"))
        });
        return all;
    }
    if !arg.contains('*') && !arg.contains('?') {
        return vec![path.to_path_buf()];
    }
    // Walk from the last directory before the first wildcard.
    let fixed = arg.split(['*', '?']).next().unwrap_or("");
    let root = match fixed.rfind('/') {
        Some(i) => &fixed[..=i],
        None => ".",
    };
    walk(Path::new(root), &mut all);
    all.retain(|p| p.to_str().is_some_and(|s| fleet_queue::glob_match(arg, s)));
    all
}

fn config(c: &Common) -> SimConfig {
    let mut cfg = SimConfig {
        seed: c.seed,
        tick_s: c.tick.max(1),
        faults: c.inject.clone(),
        depth_limit: c.depth,
        ..Default::default()
    };
    cfg.sched.backfill_max_slowdown = c.backfill;
    cfg
}

fn fleet(c: &Common) -> Result<Option<FleetModel>> {
    match &c.fleet {
        Some(p) => {
            let text =
                std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?;
            Ok(Some(FleetModel::from_toml(&text)?))
        }
        None => Ok(None),
    }
}

fn print(report: &Report, json: bool) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string_pretty(report)?);
    } else {
        print!("{report}");
    }
    Ok(())
}

fn replay(
    batchq: Option<PathBuf>,
    lanes: Vec<String>,
    runtests: Option<String>,
    no_queue: bool,
    no_lanes: bool,
    common: Common,
) -> Result<()> {
    let mut history = History::default();
    for arg in &lanes {
        let (arch, path) = match arg.split_once(':') {
            Some((a, p)) if a.parse::<Arch>().is_ok() => (a.parse::<Arch>().ok(), p),
            _ => (None, arg.as_str()),
        };
        let arch = arch.or_else(|| {
            Path::new(path)
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(lane_arch_from_name)
        });
        let Some(arch) = arch else {
            bail!("cannot tell the architecture of {path}: use aarch64:<file> or x86_64:<file>");
        };
        let text = std::fs::read(path).with_context(|| format!("reading {path}"))?;
        history.merge(parse_lanes(&String::from_utf8_lossy(&text), arch));
    }
    if let Some(p) = &batchq {
        // The ledger prints only the day of the month: anchor it on the
        // month of the lane histories, which carry epoch seconds.
        let anchor = history
            .jobs
            .iter()
            .map(|j| j.arrival)
            .max()
            .map_or(0, month_start);
        let text = std::fs::read(p).with_context(|| format!("reading {}", p.display()))?;
        history.merge(parse_batchq(&String::from_utf8_lossy(&text), anchor));
    }
    if let Some(arg) = &runtests {
        let logs = runner_logs(arg);
        if logs.is_empty() {
            bail!("no runner logs match {arg}");
        }
        for p in logs {
            if let Ok(bytes) = std::fs::read(&p) {
                history.merge(parse_runtests(&String::from_utf8_lossy(&bytes)));
            }
        }
    }
    let fleet = fleet(&common)?.unwrap_or_default();
    let cfg = config(&common);
    let mut workload = Workload::from_history(&history, &fleet, cfg.seed);
    if no_queue {
        workload.entries.clear();
    }
    if no_lanes {
        workload.jobs.clear();
    }
    let untested = workload.recorded.untested_entries;
    let aborted = workload.recorded.aborted_jobs;
    let (n_jobs, n_entries) = (workload.jobs.len(), workload.entries.len());
    let mut sim = Sim::new(&fleet, workload, cfg);
    sim.run();
    let mut report = sim.report();
    report.parsed = Some(ParseReport::of(&history));
    print(&report, common.json)?;
    if !common.json {
        println!(
            "replayed {n_jobs} lane runs and {n_entries} queue entries; left out: {untested} entries never tested, {aborted} aborted lane runs"
        );
    }
    Ok(())
}

fn scenario(name: &str, common: Common) -> Result<()> {
    let Some(mut s) = Scenario::by_name(name, common.seed) else {
        bail!(
            "unknown scenario {name:?} (want one of: {})",
            Scenario::NAMES.join(", ")
        );
    };
    if let Some(f) = fleet(&common)? {
        s.workload
            .availability
            .extend(f.availability.iter().cloned());
        s.fleet = f;
    }
    let sched = s.config.sched.clone();
    s.config = config(&common);
    s.config.sched.quiet_queue_first = sched.quiet_queue_first;
    s.config.sched.quiet_preempt_after_s = sched.quiet_preempt_after_s;
    if name == "faults" && common.inject.is_empty() {
        // Every fault in turn, once per first attempt and on every attempt.
        println!(
            "{:<22} {:>4} {:>4} {:>5} {:>10} {:>10}  check",
            "fault", "pass", "fail", "infra", "false-pass", "false-fail"
        );
        let mut failed = false;
        for kind in FaultKind::ALL {
            for fault in [Fault::new(kind), Fault::always(kind)] {
                s.config.faults = vec![fault];
                let sim = s.run();
                let v = sim.verdict_report();
                let bad = (s.check)(&sim);
                failed |= !bad.is_empty();
                println!(
                    "{:<22} {:>4} {:>4} {:>5} {:>10} {:>10}  {}",
                    format!(
                        "{}{}",
                        kind.name(),
                        if fault.persistent { ":always" } else { "" }
                    ),
                    v.pass,
                    v.fail,
                    v.infra_error,
                    v.false_pass.len(),
                    v.false_fail.len(),
                    if bad.is_empty() {
                        "ok".to_string()
                    } else {
                        bad.join("; ")
                    }
                );
            }
        }
        if failed {
            bail!("a verdict contradicted the ground truth");
        }
        return Ok(());
    }
    let sim = s.run();
    let report = sim.report();
    if !common.json {
        println!("scenario {}: {}", s.name, s.about);
    }
    print(&report, common.json)?;
    let bad = (s.check)(&sim);
    if !common.json {
        for j in sim.jobs().iter().take(16) {
            println!(
                "  {:<12} {:<12} wait {:>6} s  wall {:>6} s  on {:?} {}",
                j.name,
                j.verdict.map_or("-".to_string(), |v| format!("{v:?}")),
                j.first_start.map_or(-1, |t| t - j.created),
                j.finished.map_or(-1, |t| t - j.created),
                j.shards_on,
                j.note.as_deref().unwrap_or("")
            );
        }
    }
    if bad.is_empty() {
        if !common.json {
            println!("scenario {}: ok", s.name);
        }
        Ok(())
    } else {
        bail!("scenario {} failed: {}", s.name, bad.join("; "))
    }
}

fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Replay {
            batchq,
            lanes,
            runtests,
            no_queue,
            no_lanes,
            common,
        } => replay(batchq, lanes, runtests, no_queue, no_lanes, common),
        Cmd::Night {
            file,
            seeds,
            rules: only,
            set,
            queue,
        } => {
            use fleet_sim::night::{Night, Rules};
            let text = std::fs::read_to_string(&file)
                .with_context(|| format!("reading {}", file.display()))?;
            let night: Night = serde_json::from_str(&text).context("the recorded stretch")?;
            let parse = |list: &[String]| -> Result<serde_json::Map<String, serde_json::Value>> {
                let one = |s: &String| {
                    let (k, v) = s.split_once('=').context("a setting is KEY=JSON")?;
                    Ok((k.to_string(), serde_json::from_str(v)?))
                };
                list.iter().map(one).collect()
            };
            let (settings, queue) = (parse(&set)?, parse(&queue)?);
            for (name, rules) in [
                ("before", Rules::Before),
                ("queue-first", Rules::QueueFirst),
                ("lane-limits", Rules::LaneLimits),
            ] {
                if only.as_ref().is_some_and(|o| o != name) {
                    continue;
                }
                for seed in 1..=seeds {
                    let r = night.report(&night.run_with(rules, seed, &settings, &queue));
                    println!("{rules:?} seed {seed}: {}", serde_json::to_string(&r)?);
                }
            }
            Ok(())
        }
        Cmd::Scenario { name, common } => scenario(&name, common),
    }
}
