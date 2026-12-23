//! Scheduler thresholds, with the design's defaults.

use serde::{Deserialize, Serialize};

/// Every tunable of the scheduler. `Default` gives the design's numbers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SchedConfig {
    /// Known build durations per machine and kind of build, used until the
    /// fleet has measured its own (and the only source for an overflow
    /// builder without history: it never gets a build on a default).
    pub build_seeds: Vec<BuildSeed>,
    /// An overflow build is taken back and given to a regular builder when
    /// it runs longer than this many times its estimate.
    pub overflow_limit_factor: f64,
    /// Memory reserve as a fraction of the machine's memory (7.2.2: 15%).
    pub mem_reserve_fraction: f64,
    /// Memory reserve floor in MB (7.2.2: 4 GB). The larger of the two holds.
    pub mem_reserve_min_mb: u64,
    /// PSI mem `some avg10` must stay below this, percent (7.2.2: 10).
    pub psi_mem_some_avg10_max: f32,
    /// PSI io `full avg10` must stay below this, percent (7.2.2: 5).
    pub psi_io_full_avg10_max: f32,
    /// Nothing starts on a host with less free space than this, in MB, on
    /// `/` or where temporary files go. On a small file system a tenth of
    /// its size is enough.
    pub system_disk_min_mb: u64,
    /// load1 must stay below `cpus` times this (7.2.2: 1.5).
    pub load_per_cpu_max: f64,
    /// A snapshot older than this is not trusted for admission (section 9: 90 s).
    pub snapshot_max_age_s: i64,
    /// Target shard length in seconds (7.3: 10 to 15 min, default 12).
    pub shard_target_s: f64,
    /// N of "median of the last N runs" (7.4).
    pub history_window: usize,
    /// Estimate for a command nobody has run yet, seconds.
    pub default_command_s: f64,
    /// Estimate for a task without commands and without history, seconds.
    pub default_task_s: f64,
    /// Estimate for a build without history: the cold reference build (section 3).
    pub default_build_s: f64,
    /// Weight of a new sample in the speed-factor EWMA (7.4).
    pub speed_ewma_alpha: f64,
    /// Per-command timeout = `timeout_factor` x estimate + `timeout_slack_s` (7.4).
    pub timeout_factor: f64,
    pub timeout_slack_s: f64,
    /// Infra failures allowed on one host for one task (8.5: 2).
    pub infra_max_per_host: u32,
    /// Infra failures allowed in total for one task (8.5: 3).
    pub infra_max_total: u32,
    /// Re-runs of a failed command (8.6: 2).
    pub flaky_max_reruns: u32,
    /// Times a command may be planned without giving a final status before
    /// the ledger reports an infra error instead of asking again.
    pub max_replans: u32,
    /// A shard that has to run alone keeps new work off its host once the
    /// host would be empty within this many seconds. Until then the host
    /// goes on taking work, so a long build does not idle it.
    pub quiet_drain_max_s: f64,
    /// A machine emptied for such shards is not emptied again for this many
    /// seconds. When it is empty by itself it takes them at any time.
    pub quiet_pause_s: i64,
    /// ... but a job older than this many seconds waits no longer for such
    /// a moment and keeps new work off the host at once.
    pub quiet_patience_s: i64,
    /// Such a shard of a queue batch waits for none of that: a machine is
    /// emptied for it as soon as its images are there, the one that can be
    /// empty first, and beside the drain nothing starts whose worst case
    /// (its time limits, not its estimate) ends later. The merge queue
    /// stands still behind it.
    pub quiet_queue_first: bool,
    /// The share of a machine's guest slots the merge queue may take for
    /// itself: when a task of a batch has waited `queue_stop_after_s` for a
    /// slot, shards (or a build) of lane runs are stopped for it, the ones
    /// that ran shortest first, and queued again. That costs them no try.
    /// 0: lane work is never stopped for that.
    pub queue_share: f64,
    pub queue_stop_after_s: i64,
    /// On a machine that empties for a shard that runs alone, also a build,
    /// or a shard that needs one first, may start if it is done before the
    /// machine is empty anyway. Without that a single late task there kept
    /// the machine from everything but shards with images for hours.
    pub drain_takes_builds: bool,
    /// Shards over the limit of their lane may start on a machine that is
    /// still free when everything else has its place. They are the first to
    /// be stopped when other work wants the machine.
    pub lane_extras: bool,
    /// A shard that gave no result on a machine goes to another one, if that
    /// can start it within this many seconds, or within the shard's own
    /// length if that is longer. After that the same machine may have it.
    pub avoid_wait_s: f64,
    /// Adds up the disk and memory of all tasks that wait for a machine, as
    /// before 0.2.7. Only for comparisons in the simulator.
    pub waiting_adds_up: bool,
    /// When a batch has waited this many seconds for nothing but such
    /// shards, shards and builds of lane runs that keep the machine busy
    /// are stopped and queued again. That costs them no try, and happens to
    /// one shard at most twice. Negative: never.
    pub quiet_preempt_after_s: i64,
    /// ... but not a build that is done within this many seconds.
    pub quiet_preempt_build_left_s: f64,
    /// A shard of a lane run whose guests are emulated does not keep a
    /// machine from a shorter one that has to run alone: it is stopped and
    /// queued again, at most twice, when more of it is left than was done.
    /// And one that runs alone itself is emulated only when no machine with
    /// acceleration is near, for `quiet_patience_s`.
    pub emulated_gives_way: bool,
    /// Image transfer time assumed for a receiving host without its own number.
    pub default_transfer_s: f64,
    /// A running task is assumed to need at least this much longer.
    pub min_remaining_s: f64,
    /// Overrides [`SchedConfig::backfill_tolerance`] when set. Kept for
    /// configurations written before the tolerance existed; `None` (the
    /// default) means "use `backfill_tolerance`".
    pub backfill_max_slowdown: Option<f64>,
    /// Backfill tolerance (7.2.3 and 7.2.6). The lowest estimated finish
    /// wins. When the host with the lowest finish is busy, a host that can
    /// start the task now takes it only if the task's estimated finish there
    /// is at most this factor times that lowest finish (which includes the
    /// wait for the busy host). Otherwise the task waits; the passed-over
    /// host reports `too-slow` and does not count as idle while work waits.
    ///
    /// - `1.0` (the default) is the design's rule as written: finish times
    ///   are compared and nothing else.
    /// - Larger values trade a later finish of this task for a host kept
    ///   busy; `f64::INFINITY` always starts where there is room. Values
    ///   below 1.0 count as 1.0.
    ///
    /// Why 1.0: simulated mean makespan of the aarch64 lane runs, seed 1,
    /// for tolerance 1.0 / 1.5 / 2.0 / unlimited:
    /// - `mac-busy` (nine runs arrive while the Mac is full for 3 h):
    ///   6670 / 6653 / 6719 / 6369 s, with 15 to 16 of 27 shards on desktop
    ///   TCG in every case. Here the seeded speed factors are far from the
    ///   simulated truth (a Pi is 2.5 times slower and desktop TCG 2.5
    ///   times slower than estimated), so the tolerance hardly matters;
    /// - the same scenario with true speeds equal to the estimates:
    ///   2724 / 3593 / 3695 / 3417 s, with 5 / 16 / 16 / 16 shards on
    ///   desktop TCG;
    /// - `availability`: 1676 / 1676 / 1950 / 1893 s.
    ///
    /// So 1.0 is best or within 5% of the best everywhere, and a quarter
    /// faster than any looser value once the estimates are right.
    pub backfill_tolerance: f64,
    /// Seconds one guest boot adds to a shard (7.3). A shard boots once per
    /// boot group it holds, so splitting a boot group over shards costs one
    /// more boot per piece.
    pub boot_overhead_s: f64,
    /// Host class used for a flaky re-run when the class of the failed run
    /// has no free host (8.6): the Mac for aarch64, the desktop for x86.
    pub flaky_fallback_class_aarch64: String,
    pub flaky_fallback_class_x86_64: String,
}

/// How much of the tree a build has to make again on a host.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BuildKind {
    /// The host kept its build tree and little moved since its last build.
    Warm,
    /// The tree is kept, but ports, siblings or many parts moved.
    Large,
    /// No kept tree, an unknown last build, or an input that rebuilds
    /// everything (toolchain lock, Rust toolchain, lock files, base image).
    Cold,
}

/// Key inputs that rebuild everything when they move. (A lock file inside
/// a tree group, like the userland's, is not visible as an input of its
/// own; such a change reads as large or warm and the overflow time limit
/// catches it.)
const REBUILD_ALL_INPUTS: &[&str] = &[
    "toolchain.lock",
    "tree:rust-toolchain.toml",
    "tree:rust-toolchain",
    "tree:Cargo.lock",
    "base-image",
    "env-file",
    "schema",
    "kconfig",
    "board",
    "arch",
];

/// More moved inputs than this is a large build even without ports or
/// siblings among them.
const WARM_MAX_MOVED: usize = 4;

impl BuildKind {
    /// What building `new` is for a host whose kept build tree was last
    /// built from `last` (`None`: no kept tree, or its inputs are unknown).
    pub fn classify(
        last: Option<&[fleet_proto::KeyInput]>,
        new: &[fleet_proto::KeyInput],
    ) -> BuildKind {
        let Some(last) = last else {
            return BuildKind::Cold;
        };
        if last.is_empty() || new.is_empty() {
            return BuildKind::Cold;
        }
        let digest = |set: &[fleet_proto::KeyInput], name: &str| {
            set.iter()
                .find(|i| i.name == name)
                .map(|i| i.digest.clone())
        };
        let mut names: Vec<&str> = last.iter().chain(new).map(|i| i.name.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        let moved: Vec<&str> = names
            .into_iter()
            .filter(|n| digest(last, n) != digest(new, n))
            .collect();
        if moved.iter().any(|n| REBUILD_ALL_INPUTS.contains(n)) {
            BuildKind::Cold
        } else if moved.len() > WARM_MAX_MOVED
            || moved
                .iter()
                .any(|n| n.starts_with("srchash:") || n.starts_with("sibling:"))
        {
            BuildKind::Large
        } else {
            BuildKind::Warm
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            BuildKind::Warm => "warm",
            BuildKind::Large => "large",
            BuildKind::Cold => "cold",
        }
    }
}

/// One known build duration.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BuildSeed {
    pub machine: fleet_proto::MachineId,
    pub kind: BuildKind,
    pub seconds: f64,
}

impl Default for SchedConfig {
    fn default() -> Self {
        Self {
            build_seeds: Vec::new(),
            overflow_limit_factor: 3.0,
            mem_reserve_fraction: 0.15,
            mem_reserve_min_mb: 4096,
            psi_mem_some_avg10_max: 10.0,
            psi_io_full_avg10_max: 5.0,
            system_disk_min_mb: 5 * 1024,
            load_per_cpu_max: 1.5,
            snapshot_max_age_s: 90,
            shard_target_s: 720.0,
            history_window: 7,
            default_command_s: 60.0,
            default_task_s: 300.0,
            default_build_s: 450.0,
            speed_ewma_alpha: 0.2,
            timeout_factor: 3.0,
            timeout_slack_s: 900.0,
            infra_max_per_host: 2,
            infra_max_total: 3,
            flaky_max_reruns: 2,
            max_replans: 3,
            quiet_drain_max_s: 900.0,
            quiet_pause_s: 1800,
            quiet_patience_s: 3600,
            quiet_queue_first: true,
            queue_share: 1.0,
            queue_stop_after_s: 60,
            drain_takes_builds: true,
            lane_extras: true,
            avoid_wait_s: 300.0,
            waiting_adds_up: false,
            quiet_preempt_after_s: 180,
            quiet_preempt_build_left_s: 300.0,
            emulated_gives_way: false,
            default_transfer_s: 60.0,
            min_remaining_s: 30.0,
            backfill_max_slowdown: None,
            backfill_tolerance: 1.0,
            boot_overhead_s: 60.0,
            flaky_fallback_class_aarch64: "mac".to_string(),
            flaky_fallback_class_x86_64: "desktop".to_string(),
        }
    }
}

impl SchedConfig {
    /// The rules up to 0.2.6, for comparisons in the simulator.
    pub fn before_0_2_7(&mut self) {
        self.quiet_queue_first = false;
        self.quiet_preempt_after_s = -1;
        self.queue_share = 0.0;
        self.lane_extras = false;
        self.avoid_wait_s = f64::MAX;
        self.waiting_adds_up = true;
        self.drain_takes_builds = false;
    }

    /// The backfill tolerance in force: `backfill_max_slowdown` if set, else
    /// `backfill_tolerance`. Never below 1.0 (the lowest finish always may
    /// start); NaN counts as 1.0.
    pub fn effective_backfill_tolerance(&self) -> f64 {
        let t = self
            .backfill_max_slowdown
            .unwrap_or(self.backfill_tolerance);
        if t.is_nan() {
            1.0
        } else {
            t.max(1.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_design() {
        let c = SchedConfig::default();
        assert_eq!(c.mem_reserve_fraction, 0.15);
        assert_eq!(c.mem_reserve_min_mb, 4096);
        assert_eq!(c.psi_mem_some_avg10_max, 10.0);
        assert_eq!(c.psi_io_full_avg10_max, 5.0);
        assert_eq!(c.load_per_cpu_max, 1.5);
        assert_eq!(c.shard_target_s, 12.0 * 60.0);
        assert_eq!((c.timeout_factor, c.timeout_slack_s), (3.0, 900.0));
        assert_eq!(
            (c.infra_max_per_host, c.infra_max_total, c.flaky_max_reruns),
            (2, 3, 2)
        );
    }

    #[test]
    fn backfill_and_boot_defaults() {
        let c = SchedConfig::default();
        assert_eq!(c.backfill_max_slowdown, None);
        assert_eq!(c.backfill_tolerance, 1.0);
        assert_eq!(c.boot_overhead_s, 60.0);
        // (tolerance, slowdown override, effective)
        let cases = [
            (1.0, None, 1.0),
            (1.5, None, 1.5),
            (1.5, Some(2.0), 2.0),
            (2.0, Some(1.0), 1.0),
            (0.2, None, 1.0),
            (1.5, Some(0.0), 1.0),
            (f64::NAN, None, 1.0),
            (f64::INFINITY, None, f64::INFINITY),
        ];
        for (backfill_tolerance, backfill_max_slowdown, want) in cases {
            let c = SchedConfig {
                backfill_tolerance,
                backfill_max_slowdown,
                ..Default::default()
            };
            assert_eq!(c.effective_backfill_tolerance(), want);
        }
        // Configurations written before these fields existed still load.
        let old: SchedConfig = serde_json::from_str(r#"{"backfill_max_slowdown": 2.0}"#).unwrap();
        assert_eq!(old.effective_backfill_tolerance(), 2.0);
        assert_eq!(old.boot_overhead_s, 60.0);
    }

    #[test]
    fn partial_config_fills_defaults() {
        let c: SchedConfig = serde_json::from_str(r#"{"shard_target_s": 600.0}"#).unwrap();
        assert_eq!(c.shard_target_s, 600.0);
        assert_eq!(c.mem_reserve_min_mb, 4096);
    }
}
