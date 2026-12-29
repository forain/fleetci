//! Duration estimates, speed factors and timeouts (design 7.4).
//!
//! A *speed factor* here is a relative speed: 1.0 is the reference, 2.0 is a
//! host that needs half the time, 0.16 one that needs about six times as
//! long. Time on a host is always `reference time / speed factor`, which is
//! the form the placement cost uses (7.2.3).

use crate::config::SchedConfig;
use crate::skip::HostClass;
use fleet_proto::{
    Accel, Arch, CommandResult, CommandStatus, MachineId, PlannedCommand, TaskKind, TaskSpec,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The median of `xs`, or `None` when it is empty. NaN values are ignored.
pub fn median(xs: &[f64]) -> Option<f64> {
    let mut v: Vec<f64> = xs.iter().copied().filter(|x| !x.is_nan()).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    let n = v.len();
    Some(if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    })
}

/// The kind of work a speed factor describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SpeedClass {
    /// Building images for an architecture.
    Build(Arch),
    /// Running guests of an architecture under an acceleration.
    Guest(Arch, Accel),
    /// Work that boots no guest (cargo check, manifest compare).
    Host,
}

impl SpeedClass {
    /// The speed class of a task that would run with `accel` on its host.
    pub fn of(spec: &TaskSpec, accel: Option<Accel>) -> Self {
        match (spec.kind, accel) {
            (TaskKind::Build, _) => SpeedClass::Build(spec.requirements.arch),
            (_, Some(a)) => SpeedClass::Guest(spec.requirements.arch, a),
            (_, None) => SpeedClass::Host,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct HistoryRow {
    command: String,
    class: HostClass,
    accel: Option<Accel>,
    seconds: Vec<f64>,
}

/// Seconds of past successful runs per (command, host class, accel), oldest
/// first. The server loads it from the ledger; the scheduler only reads it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(from = "Vec<HistoryRow>", into = "Vec<HistoryRow>")]
pub struct DurationHistory {
    runs: BTreeMap<(String, HostClass, Option<Accel>), Vec<f64>>,
}

impl From<Vec<HistoryRow>> for DurationHistory {
    fn from(rows: Vec<HistoryRow>) -> Self {
        let mut h = DurationHistory::default();
        for r in rows {
            h.runs
                .entry((r.command, r.class, r.accel))
                .or_default()
                .extend(r.seconds);
        }
        h
    }
}

impl From<DurationHistory> for Vec<HistoryRow> {
    fn from(h: DurationHistory) -> Self {
        h.runs
            .into_iter()
            .map(|((command, class, accel), seconds)| HistoryRow {
                command,
                class,
                accel,
                seconds,
            })
            .collect()
    }
}

impl DurationHistory {
    /// Records one run. Call in chronological order.
    pub fn record(&mut self, command: &str, class: &HostClass, accel: Option<Accel>, seconds: f64) {
        if seconds.is_finite() && seconds >= 0.0 {
            self.runs
                .entry((command.to_string(), class.clone(), accel))
                .or_default()
                .push(seconds);
        }
    }

    /// Records a ledger row. Only `ok` runs count: a failure or a timeout
    /// says nothing about how long the command takes.
    pub fn record_result(&mut self, result: &CommandResult, class: &HostClass) {
        if result.status == CommandStatus::Ok {
            self.record(&result.name, class, result.accel, result.seconds_each());
        }
    }

    /// The last `n` runs of a command on a host class under an acceleration.
    pub fn last(&self, command: &str, class: &HostClass, accel: Option<Accel>, n: usize) -> &[f64] {
        // The key is cloned for the lookup; history maps are small.
        match self.runs.get(&(command.to_string(), class.clone(), accel)) {
            Some(v) => &v[v.len().saturating_sub(n)..],
            None => &[],
        }
    }

    /// The last `n` runs of a command of every host class and acceleration.
    pub fn all_hosts(&self, command: &str, n: usize) -> Vec<f64> {
        self.runs
            .iter()
            .filter(|((c, _, _), _)| c == command)
            .flat_map(|(_, v)| v[v.len().saturating_sub(n)..].iter().copied())
            .collect()
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct SpeedRow {
    machine: MachineId,
    class: SpeedClass,
    factor: f64,
}

/// Relative speed per (machine, speed class). Unknown pairs are 1.0.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(from = "Vec<SpeedRow>", into = "Vec<SpeedRow>")]
pub struct SpeedFactors {
    factors: BTreeMap<(MachineId, SpeedClass), f64>,
}

impl From<Vec<SpeedRow>> for SpeedFactors {
    fn from(rows: Vec<SpeedRow>) -> Self {
        let mut s = SpeedFactors::default();
        for r in rows {
            s.set(&r.machine, r.class, r.factor);
        }
        s
    }
}

impl From<SpeedFactors> for Vec<SpeedRow> {
    fn from(s: SpeedFactors) -> Self {
        s.factors
            .into_iter()
            .map(|((machine, class), factor)| SpeedRow {
                machine,
                class,
                factor,
            })
            .collect()
    }
}

impl SpeedFactors {
    /// Lower and upper bound of a factor, so one wild sample cannot make a
    /// host look infinitely fast or slow.
    pub const MIN: f64 = 0.01;
    pub const MAX: f64 = 100.0;

    /// The seed table from the measured speeds in design section 3:
    /// - a Pi KVM guest is 4 to 10 times faster than desktop TCG for aarch64
    ///   (geometric mean about 6.3, so desktop TCG starts at 0.16);
    /// - a cold aarch64 build takes about 450 s on the mac and 3286 s on a
    ///   Pi, so the Pis start at 450/3286 for builds.
    pub fn seeded() -> Self {
        let mut s = SpeedFactors::default();
        s.set(
            &MachineId::new("desktop"),
            SpeedClass::Guest(Arch::Aarch64, Accel::Tcg),
            0.16,
        );
        for pi in ["pi1", "pi2"] {
            s.set(
                &MachineId::new(pi),
                SpeedClass::Build(Arch::Aarch64),
                450.0 / 3286.0,
            );
        }
        s
    }

    pub fn get(&self, machine: &MachineId, class: SpeedClass) -> f64 {
        self.factors
            .get(&(machine.clone(), class))
            .copied()
            .unwrap_or(1.0)
    }

    pub fn set(&mut self, machine: &MachineId, class: SpeedClass, factor: f64) {
        if factor.is_finite() {
            self.factors
                .insert((machine.clone(), class), factor.clamp(Self::MIN, Self::MAX));
        }
    }

    /// EWMA update from one finished run: `reference_s` is what a host of
    /// speed 1.0 is expected to need (the all-host estimate), `actual_s` what
    /// this host needed. Returns the new factor. Samples that are not
    /// positive and finite are ignored.
    pub fn observe(
        &mut self,
        machine: &MachineId,
        class: SpeedClass,
        reference_s: f64,
        actual_s: f64,
        alpha: f64,
    ) -> f64 {
        let old = self.get(machine, class);
        let usable = |x: f64| x.is_finite() && x > 0.0;
        if !usable(reference_s) || !usable(actual_s) {
            return old;
        }
        let alpha = alpha.clamp(0.0, 1.0);
        let sample = (reference_s / actual_s).clamp(Self::MIN, Self::MAX);
        self.set(machine, class, (1.0 - alpha) * old + alpha * sample);
        self.get(machine, class)
    }

    /// [`SpeedFactors::observe`] for one command, with the all-host median of
    /// `history` as the reference. Call it before recording the new run.
    /// Without history there is no reference and nothing changes.
    pub fn observe_command(
        &mut self,
        history: &DurationHistory,
        config: &SchedConfig,
        machine: &MachineId,
        class: SpeedClass,
        command: &str,
        actual_s: f64,
    ) -> f64 {
        match median(&history.all_hosts(command, config.history_window)) {
            Some(reference) => {
                self.observe(machine, class, reference, actual_s, config.speed_ewma_alpha)
            }
            None => self.get(machine, class),
        }
    }
}

/// A speed test nobody has timed yet.
const DEFAULT_MEASURE_S: f64 = 1200.0;

/// Where an estimate came from, best first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EstimateSource {
    /// Median of the last N runs on this host class and acceleration.
    HostHistory,
    /// Median over all hosts, scaled by the host's speed factor.
    AllHosts,
    /// No history: the configured default, scaled by the speed factor.
    Default,
}

/// Estimated seconds on one host.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Estimate {
    pub seconds: f64,
    pub source: EstimateSource,
}

/// Computes estimates from history and speed factors.
#[derive(Clone, Copy, Debug)]
pub struct Estimator<'a> {
    pub history: &'a DurationHistory,
    pub speeds: &'a SpeedFactors,
    pub config: &'a SchedConfig,
}

impl<'a> Estimator<'a> {
    pub fn new(
        history: &'a DurationHistory,
        speeds: &'a SpeedFactors,
        config: &'a SchedConfig,
    ) -> Self {
        Self {
            history,
            speeds,
            config,
        }
    }

    fn lookup(
        &self,
        name: &str,
        machine: &MachineId,
        class: &HostClass,
        accel: Option<Accel>,
        speed_class: SpeedClass,
        default_s: f64,
    ) -> Estimate {
        let n = self.config.history_window.max(1);
        if let Some(m) = median(self.history.last(name, class, accel, n)) {
            return Estimate {
                seconds: m,
                source: EstimateSource::HostHistory,
            };
        }
        let speed = self.speeds.get(machine, speed_class);
        match median(&self.history.all_hosts(name, n)) {
            Some(m) => Estimate {
                seconds: m / speed,
                source: EstimateSource::AllHosts,
            },
            None => Estimate {
                seconds: default_s / speed,
                source: EstimateSource::Default,
            },
        }
    }

    /// Estimate for one command on a host (7.4): the median of the last N
    /// runs on its class and acceleration; else the all-host median divided
    /// by the host's speed factor; else the default divided by it.
    pub fn command(
        &self,
        name: &str,
        machine: &MachineId,
        class: &HostClass,
        accel: Option<Accel>,
        speed_class: SpeedClass,
    ) -> Estimate {
        self.lookup(
            name,
            machine,
            class,
            accel,
            speed_class,
            self.config.default_command_s.max(asked_seconds(name)),
        )
    }

    /// Estimate for a whole task: the sum over its commands, or, for a task
    /// without commands, the history under [`task_history_name`].
    pub fn task(
        &self,
        spec: &TaskSpec,
        machine: &MachineId,
        class: &HostClass,
        accel: Option<Accel>,
    ) -> Estimate {
        let speed_class = SpeedClass::of(spec, accel);
        if spec.kind == TaskKind::PerfRun {
            return self.measurement(spec.requirements.arch, machine, class);
        }
        if spec.commands.is_empty() {
            let default_s = match spec.kind {
                TaskKind::Build => self.config.default_build_s,
                _ => self.config.default_task_s,
            };
            return self.lookup(
                &task_history_name(spec),
                machine,
                class,
                accel,
                speed_class,
                default_s,
            );
        }
        let mut total = Estimate {
            seconds: 0.0,
            source: EstimateSource::HostHistory,
        };
        for c in &spec.commands {
            let e = self.command(&c.name, machine, class, accel, speed_class);
            total.seconds += e.seconds * f64::from(c.repeat.max(1));
            total.source = total.source.max(e.source);
        }
        total
    }

    /// Estimate for one speed test on a host.
    pub fn measurement(&self, arch: Arch, machine: &MachineId, class: &HostClass) -> Estimate {
        let name = format!("task:perf-run:{}", arch.as_str());
        let speed = SpeedClass::Host;
        self.lookup(&name, machine, class, None, speed, DEFAULT_MEASURE_S)
    }

    /// What builds of `kind` took on `machine`: its own history, else the
    /// configured seed. `None` when neither exists: there is no honest
    /// number, and no default stands in for one.
    pub fn build_of_kind(
        &self,
        arch: Arch,
        machine: &MachineId,
        kind: crate::BuildKind,
    ) -> Option<f64> {
        let n = self.config.history_window.max(1);
        let name = build_kind_history_name(arch, kind, machine);
        median(&self.history.all_hosts(&name, n)).or_else(|| {
            self.config
                .build_seeds
                .iter()
                .find(|s| &s.machine == machine && s.kind == kind)
                .map(|s| s.seconds)
        })
    }

    /// Estimate for building `arch` images on a host.
    pub fn build(&self, arch: Arch, machine: &MachineId, class: &HostClass) -> Estimate {
        self.lookup(
            &build_history_name(arch),
            machine,
            class,
            None,
            SpeedClass::Build(arch),
            self.config.default_build_s,
        )
    }
}

/// The history key of a build for `arch`.
/// History name of the builds of one kind on one machine.
pub fn build_kind_history_name(arch: Arch, kind: crate::BuildKind, machine: &MachineId) -> String {
    format!("task:build:{}:{}@{}", arch.as_str(), kind.as_str(), machine)
}

pub fn build_history_name(arch: Arch) -> String {
    format!("task:build:{}", arch.as_str())
}

/// The history key under which the duration of a task without commands is
/// recorded, for example `task:build:aarch64`.
pub fn task_history_name(spec: &TaskSpec) -> String {
    let kind = match spec.kind {
        // A board image is another build: its seconds stay apart.
        TaskKind::Build => {
            let name = build_history_name(spec.requirements.arch);
            return match &spec.board {
                Some(b) => format!("{name}:{b}"),
                None => name,
            };
        }
        TaskKind::Check => {
            let name = spec.env.get(fleet_proto::ENV_CHECK);
            return format!("task:check:{}", name.map_or("", String::as_str));
        }
        TaskKind::TestShard => "test-shard",
        TaskKind::HostTest => "host-test",
        TaskKind::PerfRun => "perf-run",
        TaskKind::DeviceStep => "device-step",
        TaskKind::FetchArtifact => "fetch-artifact",
        TaskKind::Manifest => "manifest",
        TaskKind::Plan => "plan",
    };
    format!("task:{kind}:{}", spec.requirements.arch.as_str())
}

/// The seconds a command is told to run for: `--minutes 60` is an hour. Such a
/// command has no history the first time, and the default would stop it long
/// before its end. 0 where it names no time.
pub fn asked_seconds(name: &str) -> f64 {
    let mut words = name.split_whitespace();
    while let Some(w) = words.next() {
        let n = match w.strip_prefix("--minutes") {
            Some("") => words.next(),
            Some(rest) => rest.strip_prefix('='),
            None => None,
        };
        if let Some(n) = n.and_then(|n| n.parse::<u32>().ok()) {
            return f64::from(n) * 60.0;
        }
    }
    0.0
}

/// Per-command timeout (7.4): 3 x estimate + 900 s, capped by the suite's
/// own timeout. Never zero.
pub fn command_timeout_s(estimate_s: f64, suite_timeout_s: u64, config: &SchedConfig) -> u64 {
    let est = if estimate_s.is_finite() && estimate_s > 0.0 {
        estimate_s
    } else {
        0.0
    };
    let t = (config.timeout_factor * est + config.timeout_slack_s).ceil();
    let t = if t >= u64::MAX as f64 {
        u64::MAX
    } else {
        t as u64
    };
    t.min(suite_timeout_s).max(1)
}

/// How much longer the harness waits for everything where the guest is
/// emulated (`wait_scale` of its driver).
const TCG_WAIT_SCALE: u64 = 3;

/// The time limit the harness itself gives a command on a host with this
/// accelerator. A shorter one would stop a run that is still in order.
pub fn declared_limit_s(c: &PlannedCommand, accel: Option<Accel>) -> Option<u64> {
    let scale = if accel == Some(Accel::Tcg) {
        TCG_WAIT_SCALE
    } else {
        1
    };
    c.limit_s.map(|l| l.saturating_mul(scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hc(s: &str) -> HostClass {
        HostClass::new(s)
    }
    fn m(s: &str) -> MachineId {
        MachineId::new(s)
    }

    #[test]
    fn median_table() {
        let cases: &[(&[f64], Option<f64>)] = &[
            (&[], None),
            (&[5.0], Some(5.0)),
            (&[3.0, 1.0, 2.0], Some(2.0)),
            (&[4.0, 1.0, 3.0, 2.0], Some(2.5)),
            (&[1.0, f64::NAN, 3.0], Some(2.0)),
            (&[10.0, 10.0, 1000.0], Some(10.0)), // one outlier does not move it
        ];
        for (xs, want) in cases {
            assert_eq!(median(xs), *want, "{xs:?}");
        }
    }

    #[test]
    fn a_command_that_names_its_time_gets_it() {
        assert_eq!(asked_seconds("host:soak.py --minutes 60"), 3600.0);
        assert_eq!(asked_seconds("host:soak.py --minutes=5 x"), 300.0);
        assert_eq!(asked_seconds("host:soak.py --rounds 21"), 0.0);
        assert_eq!(asked_seconds("host:soak.py --minutes"), 0.0);
    }

    #[test]
    fn estimate_falls_back_in_order() {
        let cfg = SchedConfig {
            history_window: 3,
            ..Default::default()
        };
        let mut h = DurationHistory::default();
        // Old slow runs fall out of the window of 3.
        for s in [500.0, 500.0, 10.0, 12.0, 14.0] {
            h.record("boot", &hc("pi"), Some(Accel::Kvm), s);
        }
        h.record("net", &hc("mac"), Some(Accel::Hvf), 40.0);
        let mut sp = SpeedFactors::default();
        sp.set(
            &m("desktop"),
            SpeedClass::Guest(Arch::Aarch64, Accel::Tcg),
            0.25,
        );
        let e = Estimator::new(&h, &sp, &cfg);
        let kvm = SpeedClass::Guest(Arch::Aarch64, Accel::Kvm);
        let tcg = SpeedClass::Guest(Arch::Aarch64, Accel::Tcg);

        // 1. own class and accel: median of the last 3.
        let own = e.command("boot", &m("pi1"), &hc("pi"), Some(Accel::Kvm), kvm);
        assert_eq!(
            own,
            Estimate {
                seconds: 12.0,
                source: EstimateSource::HostHistory
            }
        );
        // Same class, other accel: not this key.
        let other = e.command("boot", &m("pi1"), &hc("pi"), Some(Accel::Tcg), kvm);
        assert_eq!(other.source, EstimateSource::AllHosts);
        // 2. all-host median divided by the speed factor.
        let tcg_est = e.command("net", &m("desktop"), &hc("desktop"), Some(Accel::Tcg), tcg);
        assert_eq!(
            tcg_est,
            Estimate {
                seconds: 160.0,
                source: EstimateSource::AllHosts
            }
        );
        // 3. default divided by the speed factor.
        let unknown = e.command("new", &m("desktop"), &hc("desktop"), Some(Accel::Tcg), tcg);
        assert_eq!(
            unknown,
            Estimate {
                seconds: 240.0,
                source: EstimateSource::Default
            }
        );
        let unknown_fast = e.command("new", &m("mac"), &hc("mac"), Some(Accel::Hvf), kvm);
        assert_eq!(unknown_fast.seconds, cfg.default_command_s);
    }

    #[test]
    fn only_ok_runs_enter_history() {
        let mut h = DurationHistory::default();
        let mut r = CommandResult {
            task: "t".into(),
            name: "boot".into(),
            status: CommandStatus::Timeout,
            rc: None,
            seconds: 3600.0,
            ran_host: m("pi1"),
            accel: Some(Accel::Kvm),
            attempt: 1,
            prior_failures: 0,
            detail: None,
            runs: 1,
        };
        h.record_result(&r, &hc("pi"));
        r.status = CommandStatus::Fail;
        h.record_result(&r, &hc("pi"));
        assert!(h.is_empty());
        r.status = CommandStatus::Ok;
        r.seconds = 9.0;
        h.record_result(&r, &hc("pi"));
        assert_eq!(h.last("boot", &hc("pi"), Some(Accel::Kvm), 5), &[9.0]);
        h.record("boot", &hc("pi"), Some(Accel::Kvm), f64::NAN);
        h.record("boot", &hc("pi"), Some(Accel::Kvm), -1.0);
        assert_eq!(h.last("boot", &hc("pi"), Some(Accel::Kvm), 5).len(), 1);
    }

    #[test]
    fn seeds_come_from_section_3() {
        let s = SpeedFactors::seeded();
        let tcg = s.get(&m("desktop"), SpeedClass::Guest(Arch::Aarch64, Accel::Tcg));
        // Pi KVM (1.0) is 4 to 10 times faster than desktop TCG.
        assert!((4.0..=10.0).contains(&(1.0 / tcg)), "{tcg}");
        let pi_build = s.get(&m("pi2"), SpeedClass::Build(Arch::Aarch64));
        assert!((450.0 / pi_build - 3286.0).abs() < 1e-6);
        assert_eq!(s.get(&m("mac"), SpeedClass::Build(Arch::Aarch64)), 1.0);
        assert_eq!(
            s.get(&m("desktop"), SpeedClass::Guest(Arch::X86_64, Accel::Kvm)),
            1.0
        );
    }

    #[test]
    fn ewma_table() {
        // (old, reference, actual, alpha, want)
        let cases = [
            (1.0, 100.0, 100.0, 0.2, 1.0),
            (1.0, 100.0, 200.0, 0.2, 0.9), // half speed sample: 0.8*1 + 0.2*0.5
            (1.0, 100.0, 50.0, 0.2, 1.2),  // double speed sample
            (0.5, 100.0, 100.0, 1.0, 1.0), // alpha 1 takes the sample
            (0.5, 100.0, 100.0, 0.0, 0.5), // alpha 0 keeps the old value
            (1.0, 0.0, 100.0, 0.2, 1.0),   // unusable reference
            (1.0, 100.0, 0.0, 0.2, 1.0),   // unusable actual
            (1.0, 100.0, f64::NAN, 0.2, 1.0),
        ];
        for (old, reference, actual, alpha, want) in cases {
            let mut s = SpeedFactors::default();
            s.set(&m("pi1"), SpeedClass::Host, old);
            let got = s.observe(&m("pi1"), SpeedClass::Host, reference, actual, alpha);
            assert!(
                (got - want).abs() < 1e-9,
                "old={old} ref={reference} actual={actual}: {got} != {want}"
            );
        }
    }

    #[test]
    fn ewma_converges_and_is_clamped() {
        let mut s = SpeedFactors::default();
        for _ in 0..200 {
            s.observe(&m("pi1"), SpeedClass::Host, 100.0, 400.0, 0.2);
        }
        assert!((s.get(&m("pi1"), SpeedClass::Host) - 0.25).abs() < 1e-6);
        for _ in 0..200 {
            s.observe(&m("pi1"), SpeedClass::Host, 1.0, 1e9, 1.0);
        }
        assert_eq!(s.get(&m("pi1"), SpeedClass::Host), SpeedFactors::MIN);
    }

    #[test]
    fn observe_command_uses_all_host_median() {
        let cfg = SchedConfig::default();
        let mut h = DurationHistory::default();
        let mut s = SpeedFactors::default();
        // No history: no reference, nothing learned.
        assert_eq!(
            s.observe_command(&h, &cfg, &m("pi1"), SpeedClass::Host, "c", 50.0),
            1.0
        );
        h.record("c", &hc("mac"), None, 100.0);
        let got = s.observe_command(&h, &cfg, &m("pi1"), SpeedClass::Host, "c", 200.0);
        assert!((got - 0.9).abs() < 1e-9);
    }

    #[test]
    fn an_emulated_guest_gets_three_times_the_declared_limit() {
        let mut c = crate::testkit::cmd("host:long.py");
        assert_eq!(declared_limit_s(&c, Some(Accel::Tcg)), None);
        c.limit_s = Some(6000);
        for (accel, want) in [
            (None, 6000),
            (Some(Accel::Kvm), 6000),
            (Some(Accel::Hvf), 6000),
            (Some(Accel::Tcg), 18_000),
        ] {
            assert_eq!(declared_limit_s(&c, accel), Some(want));
        }
    }

    #[test]
    fn timeout_table() {
        let cfg = SchedConfig::default();
        // (estimate, suite timeout, want)
        let cases = [
            (0.0, 7200, 900),
            (100.0, 7200, 1200),
            (100.5, 7200, 1202),
            (3000.0, 7200, 7200), // capped by the suite
            (100.0, 600, 600),
            (f64::NAN, 7200, 900),
            (-5.0, 7200, 900),
            (f64::INFINITY, 7200, 900),
            (100.0, 0, 1),
        ];
        for (est, suite, want) in cases {
            assert_eq!(
                command_timeout_s(est, suite, &cfg),
                want,
                "est={est} suite={suite}"
            );
        }
    }

    #[test]
    fn history_and_speeds_round_trip_as_json() {
        let mut h = DurationHistory::default();
        h.record("boot", &hc("pi"), Some(Accel::Kvm), 10.0);
        h.record("boot", &hc("mac"), None, 4.0);
        let back: DurationHistory =
            serde_json::from_str(&serde_json::to_string(&h).unwrap()).unwrap();
        assert_eq!(back, h);
        let s = SpeedFactors::seeded();
        let back: SpeedFactors = serde_json::from_str(&serde_json::to_string(&s).unwrap()).unwrap();
        assert_eq!(back, s);
    }
}
