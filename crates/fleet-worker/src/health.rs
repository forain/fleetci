//! Health probes (design 9) and the monitor task that runs them.
//!
//! Ported from the earlier host health scripts: a process stuck in
//! uninterruptible sleep, a `sync` that never returns, low disk, memory
//! pressure, a hot Pi, a laptop on battery. A probe that hangs is itself a
//! finding. Probes only read; they never signal or delete anything.

use crate::metrics::{HostSample, MetricsCfg, Sampler};
use crate::procs::ProcSample;
use fleet_proto::{HealthFlag, Ts};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

/// The same process must be seen stuck by every probe for this long.
pub const STUCK_S: i64 = 570;
/// A `sync` process older than this is stuck.
pub const SYNC_STUCK_S: u64 = 600;
/// PSI memory "full" avg60 above this sets `pressure`.
pub const PSI_MEM_FULL_AVG60_MAX: f32 = 20.0;
/// Pi temperature above this sets `thermal`.
pub const PI_TEMP_MAX_C: f32 = 80.0;
/// The "happening right now" bits of the Pi's throttled word (under-voltage,
/// frequency capped, throttled, soft temperature limit). Bits 16 and up only
/// say that it happened at some point since boot.
pub const THROTTLED_NOW_MASK: u32 = 0xF;

/// The wire name of a flag, used as key of `Snapshot.flag_notes`.
pub fn flag_name(f: HealthFlag) -> &'static str {
    match f {
        HealthFlag::Unhealthy => "unhealthy",
        HealthFlag::Lowdisk => "lowdisk",
        HealthFlag::Pressure => "pressure",
        HealthFlag::Thermal => "thermal",
        HealthFlag::OnBattery => "on-battery",
    }
}

#[derive(Clone, Debug)]
struct Sighting {
    start: u64,
    first: Ts,
}

/// What one probe round looked at.
pub struct ProbeInput<'a> {
    pub now: Ts,
    /// `None` when the process table could not be read this round.
    pub procs: Option<&'a [ProcSample]>,
    pub sample: &'a HostSample,
    pub disk_floor_gb: u32,
    pub is_pi: bool,
    pub is_laptop: bool,
    /// The probe did not come back in time.
    pub hung: bool,
}

/// Flags and one short note per flag.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Health {
    pub flags: Vec<HealthFlag>,
    pub notes: BTreeMap<String, String>,
}

impl Health {
    fn set(&mut self, f: HealthFlag, note: String) {
        if !self.flags.contains(&f) {
            self.flags.push(f);
            self.flags.sort();
        }
        let e = self.notes.entry(flag_name(f).to_string()).or_default();
        if !e.is_empty() {
            e.push_str("; ");
        }
        e.push_str(&note);
    }
}

/// Remembers stuck-process sightings between probe rounds.
#[derive(Debug, Default)]
pub struct HealthTracker {
    stuck: HashMap<i32, Sighting>,
}

impl HealthTracker {
    pub fn evaluate(&mut self, i: &ProbeInput<'_>) -> Health {
        let mut h = Health::default();
        if i.hung {
            h.set(HealthFlag::Unhealthy, "health probe hung".to_string());
        }
        if let Some(procs) = i.procs {
            // A sighting survives only while the same process (pid and start
            // time) is stuck in every round. One sighting is not a finding.
            let mut next = HashMap::new();
            for p in procs.iter().filter(|p| p.stuck) {
                let first = match self.stuck.get(&p.pid) {
                    Some(s) if s.start == p.start => s.first,
                    _ => i.now,
                };
                if i.now - first >= STUCK_S {
                    h.set(
                        HealthFlag::Unhealthy,
                        format!(
                            "process {} (pid {}) in uninterruptible sleep for {} min",
                            p.comm,
                            p.pid,
                            (i.now - first) / 60
                        ),
                    );
                }
                next.insert(
                    p.pid,
                    Sighting {
                        start: p.start,
                        first,
                    },
                );
            }
            self.stuck = next;
            for p in procs
                .iter()
                .filter(|p| p.comm == "sync" && p.age_s > SYNC_STUCK_S)
            {
                h.set(
                    HealthFlag::Unhealthy,
                    format!("sync (pid {}) running for {} min", p.pid, p.age_s / 60),
                );
            }
        }
        let floor_mb = i.disk_floor_gb as u64 * 1024;
        for (n, d) in i.sample.disks.iter().enumerate() {
            if d.free_mb < floor_mb {
                h.set(
                    HealthFlag::Lowdisk,
                    format!(
                        "farm root {}: {} GB free, floor {} GB",
                        n + 1,
                        d.free_mb / 1024,
                        i.disk_floor_gb
                    ),
                );
            }
        }
        let psi = &i.sample.psi;
        if psi.available && psi.mem_full_avg60 > PSI_MEM_FULL_AVG60_MAX {
            h.set(
                HealthFlag::Pressure,
                format!("PSI memory full avg60 {:.1}%", psi.mem_full_avg60),
            );
        }
        if i.is_pi {
            if let Some(t) = i.sample.throttled.filter(|t| t & THROTTLED_NOW_MASK != 0) {
                h.set(HealthFlag::Thermal, format!("throttled={t:#x}"));
            }
            if let Some(t) = i.sample.temp_c.filter(|t| *t > PI_TEMP_MAX_C) {
                h.set(HealthFlag::Thermal, format!("{t:.0} C"));
            }
        }
        if i.is_laptop && i.sample.on_ac == Some(false) {
            h.set(HealthFlag::OnBattery, "not on AC power".to_string());
        }
        h
    }
}

/// What the monitor publishes for heartbeats and admission.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HostState {
    pub sample: HostSample,
    pub health: Health,
    /// QEMU processes inside the process groups of this worker's tasks.
    pub guest_count: u32,
    /// False until the first sample arrived.
    pub ready: bool,
}

/// Monitor settings; they follow the machine policy.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MonitorCfg {
    pub metrics: MetricsCfg,
    pub disk_floor_gb: u32,
}

/// Where the monitor gets its readings. The default reads the real host;
/// tests substitute their own.
pub trait HostProbe: Send + 'static {
    /// Called from a blocking thread. May be slow; the monitor times it out.
    fn sample(&mut self, cfg: &MetricsCfg) -> HostSample;
    /// The process table, read only on probe rounds.
    fn processes(&mut self) -> Option<Vec<ProcSample>>;
}

/// Reads the real host.
#[derive(Default)]
pub struct SystemProbe {
    sampler: Sampler,
}

impl HostProbe for SystemProbe {
    fn sample(&mut self, cfg: &MetricsCfg) -> HostSample {
        self.sampler.sample(cfg)
    }
    fn processes(&mut self) -> Option<Vec<ProcSample>> {
        crate::procs::list_processes().ok()
    }
}

/// The process groups of the worker's own tasks, for counting guests.
pub type TaskGroups = Arc<Mutex<BTreeSet<i32>>>;

/// Counts QEMU processes that live in one of the worker's task groups.
pub fn count_guests(procs: &[ProcSample], groups: &BTreeSet<i32>) -> u32 {
    procs
        .iter()
        .filter(|p| groups.contains(&p.pgrp) && p.comm.starts_with("qemu-system"))
        .count() as u32
}

pub struct MonitorTimes {
    /// How often to sample metrics (the heartbeat period).
    pub sample_every: Duration,
    /// How often to run the health probes (30 s).
    pub probe_every: Duration,
    /// A round that takes longer than this counts as hung.
    pub timeout: Duration,
}

impl Default for MonitorTimes {
    fn default() -> Self {
        Self {
            sample_every: Duration::from_secs(fleet_proto::HEARTBEAT_S),
            probe_every: Duration::from_secs(30),
            timeout: Duration::from_secs(20),
        }
    }
}

struct Round {
    probe: Box<dyn HostProbe>,
    sample: HostSample,
    procs: Option<Vec<ProcSample>>,
    probed: bool,
}

/// Runs the sampler and the probes off the async threads and publishes the
/// latest [`HostState`]. The task ends when every receiver is gone.
pub fn spawn_monitor(
    probe: Box<dyn HostProbe>,
    cfg: watch::Receiver<MonitorCfg>,
    groups: TaskGroups,
    times: MonitorTimes,
) -> (watch::Receiver<HostState>, tokio::task::JoinHandle<()>) {
    let (tx, rx) = watch::channel(HostState::default());
    let handle = tokio::spawn(async move {
        let mut tracker = HealthTracker::default();
        let mut probe = Some(probe);
        let mut inflight: Option<tokio::task::JoinHandle<Round>> = None;
        let mut last_probe: Option<tokio::time::Instant> = None;
        let mut state = HostState::default();
        let mut last_procs_health = Health::default();
        let mut tick = tokio::time::interval(times.sample_every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = tx.closed() => return,
            }
            let mcfg = cfg.borrow().clone();
            if inflight.is_none() {
                // Only one round at a time: while an old one is stuck no new
                // one starts (it would only pile up behind the same hang).
                let Some(mut p) = probe.take() else { continue };
                let due = last_probe
                    .map(|t| t.elapsed() >= times.probe_every)
                    .unwrap_or(true);
                let m = mcfg.metrics.clone();
                inflight = Some(tokio::task::spawn_blocking(move || {
                    let sample = p.sample(&m);
                    let procs = if due { p.processes() } else { None };
                    Round {
                        probe: p,
                        sample,
                        procs,
                        probed: due,
                    }
                }));
            }
            let res =
                tokio::time::timeout(times.timeout, inflight.as_mut().expect("round in flight"))
                    .await;
            let now = crate::now_ts();
            match res {
                Ok(Ok(round)) => {
                    inflight = None;
                    probe = Some(round.probe);
                    state.sample = round.sample;
                    if round.probed {
                        last_probe = Some(tokio::time::Instant::now());
                    }
                    let input = ProbeInput {
                        now,
                        procs: round.procs.as_deref(),
                        sample: &state.sample,
                        disk_floor_gb: mcfg.disk_floor_gb,
                        is_pi: mcfg.metrics.is_pi,
                        is_laptop: mcfg.metrics.is_laptop,
                        hung: false,
                    };
                    let mut health = tracker.evaluate(&input);
                    if let Some(procs) = &round.procs {
                        state.guest_count =
                            count_guests(procs, &groups.lock().expect("groups lock"));
                        // Remember the process findings for the rounds in
                        // between, which do not read the process table.
                        last_procs_health = Health::default();
                        if let Some(n) = health.notes.get(flag_name(HealthFlag::Unhealthy)) {
                            last_procs_health.set(HealthFlag::Unhealthy, n.clone());
                        }
                    } else if let Some(n) = last_procs_health
                        .notes
                        .get(flag_name(HealthFlag::Unhealthy))
                    {
                        health.set(HealthFlag::Unhealthy, n.clone());
                    }
                    state.health = health;
                    state.ready = true;
                }
                Ok(Err(e)) => {
                    // The probe panicked; its source is gone with it.
                    inflight = None;
                    state.health = Health::default();
                    state
                        .health
                        .set(HealthFlag::Unhealthy, format!("health probe failed: {e}"));
                    state.ready = true;
                }
                Err(_) => {
                    let input = ProbeInput {
                        now,
                        procs: None,
                        sample: &state.sample,
                        disk_floor_gb: mcfg.disk_floor_gb,
                        is_pi: mcfg.metrics.is_pi,
                        is_laptop: mcfg.metrics.is_laptop,
                        hung: true,
                    };
                    state.health = tracker.evaluate(&input);
                    state.ready = true;
                }
            }
            if tx.send(state.clone()).is_err() {
                return;
            }
        }
    });
    (rx, handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::{DiskFree, Psi};

    fn proc_(pid: i32, comm: &str, stuck: bool, start: u64, age_s: u64) -> ProcSample {
        ProcSample {
            pid,
            comm: comm.into(),
            stuck,
            start,
            age_s,
            pgrp: pid,
        }
    }

    fn input<'a>(now: Ts, procs: &'a [ProcSample], sample: &'a HostSample) -> ProbeInput<'a> {
        ProbeInput {
            now,
            procs: Some(procs),
            sample,
            disk_floor_gb: 20,
            is_pi: false,
            is_laptop: false,
            hung: false,
        }
    }

    #[test]
    fn stuck_process_needs_570_s_of_unbroken_sightings() {
        let mut t = HealthTracker::default();
        let s = HostSample::default();
        let stuck = [proc_(10, "rsync", true, 111, 5000)];
        assert!(
            t.evaluate(&input(1000, &stuck, &s)).flags.is_empty(),
            "one sighting is only a sighting"
        );
        assert!(t.evaluate(&input(1000 + 569, &stuck, &s)).flags.is_empty());
        let h = t.evaluate(&input(1000 + 570, &stuck, &s));
        assert_eq!(h.flags, vec![HealthFlag::Unhealthy]);
        assert!(h.notes["unhealthy"].contains("rsync"), "{h:?}");
        // It recovers: the sighting is forgotten and the clock restarts.
        let fine = [proc_(10, "rsync", false, 111, 5000)];
        assert!(t.evaluate(&input(1600, &fine, &s)).flags.is_empty());
        assert!(t.evaluate(&input(1630, &stuck, &s)).flags.is_empty());
        assert!(t.evaluate(&input(1630 + 569, &stuck, &s)).flags.is_empty());
    }

    #[test]
    fn pid_reuse_restarts_the_clock() {
        let mut t = HealthTracker::default();
        let s = HostSample::default();
        assert!(t
            .evaluate(&input(0, &[proc_(10, "a", true, 111, 1)], &s))
            .flags
            .is_empty());
        // Same pid, other start time: a different process.
        assert!(t
            .evaluate(&input(600, &[proc_(10, "b", true, 222, 1)], &s))
            .flags
            .is_empty());
        assert_eq!(
            t.evaluate(&input(1170, &[proc_(10, "b", true, 222, 1)], &s))
                .flags,
            vec![HealthFlag::Unhealthy]
        );
    }

    #[test]
    fn a_round_without_process_table_keeps_the_sightings() {
        let mut t = HealthTracker::default();
        let s = HostSample::default();
        let stuck = [proc_(10, "a", true, 1, 1)];
        t.evaluate(&input(0, &stuck, &s));
        let mut i = input(300, &stuck, &s);
        i.procs = None;
        assert!(t.evaluate(&i).flags.is_empty());
        assert_eq!(
            t.evaluate(&input(570, &stuck, &s)).flags,
            vec![HealthFlag::Unhealthy]
        );
    }

    #[test]
    fn old_sync_is_unhealthy_young_sync_is_not() {
        let mut t = HealthTracker::default();
        let s = HostSample::default();
        assert!(t
            .evaluate(&input(0, &[proc_(5, "sync", false, 1, 600)], &s))
            .flags
            .is_empty());
        let h = t.evaluate(&input(
            0,
            &[
                proc_(5, "sync", false, 1, 601),
                proc_(6, "syncthing", false, 1, 99999),
            ],
            &s,
        ));
        assert_eq!(h.flags, vec![HealthFlag::Unhealthy]);
        assert!(h.notes["unhealthy"].contains("pid 5"));
        assert!(!h.notes["unhealthy"].contains("pid 6"));
    }

    #[test]
    fn lowdisk_pressure_thermal_battery_and_hung() {
        let mut t = HealthTracker::default();
        let mut s = HostSample {
            disks: vec![
                DiskFree {
                    root: "/a".into(),
                    free_mb: 30 * 1024,
                    total_mb: 100 * 1024,
                },
                DiskFree {
                    root: "/b".into(),
                    free_mb: 20 * 1024 - 1,
                    total_mb: 100 * 1024,
                },
            ],
            psi: Psi {
                mem_full_avg60: 20.5,
                available: true,
                ..Default::default()
            },
            temp_c: Some(81.0),
            throttled: Some(0x50000),
            on_ac: Some(false),
            ..Default::default()
        };
        // Not a Pi, not a laptop: only disk and pressure apply.
        let h = t.evaluate(&input(0, &[], &s));
        assert_eq!(h.flags, vec![HealthFlag::Lowdisk, HealthFlag::Pressure]);
        assert!(h.notes["lowdisk"].contains("farm root 2"), "{h:?}");
        assert!(!h.notes["lowdisk"].contains("/b"), "no host paths in notes");
        let mut i = input(0, &[], &s);
        i.is_pi = true;
        i.is_laptop = true;
        i.hung = true;
        let h = t.evaluate(&i);
        assert_eq!(
            h.flags,
            vec![
                HealthFlag::Unhealthy,
                HealthFlag::Lowdisk,
                HealthFlag::Pressure,
                HealthFlag::Thermal,
                HealthFlag::OnBattery
            ]
        );
        assert!(h.notes["unhealthy"].contains("hung"));
        // Exactly at the limits nothing fires; history-only throttle bits do not count.
        s.disks[1].free_mb = 20 * 1024;
        s.psi.mem_full_avg60 = 20.0;
        s.temp_c = Some(80.0);
        s.on_ac = Some(true);
        let mut i = input(0, &[], &s);
        i.is_pi = true;
        i.is_laptop = true;
        assert!(t.evaluate(&i).flags.is_empty());
        s.throttled = Some(0x50004);
        let mut i = input(0, &[], &s);
        i.is_pi = true;
        assert_eq!(t.evaluate(&i).flags, vec![HealthFlag::Thermal]);
        // PSI that is not available is ignored even with numbers in it.
        s.psi = Psi {
            mem_full_avg60: 99.0,
            available: false,
            ..Default::default()
        };
        assert!(t.evaluate(&input(0, &[], &s)).flags.is_empty());
    }

    #[test]
    fn guests_are_counted_only_in_own_groups() {
        let mut procs = vec![
            proc_(1, "qemu-system-x86", false, 1, 1),
            proc_(2, "qemu-system-aarch64", false, 1, 1),
        ];
        procs[0].pgrp = 100;
        procs[1].pgrp = 200;
        procs.push(ProcSample {
            pgrp: 100,
            ..proc_(3, "sh", false, 1, 1)
        });
        let groups: BTreeSet<i32> = [100].into_iter().collect();
        assert_eq!(count_guests(&procs, &groups), 1);
        assert_eq!(count_guests(&procs, &BTreeSet::new()), 0);
    }

    struct SlowProbe(Duration);
    impl HostProbe for SlowProbe {
        fn sample(&mut self, _cfg: &MetricsCfg) -> HostSample {
            std::thread::sleep(self.0);
            HostSample {
                cpu_pct: 42.0,
                ..Default::default()
            }
        }
        fn processes(&mut self) -> Option<Vec<ProcSample>> {
            Some(vec![])
        }
    }

    #[tokio::test]
    async fn a_hung_probe_counts_as_unhealthy_and_recovers() {
        let (_cfg_tx, cfg_rx) = watch::channel(MonitorCfg::default());
        let times = MonitorTimes {
            sample_every: Duration::from_millis(20),
            probe_every: Duration::from_millis(20),
            timeout: Duration::from_millis(60),
        };
        let (mut rx, handle) = spawn_monitor(
            Box::new(SlowProbe(Duration::from_millis(400))),
            cfg_rx,
            TaskGroups::default(),
            times,
        );
        rx.changed().await.unwrap();
        let st = rx.borrow().clone();
        assert_eq!(st.health.flags, vec![HealthFlag::Unhealthy]);
        assert!(st.health.notes["unhealthy"].contains("hung"));
        // When the slow round finally returns the flag clears.
        let ok = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                rx.changed().await.unwrap();
                let st = rx.borrow().clone();
                if st.health.flags.is_empty() && st.sample.cpu_pct == 42.0 {
                    break;
                }
            }
        })
        .await;
        assert!(ok.is_ok(), "monitor never recovered");
        drop(rx);
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("monitor ends when unobserved")
            .unwrap();
    }
}
