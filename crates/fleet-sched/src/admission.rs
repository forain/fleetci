//! Admission control (design 7.2.2): can this host take one more task right
//! now, judged from its latest snapshot?

use crate::config::SchedConfig;
use crate::state::HostState;
use fleet_proto::{Exclusive, HealthFlag, TaskKind, TaskSpec, Ts};
use serde::{Deserialize, Serialize};

/// Resources on top of (positive) or released from (negative) what the
/// snapshot shows: tasks placed earlier in the same tick, or tasks assumed
/// finished when the scheduler looks ahead.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Adjust {
    pub mem_mb: i64,
    pub disk_mb: i64,
    /// Disk and memory kept for tasks that wait for the host: that of the
    /// largest one. They do not start all at once, and what those that do
    /// start use is in the next snapshot. (Added up, a dozen waiting tasks
    /// once made 127 GB of free disk look like 28.) Their guests do add up:
    /// that keeps later tasks behind them.
    pub waiting_disk_mb: i64,
    pub waiting_mem_mb: i64,
    pub guests: i64,
    pub builds: i64,
    /// Skip the load rule: used when looking ahead to a time when running
    /// tasks have finished and the current load says nothing.
    pub ignore_load: bool,
}

impl Adjust {
    /// Adds the needs of `spec`.
    pub fn take(&mut self, spec: &TaskSpec) {
        self.apply(spec, 1);
    }

    /// Keeps room for `spec`, which waits for the host.
    pub fn keep_for(&mut self, spec: &TaskSpec, add_up: bool) {
        self.take(spec);
        if !add_up {
            let r = &spec.requirements;
            let (disk, mem) = (r.disk_mb as i64, r.mem_mb as i64);
            self.disk_mb -= disk;
            self.mem_mb -= mem;
            self.waiting_disk_mb = self.waiting_disk_mb.max(disk);
            self.waiting_mem_mb = self.waiting_mem_mb.max(mem);
        }
    }

    /// Releases the needs of `spec`.
    pub fn release(&mut self, spec: &TaskSpec) {
        self.apply(spec, -1);
    }

    fn apply(&mut self, spec: &TaskSpec, sign: i64) {
        let r = &spec.requirements;
        self.mem_mb += sign * r.mem_mb as i64;
        self.disk_mb += sign * r.disk_mb as i64;
        self.guests += sign * i64::from(r.guests);
        if spec.kind == TaskKind::Build {
            self.builds += sign;
        }
    }
}

/// Why a host cannot take a task right now.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "why", rename_all = "kebab-case")]
pub enum Inadmissible {
    /// No snapshot or no registration: nothing is known about the host.
    NoSnapshot,
    /// The latest snapshot is too old to trust.
    StaleSnapshot {
        age_s: i64,
    },
    /// A health flag that forbids new tasks (section 9).
    Health {
        flag: HealthFlag,
    },
    /// The laptop runs no tests on battery.
    OnBattery,
    /// A thermally throttled host runs no perf job.
    ThermalNoPerf,
    PsiMem {
        some_avg10: f32,
        limit: f32,
    },
    PsiIo {
        full_avg10: f32,
        limit: f32,
    },
    /// The snapshot has no figure for the work root.
    NoWorkRoot,
    Disk {
        free_mb: i64,
        need_mb: i64,
    },
    /// `/` or the place of temporary files is nearly full.
    SystemDisk {
        root: String,
        free_mb: u64,
        need_mb: u64,
    },
    Load {
        load1: f32,
        limit: f32,
    },
    MaxGuests {
        used: i64,
        wanted: u32,
        limit: u32,
    },
    MaxBuilds {
        running: i64,
        limit: u32,
    },
    Memory {
        free_after_mb: i64,
        reserve_mb: i64,
    },
}

impl Inadmissible {
    /// True for reasons that go away when tasks on the host finish. The
    /// others (health, pressure, disk, battery) have no predictable end, so
    /// the scheduler does not queue behind them.
    pub fn is_capacity(&self) -> bool {
        matches!(
            self,
            Inadmissible::Load { .. }
                | Inadmissible::MaxGuests { .. }
                | Inadmissible::MaxBuilds { .. }
                | Inadmissible::Memory { .. }
        )
    }
}

impl Inadmissible {
    /// True for what is over soon by itself: load, pressure, a heartbeat
    /// that is late.
    pub fn passes(&self) -> bool {
        self.is_capacity()
            || matches!(
                self,
                Inadmissible::NoSnapshot
                    | Inadmissible::StaleSnapshot { .. }
                    | Inadmissible::ThermalNoPerf
                    | Inadmissible::PsiMem { .. }
                    | Inadmissible::PsiIo { .. }
            )
    }
}

impl std::fmt::Display for Inadmissible {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let gb = |mb: &i64| *mb as f64 / 1024.0;
        match self {
            Inadmissible::NoSnapshot => write!(f, "has not reported yet"),
            Inadmissible::StaleSnapshot { age_s } => write!(f, "last reported {age_s} s ago"),
            Inadmissible::Health { flag } => write!(f, "is unwell ({flag:?})"),
            Inadmissible::OnBattery => write!(f, "runs on battery"),
            Inadmissible::ThermalNoPerf => write!(f, "is too hot for a test that runs alone"),
            Inadmissible::PsiMem { some_avg10, limit } => {
                write!(
                    f,
                    "is short of memory (pressure {some_avg10:.0} %, limit {limit:.0} %)"
                )
            }
            Inadmissible::PsiIo { full_avg10, limit } => {
                write!(
                    f,
                    "has a busy disk (pressure {full_avg10:.0} %, limit {limit:.0} %)"
                )
            }
            Inadmissible::NoWorkRoot => write!(f, "reports no disk for its work"),
            Inadmissible::Disk { free_mb, need_mb } => write!(
                f,
                "lacks disk: {:.1} GB free, {:.1} GB needed with its reserve",
                gb(free_mb),
                gb(need_mb)
            ),
            Inadmissible::SystemDisk {
                root,
                free_mb,
                need_mb,
            } => write!(
                f,
                "has {:.1} GB free on {root}, less than {:.1} GB",
                *free_mb as f64 / 1024.0,
                *need_mb as f64 / 1024.0
            ),
            Inadmissible::Load { load1, limit } => {
                write!(f, "is loaded ({load1:.1}, limit {limit:.0})")
            }
            Inadmissible::MaxGuests { used, limit, .. } => {
                write!(f, "runs {used} of {limit} guests")
            }
            Inadmissible::MaxBuilds { running, limit } => {
                write!(f, "runs {running} of {limit} builds")
            }
            Inadmissible::Memory {
                free_after_mb,
                reserve_mb,
            } => write!(
                f,
                "lacks memory: {:.1} GB would be left of the {:.1} GB reserve",
                gb(free_after_mb),
                gb(reserve_mb)
            ),
        }
    }
}

/// The guest limit that holds right now: `max_guests`, halved (but not below
/// one) while the host is thermally throttled (section 9).
pub fn guest_limit(host: &HostState) -> u32 {
    let max = host.view.policy.max_guests;
    let thermal = host
        .view
        .snapshot
        .as_ref()
        .is_some_and(|s| s.flags.contains(&HealthFlag::Thermal));
    if thermal && max > 1 {
        max / 2
    } else {
        max
    }
}

/// Needs of active tasks the snapshot does not show yet (leased, or started
/// after the sample was taken).
fn unreflected(host: &HostState) -> Adjust {
    let mut a = Adjust::default();
    if let Some(s) = &host.view.snapshot {
        for t in host
            .active
            .iter()
            .filter(|t| !s.running_tasks.contains(&t.spec.id))
        {
            a.take(&t.spec);
        }
    }
    a
}

/// Guests in use: what the snapshot counts plus what it cannot show yet, but
/// never less than what the active tasks declare.
pub fn guests_in_use(host: &HostState, adjust: &Adjust) -> i64 {
    let seen = host
        .view
        .snapshot
        .as_ref()
        .map_or(0, |s| i64::from(s.guest_count));
    let declared: i64 = host
        .active
        .iter()
        .map(|t| i64::from(t.spec.requirements.guests))
        .sum();
    ((seen + unreflected(host).guests).max(declared) + adjust.guests).max(0)
}

/// Memory free for new tasks, in MB, before any reserve.
pub fn free_mem_mb(host: &HostState, adjust: &Adjust) -> i64 {
    let free = host
        .view
        .snapshot
        .as_ref()
        .map_or(0, |s| s.mem_free_mb as i64);
    free - unreflected(host).mem_mb - adjust.mem_mb - adjust.waiting_mem_mb
}

/// Admission of one more task on `host` (7.2.2), with `adjust` on top of
/// the snapshot. All of these must hold:
/// - a fresh snapshot; no blocking health flag; on AC power;
/// - PSI mem `some avg10` and io `full avg10` under their limits, where the
///   host has PSI;
/// - free disk on the work root at least the task's disk plus the host's floor;
/// - free space on `/` and for temporary files, where the host reports it;
/// - load1 below cpus x 1.5;
/// - guests within `max_guests` (halved when thermal), builds within
///   `max_parallel_builds`;
/// - free memory after the task at least the reserve (15% or 4 GB).
pub fn admit(
    spec: &TaskSpec,
    host: &HostState,
    adjust: &Adjust,
    config: &SchedConfig,
    now: Ts,
) -> Result<(), Inadmissible> {
    let req = &spec.requirements;
    let (Some(snap), Some(info)) = (&host.view.snapshot, &host.view.info) else {
        return Err(Inadmissible::NoSnapshot);
    };
    let age_s = now - snap.ts;
    if age_s > config.snapshot_max_age_s {
        return Err(Inadmissible::StaleSnapshot { age_s });
    }

    // Health (section 9).
    if snap.on_ac == Some(false) {
        return Err(Inadmissible::OnBattery);
    }
    let mut flags = snap.flags.clone();
    flags.sort();
    if let Some(flag) = flags.iter().copied().find(|f| f.blocks_new_tasks()) {
        return Err(match flag {
            HealthFlag::OnBattery => Inadmissible::OnBattery,
            flag => Inadmissible::Health { flag },
        });
    }
    let perf = spec.kind == TaskKind::PerfRun || req.exclusive == Exclusive::Quiet;
    if perf && flags.contains(&HealthFlag::Thermal) {
        return Err(Inadmissible::ThermalNoPerf);
    }

    // Pressure, only where the host reports it.
    if snap.psi.available {
        if snap.psi.mem_some_avg10 >= config.psi_mem_some_avg10_max {
            return Err(Inadmissible::PsiMem {
                some_avg10: snap.psi.mem_some_avg10,
                limit: config.psi_mem_some_avg10_max,
            });
        }
        if snap.psi.io_full_avg10 >= config.psi_io_full_avg10_max {
            return Err(Inadmissible::PsiIo {
                full_avg10: snap.psi.io_full_avg10,
                limit: config.psi_io_full_avg10_max,
            });
        }
    }

    let pending = unreflected(host);

    // Disk on the work root: the first farm root, else the tightest disk.
    let work_root = host
        .view
        .policy
        .farm_roots
        .first()
        .and_then(|root| snap.disks.iter().find(|d| &d.root == root))
        .or_else(|| snap.disks.iter().min_by_key(|d| d.free_mb));
    let Some(disk) = work_root else {
        return Err(Inadmissible::NoWorkRoot);
    };
    let free_mb = disk.free_mb as i64 - pending.disk_mb - adjust.disk_mb - adjust.waiting_disk_mb;
    let need_mb = req.disk_mb as i64 + i64::from(host.view.policy.disk_floor_gb) * 1024;
    if free_mb < need_mb {
        return Err(Inadmissible::Disk { free_mb, need_mb });
    }

    for d in &snap.system_disks {
        let need = config.system_disk_min_mb.min(d.total_mb / 10);
        if d.free_mb < need {
            return Err(Inadmissible::SystemDisk {
                root: d.root.clone(),
                free_mb: d.free_mb,
                need_mb: need,
            });
        }
    }

    if !adjust.ignore_load {
        let limit = (f64::from(info.cpus) * config.load_per_cpu_max) as f32;
        if snap.load1 >= limit {
            return Err(Inadmissible::Load {
                load1: snap.load1,
                limit,
            });
        }
    }

    if req.guests > 0 {
        let limit = guest_limit(host);
        let used = guests_in_use(host, adjust);
        if used + i64::from(req.guests) > i64::from(limit) {
            return Err(Inadmissible::MaxGuests {
                used,
                wanted: req.guests,
                limit,
            });
        }
    }
    if spec.kind == TaskKind::Build {
        let limit = host.view.policy.max_parallel_builds;
        let running = host
            .active
            .iter()
            .filter(|t| t.spec.kind == TaskKind::Build)
            .count() as i64
            + adjust.builds;
        if running >= i64::from(limit) {
            return Err(Inadmissible::MaxBuilds { running, limit });
        }
    }

    let reserve_mb = ((info.mem_mb as f64 * config.mem_reserve_fraction).ceil() as i64)
        .max(config.mem_reserve_min_mb as i64);
    let free_after_mb = free_mem_mb(host, adjust) - req.mem_mb as i64;
    if free_after_mb < reserve_mb {
        return Err(Inadmissible::Memory {
            free_after_mb,
            reserve_mb,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::ActiveTask;
    use crate::testkit::*;
    use fleet_proto::{Arch, DiskFree, TaskState};

    fn adm(spec: &TaskSpec, host: &HostState) -> Result<(), Inadmissible> {
        admit(spec, host, &Adjust::default(), &SchedConfig::default(), NOW)
    }

    #[test]
    fn a_full_system_disk_stops_new_work() {
        // (free, total, admitted): 5 GB, or a tenth of a small one.
        for (free, total, ok) in [
            (5 * 1024, 400_000, true),
            (5 * 1024 - 1, 400_000, false),
            (900, 8_000, true),
            (700, 8_000, false),
        ] {
            let mut h = desktop();
            snap(&mut h).system_disks = vec![DiskFree {
                root: "/".into(),
                free_mb: free,
                total_mb: total,
            }];
            let r = adm(&shard("t", Arch::X86_64, &["a"]).spec, &h);
            assert_eq!(r.is_ok(), ok, "{free} of {total}: {r:?}");
        }
    }

    #[test]
    fn idle_fleet_admits() {
        for h in fleet() {
            let arch = h.view.info.as_ref().unwrap().arch;
            assert_eq!(
                adm(&shard("t", arch, &["a"]).spec, &h),
                Ok(()),
                "{}",
                h.id()
            );
        }
    }

    #[test]
    fn memory_reserve_is_the_larger_of_15_percent_and_4_gb() {
        // (machine mem GB, free MB, task MB, admitted)
        let cases = [
            // 16 GB: 15% is 2458 MB, so the 4 GB floor holds.
            (16, 4096 + 2048, 2048, true),
            (16, 4096 + 2047, 2048, false),
            // 128 GB: 15% is 19661 MB (rounded up).
            (128, 19661 + 2048, 2048, true),
            (128, 19660 + 2048, 2048, false),
            (128, 4096 + 2048, 2048, false),
        ];
        for (gb, free, task, ok) in cases {
            let mut h = mac();
            h.view.info.as_mut().unwrap().mem_mb = gb * 1024;
            snap(&mut h).mem_free_mb = free;
            let mut t = shard("t", Arch::Aarch64, &["a"]);
            t.spec.requirements.mem_mb = task;
            let got = adm(&t.spec, &h);
            assert_eq!(got.is_ok(), ok, "{gb} GB free={free}: {got:?}");
            if !ok {
                assert!(matches!(got, Err(Inadmissible::Memory { .. })));
            }
        }
    }

    #[test]
    fn psi_rules_only_where_psi_exists() {
        // (available, mem some avg10, io full avg10, expected)
        let cases: [(bool, f32, f32, Option<&str>); 7] = [
            (true, 9.9, 4.9, None),
            (true, 10.0, 0.0, Some("mem")),
            (true, 35.0, 0.0, Some("mem")),
            (true, 0.0, 5.0, Some("io")),
            (true, 0.0, 50.0, Some("io")),
            // No PSI on the host (macOS): the numbers are zero filler and are not judged.
            (false, 99.0, 99.0, None),
            (false, 0.0, 0.0, None),
        ];
        for (available, mem, io, want) in cases {
            let mut h = pi1();
            let s = snap(&mut h);
            s.psi.available = available;
            s.psi.mem_some_avg10 = mem;
            s.psi.io_full_avg10 = io;
            let got = adm(&shard("t", Arch::Aarch64, &["a"]).spec, &h);
            match want {
                None => assert_eq!(got, Ok(()), "{available} {mem} {io}"),
                Some("mem") => assert!(matches!(got, Err(Inadmissible::PsiMem { .. })), "{got:?}"),
                Some(_) => assert!(matches!(got, Err(Inadmissible::PsiIo { .. })), "{got:?}"),
            }
        }
    }

    #[test]
    fn disk_floor_per_host() {
        let task_mb = 4096;
        // (host, floor GB): mac 40, pi2 12, others 20.
        let cases = [
            (mac(), 40),
            (pi2(), 12),
            (pi1(), 20),
            (desktop(), 20),
            (laptop(), 20),
        ];
        for (mut h, floor_gb) in cases {
            assert_eq!(h.view.policy.disk_floor_gb, floor_gb, "{}", h.id());
            let arch = h.view.info.as_ref().unwrap().arch;
            let t = shard("t", arch, &["a"]);
            let need = u64::from(floor_gb) * 1024 + task_mb;
            snap(&mut h).disks[0].free_mb = need;
            assert_eq!(adm(&t.spec, &h), Ok(()), "{}", h.id());
            snap(&mut h).disks[0].free_mb = need - 1;
            assert_eq!(
                adm(&t.spec, &h),
                Err(Inadmissible::Disk {
                    free_mb: need as i64 - 1,
                    need_mb: need as i64
                }),
                "{}",
                h.id()
            );
        }
    }

    #[test]
    fn work_root_is_the_first_farm_root() {
        let t = shard("t", Arch::Aarch64, &["a"]).spec;
        let mut h = mac();
        snap(&mut h).disks.insert(
            0,
            DiskFree {
                root: "/other".into(),
                free_mb: 1,
                total_mb: 10,
            },
        );
        assert_eq!(adm(&t, &h), Ok(()));
        // Unknown work root: the tightest disk decides.
        h.view.policy.farm_roots = vec!["/elsewhere".into()];
        assert!(matches!(
            adm(&t, &h),
            Err(Inadmissible::Disk { free_mb: 1, .. })
        ));
        snap(&mut h).disks.clear();
        assert_eq!(adm(&t, &h), Err(Inadmissible::NoWorkRoot));
    }

    #[test]
    fn load_limit_is_cpus_times_1_5() {
        // pi: 4 cpus, limit 6.0; desktop: 32 cpus, limit 48.
        let cases = [
            (pi1(), 5.9, true),
            (pi1(), 6.0, false),
            (desktop(), 47.9, true),
            (desktop(), 48.0, false),
        ];
        for (mut h, load, ok) in cases {
            snap(&mut h).load1 = load;
            let arch = h.view.info.as_ref().unwrap().arch;
            let t = shard("t", arch, &["a"]).spec;
            let got = adm(&t, &h);
            assert_eq!(got.is_ok(), ok, "{} load {load}: {got:?}", h.id());
            if !ok {
                assert!(matches!(got, Err(Inadmissible::Load { .. })));
                // Looking ahead ignores the current load.
                let ahead = Adjust {
                    ignore_load: true,
                    ..Default::default()
                };
                assert_eq!(admit(&t, &h, &ahead, &SchedConfig::default(), NOW), Ok(()));
            }
        }
    }

    #[test]
    fn health_flags_table() {
        use HealthFlag::*;
        let t = shard("t", Arch::Aarch64, &["a"]).spec;
        let cases: [(HealthFlag, Option<Inadmissible>); 5] = [
            (Unhealthy, Some(Inadmissible::Health { flag: Unhealthy })),
            (Lowdisk, Some(Inadmissible::Health { flag: Lowdisk })),
            (Pressure, Some(Inadmissible::Health { flag: Pressure })),
            (OnBattery, Some(Inadmissible::OnBattery)),
            (Thermal, None), // thermal only halves the guests and forbids perf
        ];
        for (flag, want) in cases {
            let mut h = pi1();
            snap(&mut h).flags = vec![flag];
            assert_eq!(flag.blocks_new_tasks(), want.is_some());
            assert_eq!(adm(&t, &h).err(), want, "{flag:?}");
        }
    }

    #[test]
    fn thermal_halves_guests_and_forbids_perf() {
        let t = shard("t", Arch::Aarch64, &["a"]);
        let u = shard("u", Arch::Aarch64, &["b"]);
        let mut h = pi1(); // max_guests 2
        run_on(&mut h, &u, 10);
        assert_eq!(adm(&t.spec, &h), Ok(()));
        snap(&mut h).flags = vec![HealthFlag::Thermal];
        assert_eq!(guest_limit(&h), 1);
        assert_eq!(
            adm(&t.spec, &h),
            Err(Inadmissible::MaxGuests {
                used: 1,
                wanted: 1,
                limit: 1
            })
        );

        let mut m = mac(); // max_guests 12
        snap(&mut m).flags = vec![HealthFlag::Thermal];
        assert_eq!(guest_limit(&m), 6);
        let mut one = pi1();
        one.view.policy.max_guests = 1;
        snap(&mut one).flags = vec![HealthFlag::Thermal];
        assert_eq!(guest_limit(&one), 1);

        // No perf on a throttled host, whether declared by kind or by the quiet lease.
        let mut idle = pi1();
        snap(&mut idle).flags = vec![HealthFlag::Thermal];
        let mut perf = t.clone();
        perf.spec.kind = TaskKind::PerfRun;
        assert_eq!(adm(&perf.spec, &idle), Err(Inadmissible::ThermalNoPerf));
        let mut quiet = t.clone();
        quiet.spec.requirements.exclusive = Exclusive::Quiet;
        assert_eq!(adm(&quiet.spec, &idle), Err(Inadmissible::ThermalNoPerf));
        assert_eq!(adm(&t.spec, &idle), Ok(()));
    }

    #[test]
    fn max_guests_counts_snapshot_leased_and_same_tick_tasks() {
        let t = shard("t", Arch::Aarch64, &["a"]).spec;
        // Snapshot shows both slots used.
        let mut h = pi1();
        snap(&mut h).guest_count = 2;
        assert_eq!(
            adm(&t, &h),
            Err(Inadmissible::MaxGuests {
                used: 2,
                wanted: 1,
                limit: 2
            })
        );
        // One running (in the snapshot), one leased (not yet in it).
        let mut h = pi1();
        run_on(&mut h, &shard("r", Arch::Aarch64, &["x"]), 5);
        assert_eq!(adm(&t, &h), Ok(()));
        h.active.push(ActiveTask {
            may_stop: false,
            extra: false,
            kept: false,
            spec: shard("l", Arch::Aarch64, &["y"]).spec,
            state: TaskState::Leased,
            class: fleet_proto::PriorityClass::Lane,
            started: None,
            lease_expires: Some(NOW + 60),
        });
        assert!(matches!(
            adm(&t, &h),
            Err(Inadmissible::MaxGuests { used: 2, .. })
        ));
        // A task placed earlier in the same tick.
        let h = pi1();
        let mut adj = Adjust::default();
        adj.take(&t);
        assert_eq!(admit(&t, &h, &adj, &SchedConfig::default(), NOW), Ok(()));
        adj.take(&t);
        assert!(matches!(
            admit(&t, &h, &adj, &SchedConfig::default(), NOW),
            Err(Inadmissible::MaxGuests { .. })
        ));
        // A multi-guest task needs all its slots.
        let mut wide = t.clone();
        wide.requirements.guests = 3;
        assert!(matches!(
            adm(&wide, &pi1()),
            Err(Inadmissible::MaxGuests {
                used: 0,
                wanted: 3,
                limit: 2
            })
        ));
        // A task without guests is not held back by a full guest count.
        let mut h = pi1();
        snap(&mut h).guest_count = 2;
        let mut none = t.clone();
        none.requirements.guests = 0;
        assert_eq!(adm(&none, &h), Ok(()));
    }

    #[test]
    fn leased_tasks_reserve_memory_before_the_snapshot_shows_them() {
        let t = shard("t", Arch::Aarch64, &["a"]).spec;
        let mut h = pi1();
        snap(&mut h).mem_free_mb = 4096 + 2048 + 2048;
        assert_eq!(adm(&t, &h), Ok(()));
        let mut leased = shard("l", Arch::Aarch64, &["y"]).spec;
        leased.requirements.mem_mb = 2049;
        h.active.push(ActiveTask {
            may_stop: false,
            extra: false,
            kept: false,
            spec: leased,
            state: TaskState::Leased,
            class: fleet_proto::PriorityClass::Lane,
            started: None,
            lease_expires: Some(NOW + 60),
        });
        assert!(matches!(adm(&t, &h), Err(Inadmissible::Memory { .. })));
    }

    #[test]
    fn max_parallel_builds() {
        let mut build = shard("b", Arch::Aarch64, &[]);
        build.spec.kind = TaskKind::Build;
        build.spec.requirements.guests = 0;
        let mut h = mac(); // max_parallel_builds 1
        assert_eq!(adm(&build.spec, &h), Ok(()));
        let mut other = build.clone();
        other.spec.id = "b0".into();
        run_on(&mut h, &other, 30);
        assert_eq!(
            adm(&build.spec, &h),
            Err(Inadmissible::MaxBuilds {
                running: 1,
                limit: 1
            })
        );
        // Tests still share what is left.
        assert_eq!(adm(&shard("t", Arch::Aarch64, &["a"]).spec, &h), Ok(()));
        h.view.policy.max_parallel_builds = 2;
        assert_eq!(adm(&build.spec, &h), Ok(()));
    }

    #[test]
    fn laptop_on_battery_runs_nothing() {
        let t = shard("t", Arch::X86_64, &["a"]).spec;
        let mut h = laptop();
        assert_eq!(adm(&t, &h), Ok(()));
        snap(&mut h).on_ac = Some(false);
        assert_eq!(adm(&t, &h), Err(Inadmissible::OnBattery));
        // Hosts that do not report power are not affected.
        assert_eq!(snap(&mut desktop()).on_ac, None);
    }

    #[test]
    fn missing_or_stale_snapshot() {
        let t = shard("t", Arch::Aarch64, &["a"]).spec;
        let mut h = mac();
        snap(&mut h).ts = NOW - 90;
        assert_eq!(adm(&t, &h), Ok(()));
        snap(&mut h).ts = NOW - 91;
        assert_eq!(adm(&t, &h), Err(Inadmissible::StaleSnapshot { age_s: 91 }));
        h.view.snapshot = None;
        assert_eq!(adm(&t, &h), Err(Inadmissible::NoSnapshot));
    }

    #[test]
    fn capacity_reasons() {
        assert!(Inadmissible::MaxGuests {
            used: 1,
            wanted: 1,
            limit: 1
        }
        .is_capacity());
        assert!(Inadmissible::Memory {
            free_after_mb: 0,
            reserve_mb: 1
        }
        .is_capacity());
        assert!(Inadmissible::Load {
            load1: 9.0,
            limit: 6.0
        }
        .is_capacity());
        assert!(Inadmissible::MaxBuilds {
            running: 1,
            limit: 1
        }
        .is_capacity());
        assert!(!Inadmissible::Health {
            flag: HealthFlag::Unhealthy
        }
        .is_capacity());
        assert!(!Inadmissible::Disk {
            free_mb: 0,
            need_mb: 1
        }
        .is_capacity());
        assert!(!Inadmissible::OnBattery.is_capacity());
        assert!(!Inadmissible::PsiMem {
            some_avg10: 20.0,
            limit: 10.0
        }
        .is_capacity());
    }
}
