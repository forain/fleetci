//! Host metrics for heartbeats (design 6, 7.2, 9).
//!
//! Linux reads `/proc` and `/sys` directly; macOS goes through `sysinfo`.
//! Everything here only reads.

use fleet_proto::{Accel, Arch, DiskFree, GuestCap, MachineId, MachineInfo, MemLevel, Psi};
use std::path::{Path, PathBuf};

/// One reading of the host. The worker adds its own task list to make a
/// [`fleet_proto::Snapshot`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct HostSample {
    pub cpu_pct: f32,
    pub load: [f32; 3],
    pub psi: Psi,
    pub mem_used_mb: u64,
    pub mem_free_mb: u64,
    pub swap_used_mb: u64,
    pub disks: Vec<DiskFree>,
    /// `/` and the directories of temporary files ([`system_disks`]).
    pub system_disks: Vec<DiskFree>,
    pub temp_c: Option<f32>,
    pub throttled: Option<u32>,
    pub on_ac: Option<bool>,
}

/// Cumulative CPU time counters, for the busy percentage between two samples.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CpuTimes {
    pub idle: u64,
    pub total: u64,
}

/// Parses the aggregate `cpu` line of `/proc/stat`.
pub fn parse_cpu_times(stat: &str) -> Option<CpuTimes> {
    let line = stat.lines().find(|l| l.starts_with("cpu "))?;
    let v: Vec<u64> = line
        .split_ascii_whitespace()
        .skip(1)
        .filter_map(|x| x.parse().ok())
        .collect();
    if v.len() < 4 {
        return None;
    }
    // user nice system idle iowait irq softirq steal (guest times are already in user).
    let total: u64 = v.iter().take(8).sum();
    let idle = v[3] + v.get(4).copied().unwrap_or(0);
    Some(CpuTimes { idle, total })
}

/// Busy percentage between two readings.
pub fn cpu_pct(prev: CpuTimes, now: CpuTimes) -> f32 {
    let total = now.total.saturating_sub(prev.total);
    if total == 0 {
        return 0.0;
    }
    let idle = now.idle.saturating_sub(prev.idle).min(total);
    100.0 * (total - idle) as f32 / total as f32
}

pub fn parse_loadavg(s: &str) -> Option<[f32; 3]> {
    let mut it = s.split_ascii_whitespace().map(|x| x.parse::<f32>());
    Some([it.next()?.ok()?, it.next()?.ok()?, it.next()?.ok()?])
}

/// (used, free, swap used) in MB from `/proc/meminfo`. "Free" is
/// `MemAvailable`: what a new guest could actually get.
pub fn parse_meminfo(s: &str) -> Option<(u64, u64, u64)> {
    let get = |key: &str| -> Option<u64> {
        s.lines()
            .find_map(|l| l.strip_prefix(key)?.strip_prefix(':'))
            .and_then(|v| v.split_ascii_whitespace().next()?.parse().ok())
    };
    let total = get("MemTotal")?;
    let avail = get("MemAvailable").or_else(|| get("MemFree"))?;
    let swap_used = get("SwapTotal")
        .unwrap_or(0)
        .saturating_sub(get("SwapFree").unwrap_or(0));
    Some((
        total.saturating_sub(avail) / 1024,
        avail / 1024,
        swap_used / 1024,
    ))
}

/// One `/proc/pressure/*` file: (some avg10, some avg60, full avg10, full avg60).
pub fn parse_pressure(s: &str) -> Option<(f32, f32, f32, f32)> {
    let field = |kind: &str, key: &str| -> Option<f32> {
        let line = s.lines().find(|l| l.starts_with(kind))?;
        line.split_ascii_whitespace()
            .find_map(|kv| kv.strip_prefix(key)?.strip_prefix('=')?.parse().ok())
    };
    let some10 = field("some", "avg10")?;
    let some60 = field("some", "avg60")?;
    // The cpu file has no (meaningful) "full" line on older kernels.
    Some((
        some10,
        some60,
        field("full", "avg10").unwrap_or(0.0),
        field("full", "avg60").unwrap_or(0.0),
    ))
}

/// `vcgencmd get_throttled` prints `throttled=0x50005`.
pub fn parse_throttled(s: &str) -> Option<u32> {
    let v = s.trim().strip_prefix("throttled=")?;
    u32::from_str_radix(v.trim_start_matches("0x"), 16).ok()
}

/// The first line of `pmset -g batt` (macOS): `Now drawing from 'AC Power'`
/// or `Now drawing from 'Battery Power'`. Anything else is unknown.
pub fn parse_pmset_on_ac(s: &str) -> Option<bool> {
    let source = s.split("drawing from '").nth(1)?.split('\'').next()?;
    match source {
        "AC Power" => Some(true),
        "Battery Power" => Some(false),
        _ => None,
    }
}

/// `sysctl -n kern.memorystatus_vm_pressure_level kern.memorystatus_level`
/// (macOS): the pressure level (1, 2 or 4) and the available percentage.
pub fn parse_memorystatus(s: &str) -> (Option<MemLevel>, Option<u8>) {
    let mut lines = s.lines().map(str::trim);
    let level = match lines.next() {
        Some("1") => Some(MemLevel::Normal),
        Some("2") => Some(MemLevel::Warn),
        Some("4") => Some(MemLevel::Critical),
        _ => None,
    };
    let avail = lines
        .next()
        .and_then(|l| l.parse::<u8>().ok())
        .filter(|p| *p <= 100);
    (level, avail)
}

/// Free and total space of the filesystem holding `root`. A root that does
/// not exist yet is measured at its nearest existing parent.
pub fn disk_free(root: &Path) -> Option<DiskFree> {
    let mut p = root;
    let st = loop {
        match nix::sys::statvfs::statvfs(p) {
            Ok(st) => break st,
            Err(nix::errno::Errno::ENOENT) => p = p.parent()?,
            Err(_) => return None,
        }
    };
    let unit = st.fragment_size() as u64;
    Some(DiskFree {
        root: root.to_string_lossy().into_owned(),
        free_mb: st.blocks_available() as u64 * unit / (1024 * 1024),
        total_mb: st.blocks() as u64 * unit / (1024 * 1024),
    })
}

/// `/` and the places temporary files go to, once per file system. A
/// read-only one cannot fill up, and one that holds a farm root is reported
/// with that.
pub fn system_disks(farm_roots: &[PathBuf]) -> Vec<DiskFree> {
    use nix::sys::statvfs::{statvfs, FsFlags};
    use std::os::unix::fs::MetadataExt;
    let dev = |p: &Path| std::fs::metadata(p).ok().map(|m| m.dev());
    let mut seen: Vec<u64> = farm_roots.iter().filter_map(|r| dev(r)).collect();
    let mut out = Vec::new();
    for p in [
        PathBuf::from("/"),
        PathBuf::from(crate::tmpfiles::DIR),
        std::env::temp_dir(),
    ] {
        let Some(d) = dev(&p).filter(|d| !seen.contains(d)) else {
            continue;
        };
        seen.push(d);
        if statvfs(&p).is_ok_and(|s| !s.flags().contains(FsFlags::ST_RDONLY)) {
            out.extend(disk_free(&p));
        }
    }
    out
}

/// What the sampler needs to know about the host's role.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricsCfg {
    pub farm_roots: Vec<PathBuf>,
    pub is_pi: bool,
    pub is_laptop: bool,
}

#[cfg(target_os = "linux")]
mod imp {
    use super::*;

    fn read(p: &str) -> Option<String> {
        std::fs::read_to_string(p).ok()
    }

    fn psi() -> Psi {
        let cpu = read("/proc/pressure/cpu").and_then(|s| parse_pressure(&s));
        let mem = read("/proc/pressure/memory").and_then(|s| parse_pressure(&s));
        let io = read("/proc/pressure/io").and_then(|s| parse_pressure(&s));
        match (cpu, mem, io) {
            (Some(c), Some(m), Some(i)) => Psi {
                cpu_some_avg10: c.0,
                mem_some_avg10: m.0,
                mem_full_avg10: m.2,
                mem_full_avg60: m.3,
                io_some_avg10: i.0,
                io_full_avg10: i.2,
                available: true,
                ..Default::default()
            },
            _ => Psi::default(),
        }
    }

    fn pi_temp() -> Option<f32> {
        let milli: f32 = read("/sys/class/thermal/thermal_zone0/temp")?
            .trim()
            .parse()
            .ok()?;
        Some(milli / 1000.0)
    }

    fn pi_throttled() -> Option<u32> {
        let out = std::process::Command::new("vcgencmd")
            .arg("get_throttled")
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .ok()?;
        parse_throttled(&String::from_utf8_lossy(&out.stdout))
    }

    fn on_ac() -> Option<bool> {
        let mut found = None;
        for e in std::fs::read_dir("/sys/class/power_supply").ok()?.flatten() {
            let p = e.path();
            let is_mains = std::fs::read_to_string(p.join("type"))
                .map(|t| t.trim() == "Mains")
                .unwrap_or(false);
            if !is_mains {
                continue;
            }
            if let Ok(o) = std::fs::read_to_string(p.join("online")) {
                found = Some(found.unwrap_or(false) || o.trim() == "1");
            }
        }
        found
    }

    pub fn mem_total_mb() -> u64 {
        read("/proc/meminfo")
            .and_then(|s| parse_meminfo(&s))
            .map(|(u, f, _)| u + f)
            .unwrap_or(0)
    }

    pub struct Sampler {
        prev: Option<CpuTimes>,
    }

    impl Sampler {
        pub fn new() -> Self {
            Self {
                prev: read("/proc/stat").and_then(|s| parse_cpu_times(&s)),
            }
        }

        pub fn sample(&mut self, cfg: &MetricsCfg) -> HostSample {
            let mut s = HostSample::default();
            if let Some(now) = read("/proc/stat").and_then(|x| parse_cpu_times(&x)) {
                if let Some(prev) = self.prev {
                    s.cpu_pct = cpu_pct(prev, now);
                }
                self.prev = Some(now);
            }
            s.load = read("/proc/loadavg")
                .and_then(|x| parse_loadavg(&x))
                .unwrap_or_default();
            if let Some((used, free, swap)) = read("/proc/meminfo").and_then(|x| parse_meminfo(&x))
            {
                s.mem_used_mb = used;
                s.mem_free_mb = free;
                s.swap_used_mb = swap;
            }
            s.psi = psi();
            s.disks = cfg.farm_roots.iter().filter_map(|r| disk_free(r)).collect();
            s.system_disks = system_disks(&cfg.farm_roots);
            if cfg.is_pi {
                s.temp_c = pi_temp();
                s.throttled = pi_throttled();
            }
            if cfg.is_laptop {
                s.on_ac = on_ac();
            }
            s
        }
    }

    pub fn os_string() -> String {
        let rel = read("/proc/sys/kernel/osrelease")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        format!("linux {rel}").trim().to_string()
    }

    pub fn guest_caps(arch: Arch) -> Vec<GuestCap> {
        let mut caps = Vec::new();
        if Path::new("/dev/kvm").exists() {
            caps.push(GuestCap {
                arch,
                accel: Accel::Kvm,
            });
        }
        for a in Arch::ALL {
            if in_path(&format!("qemu-system-{}", a.as_str())) {
                caps.push(GuestCap {
                    arch: a,
                    accel: Accel::Tcg,
                });
            }
        }
        caps
    }

    /// What a speed test notes of the machine around each boot.
    pub fn perf_reading() -> fleet_proto::PerfReading {
        let sys = |p: &str| {
            std::fs::read_to_string(p)
                .ok()
                .map(|s| s.trim().to_string())
        };
        let cpus = || {
            let rd = std::fs::read_dir("/sys/devices/system/cpu").into_iter();
            rd.flatten().flatten().map(|e| e.path())
        };
        let each = |rel: &str| -> Vec<u64> {
            cpus()
                .filter_map(|p| {
                    std::fs::read_to_string(p.join(rel))
                        .ok()?
                        .trim()
                        .parse()
                        .ok()
                })
                .collect()
        };
        let zones = std::fs::read_dir("/sys/class/thermal").into_iter();
        let temp = zones
            .flatten()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("thermal_zone"))
            .filter_map(|e| {
                let t = std::fs::read_to_string(e.path().join("temp")).ok()?;
                t.trim().parse::<f32>().ok()
            })
            .fold(None, |m: Option<f32>, t| Some(m.map_or(t, |m| m.max(t))));
        let khz = each("cpufreq/scaling_cur_freq");
        let mut counts = each("thermal_throttle/core_throttle_count");
        counts.extend(each("thermal_throttle/package_throttle_count"));
        fleet_proto::PerfReading {
            temp_c: temp.map(|t| t / 1000.0),
            mhz: (!khz.is_empty())
                .then(|| (khz.iter().sum::<u64>() / khz.len() as u64 / 1000) as u32),
            load1: sys("/proc/loadavg")
                .and_then(|l| l.split(' ').next()?.parse().ok())
                .unwrap_or(0.0),
            throttles: (!counts.is_empty()).then(|| counts.iter().sum()),
            pi_throttled: pi_throttled(),
            on_ac: on_ac(),
            governor: sys("/sys/devices/system/cpu/cpu0/cpufreq/scaling_governor"),
        }
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use super::*;
    use sysinfo::System;

    pub fn mem_total_mb() -> u64 {
        let mut sys = System::new();
        sys.refresh_memory();
        sys.total_memory() / (1024 * 1024)
    }

    fn mem_pressure() -> Psi {
        let out = std::process::Command::new("/usr/sbin/sysctl")
            .args([
                "-n",
                "kern.memorystatus_vm_pressure_level",
                "kern.memorystatus_level",
            ])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output();
        let (mem_level, mem_avail_pct) = match out {
            Ok(o) => parse_memorystatus(&String::from_utf8_lossy(&o.stdout)),
            Err(_) => (None, None),
        };
        Psi {
            mem_level,
            mem_avail_pct,
            ..Psi::default()
        }
    }

    fn on_ac() -> Option<bool> {
        let out = std::process::Command::new("/usr/bin/pmset")
            .args(["-g", "batt"])
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .output()
            .ok()?;
        parse_pmset_on_ac(&String::from_utf8_lossy(&out.stdout))
    }

    pub struct Sampler {
        sys: System,
    }

    impl Sampler {
        pub fn new() -> Self {
            let mut sys = System::new();
            sys.refresh_cpu_usage();
            Self { sys }
        }

        pub fn sample(&mut self, cfg: &MetricsCfg) -> HostSample {
            self.sys.refresh_cpu_usage();
            self.sys.refresh_memory();
            let la = System::load_average();
            let mb = 1024 * 1024;
            HostSample {
                cpu_pct: self.sys.global_cpu_usage(),
                load: [la.one as f32, la.five as f32, la.fifteen as f32],
                psi: mem_pressure(),
                mem_used_mb: self.sys.used_memory() / mb,
                mem_free_mb: self.sys.available_memory() / mb,
                swap_used_mb: self.sys.used_swap() / mb,
                disks: cfg.farm_roots.iter().filter_map(|r| disk_free(r)).collect(),
                system_disks: system_disks(&cfg.farm_roots),
                temp_c: None,
                throttled: None,
                on_ac: on_ac(),
            }
        }
    }

    pub fn os_string() -> String {
        format!("macos {}", System::os_version().unwrap_or_default())
            .trim()
            .to_string()
    }

    pub fn guest_caps(arch: Arch) -> Vec<GuestCap> {
        vec![GuestCap {
            arch,
            accel: Accel::Hvf,
        }]
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use super::*;
    pub fn mem_total_mb() -> u64 {
        0
    }
    pub struct Sampler;
    impl Sampler {
        pub fn new() -> Self {
            Self
        }
        pub fn sample(&mut self, cfg: &MetricsCfg) -> HostSample {
            HostSample {
                disks: cfg.farm_roots.iter().filter_map(|r| disk_free(r)).collect(),
                system_disks: system_disks(&cfg.farm_roots),
                ..Default::default()
            }
        }
    }
    pub fn os_string() -> String {
        std::env::consts::OS.to_string()
    }
    pub fn guest_caps(_arch: Arch) -> Vec<GuestCap> {
        Vec::new()
    }
}

pub use imp::Sampler;

#[cfg(target_os = "linux")]
pub use imp::perf_reading;

/// Speed tests run on Linux only; the numbers do not depend on it.
#[cfg(not(target_os = "linux"))]
pub fn perf_reading() -> fleet_proto::PerfReading {
    Default::default()
}

impl Default for Sampler {
    fn default() -> Self {
        Self::new()
    }
}

/// True when `name` is an executable file in one of the `PATH` directories.
pub fn in_path(name: &str) -> bool {
    find_in_path(name).is_some()
}

pub fn find_in_path(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

/// The architecture this worker was built for.
pub fn host_arch() -> Arch {
    if cfg!(target_arch = "aarch64") {
        Arch::Aarch64
    } else {
        Arch::X86_64
    }
}

/// The static facts sent in `Hello`.
pub fn machine_info(name: &str) -> MachineInfo {
    let arch = host_arch();
    MachineInfo {
        image_cache_mb: None,
        id: MachineId::new(name),
        arch,
        guest_caps: imp::guest_caps(arch),
        cpus: std::thread::available_parallelism()
            .map(|n| n.get() as u32)
            .unwrap_or(1),
        mem_mb: imp::mem_total_mb(),
        os: imp::os_string(),
        worker_version: env!("CARGO_PKG_VERSION").to_string(),
        has_cargo: in_path("cargo"),
        capabilities: vec![],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_pressure_from_sysctl() {
        assert_eq!(
            parse_memorystatus("1\n96\n"),
            (Some(MemLevel::Normal), Some(96))
        );
        assert_eq!(
            parse_memorystatus("4\n3\n"),
            (Some(MemLevel::Critical), Some(3))
        );
        assert_eq!(parse_memorystatus("7\n101\n"), (None, None));
        assert_eq!(parse_memorystatus(""), (None, None));
    }

    #[test]
    fn power_source_from_pmset() {
        let ac = "Now drawing from 'AC Power'\n -InternalBattery-0 (id=1)\t100%; charged; 0:00 remaining present: true\n";
        assert_eq!(parse_pmset_on_ac(ac), Some(true));
        let batt = "Now drawing from 'Battery Power'\n -InternalBattery-0 (id=1)\t80%; discharging; 5:12 remaining present: true\n";
        assert_eq!(parse_pmset_on_ac(batt), Some(false));
        assert_eq!(parse_pmset_on_ac("Now drawing from 'UPS Power'\n"), None);
        assert_eq!(parse_pmset_on_ac(""), None);
    }

    #[test]
    fn cpu_percentage_from_two_samples() {
        let a = parse_cpu_times("cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 1 2 3 4\n").unwrap();
        assert_eq!(
            a,
            CpuTimes {
                idle: 800,
                total: 1000
            }
        );
        let b = parse_cpu_times("cpu  400 0 200 900 100 0 0 0 0 0\n").unwrap();
        assert!((cpu_pct(a, b) - 66.666).abs() < 0.01);
        assert_eq!(cpu_pct(a, a), 0.0);
        assert!(parse_cpu_times("intr 1 2 3").is_none());
    }

    #[test]
    fn loadavg_meminfo_pressure_throttled() {
        assert_eq!(
            parse_loadavg("1.50 2.25 3.00 4/1234 99\n"),
            Some([1.5, 2.25, 3.0])
        );
        assert!(parse_loadavg("x").is_none());
        let mi = "MemTotal:       16384000 kB\nMemFree:         1024000 kB\nMemAvailable:    8192000 kB\nSwapTotal:       2048000 kB\nSwapFree:        1024000 kB\n";
        assert_eq!(parse_meminfo(mi), Some((8000, 8000, 1000)));
        let psi = "some avg10=1.50 avg60=2.50 avg300=0.00 total=1\nfull avg10=0.25 avg60=21.00 avg300=0.00 total=2\n";
        assert_eq!(parse_pressure(psi), Some((1.5, 2.5, 0.25, 21.0)));
        assert_eq!(
            parse_pressure("some avg10=3.00 avg60=4.00 avg300=0.00 total=1\n"),
            Some((3.0, 4.0, 0.0, 0.0))
        );
        assert!(parse_pressure("").is_none());
        assert_eq!(parse_throttled("throttled=0x50005\n"), Some(0x50005));
        assert_eq!(parse_throttled("throttled=0x0"), Some(0));
        assert!(parse_throttled("error").is_none());
    }

    #[test]
    fn disk_free_of_a_missing_root_uses_its_parent() {
        let t = tempfile::tempdir().unwrap();
        let d = disk_free(&t.path().join("not/yet/there")).unwrap();
        assert!(d.total_mb > 0);
        assert!(d.free_mb <= d.total_mb);
    }

    #[test]
    fn sampler_and_machine_info_work_on_this_host() {
        let t = tempfile::tempdir().unwrap();
        let cfg = MetricsCfg {
            farm_roots: vec![t.path().to_path_buf()],
            ..Default::default()
        };
        let s = Sampler::new().sample(&cfg);
        assert_eq!(s.disks.len(), 1);
        assert!(s.cpu_pct >= 0.0 && s.cpu_pct <= 100.0);
        let info = machine_info("unit");
        assert_eq!(info.id.as_str(), "unit");
        assert!(info.cpus >= 1);
    }
}
