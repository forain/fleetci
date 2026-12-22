//! Read-only view of the host's process table.
//!
//! Used by the health probes (stuck processes), by the supervisor (is the
//! process I recorded still the same one?) and for counting guests. Nothing
//! in this module signals anything.

/// One process as the probes see it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcSample {
    pub pid: i32,
    pub comm: String,
    /// Uninterruptible sleep: `D` on Linux, `U` on macOS. Kernel threads are
    /// never reported as stuck.
    pub stuck: bool,
    /// An opaque start-time token: equal for the same process, different
    /// after the pid was reused.
    pub start: u64,
    /// Seconds since the process started.
    pub age_s: u64,
    pub pgrp: i32,
}

/// Parses one `/proc/<pid>/stat` line. `uptime_ticks` is the host uptime in
/// clock ticks (for the age).
pub fn parse_stat(line: &str, uptime_ticks: u64) -> Option<ProcSample> {
    // "pid (comm) S ppid pgrp session tty tpgid flags ... starttime(22) ..."
    // comm may contain spaces and parentheses: split on the last ')'.
    let open = line.find('(')?;
    let close = line.rfind(')')?;
    let pid: i32 = line[..open].trim().parse().ok()?;
    let comm = line.get(open + 1..close)?.to_string();
    let rest: Vec<&str> = line.get(close + 1..)?.split_ascii_whitespace().collect();
    let state = rest.first()?;
    let pgrp: i32 = rest.get(2)?.parse().ok()?;
    let flags: u64 = rest.get(6)?.parse().ok()?;
    let start: u64 = rest.get(19)?.parse().ok()?;
    const PF_KTHREAD: u64 = 0x0020_0000;
    let kthread = flags & PF_KTHREAD != 0;
    Some(ProcSample {
        pid,
        comm,
        stuck: *state == "D" && !kthread,
        start,
        age_s: uptime_ticks.saturating_sub(start) / TICKS_PER_S,
        pgrp,
    })
}

/// `USER_HZ`: the unit of `/proc/<pid>/stat` times. It is 100 on every Linux ABI.
pub const TICKS_PER_S: u64 = 100;

#[cfg(target_os = "linux")]
mod imp {
    use super::*;

    fn uptime_ticks() -> u64 {
        std::fs::read_to_string("/proc/uptime")
            .ok()
            .and_then(|s| {
                s.split_ascii_whitespace()
                    .next()
                    .and_then(|u| u.parse::<f64>().ok())
            })
            .map(|s| (s * TICKS_PER_S as f64) as u64)
            .unwrap_or(0)
    }

    pub fn list() -> std::io::Result<Vec<ProcSample>> {
        let up = uptime_ticks();
        let mut out = Vec::new();
        for e in std::fs::read_dir("/proc")? {
            let Ok(e) = e else { continue };
            let name = e.file_name();
            let Some(name) = name.to_str() else { continue };
            if !name.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            // A process may exit between readdir and read: skip it.
            if let Ok(s) = std::fs::read_to_string(e.path().join("stat")) {
                if let Some(p) = parse_stat(&s, up) {
                    out.push(p);
                }
            }
        }
        Ok(out)
    }

    pub fn one(pid: i32) -> Option<ProcSample> {
        let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
        parse_stat(&s, uptime_ticks())
    }

    pub fn boot_id() -> String {
        std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .map(|s| s.trim().to_string())
            .unwrap_or_default()
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use super::*;
    use sysinfo::{Pid, ProcessRefreshKind, ProcessStatus, ProcessesToUpdate, System};

    fn sample(p: &sysinfo::Process) -> ProcSample {
        let pid = p.pid().as_u32() as i32;
        let comm = p.name().to_string_lossy().into_owned();
        let pgrp = nix::unistd::getpgid(Some(nix::unistd::Pid::from_raw(pid)))
            .map(|g| g.as_raw())
            .unwrap_or(-1);
        ProcSample {
            pid,
            stuck: matches!(p.status(), ProcessStatus::UninterruptibleDiskSleep)
                && comm != "kernel_task",
            comm,
            start: p.start_time(),
            age_s: p.run_time(),
            pgrp,
        }
    }

    pub fn list() -> std::io::Result<Vec<ProcSample>> {
        let mut sys = System::new();
        sys.refresh_processes_specifics(
            ProcessesToUpdate::All,
            true,
            ProcessRefreshKind::nothing(),
        );
        Ok(sys.processes().values().map(sample).collect())
    }

    pub fn one(pid: i32) -> Option<ProcSample> {
        let mut sys = System::new();
        let p = Pid::from_u32(pid as u32);
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[p]),
            true,
            ProcessRefreshKind::nothing(),
        );
        sys.process(p).map(sample)
    }

    pub fn boot_id() -> String {
        System::boot_time().to_string()
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use super::*;
    pub fn list() -> std::io::Result<Vec<ProcSample>> {
        Ok(Vec::new())
    }
    pub fn one(_pid: i32) -> Option<ProcSample> {
        None
    }
    pub fn boot_id() -> String {
        String::new()
    }
}

/// All processes visible to the worker.
pub fn list_processes() -> std::io::Result<Vec<ProcSample>> {
    imp::list()
}

/// One process, or `None` when the pid does not exist (any more).
pub fn lookup(pid: i32) -> Option<ProcSample> {
    imp::one(pid)
}

/// The arguments of a process, joined by blanks.
pub fn command_line(pid: i32) -> Option<String> {
    if cfg!(target_os = "linux") {
        let data = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
        let text = String::from_utf8_lossy(&data).replace('\0', " ");
        return Some(text.trim_end().to_string());
    }
    let out = std::process::Command::new("ps")
        .args(["-ww", "-o", "command=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    Some(String::from_utf8_lossy(&out.stdout).trim_end().to_string())
}

/// The arguments of every process, one line each.
pub fn command_lines() -> String {
    if cfg!(target_os = "linux") {
        let all = list_processes().unwrap_or_default();
        return all
            .iter()
            .filter_map(|p| command_line(p.pid))
            .collect::<Vec<_>>()
            .join("\n");
    }
    std::process::Command::new("ps")
        .args(["-axww", "-o", "command="])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
        .unwrap_or_default()
}

/// Changes on every boot. A recorded task from another boot is gone.
pub fn boot_id() -> String {
    imp::boot_id()
}

/// Is the process recorded as (`pid`, `start`) still there?
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Identity {
    /// Same pid, same start time: the process the worker spawned.
    Same,
    /// The pid exists but belongs to another process now. Never signal it.
    Reused,
    Gone,
}

pub fn identify(pid: i32, start: u64) -> Identity {
    match lookup(pid) {
        Some(p) if p.start == start => Identity::Same,
        Some(_) => Identity::Reused,
        None => Identity::Gone,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_stat_with_awkward_comm() {
        let line = "4242 (my (odd) name) D 1 4200 4200 0 -1 4194304 100 0 0 0 5 6 0 0 20 0 1 0 123456 1000 10 18446744073709551615 0 0 0 0 0 0 0 0 0 0 0 0 17 3 0 0 0 0 0";
        let p = parse_stat(line, 123456 + 700 * TICKS_PER_S).unwrap();
        assert_eq!(p.pid, 4242);
        assert_eq!(p.comm, "my (odd) name");
        assert!(p.stuck);
        assert_eq!(p.start, 123456);
        assert_eq!(p.age_s, 700);
        assert_eq!(p.pgrp, 4200);
    }

    #[test]
    fn kernel_threads_and_other_states_are_not_stuck() {
        let kthread = "77 (kworker/0:1) D 2 0 0 0 -1 69238880 0 0 0 0 0 0 0 0 20 0 1 0 50 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0 0 0 0";
        assert!(!parse_stat(kthread, 1000).unwrap().stuck);
        let sleeping = "78 (bash) S 1 78 78 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 1 0 50 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 17 0 0 0 0 0 0";
        assert!(!parse_stat(sleeping, 1000).unwrap().stuck);
        assert!(parse_stat("garbage", 0).is_none());
        assert!(parse_stat("1 (x) S 1", 0).is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sees_itself_and_detects_identity() {
        let me = std::process::id() as i32;
        let p = lookup(me).expect("own process");
        assert_eq!(p.pid, me);
        assert_eq!(identify(me, p.start), Identity::Same);
        assert_eq!(identify(me, p.start + 1), Identity::Reused);
        assert!(list_processes().unwrap().iter().any(|q| q.pid == me));
        assert!(!boot_id().is_empty());
    }
}
