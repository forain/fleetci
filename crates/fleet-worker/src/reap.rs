//! `fleet-worker reap -- <argv...>`: runs the harness and watches how its
//! QEMU processes end.
//!
//! The harness starts QEMU as a daemon: its parent exits at once, and then
//! nobody learns how QEMU ended. On Linux this process takes such orphans
//! over (`PR_SET_CHILD_SUBREAPER`) and collects their status.
//!
//! A QEMU that a signal ended is reported in the task's log. Some QEMUs
//! crash in their own cleanup after they were told to stop, for example in
//! the EGL library; that says nothing about the test, and is told apart: a
//! stop was asked for when a `driver.py ... stop` runs, when QEMU logged
//! that it terminates, or when the guest had powered off. Everything else
//! is a QEMU that died under its test ([`DIED`]), and the ledger puts it
//! next to the result of the command that failed for it.
//!
//! Elsewhere (macOS has no such call) it only runs the program.

/// In the log line of a QEMU that died while a test used it.
pub const DIED: &str = "died under its test";

/// Runs `argv` and returns its exit code.
pub fn run(argv: &[String]) -> i32 {
    imp::run(argv)
}

#[cfg(not(target_os = "linux"))]
mod imp {
    pub fn run(argv: &[String]) -> i32 {
        crate::shim::run_plain(argv)
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use super::DIED;
    use crate::procs;
    use nix::sys::signal::{SigHandler, Signal};
    use nix::sys::wait::{waitid, waitpid, Id, WaitPidFlag, WaitStatus};
    use nix::unistd::Pid;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicI32, Ordering};
    use std::time::{Duration, Instant};

    static CHILD: AtomicI32 = AtomicI32::new(0);

    extern "C" fn forward(sig: nix::libc::c_int) {
        let pid = CHILD.load(Ordering::SeqCst);
        if pid > 0 {
            // SAFETY: kill(2) may be called from a signal handler.
            unsafe { nix::libc::kill(pid, sig) };
        }
    }

    struct Qemu {
        program: String,
        run_id: Option<String>,
    }

    fn environ(pid: i32, key: &str) -> Option<String> {
        let data = std::fs::read(format!("/proc/{pid}/environ")).ok()?;
        data.split(|b| *b == 0).find_map(|kv| {
            let kv = String::from_utf8_lossy(kv);
            Some(kv.strip_prefix(key)?.strip_prefix('=')?.to_string())
        })
    }

    /// A QEMU of this group that ended before it was noted. A process that
    /// is not yet collected still has its name.
    fn unnoted(pid: i32) -> Option<Qemu> {
        let group = nix::unistd::getpgrp().as_raw();
        let all = procs::list_processes().ok()?;
        let p = all.into_iter().find(|p| p.pid == pid)?;
        (p.pgrp == group && p.comm.starts_with("qemu-system")).then_some(Qemu {
            program: p.comm,
            run_id: None,
        })
    }

    /// Signals of a crash, not of somebody who ends a process.
    fn is_crash(sig: Signal) -> bool {
        !matches!(
            sig,
            Signal::SIGTERM | Signal::SIGKILL | Signal::SIGINT | Signal::SIGHUP
        )
    }

    /// The QEMUs of this process group, remembered while they live.
    fn note(known: &mut BTreeMap<i32, Qemu>) {
        let group = nix::unistd::getpgrp().as_raw();
        for p in procs::list_processes().unwrap_or_default() {
            if p.pgrp == group && p.comm.starts_with("qemu-system") && !known.contains_key(&p.pid) {
                let q = Qemu {
                    program: p.comm,
                    run_id: environ(p.pid, "LEANDROS_RUN_ID"),
                };
                known.insert(p.pid, q);
            }
        }
    }

    /// Only the very end of a log counts: a guest that rebooted long ago is
    /// not one that has shut down.
    const TAIL: u64 = 600;

    fn tail(path: &str) -> String {
        use std::io::{Read, Seek, SeekFrom};
        let mut out = Vec::new();
        if let Ok(mut f) = std::fs::File::open(path) {
            let len = f.metadata().map_or(0, |m| m.len());
            let _ = f.seek(SeekFrom::Start(len.saturating_sub(TAIL)));
            let _ = f.take(TAIL).read_to_end(&mut out);
        }
        String::from_utf8_lossy(&out).to_lowercase()
    }

    /// Why the end of a QEMU was expected, if it was.
    pub(super) fn asked_to_stop(
        commands: &str,
        stderr: &str,
        serial: &str,
    ) -> Option<&'static str> {
        let stops = |l: &str| {
            l.split_whitespace().any(|w| w.ends_with("driver.py"))
                && l.split_whitespace().any(|w| w == "stop")
        };
        if commands.lines().any(stops) {
            Some("the harness was stopping it")
        } else if stderr.contains("terminating on signal") {
            Some("it had been told to terminate")
        } else if [
            "power off",
            "poweroff",
            "powering off",
            "power down",
            "reboot: ",
        ]
        .iter()
        .any(|w| serial.contains(w))
        {
            Some("its guest had shut down")
        } else {
            None
        }
    }

    fn report(pid: i32, sig: Signal, q: &Qemu) {
        // Asked of the group only: another task may stop its own QEMU now.
        let group = nix::unistd::getpgrp().as_raw();
        let commands: String = procs::list_processes()
            .unwrap_or_default()
            .iter()
            .filter(|p| p.pgrp == group)
            .filter_map(|p| procs::command_line(p.pid))
            .map(|l| l + "\n")
            .collect();
        let (mut stderr, mut serial) = (String::new(), String::new());
        if let Some(id) = &q.run_id {
            stderr = tail(&format!("/tmp/leandros-{id}-qemu-stderr.log"));
            serial = tail(&format!("/tmp/leandros-{id}-serial-full.log"));
        }
        let what = format!("{} (pid {pid}), {}", q.program, sig.as_str());
        match asked_to_stop(&commands, &stderr, &serial) {
            Some(why) => println!("[fleet-runner] QEMU crashed in its cleanup: {what}; {why}"),
            None => println!("[fleet-runner] QEMU {DIED}: {what}"),
        }
    }

    pub fn run(argv: &[String]) -> i32 {
        let Some((prog, args)) = argv.split_first() else {
            return 2;
        };
        // SAFETY: a plain prctl(2) without pointers.
        unsafe { nix::libc::prctl(nix::libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) };
        let child = match std::process::Command::new(prog).args(args).spawn() {
            Ok(c) => c.id() as i32,
            Err(e) => {
                eprintln!("reap: cannot start {prog}: {e}");
                return crate::shim::RC_SPAWN_FAILED;
            }
        };
        CHILD.store(child, Ordering::SeqCst);
        for s in [Signal::SIGTERM, Signal::SIGINT, Signal::SIGHUP] {
            // SAFETY: the handler only calls kill(2).
            let _ = unsafe { nix::sys::signal::signal(s, SigHandler::Handler(forward)) };
        }
        let mut known = BTreeMap::new();
        let mut result = None;
        let mut noted = Instant::now() - Duration::from_secs(10);
        loop {
            if noted.elapsed() >= Duration::from_secs(1) {
                note(&mut known);
                noted = Instant::now();
            }
            // Only looked at, and collected when it has been reported: who
            // waits for the end of a QEMU goes on when it is collected, and
            // by then the `driver.py stop` that ended it would be gone.
            let look = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
            let status = match waitid(Id::All, look) {
                Ok(WaitStatus::StillAlive) => match result {
                    Some(rc) => return rc,
                    // Nothing has ended. The harness polls for the end of its
                    // QEMU, so a dead one must not stay around for long.
                    None => {
                        std::thread::sleep(Duration::from_millis(20));
                        continue;
                    }
                },
                Ok(s) => s,
                Err(nix::errno::Errno::EINTR) => continue,
                Err(_) => return result.unwrap_or(-1),
            };
            let Some(pid) = status.pid().map(Pid::as_raw) else {
                continue;
            };
            match status {
                // Others may have ended with it: they are looked at first.
                WaitStatus::Exited(_, rc) if pid == child => result = Some(rc),
                WaitStatus::Signaled(_, s, _) if pid == child => result = Some(128 + s as i32),
                WaitStatus::Signaled(_, s, _) => {
                    let q = known.remove(&pid).or_else(|| unnoted(pid));
                    // After the end of the harness nobody can say any more
                    // who ended it; a crash is one all the same.
                    if let Some(q) = q.filter(|_| result.is_none() || is_crash(s)) {
                        report(pid, s, &q);
                    }
                }
                _ => {
                    known.remove(&pid);
                }
            }
            let _ = waitpid(Pid::from_raw(pid), None);
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::imp::asked_to_stop;

    #[test]
    fn a_crash_after_a_stop_is_told_from_one_under_a_test() {
        assert!(asked_to_stop("python3 /w/driver.py run ls 20\n", "", "leandros login:").is_none());
        for (cmds, err, serial) in [
            ("python3 /w/driver.py stop\n", "", ""),
            (
                "",
                "qemu-system-x86_64: terminating on signal 15 from pid 7",
                "",
            ),
            ("", "", "[   9.1] acpi: power off"),
        ] {
            assert!(asked_to_stop(cmds, err, serial).is_some());
        }
        assert!(asked_to_stop("vi stop driver.pyc\nx stop\n", "", "").is_none());
    }
}
