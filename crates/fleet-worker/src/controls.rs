//! The settings of a machine that speed tests need: a fixed clock, no sleep.
//!
//! They need rights the worker does not have, so the operator configures two
//! commands (`[runner.perf] start` and `stop` in `worker.toml`). What was
//! changed is undone on every way out:
//!
//! - the measuring task runs `stop` when it ends, well or not;
//! - a file in the worker's state directory says that `start` ran, and the
//!   command that undoes it. Whenever it is there and no speed test runs, the
//!   worker runs that command: after the task was killed, and after its own
//!   restart;
//! - `start` itself should set a timer that undoes it, for the case that the
//!   worker never comes back. `deploy/fleet-perf-host.example.sh` does.

use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// In the worker's state directory.
pub const MARKER: &str = "perf-controls.json";
const TIMEOUT: Duration = Duration::from_secs(60);
const AGAIN: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
struct Marker {
    stop: Vec<String>,
}

/// Runs a command to its end. What it says is only for the error.
pub fn run(argv: &[String], limit: Duration) -> Result<(), String> {
    let Some((prog, args)) = argv.split_first() else {
        return Ok(());
    };
    let say = |e: String| format!("{prog}: {e}");
    let err = tempfile_in_memory();
    let mut cmd = Command::new(crate::guard::expand_home(prog));
    cmd.args(args).stdin(Stdio::null()).stdout(Stdio::null());
    match &err {
        Some((_, w)) => cmd.stderr(w.try_clone().map_err(|e| say(e.to_string()))?),
        None => cmd.stderr(Stdio::null()),
    };
    let mut child = cmd.spawn().map_err(|e| say(e.kind().to_string()))?;
    drop(cmd);
    let t0 = Instant::now();
    loop {
        match child.try_wait().map_err(|e| say(e.to_string()))? {
            Some(st) if st.success() => return Ok(()),
            Some(st) => {
                let said = err.map(read_some).unwrap_or_default();
                return Err(say(format!("{st} {said}").trim().to_string()));
            }
            None if t0.elapsed() > limit => {
                let _ = child.kill();
                std::thread::spawn(move || child.wait());
                return Err(say(format!("not done after {} s", limit.as_secs())));
            }
            None => std::thread::sleep(Duration::from_millis(30)),
        }
    }
}

type Ends = (std::io::PipeReader, std::io::PipeWriter);

fn tempfile_in_memory() -> Option<Ends> {
    std::io::pipe().ok()
}

/// The first line of what a program wrote, once it has ended.
fn read_some((mut r, w): Ends) -> String {
    use std::io::Read;
    drop(w);
    // Something it started may still hold the pipe: only what is there.
    let _ = nix::fcntl::fcntl(
        &r,
        nix::fcntl::FcntlArg::F_SETFL(nix::fcntl::OFlag::O_NONBLOCK),
    );
    let mut buf = [0u8; 400];
    let n = r.read(&mut buf).unwrap_or(0);
    let text = String::from_utf8_lossy(&buf[..n]).into_owned();
    text.lines().next().unwrap_or_default().to_string()
}

/// Changes the settings. The file is there before the first change. `{limit}`
/// in the command becomes the seconds after which the machine should undo it
/// by itself.
pub fn start(marker: &Path, start: &[String], stop: &[String], limit_s: u64) -> Result<(), String> {
    if start.is_empty() {
        return Ok(());
    }
    let m = Marker {
        stop: stop.to_vec(),
    };
    let write = || -> std::io::Result<()> {
        let mut f = std::fs::File::create(marker)?;
        f.write_all(&serde_json::to_vec(&m).expect("marker serialises"))?;
        f.sync_all()
    };
    write().map_err(|e| format!("{}: {e}", marker.display()))?;
    let start: Vec<String> = start
        .iter()
        .map(|a| a.replace("{limit}", &limit_s.to_string()))
        .collect();
    run(&start, TIMEOUT).inspect_err(|_| {
        let _ = restore(marker);
    })
}

/// Undoes them, if they were changed. The file goes only when that worked.
pub fn restore(marker: &Path) -> Result<bool, String> {
    let Ok(text) = std::fs::read(marker) else {
        return Ok(false);
    };
    if let Ok(m) = serde_json::from_slice::<Marker>(&text) {
        run(&m.stop, TIMEOUT)?;
    }
    std::fs::remove_file(marker).map_err(|e| e.to_string())?;
    Ok(true)
}

/// The worker's part: see the top. It never waits for the command.
#[derive(Debug, Default)]
pub struct Keeper {
    busy: Arc<AtomicBool>,
    last: Mutex<Option<Instant>>,
}

impl Keeper {
    /// No speed test runs here now.
    pub fn restore(&self, marker: PathBuf) {
        if !marker.exists() || self.busy.swap(true, Ordering::SeqCst) {
            return;
        }
        let busy = self.busy.clone();
        let mut last = self.last.lock().expect("not poisoned");
        if last.is_some_and(|t| t.elapsed() < AGAIN) {
            busy.store(false, Ordering::SeqCst);
            return;
        }
        *last = Some(Instant::now());
        std::thread::spawn(move || {
            match restore(&marker) {
                Ok(true) => tracing::warn!("restored the settings a speed test had left changed"),
                Ok(false) => {}
                Err(e) => tracing::error!("the settings for speed tests are not restored: {e}"),
            }
            busy.store(false, Ordering::SeqCst);
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(s: String) -> Vec<String> {
        vec!["sh".into(), "-c".into(), s]
    }

    #[test]
    fn what_was_changed_is_undone_once_and_only_then_forgotten() {
        let t = tempfile::tempdir().unwrap();
        let (m, log) = (t.path().join(MARKER), t.path().join("log"));
        let add = |w: &str| sh(format!("echo {w} >> {}", log.display()));
        let said = || std::fs::read_to_string(&log).unwrap_or_default();
        assert_eq!(restore(&m), Ok(false));
        start(&m, &add("on {limit}"), &add("off"), 60).unwrap();
        assert!(m.exists());
        assert_eq!(restore(&m), Ok(true));
        assert_eq!(restore(&m), Ok(false));
        assert_eq!(said(), "on 60\noff\n");
        // It cannot be undone now: tried again later.
        let bad = sh("echo no rights >&2; exit 3".into());
        start(&m, &add("on"), &bad, 60).unwrap();
        let e = restore(&m).unwrap_err();
        assert!(e.contains("no rights") && m.exists(), "{e}");
        std::fs::remove_file(&m).unwrap();
        // Half a start is undone at once.
        let half = sh(format!("echo half >> {}; exit 1", log.display()));
        assert!(start(&m, &half, &add("off"), 60).is_err());
        assert!(!m.exists() && said().ends_with("half\noff\n"), "{}", said());
        // Nothing configured, nothing done.
        start(&m, &[], &[], 60).unwrap();
        assert!(!m.exists());
        let slow = run(&sh("sleep 5".into()), Duration::from_millis(100));
        assert!(slow.unwrap_err().contains("not done"));
    }
}
