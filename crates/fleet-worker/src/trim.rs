//! Gives blocks the work volume no longer uses back to the host's disk.
//!
//! Where the cache and the workspaces are on a loop volume, a deleted image
//! frees room in the volume; the host's disk gets it back by discards, and
//! not all of those arrive. `fstrim` returns the rest. It needs root, so the
//! operator configures the command (`trim_command` in `worker.toml`).

use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The shortest time between two runs, whatever came of the first.
pub const EVERY: Duration = Duration::from_secs(3600);

#[derive(Debug)]
pub struct Trimmer {
    argv: Vec<String>,
    timeout: Duration,
    last: Mutex<Option<Instant>>,
    /// Also while a run that took too long has not ended yet.
    running: Arc<AtomicBool>,
}

impl Trimmer {
    /// `None` without a command: trimming is off.
    pub fn new(argv: &[String], timeout: Duration) -> Option<Self> {
        (!argv.is_empty()).then(|| Self {
            argv: argv.to_vec(),
            timeout,
            last: Mutex::new(None),
            running: Arc::default(),
        })
    }

    /// Runs the command if it is due and waits for it, but not longer than
    /// the timeout. A failure is only logged. Blocking. True if it ran well.
    pub fn run(&self) -> bool {
        {
            let mut last = self.last.lock().expect("not poisoned");
            if last.is_some_and(|t| t.elapsed() < EVERY) || self.running.load(Ordering::SeqCst) {
                return false;
            }
            *last = Some(Instant::now());
        }
        let started = Instant::now();
        let mut child = match Command::new(&self.argv[0])
            .args(&self.argv[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("trim: cannot start {}: {e}", self.argv[0]);
                return false;
            }
        };
        loop {
            match child.try_wait() {
                Ok(Some(st)) if st.success() => {
                    tracing::info!(seconds = started.elapsed().as_secs(), "work volume trimmed");
                    return true;
                }
                Ok(Some(st)) => {
                    tracing::warn!("trim: {:?} failed: {st}", self.argv);
                    return false;
                }
                Ok(None) if started.elapsed() < self.timeout => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Ok(None) => break,
                Err(e) => {
                    tracing::warn!("trim: {e}");
                    return false;
                }
            }
        }
        tracing::warn!("trim: not done after {} s", self.timeout.as_secs());
        // Under sudo it belongs to root and may not be ours to kill. It is
        // left to end by itself, and no other one starts before.
        let _ = child.kill();
        self.running.store(true, Ordering::SeqCst);
        let running = self.running.clone();
        std::thread::spawn(move || {
            let _ = child.wait();
            running.store(false, Ordering::SeqCst);
        });
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(script: &str, timeout: Duration) -> Trimmer {
        let argv = ["sh", "-c", script].map(String::from);
        Trimmer::new(&argv, timeout).unwrap()
    }

    #[test]
    fn off_without_a_command_and_at_most_once_an_hour() {
        let long = Duration::from_secs(60);
        assert!(Trimmer::new(&[], long).is_none());
        let t = sh("exit 0", long);
        assert!(t.run());
        assert!(!t.run(), "not due");
        // A failure uses up the hour as well.
        let t = sh("exit 1", long);
        assert!(!t.run());
        assert!(t.last.lock().unwrap().is_some());
        assert!(!Trimmer::new(&["/no/such/fstrim".into()], long)
            .unwrap()
            .run());
    }

    #[test]
    fn it_does_not_wait_for_ever() {
        let t = sh("exec sleep 30", Duration::from_millis(200));
        let t0 = Instant::now();
        assert!(!t.run());
        assert!(t0.elapsed() < Duration::from_secs(10));
    }
}
