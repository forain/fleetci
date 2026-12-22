//! Host commands that did not test anything although the harness calls them
//! ok (design 8.4).
//!
//! The harness runs a `host:<script>` command on the host and reports `ok`
//! whenever the script exits with 0, also when the script only printed that
//! it cannot run here. It writes the script's whole output to
//! `<out>/logs/<script>.log`, right after the command's own line. So
//! [`HostRows`] holds each such line back until that log can be read, and
//! corrects it:
//!
//! - the log says that the whole test was skipped ([`whole_skip`]): `skip`,
//!   with the script's reason;
//! - ok after 0.0 s with no log, or an empty one: `not-run`. Nothing shows
//!   that anything ran;
//! - anything else stays as the harness said.
//!
//! Commands that run in the guest have no such log and are not looked at.

use crate::ledger::{parse_row, Row};
use fleet_proto::{CommandStatus, RAN_BY_ITS_LOG};
use regex::Regex;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

/// A line is held at most this long when the harness prints nothing more.
const QUIET: Duration = Duration::from_secs(1);
/// ... and this long while the log is not there yet.
const LOG_WAIT: Duration = Duration::from_secs(10);
const LOG_MAX: u64 = 64 << 20;

fn re(cell: &'static OnceLock<Regex>, pattern: &str) -> &'static Regex {
    cell.get_or_init(|| Regex::new(pattern).expect("a fixed pattern"))
}

/// The reason why a script skipped its whole test, from its output (exit
/// status 0). `None` when it tested something.
///
/// The rule, made from how the harness's scripts print it:
/// - `RESULT: SKIP ...` is the script's own verdict and always counts;
/// - otherwise a line must begin, without indentation, with `SKIP` or
///   `<name>: SKIP`, *and* no line may report a result (the words `PASS` or
///   `FAIL`, a leading `ok`, or a `RESULT` line). A test that skips one of
///   its checks reports the others, so it is no skip but a pass.
///
/// The error this can make is to call a run a skip that reported its checks
/// in words not listed here. That costs a pass and is seen; the opposite
/// error would hide a test that never ran.
pub fn whole_skip(log: &str) -> Option<String> {
    static VERDICT: OnceLock<Regex> = OnceLock::new();
    static SKIP: OnceLock<Regex> = OnceLock::new();
    static RESULT: OnceLock<Regex> = OnceLock::new();
    let verdict = re(&VERDICT, r"^RESULT: SKIP\b[: ]*(.*)$");
    let skip = re(
        &SKIP,
        r"^(?:SKIP\b(?: [\w.-]+:|:)?|[\w.-]+(?: [\w.-]+)?: SKIP\b:?)\s*(.*)$",
    );
    let result = re(
        &RESULT,
        r"\b(?:PASS|PASSED|FAIL|FAILED)\b|^\s*ok\b|^RESULT\b",
    );
    let reason = |text: &str| {
        let t = text.trim();
        let inner = t.strip_prefix('(').and_then(|t| t.strip_suffix(')'));
        let t: String = inner.unwrap_or(t).chars().take(200).collect();
        if t.is_empty() {
            "it skipped itself".to_string()
        } else {
            t
        }
    };
    if let Some(c) = log.lines().find_map(|l| verdict.captures(l)) {
        return Some(reason(&c[1]));
    }
    if log.lines().any(|l| result.is_match(l)) {
        return None;
    }
    let c = log.lines().find_map(|l| skip.captures(l))?;
    Some(reason(&c[1]))
}

/// The harness's file name for the output of a host command.
fn log_name(command: &str) -> Option<String> {
    static ODD: OnceLock<Regex> = OnceLock::new();
    let rest = command.strip_prefix("host:")?;
    let name = re(&ODD, r"[^A-Za-z0-9_.-]+").replace_all(rest, "_");
    Some(format!("{}.log", name.trim_matches('_')))
}

/// What is to be said about a host command the harness calls ok or skipped,
/// given its log. `None`: the harness's line stands.
fn corrected(row: &Row, log: Option<&str>) -> Option<String> {
    let line = |status: &str, tail: String| {
        format!(
            "=== {}: RC=0 [{status}, {:.1}s] fails=0{tail}",
            row.name, row.seconds
        )
    };
    let log = log.filter(|l| !l.trim().is_empty());
    let skip = log.and_then(whole_skip);
    match (row.status, skip, log) {
        (CommandStatus::Skip, Some(why), _) => Some(line("skip", format!(" {why}"))),
        // A failure inside the same run is not taken back by a skip.
        (CommandStatus::Ok, Some(why), _) if row.prior_failures == 0 => {
            Some(line("skip", format!(" {why}")))
        }
        (CommandStatus::Ok, _, None) if row.seconds < 0.05 => Some(line(
            "not-run",
            " ok after 0.0 s without any output: nothing shows that it ran".into(),
        )),
        (CommandStatus::Ok, _, Some(_)) if row.seconds < 0.05 => {
            let flake = match row.prior_failures {
                0 => String::new(),
                n => format!(" flake={n}/{}", n + 1),
            };
            Some(line("ok", format!("{flake} {RAN_BY_ITS_LOG}")))
        }
        _ => None,
    }
}

/// Passes harness output through and corrects the lines of host commands.
pub struct HostRows {
    logs: PathBuf,
    held: Option<(String, Row, Instant)>,
}

impl HostRows {
    /// `logs`: the directory the harness writes the host logs of this run to.
    pub fn new(logs: impl Into<PathBuf>) -> Self {
        Self {
            logs: logs.into(),
            held: None,
        }
    }

    fn log_path(&self, row: &Row) -> Option<PathBuf> {
        log_name(&row.name).map(|n| self.logs.join(n))
    }

    /// Takes a line; returns the lines that can be passed on now.
    pub fn push(&mut self, line: &str) -> Vec<String> {
        let mut out: Vec<String> = self.flush().into_iter().collect();
        match parse_row(line) {
            Some(row)
                if row.name.starts_with("host:")
                    && row.rc == Some(0)
                    && matches!(row.status, CommandStatus::Ok | CommandStatus::Skip) =>
            {
                self.held = Some((line.to_string(), row, Instant::now()));
            }
            _ => out.push(line.to_string()),
        }
        out
    }

    /// The held line, once the harness has been quiet for a moment.
    pub fn poll(&mut self) -> Option<String> {
        let (_, row, since) = self.held.as_ref()?;
        let there = self.log_path(row).is_some_and(|p| p.is_file());
        let wait = if there { QUIET } else { LOG_WAIT };
        if since.elapsed() < wait {
            return None;
        }
        self.flush()
    }

    /// The held line: the harness has gone on, or has ended.
    pub fn flush(&mut self) -> Option<String> {
        let (line, row, _) = self.held.take()?;
        let log = self.log_path(&row).and_then(|p| read(&p));
        Some(corrected(&row, log.as_deref()).unwrap_or(line))
    }
}

fn read(path: &Path) -> Option<String> {
    use std::io::Read;
    let mut data = Vec::new();
    std::fs::File::open(path)
        .ok()?
        .take(LOG_MAX)
        .read_to_end(&mut data)
        .ok()?;
    Some(String::from_utf8_lossy(&data).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_skips_as_the_real_scripts_print_them() {
        for (log, why) in [
            ("a64itstest: SKIP (aarch64 only)\n", "aarch64 only"),
            ("RESULT: SKIP (x86_64 only)\n", "x86_64 only"),
            ("SKIP: x86_64 only\n", "x86_64 only"),
            (
                "SKIP nvmedrop: x86_64-only test (own QEMU x86_64 guest); aarch64 has no MSI-X yet\n",
                "x86_64-only test (own QEMU x86_64 guest); aarch64 has no MSI-X yet",
            ),
            ("ktest tlback: SKIP (x86_64 only)\n", "x86_64 only"),
            ("SKIP nitrolevel: needs KVM\n", "needs KVM"),
            (
                "podsmoke: SKIP no alpine image in this build\n",
                "no alpine image in this build",
            ),
            (
                "SKIP vkwltest.py: x86_64 only (this run is aarch64)\n",
                "x86_64 only (this run is aarch64)",
            ),
            ("[driver] started\npowerctltest: SKIP (needs a QEMU with virgl)\n[driver] stopped\n", "needs a QEMU with virgl"),
            ("  ok   boot\nRESULT: SKIP (QEMU lacks virtio-gpu-gl-pci)\n", "QEMU lacks virtio-gpu-gl-pci"),
            ("SKIP\n", "it skipped itself"),
        ] {
            assert_eq!(whole_skip(log).as_deref(), Some(why), "{log}");
        }
    }

    #[test]
    fn a_test_that_skips_one_check_is_no_skip() {
        for log in [
            "podman_run: PASS\npodman_dns: SKIP rc=1 timed out\npodman_stop: PASS\n",
            "pasta_v6: SKIP no global eth0 address (vmnet)\npasta_dns: PASS\n",
            "SKIP: (emptyhot) needs a QEMU with virgl\nemptyhot phase: PASS\nPASS usbunplug\n",
            "  ok   gen0 load\n  SKIP image over firmware memory is refused: not runnable here\n",
            "  SKIP one of the checks, indented\nall fine\n",
            "connect_pending: SKIP\nnettag2test: PASS\n",
            "  skipped nvidia smoke: libnvrm.a not found\n",
            "RESULT: PASS\nSKIP: one of them\n",
            "nothing of the kind\n",
            "SKIPPING the slow part\n",
            "",
        ] {
            assert_eq!(whole_skip(log), None, "{log}");
        }
    }

    #[test]
    fn rows_are_corrected_once_the_log_is_there() {
        let dir = tempfile::tempdir().unwrap();
        let mut h = HostRows::new(dir.path());
        // Guest commands and other lines pass at once.
        for l in ["=== /bin/x: RC=0 [ok, 0.0s] fails=0", "--- summary"] {
            assert_eq!(h.push(l), [l]);
        }
        // The harness writes the log after it printed the line.
        assert!(h
            .push("=== host:a.py --q 'x y': RC=0 [ok, 0.0s] fails=0")
            .is_empty());
        assert_eq!(h.poll(), None);
        std::fs::write(dir.path().join("a.py_--q_x_y.log"), "a: SKIP (no GPU)\n").unwrap();
        assert_eq!(
            h.push("next"),
            [
                "=== host:a.py --q 'x y': RC=0 [skip, 0.0s] fails=0 no GPU",
                "next"
            ]
        );
        // No log and no time: nothing shows that it ran.
        h.push("=== host:b.py: RC=0 [ok, 0.0s] fails=0");
        let l = h.flush().unwrap();
        assert!(l.starts_with("=== host:b.py: RC=0 [not-run, 0.0s]"), "{l}");
        // It took time: believed without a log.
        h.push("=== host:c.py: RC=0 [ok, 3.0s] fails=0 flake=1/2");
        assert_eq!(
            h.flush().unwrap(),
            "=== host:c.py: RC=0 [ok, 3.0s] fails=0 flake=1/2"
        );
        // No time, but its log shows results.
        std::fs::write(dir.path().join("d.py.log"), "d: PASS\n").unwrap();
        h.push("=== host:d.py: RC=0 [ok, 0.0s] fails=0");
        let row = parse_row(&h.flush().unwrap()).unwrap();
        assert_eq!(
            (row.status, row.detail.as_deref()),
            (CommandStatus::Ok, Some(RAN_BY_ITS_LOG))
        );
        // A failure is never touched.
        std::fs::write(dir.path().join("e.py.log"), "SKIP: x\n").unwrap();
        let bad = "=== host:e.py: RC=1 [ok, 0.0s] fails=0";
        assert_eq!(h.push(bad), [bad]);
    }
}
