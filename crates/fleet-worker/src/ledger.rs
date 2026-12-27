//! The test harness's output format and the per-command ledger built from
//! it (design 8.4, 8.5).
//!
//! The harness prints one line per finished command,
//!
//! ```text
//! === <command>: RC=<n|?> [<status>, <secs>s] fails=<k>[ flake=a/b]
//! ```
//!
//! guard lines without an exit status (`=== sig_kick guard: FAIL ...`,
//! `=== kernel-log: ...`), and one footer per run,
//!
//! ```text
//! boots failed: <a>/<b>; overall: PASS|FAIL
//! ```
//!
//! The task runner adds `runtests rc=<n> <secs>s` after each harness
//! process, as the wrappers around the harness always did. A shard is only
//! complete when both final lines were seen for every harness run.
//!
//! [`LedgerParser`] is the one parser of that format. The task runner uses
//! it to classify a run, and [`LedgerObserver`] uses it on the worker side
//! to turn the output into ledger rows as each command ends.

use crate::tasks::RunnerReport;
use crate::workspace::LineObserver;
use fleet_proto::{
    Accel, CommandResult, CommandStatus, InfraCause, MachineId, TaskId, TaskOutcome, TaskResult,
    Ts, HOST_STALL, OVER_LIMIT, QEMU_DIED, RAN_BY_ITS_LOG,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

/// What the runner adds to the row of a command it stopped, before the
/// limit in seconds.
pub const STOPPED_AFTER: &str = "stopped by the worker after its limit of ";

/// What [`CommandResult::detail`] says about it.
fn over_limit(limit_s: &str) -> String {
    format!("{OVER_LIMIT} of {limit_s} s")
}

/// A detail and the stall of the host at that time.
fn with_stall(detail: Option<String>, stall: Option<String>) -> Option<String> {
    match (detail, stall) {
        (Some(d), Some(s)) => Some(format!("{d}; {s}")),
        (d, s) => d.or(s),
    }
}

/// The command a test task is at. The runner keeps it in a file next to its
/// report: when the whole task runs into its limit, the runner is stopped
/// too and cannot name the command any more.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Current {
    pub command: String,
    pub since: Ts,
    /// The limit of the whole task, seconds.
    pub limit_s: u64,
}

impl Current {
    fn file(report: &Path) -> PathBuf {
        report.with_file_name("current.json")
    }

    /// Best effort: without it the row of the command is missing.
    pub fn save(now: Option<&Self>, report: &Path) {
        let file = Self::file(report);
        let _ = match now.and_then(|c| serde_json::to_vec(c).ok()) {
            Some(data) => std::fs::write(file, data),
            None => std::fs::remove_file(file),
        };
    }

    fn load(report: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(Self::file(report)).ok()?).ok()
    }
}

/// One `=== ` line.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub name: String,
    pub status: CommandStatus,
    pub rc: Option<i32>,
    pub seconds: f64,
    /// The harness's own status word (`ok`, `rc-file`, `timeout`, ...).
    pub raw_status: String,
    /// Runs that failed before this one, in the same harness run.
    pub prior_failures: u32,
    /// Why it was skipped or not run; for an ok row, what proves it ran.
    pub detail: Option<String>,
}

fn flake_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\bflake=(\d+)/\d+").unwrap())
}

fn retry_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^--- retry (.+): attempt (\d+)/\d+ failed ").unwrap())
}

fn row_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^=== (.+): RC=(\S+) \[([^,\]]+), ([0-9.]+)s\](?: fails=(.*))?$").unwrap()
    })
}

fn guard_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^=== ([^:]+): (.*)$").unwrap())
}

fn footer_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^boots failed: (\d+)/(\d+); overall: (\w+)\s*$").unwrap())
}

fn rc_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^runtests rc=(-?\d+) \d+s\s*$").unwrap())
}

fn accel_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^runtests: arch=\S+ accel=([a-z]+)").unwrap())
}

/// Parses one `=== ` line. `None` for every other line.
///
/// A command is `Ok` only with exit status 0, a status of `ok` or `rc-file`
/// and no FAIL line counted in its output. A status the harness gives a
/// command it could not run (`not-run`, `reboot failed`, `error ...`) is
/// `NotRun`: the command is planned again, it is never a pass. `flake=a/b`
/// says that `a` runs failed before this one passed; they are kept in
/// `prior_failures`.
pub fn parse_row(line: &str) -> Option<Row> {
    if let Some(c) = row_re().captures(line) {
        let rc = c[2].parse::<i32>().ok();
        let raw = c[3].trim().to_string();
        let fails = c.get(5).map(|m| m.as_str()).unwrap_or("0");
        let clean = fails == "0" || fails.starts_with("0 ");
        let status = match raw.as_str() {
            "ok" | "rc-file" if rc == Some(0) && clean => CommandStatus::Ok,
            "skip" => CommandStatus::Skip,
            "timeout" => CommandStatus::Timeout,
            "not-run" | "reboot failed" => CommandStatus::NotRun,
            s if s.starts_with("error") => CommandStatus::NotRun,
            _ => CommandStatus::Fail,
        };
        let rest = fails.split_once(' ').map_or("", |(_, r)| r.trim());
        let detail = match status {
            CommandStatus::Skip | CommandStatus::NotRun if !rest.is_empty() => {
                Some(rest.to_string())
            }
            CommandStatus::Ok if rest.ends_with(RAN_BY_ITS_LOG) => Some(RAN_BY_ITS_LOG.into()),
            CommandStatus::Timeout => rest
                .strip_prefix(STOPPED_AFTER)
                .map(|l| over_limit(l.trim_end_matches('s'))),
            _ => None,
        };
        let prior_failures = flake_re()
            .captures(fails)
            .and_then(|c| c[1].parse().ok())
            .unwrap_or(0);
        return Some(Row {
            prior_failures,
            detail,
            name: c[1].to_string(),
            status,
            rc,
            seconds: c[4].parse().unwrap_or(0.0),
            raw_status: raw,
        });
    }
    // A guard line: the run failed on something that is not a command.
    let c = guard_re().captures(line)?;
    Some(Row {
        name: c[1].trim().to_string(),
        status: CommandStatus::Fail,
        rc: None,
        seconds: 0.0,
        raw_status: "guard".to_string(),
        prior_failures: 0,
        detail: None,
    })
}

/// What a stretch of harness output said besides its rows.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Signs {
    pub enospc: bool,
    pub host_key: bool,
    pub lost_ssh: bool,
    pub qemu_missing: bool,
    pub qemu_stderr: bool,
    pub boot_failed: bool,
    pub traceback: bool,
    pub unknown_suite: Option<String>,
}

/// Incremental parser of harness output.
#[derive(Debug, Default)]
pub struct LedgerParser {
    pub rows: Vec<Row>,
    /// `overall:` footers seen.
    pub footers: u32,
    /// `runtests rc=` lines seen.
    pub rc_lines: u32,
    /// Sum of `a` and `b` over the `boots failed: a/b` footers.
    pub bad_boots: u32,
    pub boots: u32,
    pub overall_fail: bool,
    pub accel: Option<Accel>,
    pub signs: Signs,
    /// The command the harness is retrying, and its failed runs so far.
    retrying: Option<(String, u32)>,
    /// A QEMU a signal ended since the last row ([`crate::reap::DIED`]).
    died: Option<String>,
    /// What the runner last said about a stall of the host since the last
    /// row ([`crate::stall`]).
    stall: Option<String>,
}

impl LedgerParser {
    /// Feeds one line; returns the row it completed, if any.
    pub fn feed(&mut self, line: &str) -> Option<Row> {
        let line = line.trim_end_matches(['\r', '\n']);
        if line.starts_with("=== ") {
            let mut row = parse_row(line)?;
            if let Some(d) = self.died.take() {
                if !matches!(row.status, CommandStatus::Ok | CommandStatus::Skip) {
                    row.detail.get_or_insert(d);
                }
            }
            let stall = self.stall.take();
            if !matches!(row.status, CommandStatus::Ok | CommandStatus::Skip) {
                row.detail = with_stall(row.detail, stall);
            }
            // The harness counts the failed runs only when the last one
            // passed (`flake=`); its retry lines tell them in every case.
            if let Some((name, n)) = self.retrying.take() {
                if name == row.name {
                    row.prior_failures = row.prior_failures.max(n);
                }
            }
            self.rows.push(row.clone());
            return Some(row);
        }
        if let Some(what) = line.strip_prefix("[fleet-runner] ") {
            if what.starts_with(HOST_STALL) {
                self.stall = Some(what.to_string());
                return None;
            }
        }
        if let Some((_, what)) = line.split_once(crate::reap::DIED) {
            if line.starts_with("[fleet-runner] ") {
                let what = what.trim_start_matches([':', ' ']);
                self.died = Some(format!("{QEMU_DIED}: {what}"));
                return None;
            }
        }
        if let Some(c) = retry_re().captures(line) {
            self.retrying = Some((c[1].to_string(), c[2].parse().unwrap_or(1)));
            return None;
        }
        if let Some(c) = footer_re().captures(line) {
            self.footers += 1;
            self.bad_boots += c[1].parse::<u32>().unwrap_or(0);
            self.boots += c[2].parse::<u32>().unwrap_or(0);
            if &c[3] != "PASS" {
                self.overall_fail = true;
            }
            return None;
        }
        if rc_re().is_match(line) {
            self.rc_lines += 1;
            return None;
        }
        if let Some(c) = accel_re().captures(line) {
            self.accel = match &c[1] {
                "kvm" => Some(Accel::Kvm),
                "hvf" => Some(Accel::Hvf),
                "tcg" => Some(Accel::Tcg),
                _ => self.accel,
            };
            return None;
        }
        self.note_signs(line);
        None
    }

    fn note_signs(&mut self, line: &str) {
        let s = &mut self.signs;
        // Indented lines quote a test's own output; they describe the guest,
        // not this host.
        let own = !line.starts_with(' ') && !line.starts_with('\t');
        if line.contains("No space left on device") || line.contains("ENOSPC") {
            s.enospc = true;
        }
        if !own {
            return;
        }
        if line.contains("REMOTE HOST IDENTIFICATION HAS CHANGED")
            || line.contains("Host key verification failed")
        {
            s.host_key = true;
        }
        if line.starts_with("ssh: connect to host")
            || line.contains("Connection closed by remote host")
            || line.contains("Broken pipe") && line.contains("ssh")
        {
            s.lost_ssh = true;
        }
        if line.contains("qemu-system")
            && (line.contains("No such file or directory")
                || line.contains("not found")
                || line.contains("FileNotFoundError"))
        {
            s.qemu_missing = true;
        }
        if line.starts_with("[qemu-stderr]") {
            s.qemu_stderr = true;
        }
        if line.starts_with("run ")
            && (line.contains(": boot failed") || line.contains(": login failed"))
        {
            s.boot_failed = true;
        }
        if line.starts_with("Traceback (most recent call last)") {
            s.traceback = true;
        }
        if let Some(rest) = line.strip_prefix("unknown suite ") {
            s.unknown_suite = Some(rest.chars().take(300).collect());
        }
    }
}

/// How one harness process ended, for [`classify`].
#[derive(Clone, Debug)]
pub struct RunEnd {
    /// `None`: the harness could not be started.
    pub rc: Option<i32>,
    /// Rows of planned commands in this run.
    pub planned_rows: usize,
    /// Any row that is not `Ok` or `Skip`.
    pub any_bad_row: bool,
}

/// Decides whether a harness run failed for a reason that says nothing
/// about the commit (design 8.5). `None`: the rows speak for themselves.
pub fn classify(p: &LedgerParser, end: &RunEnd) -> Option<(InfraCause, String)> {
    let s = &p.signs;
    let Some(rc) = end.rc else {
        return Some((
            InfraCause::HarnessCrash,
            "the harness could not be started".into(),
        ));
    };
    if s.host_key {
        return Some((
            InfraCause::HostKeyChanged,
            "the harness reported a changed host key".into(),
        ));
    }
    let footer = p.footers > 0;
    if end.planned_rows == 0 {
        if s.enospc {
            return Some((
                InfraCause::Enospc,
                "no space left on device before the first command".into(),
            ));
        }
        if s.qemu_missing {
            return Some((
                InfraCause::QemuMissing,
                "QEMU is not installed or not in PATH".into(),
            ));
        }
        if s.boot_failed || p.bad_boots > 0 {
            return Some(if s.qemu_stderr {
                (
                    InfraCause::QemuCrashedEarly,
                    "QEMU exited before the first command".into(),
                )
            } else {
                (
                    InfraCause::GuestNeverBooted,
                    "the guest never booted".into(),
                )
            });
        }
        if s.lost_ssh {
            return Some((
                InfraCause::LostSsh,
                "the connection to the device was lost".into(),
            ));
        }
        if let Some(u) = &s.unknown_suite {
            return Some((
                InfraCause::Other,
                format!("the harness refused the arguments: unknown suite {u}"),
            ));
        }
        if s.traceback || !(0..=1).contains(&rc) || (!footer && rc != 0) {
            return Some((
                InfraCause::HarnessCrash,
                format!("the harness ended (rc={rc}) before the first command finished"),
            ));
        }
        return None;
    }
    if s.enospc && (end.any_bad_row || !footer) {
        return Some((
            InfraCause::Enospc,
            "no space left on device during the run".into(),
        ));
    }
    if !footer && (s.traceback || !(0..=1).contains(&rc)) {
        return Some((
            InfraCause::HarnessCrash,
            format!(
                "the harness crashed (rc={rc}) after {} command(s)",
                end.planned_rows
            ),
        ));
    }
    None
}

/// The worker-side observer of a derived task (see [`crate::tasks`]).
///
/// For test tasks it turns the output into ledger rows. For every derived
/// kind it merges the runner's report into the task result when the task
/// ends.
pub struct LedgerObserver {
    pub task: TaskId,
    pub machine: MachineId,
    pub attempt: u32,
    /// False for kinds without a ledger (plan, build, fetch, manifest).
    pub ledger: bool,
    pub report: PathBuf,
    parser: LedgerParser,
    sent: Vec<CommandResult>,
    /// Commands the suite lists more than once, with how often.
    repeats: BTreeMap<String, u32>,
    /// Their runs so far, until all of them are in.
    partial: BTreeMap<String, Vec<CommandResult>>,
}

/// One row for several runs of a command, `want` of which are owed. The
/// worst run gives the status; what is missing is `not-run`.
fn merge_runs(rows: Vec<CommandResult>, want: u32) -> Option<CommandResult> {
    let got = rows.len() as u32;
    let rank = |s: CommandStatus| match s {
        CommandStatus::Ok => 0,
        CommandStatus::Skip => 1,
        CommandStatus::NotRun => 2,
        CommandStatus::Timeout => 3,
        CommandStatus::Fail => 4,
    };
    let bad = rows.iter().filter(|r| rank(r.status) >= 3).count();
    let seconds = rows.iter().map(|r| r.seconds).sum();
    let prior_failures = rows.iter().map(|r| r.prior_failures).sum();
    let mut out = rows.into_iter().reduce(|a, b| {
        if rank(b.status) > rank(a.status) {
            b
        } else {
            a
        }
    })?;
    if bad > 0 {
        let which = format!("in {bad} of {got} runs");
        out.detail = Some(
            match out
                .detail
                .filter(|d| d.starts_with(OVER_LIMIT) || d.contains(HOST_STALL))
            {
                Some(d) => format!("{d}, {which}"),
                None => which,
            },
        );
    } else if got < want {
        out.status = CommandStatus::NotRun;
        out.detail = Some(format!("only {got} of {want} runs were reported"));
    }
    out.runs = got;
    out.seconds = seconds;
    out.prior_failures = prior_failures;
    Some(out)
}

impl LedgerObserver {
    pub fn new(
        task: TaskId,
        machine: MachineId,
        attempt: u32,
        ledger: bool,
        report: PathBuf,
        repeats: BTreeMap<String, u32>,
    ) -> Self {
        Self {
            task,
            machine,
            attempt,
            ledger,
            report,
            parser: LedgerParser::default(),
            sent: Vec::new(),
            repeats,
            partial: BTreeMap::new(),
        }
    }
}

impl LineObserver for LedgerObserver {
    fn line(&mut self, line: &str) -> Vec<CommandResult> {
        if !self.ledger {
            return Vec::new();
        }
        match self.parser.feed(line) {
            Some(row) => {
                let r = CommandResult {
                    task: self.task.clone(),
                    name: row.name,
                    status: row.status,
                    rc: row.rc,
                    seconds: row.seconds,
                    ran_host: self.machine.clone(),
                    accel: self.parser.accel,
                    attempt: self.attempt,
                    prior_failures: row.prior_failures,
                    detail: row.detail,
                    runs: 1,
                };
                let want = self.repeats.get(&r.name).copied().unwrap_or(1);
                let r = if want > 1 {
                    let runs = self.partial.entry(r.name.clone()).or_default();
                    runs.push(r);
                    if (runs.len() as u32) < want {
                        return Vec::new();
                    }
                    merge_runs(std::mem::take(runs), want).expect("a run was just added")
                } else {
                    r
                };
                self.sent.push(r.clone());
                vec![r]
            }
            None => Vec::new(),
        }
    }

    fn finish(&mut self, result: &mut TaskResult) {
        let report = RunnerReport::load(&self.report);
        // Only a task over its time limit ends like this.
        let out_of_time =
            report.is_none() && result.rc.is_none() && result.outcome == TaskOutcome::Completed;
        if let (true, true, Some(c)) = (self.ledger, out_of_time, Current::load(&self.report)) {
            let r = CommandResult {
                task: self.task.clone(),
                name: c.command,
                status: CommandStatus::Timeout,
                rc: None,
                seconds: (crate::now_ts() - c.since).max(0) as f64,
                ran_host: self.machine.clone(),
                accel: self.parser.accel,
                attempt: self.attempt,
                prior_failures: 0,
                detail: with_stall(
                    Some(over_limit(&c.limit_s.to_string())),
                    self.parser.stall.take(),
                ),
                runs: 1,
            };
            if self.repeats.contains_key(&r.name) {
                self.partial.entry(r.name.clone()).or_default().push(r);
            } else {
                self.sent.push(r);
            }
        }
        for (name, runs) in std::mem::take(&mut self.partial) {
            self.sent.extend(merge_runs(
                runs,
                self.repeats.get(&name).copied().unwrap_or(1),
            ));
        }
        result.commands = std::mem::take(&mut self.sent);
        if self.parser.footers > 0 {
            result.boots_seen = Some(self.parser.boots);
        }
        match report {
            Some(rep) => {
                result.planned = rep.planned;
                result.key = rep.key;
                result.key_inputs = rep.key_inputs;
                result.artifact = rep.artifact;
                result.how = rep.how;
                result.copy_failed = rep.copy_failed;
                result.perf = rep.perf;
                result.failed_checks = rep.failed_checks;
                result.final_lines_seen = self.ledger
                    && rep.invocations > 0
                    && self.parser.footers == rep.invocations
                    && self.parser.rc_lines == rep.invocations;
                if let (TaskOutcome::Completed, Some((cause, detail))) =
                    (&result.outcome, rep.infra)
                {
                    result.outcome = TaskOutcome::Infra { cause, detail };
                }
            }
            // The runner always leaves a report before it exits by itself.
            // A stopped runner (time limit, cancel) has no exit status here.
            None => {
                if let (TaskOutcome::Completed, Some(rc)) = (&result.outcome, result.rc) {
                    result.outcome = TaskOutcome::Infra {
                        cause: InfraCause::HarnessCrash,
                        detail: format!("the task runner ended (rc={rc}) without a report"),
                    };
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_inside_the_harness_are_failed_tries() {
        let r = parse_row("=== host:uartgaptest.py: RC=0 [ok, 4.8s] fails=0 flake=1/2").unwrap();
        assert_eq!((r.status, r.prior_failures), (CommandStatus::Ok, 1));
        // A command that failed every time carries no `flake=`.
        let mut p = LedgerParser::default();
        let retry = "--- retry host:uartgaptest.py: attempt 1/2 failed (rc=1 ok fails=['gap']), retrying (output kept: x)";
        assert!(p.feed(retry).is_none());
        let r = p
            .feed("=== host:uartgaptest.py: RC=1 [ok, 4.8s] fails=1 gap")
            .unwrap();
        assert_eq!((r.status, r.prior_failures), (CommandStatus::Fail, 1));
        assert!(p.feed(retry).is_none());
        let r = p.feed("=== /bin/other: RC=0 [ok, 4.8s] fails=0").unwrap();
        assert_eq!(r.prior_failures, 0, "of another command");
    }

    #[test]
    fn runs_of_a_repeated_command_become_one_row() {
        let row = |status, detail: Option<&str>| CommandResult {
            task: "t".into(),
            name: "x".into(),
            status,
            rc: None,
            seconds: 2.0,
            ran_host: "m".into(),
            accel: None,
            attempt: 1,
            prior_failures: 0,
            detail: detail.map(Into::into),
            runs: 1,
        };
        use CommandStatus::*;
        let of = |s: &[CommandStatus], want| {
            let r = merge_runs(s.iter().map(|s| row(*s, None)).collect(), want).unwrap();
            assert_eq!(r.seconds, 2.0 * s.len() as f64);
            (r.status, r.runs, r.detail.unwrap_or_default())
        };
        assert_eq!(of(&[Ok, Ok, Ok], 3), (Ok, 3, String::new()));
        assert_eq!(of(&[Ok, Fail, Ok], 3), (Fail, 3, "in 1 of 3 runs".into()));
        assert_eq!(
            of(&[Ok, Ok], 3),
            (NotRun, 2, "only 2 of 3 runs were reported".into())
        );
        assert_eq!(of(&[Ok, Timeout], 3).0, Timeout);
        let stopped = row(Timeout, Some("ran into its time limit of 9 s"));
        let r = merge_runs(vec![row(Ok, None), stopped], 3).unwrap();
        assert_eq!(
            r.detail.as_deref(),
            Some("ran into its time limit of 9 s, in 1 of 2 runs")
        );
        assert!(merge_runs(vec![], 3).is_none());
    }

    #[test]
    fn a_stall_of_the_host_is_named_with_the_command_that_failed_in_it() {
        let mut p = LedgerParser::default();
        let mut row = |stall: &str, row: &str| {
            assert!(p.feed(stall).is_none());
            p.feed(row).unwrap()
        };
        let stall = "[fleet-runner] host stall: the disk completed nothing for 9 s";
        let what = "host stall: the disk completed nothing for 9 s";
        let failed = "=== /bin/x: RC=1 [ok, 1.0s] fails=1 x";
        let r = row(stall, failed);
        // The mark is no pass.
        assert_eq!(r.status, CommandStatus::Fail);
        assert_eq!(r.detail.as_deref(), Some(what));
        // Only for the command of that time.
        assert_eq!(row("x", failed).detail, None);
        let r = row(stall, "=== /bin/x: RC=0 [ok, 1.0s] fails=0");
        assert_eq!((r.status, r.detail), (CommandStatus::Ok, None));
        assert_eq!(row("x", failed).detail, None);
        let r = row(
            stall,
            &format!("=== a: RC=? [timeout, 300.0s] fails=? {STOPPED_AFTER}300s"),
        );
        assert_eq!(
            r.detail,
            Some(format!("ran into its time limit of 300 s; {what}"))
        );
        // A guest that says so by itself is no proof.
        for l in [
            "[LOCKHOLD] VIRTIO_BLK: pid 7 held it 21000 ms (I/O under the lock)",
            "[VIRTIO-BLK] slow request: type 1 unanswered for 17000 ms; still waiting",
            "    [fleet-runner] host stall: quoted",
        ] {
            assert_eq!(row(l, failed).detail, None, "{l}");
        }
    }

    #[test]
    fn a_dead_qemu_is_named_with_the_command_that_failed_for_it() {
        let mut p = LedgerParser::default();
        let died = "[fleet-runner] QEMU died under its test: qemu-system-aarch64 (pid 7), SIGSEGV";
        assert!(p.feed(died).is_none());
        let r = p.feed("=== /bin/x: RC=1 [ok, 1.0s] fails=1 x").unwrap();
        let what = "QEMU died: qemu-system-aarch64 (pid 7), SIGSEGV";
        assert_eq!(r.detail.as_deref(), Some(what));
        // Not with a pass, not with the next one, and a crash in the
        // cleanup is nobody's failure.
        p.feed(died);
        assert_eq!(
            p.feed("=== /bin/y: RC=0 [ok, 1.0s] fails=0")
                .unwrap()
                .detail,
            None
        );
        p.feed(
            "[fleet-runner] QEMU crashed in its cleanup: qemu-system-x86_64 (pid 8), SIGSEGV; x",
        );
        assert_eq!(
            p.feed("=== /bin/z: RC=1 [ok, 1.0s] fails=1 z")
                .unwrap()
                .detail,
            None
        );
    }

    #[test]
    fn a_skip_keeps_its_reason() {
        let r = parse_row("=== host:x.py: RC=0 [skip, 0.0s] fails=0 no GPU here").unwrap();
        assert_eq!(
            (r.status, r.detail.as_deref()),
            (CommandStatus::Skip, Some("no GPU here"))
        );
        let r = parse_row("=== host:x.py: RC=0 [skip, 0.0s] fails=0").unwrap();
        assert_eq!((r.status, r.detail), (CommandStatus::Skip, None));
    }

    #[test]
    fn rows_follow_the_harness_format() {
        let r = parse_row("=== /bin/vfstest: RC=0 [ok, 12.3s] fails=0").unwrap();
        assert_eq!(
            (r.name.as_str(), r.status, r.rc),
            ("/bin/vfstest", CommandStatus::Ok, Some(0))
        );
        assert_eq!(r.seconds, 12.3);
        // A pass on the harness's own retry is still a pass.
        let r = parse_row("=== host:x.py --quick: RC=0 [ok, 3.0s] fails=0 flake=1/2").unwrap();
        assert_eq!(r.status, CommandStatus::Ok);
        assert_eq!(r.name, "host:x.py --quick");
        // Exit status 0 with FAIL lines is not a pass.
        let r = parse_row("=== a: RC=0 [ok, 1.0s] fails=2 x,y").unwrap();
        assert_eq!(r.status, CommandStatus::Fail);
        let r = parse_row("=== a: RC=1 [ok, 1.0s] fails=? rc-only").unwrap();
        assert_eq!(r.status, CommandStatus::Fail);
        let r = parse_row("=== a: RC=? [timeout, 300.0s] fails=? rc-only").unwrap();
        assert_eq!((r.status, r.rc), (CommandStatus::Timeout, None));
        assert_eq!(r.detail, None);
        let r = parse_row(&format!(
            "=== a: RC=? [timeout, 300.0s] fails=? {STOPPED_AFTER}300s"
        ));
        assert_eq!(
            r.unwrap().detail.as_deref(),
            Some("ran into its time limit of 300 s")
        );
        let r = parse_row("=== a: RC=0 [skip, 0.0s] fails=0").unwrap();
        assert_eq!(r.status, CommandStatus::Skip);
        for l in [
            "=== a: RC=? [not-run, 0.0s] fails=? rc-only",
            "=== a: RC=? [reboot failed, 0s] fails=? rc-only",
            "=== a: RC=? [error boom, 0s] fails=? rc-only",
        ] {
            assert_eq!(parse_row(l).unwrap().status, CommandStatus::NotRun, "{l}");
        }
        // Command names may contain colons.
        let r = parse_row("=== /bin/sh -c 'echo a: b': RC=0 [ok, 0.1s] fails=0").unwrap();
        assert_eq!(r.name, "/bin/sh -c 'echo a: b'");
        // Guard lines fail the run under their own name.
        let r = parse_row("=== sig_kick guard: FAIL miss=3 (after x)").unwrap();
        assert_eq!(
            (r.name.as_str(), r.status),
            ("sig_kick guard", CommandStatus::Fail)
        );
        assert!(parse_row("--- summary").is_none());
        assert!(parse_row("    | === quoted: RC=0 [ok, 1s] fails=0").is_none());
    }

    #[test]
    fn parser_counts_final_lines_and_boots() {
        let mut p = LedgerParser::default();
        for l in [
            "runtests: arch=x86_64 accel=kvm gpu=none scale=1 timeout=300s repeat=1 out=/x",
            "=== a: RC=0 [ok, 1.0s] fails=0",
            "boots failed: 0/1; overall: PASS",
            "runtests rc=0 12s",
        ] {
            p.feed(l);
        }
        assert_eq!(
            (p.rows.len(), p.footers, p.rc_lines, p.boots, p.bad_boots),
            (1, 1, 1, 1, 0)
        );
        assert_eq!(p.accel, Some(Accel::Kvm));
        assert!(!p.overall_fail);
        p.feed("boots failed: 1/1; overall: FAIL");
        assert!(p.overall_fail);
        assert_eq!((p.boots, p.bad_boots), (2, 1));
    }

    fn run(lines: &[&str], rc: Option<i32>) -> Option<InfraCause> {
        let mut p = LedgerParser::default();
        for l in lines {
            p.feed(l);
        }
        let end = RunEnd {
            rc,
            planned_rows: p.rows.len(),
            any_bad_row: p.rows.iter().any(|r| r.status != CommandStatus::Ok),
        };
        classify(&p, &end).map(|(c, _)| c)
    }

    #[test]
    fn infra_classes() {
        let foot_fail = "boots failed: 1/1; overall: FAIL";
        assert_eq!(
            run(
                &["run 0: boot failed (attempt 2): timeout", foot_fail],
                Some(1)
            ),
            Some(InfraCause::GuestNeverBooted)
        );
        assert_eq!(
            run(
                &[
                    "run 0: boot failed (attempt 2): x",
                    "[qemu-stderr] qemu: could not open",
                    foot_fail
                ],
                Some(1)
            ),
            Some(InfraCause::QemuCrashedEarly)
        );
        assert_eq!(
            run(
                &["FileNotFoundError: [Errno 2] No such file or directory: 'qemu-system-x86_64'"],
                Some(1)
            ),
            Some(InfraCause::QemuMissing)
        );
        assert_eq!(
            run(&["OSError: [Errno 28] No space left on device"], Some(1)),
            Some(InfraCause::Enospc)
        );
        assert_eq!(
            run(&["Traceback (most recent call last):", "  File x"], Some(1)),
            Some(InfraCause::HarnessCrash)
        );
        assert_eq!(run(&[], None), Some(InfraCause::HarnessCrash));
        assert_eq!(
            run(
                &["@ WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED! @"],
                Some(255)
            ),
            Some(InfraCause::HostKeyChanged)
        );
        assert_eq!(
            run(
                &["ssh: connect to host device port 22: No route to host"],
                Some(255)
            ),
            Some(InfraCause::LostSsh)
        );
        // A command that ran and failed is a test failure.
        assert_eq!(
            run(
                &[
                    "=== a: RC=1 [ok, 1.0s] fails=1 x",
                    "boots failed: 0/1; overall: FAIL"
                ],
                Some(1)
            ),
            None
        );
        // ... unless the disk filled up under it.
        assert_eq!(
            run(
                &[
                    "=== a: RC=1 [ok, 1.0s] fails=1 x",
                    "write: No space left on device",
                    "boots failed: 0/1; overall: FAIL"
                ],
                Some(1)
            ),
            Some(InfraCause::Enospc)
        );
        // A crash after some commands.
        assert_eq!(
            run(
                &[
                    "=== a: RC=0 [ok, 1.0s] fails=0",
                    "Traceback (most recent call last):"
                ],
                Some(1)
            ),
            Some(InfraCause::HarnessCrash)
        );
    }
}
