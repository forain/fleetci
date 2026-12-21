//! The neutral form of recorded history, and the parsers that fill it.
//!
//! Three formats are understood:
//! - the merge-queue ledger ([`parse_batchq`]): batches, verdicts, splits,
//!   strikes, merges and timings;
//! - lane-run histories ([`parse_lanes`]): one line per finished lane run;
//! - runner logs ([`parse_runtests`]): seconds per command.
//!
//! The parsers are tolerant: a line they do not understand is counted in
//! [`ParseStats`] and never stops the parse. They keep only the neutral
//! facts (names, counts, seconds); no raw line is stored.

use fleet_proto::{Accel, Arch, Ts};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// What one parser saw.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParseStats {
    pub files: u64,
    pub lines: u64,
    /// Lines that carried a fact the parser kept.
    pub used: u64,
    /// Lines of a known kind that carry nothing the simulator needs.
    pub ignored: u64,
    /// Lines of an unknown kind.
    pub unknown: u64,
}

impl ParseStats {
    fn add(&mut self, o: &ParseStats) {
        self.files += o.files;
        self.lines += o.lines;
        self.used += o.used;
        self.ignored += o.ignored;
        self.unknown += o.unknown;
    }
}

/// One measured run of a command.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DurationSample {
    pub command: String,
    pub arch: Arch,
    pub accel: Accel,
    /// The host class the (arch, accel) pair implies, see [`class_of`].
    pub class: String,
    pub seconds: f64,
    pub ok: bool,
}

/// The summary of one runner log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RunSummary {
    pub arch: Arch,
    pub accel: Accel,
    pub commands: u32,
    pub failed: u32,
    pub shards: Option<u32>,
    pub overall_pass: Option<bool>,
    pub wall_s: Option<f64>,
    /// Both the `overall:` and the `runtests rc=` line were present.
    pub final_lines: bool,
}

/// A lane run (or any other job) the old farm ran.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecordedJob {
    /// When the run started: the recorded end minus its wall time.
    pub arrival: Ts,
    pub arch: Arch,
    /// The machine name of the fleet model it ran on, where known.
    pub host: Option<String>,
    pub wall_s: f64,
    /// Suites the run covered, where the history says.
    pub suites: Option<u32>,
}

/// How a queue entry ended in the recorded history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RecordedOutcome {
    Merged,
    /// Failed alone at least once and never merged at this sha.
    Failed,
    /// Left the queue without a verdict (branch gone or moved, gate).
    Removed,
    Unknown,
}

/// One (lane, sha) entry of the recorded merge queue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecordedEntry {
    pub lane: String,
    /// The short sha the ledger printed, where it printed one.
    pub short_sha: Option<String>,
    /// First mention in the ledger. The ledger has no "added" line, so this
    /// is at best the start of the entry's first batch.
    pub arrival: Ts,
    /// The entry was part of at least one tested batch.
    pub tested: bool,
    pub failed_alone: u32,
    pub merged_at: Option<Ts>,
    pub removed_at: Option<Ts>,
    pub outcome: RecordedOutcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BatchResult {
    Merged,
    Split,
    FailedAlone,
    Unknown,
}

/// One tested batch of the recorded merge queue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RecordedBatch {
    pub start: Ts,
    pub lanes: Vec<String>,
    pub speculative: bool,
    pub result: BatchResult,
    pub total_s: Option<f64>,
    pub build_x86_s: Option<f64>,
    pub build_a64_s: Option<f64>,
    pub tests_x86_s: Option<f64>,
    pub tests_a64_s: Option<f64>,
}

/// What happens to a machine for a while.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AvailKind {
    /// A health stall: the machine carries the unhealthy flag, takes nothing
    /// new, and what runs goes on.
    Stall,
    /// The machine is offline; what ran there is lost.
    Outage,
    /// Booted into the device OS for a device job; what ran there is lost.
    Away,
    /// A perf job holds a quiet lease: nothing new starts.
    Quiet,
}

/// A machine availability event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AvailEvent {
    pub machine: String,
    pub kind: AvailKind,
    /// Seconds after the start of the simulation.
    pub start_s: i64,
    pub duration_s: i64,
}

/// Everything the parsers recovered.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct History {
    pub samples: Vec<DurationSample>,
    pub runs: Vec<RunSummary>,
    /// The command list of the largest run per architecture: the best
    /// stand-in for `runtests --list`.
    pub plans: BTreeMap<Arch, Vec<String>>,
    pub jobs: Vec<RecordedJob>,
    pub entries: Vec<RecordedEntry>,
    pub batches: Vec<RecordedBatch>,
    /// Times the queue ledger says the queue stopped.
    pub queue_stops: Vec<Ts>,
    pub flaky_events: u64,
    pub conflicts: u64,
    pub availability: Vec<AvailEvent>,
    pub batchq: ParseStats,
    pub lanes: ParseStats,
    pub runtests: ParseStats,
}

impl History {
    /// Lanes merged in the recorded history.
    pub fn recorded_merges(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| e.merged_at.is_some())
            .count()
    }
}

/// The host class a recorded (arch, accel) pair ran on in the old farm:
/// HVF is the Mac, aarch64 KVM a Pi, everything else the desktop.
pub fn class_of(arch: Arch, accel: Accel) -> &'static str {
    match (arch, accel) {
        (Arch::Aarch64, Accel::Hvf) => "mac",
        (Arch::Aarch64, Accel::Kvm) => "pi",
        _ => "desktop",
    }
}

/// Seconds from 1970-01-01 to the first day of the month that holds `ts`
/// (UTC). Used to put the day-of-month stamps of the queue ledger on the
/// epoch time line of the lane histories.
pub fn month_start(ts: Ts) -> Ts {
    let days = ts.div_euclid(86_400);
    // Civil-from-days (proleptic Gregorian), then back with day = 1.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let dom = doy - (153 * mp + 2) / 5 + 1;
    let _ = era;
    (days - (dom - 1)) * 86_400
}

// ---------------------------------------------------------------------------
// The merge-queue ledger
// ---------------------------------------------------------------------------

/// `DD-HH:MM` or `DD-HH:MM:SS` at the start of a line.
fn stamp(line: &str) -> Option<(i64, i64, &str)> {
    let (head, rest) = line.split_once(' ').unwrap_or((line, ""));
    let (day, clock) = head.split_once('-')?;
    if day.len() != 2 || !day.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut secs = 0i64;
    let mut parts = 0;
    for p in clock.split(':') {
        if p.len() != 2 || !p.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        secs = secs * 60 + p.parse::<i64>().ok()?;
        parts += 1;
    }
    match parts {
        2 => secs *= 60,
        3 => {}
        _ => return None,
    }
    Some((day.parse().ok()?, secs, rest))
}

/// `[a b c ]...` -> (the names, the text after the bracket).
fn bracket_list(s: &str) -> Option<(Vec<String>, &str)> {
    let s = s.strip_prefix('[')?;
    let (inside, rest) = s.split_once(']')?;
    Some((
        inside.split_whitespace().map(str::to_string).collect(),
        rest,
    ))
}

/// The number before `suffix` in a token like `293s` or `1511s/5`.
fn secs_token(tok: &str) -> Option<f64> {
    let digits: String = tok
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if digits.is_empty() || !tok[digits.len()..].starts_with('s') {
        return None;
    }
    digits.parse().ok()
}

fn is_short_sha(s: &str) -> bool {
    (7..=40).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

struct BatchqParser {
    out: History,
    anchor: Ts,
    month_off: i64,
    last_day: i64,
    now: Ts,
    /// Latest entry per lane.
    last: BTreeMap<String, usize>,
    /// Latest batch per stage tag (`""` is the current stage).
    open: BTreeMap<String, usize>,
}

impl BatchqParser {
    fn finished(e: &RecordedEntry) -> bool {
        e.merged_at.is_some() || e.removed_at.is_some()
    }

    /// The entry a mention of `lane` (with or without a sha) refers to.
    fn entry(&mut self, lane: &str, sha: Option<&str>) -> usize {
        if let Some(&i) = self.last.get(lane) {
            let e = &mut self.out.entries[i];
            let same = match (sha, &e.short_sha) {
                (Some(s), Some(have)) => s == have,
                (Some(_), None) => true,
                (None, _) => !Self::finished(e),
            };
            if same {
                if e.short_sha.is_none() {
                    e.short_sha = sha.map(str::to_string);
                }
                return i;
            }
        }
        self.out.entries.push(RecordedEntry {
            lane: lane.to_string(),
            short_sha: sha.map(str::to_string),
            arrival: self.now,
            tested: false,
            failed_alone: 0,
            merged_at: None,
            removed_at: None,
            outcome: RecordedOutcome::Unknown,
        });
        let i = self.out.entries.len() - 1;
        self.last.insert(lane.to_string(), i);
        i
    }

    /// `lane sha rest` -> the entry and the rest.
    fn lane_sha<'a>(&mut self, s: &'a str) -> Option<(usize, &'a str)> {
        let mut it = s.splitn(3, ' ');
        let lane = it.next().filter(|l| !l.is_empty())?;
        let sha = it.next()?.trim_end_matches(':');
        if !is_short_sha(sha) {
            return None;
        }
        Some((self.entry(lane, Some(sha)), it.next().unwrap_or("")))
    }

    fn timing(&mut self, tag: &str, s: &str) -> bool {
        let Some(&b) = self.open.get(tag) else {
            return false;
        };
        let toks: Vec<&str> = s.split_whitespace().collect();
        let after = |a: &str, b_: &str| {
            toks.windows(3)
                .find(|w| w[0] == a && w[1] == b_)
                .and_then(|w| secs_token(w[2]))
        };
        // `build x86 As a64 Bs; tests x86 Cs/N shards a64 Ds/M shards; total Ts`
        let section = |name: &str| toks.iter().position(|t| *t == name);
        let in_section = |name: &str, key: &str| {
            let at = section(name)?;
            toks[at..]
                .windows(2)
                .take_while(|w| !w[0].ends_with(';'))
                .find(|w| w[0] == key)
                .and_then(|w| secs_token(w[1]))
        };
        let batch = &mut self.out.batches[b];
        batch.build_x86_s = after("build", "x86");
        batch.build_a64_s = in_section("build", "a64");
        batch.tests_x86_s = after("tests", "x86");
        batch.tests_a64_s = in_section("tests", "a64");
        batch.total_s = toks
            .iter()
            .position(|t| *t == "total")
            .and_then(|i| toks.get(i + 1))
            .and_then(|t| secs_token(t));
        batch.total_s.is_some()
    }

    fn line(&mut self, raw: &str) {
        let st = &mut self.out.batchq;
        st.lines += 1;
        let line = raw.trim_end();
        let (body, stamped) = match stamp(line) {
            Some((day, secs, rest)) => {
                if day + 15 < self.last_day {
                    // The day of month fell back: a new month began.
                    self.month_off += 31;
                }
                self.last_day = day;
                self.now = self.anchor + (self.month_off + day - 1) * 86_400 + secs;
                (rest, true)
            }
            None => (line, false),
        };
        // An optional stage tag: `[t2] ...`, `[s2] ...`.
        let (tag, body) = match body.strip_prefix('[').and_then(|b| b.split_once("] ")) {
            Some((t, rest))
                if t.len() <= 3
                    && t.starts_with(|c: char| c == 't' || c == 's')
                    && t[1..].bytes().all(|b| b.is_ascii_digit()) =>
            {
                (t, rest)
            }
            _ => ("", body),
        };
        let (word, rest) = body.split_once(' ').unwrap_or((body, ""));
        let used = match (stamped, word) {
            (true, "testing") => match bracket_list(rest) {
                Some((lanes, tail)) => {
                    for l in &lanes {
                        let i = self.entry(l, None);
                        self.out.entries[i].tested = true;
                    }
                    self.out.batches.push(RecordedBatch {
                        start: self.now,
                        lanes,
                        speculative: !tag.is_empty() || tail.contains("speculative"),
                        result: BatchResult::Unknown,
                        total_s: None,
                        build_x86_s: None,
                        build_a64_s: None,
                        tests_x86_s: None,
                        tests_a64_s: None,
                    });
                    self.open
                        .insert(tag.to_string(), self.out.batches.len() - 1);
                    Some(true)
                }
                None => None,
            },
            (true, "MERGED") => match bracket_list(rest) {
                Some((lanes, _)) => {
                    for l in &lanes {
                        let i = self.entry(l, None);
                        let e = &mut self.out.entries[i];
                        e.merged_at = Some(self.now);
                        e.outcome = RecordedOutcome::Merged;
                    }
                    // The batch with exactly these lanes, newest first.
                    if let Some(b) = self
                        .out
                        .batches
                        .iter_mut()
                        .rev()
                        .take(8)
                        .find(|b| b.lanes == lanes && b.result == BatchResult::Unknown)
                    {
                        b.result = BatchResult::Merged;
                    }
                    Some(true)
                }
                None => None,
            },
            (true, "FAILED") => match rest.strip_prefix("alone: ") {
                Some(r) => match self.lane_sha(r) {
                    Some((i, _)) => {
                        let e = &mut self.out.entries[i];
                        e.failed_alone += 1;
                        e.tested = true;
                        let lane = e.lane.clone();
                        if let Some(b) = self
                            .out
                            .batches
                            .iter_mut()
                            .rev()
                            .take(8)
                            .find(|b| b.lanes.len() == 1 && b.lanes[0] == lane)
                        {
                            b.result = BatchResult::FailedAlone;
                        }
                        Some(true)
                    }
                    None => None,
                },
                None => None,
            },
            (true, "batch") if rest.ends_with("failed, splitting") => {
                if let Some(&b) = self.open.get(tag) {
                    self.out.batches[b].result = BatchResult::Split;
                }
                Some(true)
            }
            (true, "timing:") => Some(self.timing(tag, rest)),
            (true, "skip") => match self.lane_sha(rest) {
                Some((i, _why)) => {
                    let now = self.now;
                    let e = &mut self.out.entries[i];
                    if e.merged_at.is_none() && e.removed_at.is_none() {
                        e.removed_at = Some(now);
                    }
                    Some(true)
                }
                None => None,
            },
            (true, "conflict:") => {
                self.out.conflicts += 1;
                self.lane_sha(rest).map(|_| true)
            }
            (true, "precheck") => rest
                .strip_prefix("drops ")
                .and_then(|r| self.lane_sha(r))
                .map(|_| true),
            (true, "gate") => rest
                .strip_prefix("refuses ")
                .and_then(|r| self.lane_sha(r))
                .map(|_| true),
            (true, "flaky") => {
                self.out.flaky_events += 1;
                Some(true)
            }
            (true, "stopped") => {
                self.out.queue_stops.push(self.now);
                Some(true)
            }
            (
                true,
                "nothing" | "train:" | "kvm" | "rpi5" | "fail-fast:" | "diskguard:" | "chronic"
                | "culprit-targeted" | "pre-existing" | "note:" | "build" | "check-rpi5" | "tested",
            ) => Some(false),
            (false, "suites:" | "boots" | "===" | "culprit:" | "x86_64:" | "aarch64:" | "no") => {
                Some(false)
            }
            (false, "[x86_64]" | "[aarch64]" | "[kvmgate]" | "") => Some(false),
            _ => None,
        };
        let st = &mut self.out.batchq;
        match used {
            Some(true) => st.used += 1,
            Some(false) => st.ignored += 1,
            None => st.unknown += 1,
        }
    }
}

/// Parses the merge-queue ledger. `anchor` is the epoch second of the first
/// day of the ledger's (first) month; the ledger itself only prints the day
/// of the month, see [`month_start`].
pub fn parse_batchq(text: &str, anchor: Ts) -> History {
    let mut p = BatchqParser {
        out: History::default(),
        anchor,
        month_off: 0,
        last_day: 0,
        now: anchor,
        last: BTreeMap::new(),
        open: BTreeMap::new(),
    };
    p.out.batchq.files = 1;
    for line in text.lines() {
        p.line(line);
    }
    for e in &mut p.out.entries {
        e.outcome = if e.merged_at.is_some() {
            RecordedOutcome::Merged
        } else if e.failed_alone > 0 {
            RecordedOutcome::Failed
        } else if e.removed_at.is_some() {
            RecordedOutcome::Removed
        } else {
            RecordedOutcome::Unknown
        };
    }
    p.out
}

// ---------------------------------------------------------------------------
// Lane histories
// ---------------------------------------------------------------------------

/// The fleet-model machine a lane-history host label stands for.
fn lane_host(label: &str) -> Option<String> {
    let name = match label {
        "desk" => "desktop",
        "lap" => "laptop",
        "mac" => "mac",
        other => {
            // `pi:<name>` ran on that Pi; `desk:<name>` was built on the
            // desktop and ran on that Pi.
            let (_, target) = other.split_once(':')?;
            if target.is_empty() || !target.bytes().all(|b| b.is_ascii_alphanumeric()) {
                return None;
            }
            return Some(target.to_string());
        }
    };
    Some(name.to_string())
}

/// Parses a lane history: `<end epoch> <host> <wall seconds> [<suites>]`
/// per line. Every run in one file has the architecture `arch`.
pub fn parse_lanes(text: &str, arch: Arch) -> History {
    let mut out = History::default();
    out.lanes.files = 1;
    for line in text.lines() {
        out.lanes.lines += 1;
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            out.lanes.ignored += 1;
            continue;
        }
        let f: Vec<&str> = line.split_whitespace().collect();
        let parsed = (|| {
            if !(3..=4).contains(&f.len()) {
                return None;
            }
            let end: Ts = f[0].parse().ok()?;
            let host = lane_host(f[1])?;
            let wall: f64 = f[2].parse().ok()?;
            let suites = match f.get(3) {
                Some(s) => Some(s.parse::<u32>().ok()?),
                None => None,
            };
            if !wall.is_finite() || wall < 0.0 || end <= 0 {
                return None;
            }
            Some(RecordedJob {
                arrival: end - wall as Ts,
                arch,
                host: Some(host),
                wall_s: wall,
                suites,
            })
        })();
        match parsed {
            Some(j) => {
                out.lanes.used += 1;
                out.jobs.push(j);
            }
            None => out.lanes.unknown += 1,
        }
    }
    out
}

/// The architecture a lane-history file name implies, if any.
pub fn lane_arch_from_name(name: &str) -> Option<Arch> {
    let n = name.to_ascii_lowercase();
    if n.contains("a64") || n.contains("aarch64") || n.contains("arm64") {
        Some(Arch::Aarch64)
    } else if n.contains("x64") || n.contains("x86") {
        Some(Arch::X86_64)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Runner logs
// ---------------------------------------------------------------------------

fn accel_of(s: &str) -> Option<Accel> {
    match s {
        "kvm" => Some(Accel::Kvm),
        "hvf" => Some(Accel::Hvf),
        "tcg" => Some(Accel::Tcg),
        _ => None,
    }
}

/// `=== <command>: RC=<n> [<state>, <seconds>s] fails=<n> ...`
/// The command may itself contain `: `, so the last `: RC=` splits.
fn result_line(s: &str) -> Option<(&str, i32, f64)> {
    let s = s.strip_prefix("=== ")?;
    let at = s.rfind(": RC=")?;
    let (name, tail) = (&s[..at], &s[at + 5..]);
    let (rc, tail) = tail.split_once(' ')?;
    let rc: i32 = rc.parse().ok()?;
    let inside = tail.strip_prefix('[')?.split_once(']')?.0;
    let secs = inside.rsplit(' ').next()?.strip_suffix('s')?;
    let secs: f64 = secs.parse().ok()?;
    if name.is_empty() || !secs.is_finite() || secs < 0.0 {
        return None;
    }
    Some((name, rc, secs))
}

/// Parses one runner log into samples and a run summary.
pub fn parse_runtests(text: &str) -> History {
    let mut out = History::default();
    out.runtests.files = 1;
    let mut head: Option<(Arch, Accel, Option<u32>)> = None;
    let mut seen: BTreeMap<String, (i32, f64)> = BTreeMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut overall: Option<bool> = None;
    let mut rc_line = false;
    let mut wall: Option<f64> = None;
    for line in text.lines() {
        out.runtests.lines += 1;
        let line = line.trim_end();
        // Per-shard copies carry a `[sN] ` prefix; the merged copy has none.
        let (shard, body) = match line.strip_prefix("[s").and_then(|r| r.split_once("] ")) {
            Some((n, rest)) if n.bytes().all(|b| b.is_ascii_digit()) => (true, rest),
            _ => (false, line),
        };
        let mut kind = None;
        if let Some(r) = body.strip_prefix("runtests: ") {
            if !shard && head.is_none() && r.starts_with("arch=") {
                let mut arch = None;
                let mut accel = None;
                let mut shards = None;
                for kv in r.split_whitespace() {
                    match kv.split_once('=') {
                        Some(("arch", v)) => arch = v.parse::<Arch>().ok(),
                        Some(("accel", v)) => accel = accel_of(v),
                        Some(("shards", v)) => shards = v.parse().ok(),
                        _ => {}
                    }
                }
                if let (Some(a), Some(x)) = (arch, accel) {
                    head = Some((a, x, shards));
                    kind = Some(true);
                }
            }
            kind = kind.or(Some(false));
        } else if let Some((name, rc, secs)) = result_line(body) {
            if !seen.contains_key(name) {
                order.push(name.to_string());
                seen.insert(name.to_string(), (rc, secs));
            }
            kind = Some(true);
        } else if let Some(r) = body.strip_prefix("boots failed: ") {
            if !shard {
                overall = r
                    .split_once("overall: ")
                    .map(|(_, v)| v.trim().starts_with("PASS"));
            }
            kind = Some(!shard);
        } else if let Some(r) = body.strip_prefix("runtests rc=") {
            rc_line = true;
            wall = r.split_whitespace().nth(1).and_then(secs_token);
            kind = Some(true);
        } else if body.is_empty()
            || body.starts_with("--- summary")
            || body.starts_with("skipped (")
            || body.starts_with("[regress]")
            || body.starts_with('|')
            || body.ends_with(" unknown")
        {
            kind = Some(false);
        }
        match kind {
            Some(true) => out.runtests.used += 1,
            Some(false) => out.runtests.ignored += 1,
            None => out.runtests.unknown += 1,
        }
    }
    let Some((arch, accel, shards)) = head else {
        // Without the header nothing says where the seconds were measured.
        return out;
    };
    let class = class_of(arch, accel).to_string();
    let mut failed = 0;
    for name in &order {
        let (rc, seconds) = seen[name];
        if rc != 0 {
            failed += 1;
        }
        out.samples.push(DurationSample {
            command: name.clone(),
            arch,
            accel,
            class: class.clone(),
            seconds,
            ok: rc == 0,
        });
    }
    out.runs.push(RunSummary {
        arch,
        accel,
        commands: order.len() as u32,
        failed,
        shards,
        overall_pass: overall,
        wall_s: wall,
        final_lines: overall.is_some() && rc_line,
    });
    if !order.is_empty() {
        out.plans.insert(arch, order);
    }
    out
}

impl History {
    /// Adds what another parse recovered. For the command plans the longer
    /// list wins, the later one on a tie.
    pub fn merge(&mut self, other: History) {
        self.samples.extend(other.samples);
        self.runs.extend(other.runs);
        for (arch, plan) in other.plans {
            let keep = self.plans.get(&arch).is_some_and(|p| p.len() > plan.len());
            if !keep {
                self.plans.insert(arch, plan);
            }
        }
        self.jobs.extend(other.jobs);
        self.entries.extend(other.entries);
        self.batches.extend(other.batches);
        self.queue_stops.extend(other.queue_stops);
        self.flaky_events += other.flaky_events;
        self.conflicts += other.conflicts;
        self.availability.extend(other.availability);
        self.batchq.add(&other.batchq);
        self.lanes.add(&other.lanes);
        self.runtests.add(&other.runtests);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A synthetic ledger in the format of the real one.
    const BATCHQ: &str = "\
03-14:11 skip oldlane 0a0b0c0d: branch lane/oldlane missing
03-14:12 testing [alpha beta ] on 11111111 -> 22222222
[x86_64]
suites: 10 run, 0 bad, 0 skipped (not runnable here)
boots failed: 0/3; overall: PASS
[aarch64]
suites: 10 run, 0 bad, 0 skipped (not runnable here)
boots failed: 0/5; overall: PASS
03-15:06 MERGED [alpha beta ] main=22222222 (tested x86_64+aarch64)
03-15:06 timing: build x86 293s a64 281s; tests x86 1814s/3 shards a64 2929s/3 shards; total 3282s
03-15:06 skip alpha aaaa1111: branch lane/alpha missing
03-15:07 testing [gamma delta epsilon ] on 22222222 -> 33333333
[aarch64]
suites: 10 run, 1 bad, 0 skipped (not runnable here)
=== host:sample.py: RC=1 [ok, 19.1s] fails=1 case
boots failed: 0/5; overall: FAIL
03-15:58 timing: build x86 1s a64 0s; tests x86 900s/3 shards a64 1000s/? shards; leg wall x86 950s a64 1100s; total 1200s
03-15:58 batch of 3 failed, splitting
03-16:00 testing [gamma ] on 22222222 -> 44444444
03-16:40 FAILED alone: gamma cccc3333 (1 of 2)
03-16:41 testing [gamma ] on 22222222 -> 44444444
03-17:20 FAILED alone: gamma cccc3333 (2 of 2)
03-17:20 skip gamma cccc3333: 2 strikes
03-17:21 conflict: zeta ffff6666 not in this batch
03-17:21 nothing mergeable
03-17:22 train: speculative stage t2 [delta epsilon ] on the tip 55555555 of [eta ]
03-17:22 [t2] testing [delta epsilon ] on 55555555 -> 66666666 (speculative on the parent tip)
03-18:00 [t2] timing: build x86 200s a64 210s; tests x86 800s/2 shards a64 700s/? shards; total 1500s
03-18:01 MERGED [delta epsilon ] main=66666666 (tested x86_64+aarch64)
03-18:02 flaky x86_64: 1 suite(s) passed 2 re-runs, batch counts as passed: /bin/sample; (flaky.log)
03-18:03 skip gamma cccc3333: branch head dddd4444 != queued cccc3333
03-18:04 stopped
03-18:05 testing [gamma ] on 66666666 -> 77777777
20-16:49:29 diskguard: cleanup start, free 55 GB
this line is of no known kind
";

    #[test]
    fn batchq_entries_batches_and_outcomes() {
        let h = parse_batchq(BATCHQ, 1000);
        let e = |lane: &str| {
            h.entries
                .iter()
                .filter(|e| e.lane == lane)
                .collect::<Vec<_>>()
        };
        // alpha and beta merged in one batch; the later cleanup skip of
        // alpha only fills in its sha.
        let alpha = e("alpha");
        assert_eq!(alpha.len(), 1);
        assert_eq!(alpha[0].outcome, RecordedOutcome::Merged);
        assert_eq!(alpha[0].short_sha.as_deref(), Some("aaaa1111"));
        assert_eq!(alpha[0].arrival, 1000 + 2 * 86_400 + 14 * 3600 + 12 * 60);
        assert_eq!(
            alpha[0].merged_at.unwrap() - alpha[0].arrival,
            54 * 60,
            "14:12 to 15:06"
        );
        assert!(alpha[0].tested);
        // gamma failed alone twice, then came back with a new sha.
        let gamma = e("gamma");
        assert_eq!(gamma.len(), 2);
        assert_eq!(gamma[0].failed_alone, 2);
        assert_eq!(gamma[0].outcome, RecordedOutcome::Failed);
        assert_eq!(gamma[1].short_sha, None);
        assert!(gamma[1].tested);
        assert_eq!(gamma[1].outcome, RecordedOutcome::Unknown);
        // delta rode the failed batch and merged on the speculative stage.
        assert_eq!(e("delta")[0].outcome, RecordedOutcome::Merged);
        // Never tested: only mentioned.
        assert!(!e("oldlane")[0].tested);
        assert_eq!(e("oldlane")[0].outcome, RecordedOutcome::Removed);
        assert!(!e("zeta")[0].tested);
        assert_eq!(h.recorded_merges(), 4);

        assert_eq!(h.batches.len(), 6);
        assert_eq!(h.batches[0].result, BatchResult::Merged);
        assert_eq!(h.batches[0].total_s, Some(3282.0));
        assert_eq!(h.batches[0].build_x86_s, Some(293.0));
        assert_eq!(h.batches[0].build_a64_s, Some(281.0));
        assert_eq!(h.batches[0].tests_a64_s, Some(2929.0));
        assert_eq!(h.batches[1].result, BatchResult::Split);
        assert_eq!(h.batches[1].total_s, Some(1200.0));
        assert_eq!(h.batches[3].result, BatchResult::FailedAlone);
        assert!(h.batches[4].speculative);
        assert_eq!(h.batches[4].total_s, Some(1500.0));
        assert_eq!(h.batches[4].result, BatchResult::Merged);

        assert_eq!(h.flaky_events, 1);
        assert_eq!(h.conflicts, 1);
        assert_eq!(h.queue_stops.len(), 1);
        assert_eq!(h.batchq.unknown, 1, "exactly the made-up line");
        assert_eq!(
            h.batchq.lines,
            h.batchq.used + h.batchq.ignored + h.batchq.unknown
        );
    }

    #[test]
    fn batchq_month_rollover() {
        let h = parse_batchq(
            "30-23:00 testing [a ] on 11111111 -> 22222222\n01-01:00 MERGED [a ] main=22222222 (x)\n",
            0,
        );
        let e = &h.entries[0];
        assert!(e.merged_at.unwrap() > e.arrival);
    }

    #[test]
    fn lanes_both_shapes() {
        let a = parse_lanes(
            "1700000100 mac 100 2\n1700000500 pi:pi2 300 1\n1700000900 desk:pi1 200 4\nbroken line here now extra\n\n",
            Arch::Aarch64,
        );
        assert_eq!(a.jobs.len(), 3);
        assert_eq!(a.jobs[0].arrival, 1_700_000_000);
        assert_eq!(a.jobs[0].host.as_deref(), Some("mac"));
        assert_eq!(a.jobs[0].suites, Some(2));
        assert_eq!(a.jobs[1].host.as_deref(), Some("pi2"));
        assert_eq!(a.jobs[2].host.as_deref(), Some("pi1"));
        assert_eq!((a.lanes.used, a.lanes.unknown, a.lanes.ignored), (3, 1, 1));
        let x = parse_lanes("1700000400 desk 372\n1700000900 lap 0\n", Arch::X86_64);
        assert_eq!(x.jobs.len(), 2);
        assert_eq!(x.jobs[0].host.as_deref(), Some("desktop"));
        assert_eq!(x.jobs[0].suites, None);
        assert_eq!(x.jobs[1].host.as_deref(), Some("laptop"));
        assert_eq!(lane_arch_from_name("a64lane.history"), Some(Arch::Aarch64));
        assert_eq!(lane_arch_from_name("x64lane.history"), Some(Arch::X86_64));
        assert_eq!(lane_arch_from_name("other.txt"), None);
    }

    const RUNTESTS: &str = "\
runtests: arch=aarch64 accel=hvf gpu=none scale=1.0 timeout=300s repeat=1 shards=2 out=/farm/logs/tests
runtests: sharding 4 commands over 2 runs, est. wall 30s (sequential est. 60s)
[s0] runtests: cmdline 'a=1'
[s0] === /bin/one: RC=0 [ok, 0.7s] fails=0
=== /bin/one: RC=0 [ok, 0.7s] fails=0
[s1] === host:two.py --phases a,b: RC=1 [ok, 68.5s] fails=2 x,y
=== host:two.py --phases a,b: RC=1 [ok, 68.5s] fails=2 x,y
=== /bin/sh -c 'echo a: RC=7': RC=0 [ok, 3.0s] fails=0
=== /bin/four arg: RC=0 [ok, 12.25s] fails=0
[s0] --- summary
[s0] /bin/one: 1/1 RC=0, 0 unknown
[s0] skipped (not runnable here, not passes): 0
[s0] boots failed: 0/1; overall: PASS
/bin/one: 1/1 RC=0, 0 unknown
skipped (not runnable here, not passes): 0
boots failed: 0/2; overall: FAIL
runtests rc=1 74s
something nobody expected
";

    #[test]
    fn runtests_samples_and_summary() {
        let h = parse_runtests(RUNTESTS);
        assert_eq!(h.samples.len(), 4);
        assert_eq!(h.samples[0].command, "/bin/one");
        assert_eq!(h.samples[0].class, "mac");
        assert!(h.samples[0].ok);
        assert_eq!(h.samples[1].command, "host:two.py --phases a,b");
        assert!(!h.samples[1].ok);
        assert_eq!(h.samples[1].seconds, 68.5);
        assert_eq!(h.samples[2].command, "/bin/sh -c 'echo a: RC=7'");
        assert_eq!(h.samples[3].seconds, 12.25);
        let r = &h.runs[0];
        assert_eq!((r.arch, r.accel), (Arch::Aarch64, Accel::Hvf));
        assert_eq!((r.commands, r.failed, r.shards), (4, 1, Some(2)));
        assert_eq!(r.overall_pass, Some(false));
        assert_eq!(r.wall_s, Some(74.0));
        assert!(r.final_lines);
        assert_eq!(h.plans[&Arch::Aarch64].len(), 4);
        assert_eq!(h.runtests.unknown, 1);
    }

    #[test]
    fn runtests_build_failure_has_no_samples() {
        let h = parse_runtests(
            "=== build-all: RC=1 [ok, 0s] fails=1 build\n[regress] build FAILED (rc=95): tests not run\nboots failed: 0/0; overall: FAIL\n",
        );
        assert!(h.samples.is_empty());
        assert!(h.runs.is_empty());
        assert_eq!(h.runtests.unknown, 0);
    }

    #[test]
    fn merge_keeps_the_longer_plan() {
        let mut a = parse_runtests(RUNTESTS);
        let b = parse_runtests(
            "runtests: arch=aarch64 accel=tcg shards=1\n=== /bin/one: RC=0 [ok, 9.0s] fails=0\n",
        );
        a.merge(b);
        assert_eq!(a.plans[&Arch::Aarch64].len(), 4);
        assert_eq!(a.samples.len(), 5);
        assert_eq!(a.samples[4].class, "desktop");
        assert_eq!(a.runtests.files, 2);
    }

    #[test]
    fn month_start_is_the_first_day() {
        // 2001-09-09T01:46:40Z -> 2001-09-01T00:00:00Z
        assert_eq!(month_start(1_000_000_000), 999_302_400);
        assert_eq!(month_start(999_302_400), 999_302_400);
        assert_eq!(month_start(0), 0);
    }
}
