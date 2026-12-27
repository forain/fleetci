//! Jobs, the merge queue, artifacts and flakes (design 19.1).
//!
//! `fleet result` and `fleet wait` exit with the verdict: 0 PASS, 1 FAIL,
//! 3 for an infra error and for anything that is not a verdict yet.

use crate::client::{CliError, Client};
use crate::cmd::{duration_arg, io_err, put_json, server_now};
use crate::exit;
use crate::render::{self, age, kebab, table, utc};
use clap::Subcommand;
use fleet_proto::{
    ArtifactManifest, ArtifactRecord, ArtifactView, EntryState, Event, EvidenceInfo, FlakeDay,
    FlakeView, FlowReport, Job, JobDetail, JobResult, JobState, LedgerRow, LegView, LogChunk,
    LogInfo, MachineFlakes, MainTestView, PerfReport, PushCheckReport, PushDone, QueueStatus,
    StageState, TrainStage, Ts, Verdict, WaitResult,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::time::Duration;

#[derive(Debug, Subcommand)]
pub enum WorkCmd {
    /// Build and test a commit on the fleet.
    Run {
        /// The full commit sha.
        sha: String,
        /// Suite to run; repeat for several.
        #[arg(long = "suite", value_name = "K")]
        suites: Vec<String>,
        /// Run every suite. The merge queue does that for each lane anyway.
        #[arg(long, conflicts_with_all = ["suites", "checks", "board"])]
        full: bool,
        /// Run every test again. Without it those that passed for the same
        /// images and the same test files are taken over from the job that ran them.
        #[arg(long)]
        fresh: bool,
        /// The lane this run is for. Default: the lane branch the commit is
        /// on. A lane has a limited number of runs at once.
        #[arg(long, value_name = "NAME")]
        lane: Option<String>,
        /// both, x86_64 or aarch64.
        #[arg(long, default_value = "both")]
        arch: String,
        /// Kernel config fragment, e.g. kvm.
        #[arg(long)]
        kcfg: Option<String>,
        /// Build a board image instead of testing, e.g. rpi5.
        #[arg(long)]
        board: Option<String>,
        /// Only run this compile check, e.g. rpi5; repeat for several.
        #[arg(
            long = "check",
            value_name = "NAME",
            conflicts_with_all = ["suites", "arch", "kcfg", "board", "cmdline"]
        )]
        checks: Vec<String>,
        /// Extra kernel command line for the guests.
        #[arg(long)]
        cmdline: Option<String>,
        /// Test on this machine only; needs an --arch it tests.
        #[arg(long, value_name = "NAME")]
        machine: Option<String>,
        /// Card key this run belongs to.
        #[arg(long = "card", value_name = "KEY")]
        card: Option<String>,
        /// Keep work directories and logs past the usual retention.
        #[arg(long)]
        keep: bool,
        /// Keep the full output of every test, also of those that pass:
        /// `fleet evidence <job> --out DIR`. Runs everything, as --fresh does.
        #[arg(long)]
        keep_output: bool,
        #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
        priority: i32,
    },
    /// List jobs, newest first.
    Jobs {
        /// running: a task of it runs. queued: none does and it has not
        /// ended. open: both of these. Or finished, or cancelled.
        #[arg(long)]
        state: Option<String>,
        /// lane-run, queue-batch, build, ...
        #[arg(long)]
        kind: Option<String>,
        /// A sha or its prefix.
        #[arg(long)]
        sha: Option<String>,
        #[arg(long)]
        lane: Option<String>,
        #[arg(long)]
        card: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Show one job: owner, age, legs and tasks.
    Job { id: String },
    /// The verdict and the ledger of a job. Exit: 0 PASS, 1 FAIL, 3 otherwise.
    Result {
        id: String,
        /// Only the commands that failed for good.
        #[arg(long)]
        bad_only: bool,
    },
    /// Task logs of a job (scrubbed).
    Logs {
        id: String,
        /// One task, e.g. j-000012.t3. Without it: every log of the job.
        #[arg(long, value_name = "T")]
        task: Option<String>,
        /// Keep printing until the task ends.
        #[arg(long)]
        follow: bool,
        /// Only lines matching this regex.
        #[arg(long, value_name = "RE")]
        grep: Option<String>,
        /// Everything as it was written, compiler warnings and cargo's
        /// progress lines too. --grep always searches all of it.
        #[arg(long)]
        raw: bool,
    },
    /// Cancel a job.
    Cancel {
        id: String,
        /// Needed for a job someone else asked for. It is logged.
        #[arg(long)]
        force: bool,
        #[arg(long)]
        reason: Option<String>,
    },
    /// Run a job again as a new job.
    Retry {
        id: String,
        /// Only the commands that failed for good.
        #[arg(long)]
        only_bad: bool,
    },
    /// Run a job's bad commands on main or another commit.
    Compare {
        id: String,
        /// main or a full sha.
        #[arg(long)]
        against: String,
    },
    /// Wait for a job to end. Exit: 0 PASS, 1 FAIL, 3 otherwise.
    Wait {
        id: String,
        /// Give up after this long (exit 3), for example 90s, 15m, 4h.
        /// Without it the job's end is waited for, however long it is queued.
        #[arg(long, value_name = "DURATION")]
        timeout: Option<String>,
    },
    /// The merge queue. Without a subcommand: list it.
    Queue {
        #[command(subcommand)]
        cmd: Option<QueueCmd>,
    },
    /// The server's artifact store.
    Artifacts {
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        arch: Option<String>,
    },
    /// Compare what hosts built for one key. Exit: 0 same, 1 different.
    ManifestCompare {
        key: String,
        /// The host to check against all others; repeat to compare a set.
        #[arg(long = "host", value_name = "H", required = true)]
        hosts: Vec<String>,
    },
    /// Is a commit slower than its base? Builds both the same way, boots them
    /// in turn on one machine that does nothing else, and compares the
    /// numbers a guest command prints. Prints the job id; `fleet wait` and
    /// `fleet result` then exit with 0 (pass), 1 (slower) or 3 (no answer).
    Perf {
        /// Full sha of the base.
        #[arg(value_name = "BASE")]
        base: String,
        /// Full sha of the commit.
        #[arg(value_name = "COMMIT")]
        sha: String,
        /// x86_64 or aarch64.
        #[arg(long)]
        arch: String,
        /// Boots of each; before them the base is compared with itself.
        #[arg(long, default_value_t = 15)]
        pairs: u32,
        #[arg(long, value_name = "NAME")]
        machine: Option<String>,
        /// Seconds the command may take.
        #[arg(long, value_name = "S")]
        timeout: Option<u64>,
        /// Lines of the output that count, if not those of the usual tools
        /// (`BENCH name=1.5`, `hotbench:`, `wrbench:`, `kallocab:`,
        /// `forkbomb:`).
        #[arg(long, value_name = "RE")]
        lines: Option<String>,
        /// Extra kernel command line for the boots of the base.
        #[arg(long, value_name = "ARGS")]
        base_cmdline: Option<String>,
        /// Extra kernel command line for the boots of the commit. BASE and
        /// COMMIT may be the same sha when the two command lines differ: an
        /// option is measured.
        #[arg(long, value_name = "ARGS", visible_alias = "cmdline")]
        commit_cmdline: Option<String>,
        /// The lane the test is for; found by its branch otherwise.
        #[arg(long)]
        lane: Option<String>,
        #[arg(long = "card", value_name = "KEY")]
        card: Option<String>,
        /// The guest command.
        #[arg(last = true, required = true, value_name = "COMMAND")]
        command: Vec<String>,
    },
    /// What is left of failed commands: serial log, state of the guest, output
    /// of the test. Lists it; with --out, fetches and unpacks it.
    Evidence {
        /// A task (j-000123.t4), or a job for all of its tasks.
        #[arg(value_name = "TASK")]
        id: String,
        /// Puts each command's files into DIR/<task>/<name>/.
        #[arg(long, value_name = "DIR")]
        out: Option<std::path::PathBuf>,
    },
    /// Does work come out steadily: merges, waiting time, what the machines
    /// were used for, what waits longest. Exit: 1 while the queue stands.
    Flow {
        #[arg(long, default_value_t = 24)]
        hours: u32,
    },
    /// Every test of main and how long ago it passed there, the oldest first.
    Tests {
        /// Only those without a pass for so many days.
        #[arg(long, default_value_t = 0, value_name = "DAYS")]
        older: u32,
    },
    /// Commands that failed and then passed on a re-run, and how every
    /// command that failed in the last 7 days did on each machine and day.
    Flakes {
        /// Only the chronic ones (6 or more in 7 days).
        #[arg(long)]
        chronic: bool,
        /// Only the table per machine.
        #[arg(long, conflicts_with = "chronic")]
        machines: bool,
        /// Only the rate per day and its causes, for so many days.
        #[arg(long, value_name = "N", conflicts_with_all = ["chronic", "machines"],
              value_parser = clap::value_parser!(u32).range(1..=90))]
        days: Option<u32>,
    },
}

#[derive(Debug, Subcommand)]
pub enum QueueCmd {
    /// Show the queue (the default).
    List,
    /// Queue a lane at a commit.
    Add {
        lane: String,
        sha: String,
        /// The merge commit message.
        desc: String,
        #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
        priority: i32,
        #[arg(long = "card", value_name = "KEY")]
        card: Option<String>,
        /// Show the whole queue afterwards.
        #[arg(long)]
        list: bool,
    },
    /// Take a lane out of the queue.
    Rm {
        lane: String,
        /// Show the whole queue afterwards.
        #[arg(long)]
        list: bool,
    },
    Pause {
        #[arg(long)]
        reason: Option<String>,
        /// Show the whole queue afterwards.
        #[arg(long)]
        list: bool,
    },
    Resume {
        /// Show the whole queue afterwards.
        #[arg(long)]
        list: bool,
    },
    /// Fix the batch size, or `auto` for the adaptive one.
    BatchSize {
        k: String,
        /// Show the whole queue afterwards.
        #[arg(long)]
        list: bool,
    },
    /// What the queue did.
    History {
        #[arg(long, default_value = "1d", value_name = "DURATION")]
        since: String,
        #[arg(long, default_value_t = 200)]
        limit: u32,
    },
    /// Run the push gate on a commit. Exit: 0 clean, 1 findings.
    PushCheck { sha: String },
    /// Record that the commit was pushed (after a clean push-check).
    PushDone { sha: String },
}

/// Ids and names that go into a URL path.
fn seg(what: &str, v: &str) -> Result<String, CliError> {
    let ok = !v.is_empty()
        && !v.contains("..")
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if ok {
        Ok(v.to_string())
    } else {
        Err(CliError::usage(format!(
            "{what} {v:?}: use letters, digits, '-', '_' and '.' only"
        )))
    }
}

fn verdict_exit(v: Option<Verdict>) -> i32 {
    match v {
        Some(Verdict::Pass) => exit::OK,
        Some(Verdict::Fail) => exit::FAIL,
        _ => exit::INFRA,
    }
}

fn verdict_text(job: &Job) -> String {
    match (job.verdict, job.state) {
        (Some(v), _) => kebab(&v).to_uppercase(),
        (None, s) => kebab(&s),
    }
}

fn short(sha: &str) -> &str {
    sha.get(..10).unwrap_or(sha)
}

fn w(out: &mut dyn Write, text: impl AsRef<str>) -> Result<(), CliError> {
    out.write_all(text.as_ref().as_bytes()).map_err(io_err)
}

pub fn jobs_table(jobs: &[Job], now: Ts) -> String {
    let rows: Vec<Vec<String>> = jobs
        .iter()
        .map(|j| {
            vec![
                j.id.to_string(),
                kebab(&j.spec.kind),
                short(j.spec.sha.as_str()).to_string(),
                verdict_text(j),
                j.requested_by.clone(),
                age(now - j.created),
                j.note
                    .clone()
                    .unwrap_or_default()
                    .chars()
                    .take(60)
                    .collect(),
            ]
        })
        .collect();
    table(
        &["JOB", "KIND", "SHA", "RESULT", "OWNER", "AGE", "NOTE"],
        &rows,
    )
}

fn legs_table(legs: &[LegView]) -> String {
    let rows: Vec<Vec<String>> = legs
        .iter()
        .map(|l| {
            vec![
                l.leg.clone(),
                match l.verdict {
                    Some(v) => kebab(&v).to_uppercase(),
                    None => l.state.clone(),
                },
                l.key
                    .as_ref()
                    .map(|k| short(k.as_str()).to_string())
                    .unwrap_or_else(|| "-".into()),
                if l.build_only {
                    "build only".to_string()
                } else if l.leg.ends_with("-check") {
                    "compile check".to_string()
                } else {
                    l.ledger.text()
                },
                l.note.clone().unwrap_or_default(),
            ]
        })
        .collect();
    let mut s = table(&["LEG", "RESULT", "KEY", "LEDGER", "NOTE"], &rows);
    if legs.iter().any(|l| !l.taken_over.is_empty()) {
        s += "\ntaken over, not run in this job (--fresh runs everything):\n";
    }
    for l in legs {
        for t in &l.taken_over {
            let (n, names) = (t.commands.len(), t.commands.join(", "));
            s += &format!("  {}: {n} from {}: {names}\n", l.leg, t.from);
        }
    }
    s
}

pub fn job_detail(d: &JobDetail) -> String {
    let j = &d.job;
    let mut s = format!(
        "job {}  {}  {}  {}\nowner: {}   age: {}   created: {} UTC\n",
        j.id,
        kebab(&j.spec.kind),
        j.spec.sha,
        match &d.waits {
            Some(why) => format!("{}: {why}", verdict_text(j)),
            None => verdict_text(j),
        },
        j.requested_by,
        age(d.age_s),
        utc(j.created),
    );
    match (d.remaining_s, d.late) {
        (Some(r), false) => s += &format!("left: ~{}\n", age(r)),
        (Some(r), true) => s += &format!("left: ~{} (slower than expected)\n", age(r)),
        (None, true) => s += "left: unknown, taking longer than expected\n",
        (None, false) => {}
    }
    if !d.lanes.is_empty() {
        s += &format!("lanes: {}\n", d.lanes.join(" "));
    }
    if let Some(o) = &d.retry_of {
        s += &format!("retry of: {o}\n");
    }
    if let Some(o) = &d.compare_of {
        s += &format!("compares: {o}\n");
    }
    if !d.only_commands.is_empty() {
        s += &format!("only: {}\n", d.only_commands.join(", "));
    }
    if let Some(n) = &j.note {
        s += &format!("note: {n}\n");
    }
    s += "\n";
    s += &legs_table(&d.legs);
    s += "\n";
    let rows: Vec<Vec<String>> = d
        .tasks
        .iter()
        .map(|t| {
            vec![
                t.spec.id.to_string(),
                kebab(&t.spec.kind),
                t.spec.requirements.arch.as_str().to_string(),
                kebab(&t.state),
                t.machine
                    .as_ref()
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| "-".into()),
                match t.state {
                    fleet_proto::TaskState::Running if !t.spec.commands.is_empty() => {
                        format!("{}/{}", t.commands_done, t.spec.commands.len())
                    }
                    _ => t.spec.commands.len().to_string(),
                },
                match (&t.result, t.started) {
                    (Some(r), _) => age(r.finished - r.started),
                    (None, Some(s)) if t.state == fleet_proto::TaskState::Running => {
                        age(d.job.created + d.age_s - s)
                    }
                    _ => "-".into(),
                },
                match (t.state, t.remaining_s, t.estimate_s) {
                    (fleet_proto::TaskState::Running, Some(s), _) => format!("~{}", age(s)),
                    (fleet_proto::TaskState::Running, None, Some(_)) => "late".into(),
                    (fleet_proto::TaskState::Running, None, None) => "?".into(),
                    (_, _, Some(e)) => format!("(~{})", age(e)),
                    _ => "-".into(),
                },
                match &t.result {
                    Some(r) => match (&r.outcome, r.rc) {
                        (fleet_proto::TaskOutcome::Completed, Some(rc)) => match &r.how {
                            Some(how) => format!("rc={rc}  {how}"),
                            None => format!("rc={rc}"),
                        },
                        (fleet_proto::TaskOutcome::Completed, None) => "timeout".to_string(),
                        (fleet_proto::TaskOutcome::Infra { cause, .. }, _) => {
                            format!("infra: {}", kebab(cause))
                        }
                        (fleet_proto::TaskOutcome::Cancelled, _) => "cancelled".to_string(),
                    },
                    None => String::new(),
                },
            ]
        })
        .collect();
    s += &table(
        &[
            "TASK", "KIND", "ARCH", "STATE", "MACHINE", "CMDS", "ELAPSED", "LEFT", "OUTCOME",
        ],
        &rows,
    );
    let waiting: Vec<_> = d.tasks.iter().filter(|t| !t.waits.is_empty()).collect();
    if !waiting.is_empty() {
        s += "\nwaiting for:\n";
        for t in waiting {
            s += &format!("  {}\n", t.spec.id);
            for w in &t.waits {
                s += &format!("    {w}\n");
            }
        }
    }
    s
}

pub fn ledger_table(rows: &[LedgerRow]) -> String {
    let lines: Vec<Vec<String>> = rows
        .iter()
        .map(|r| {
            let tries: Vec<String> = r
                .attempts
                .iter()
                .map(|a| {
                    let host = a.host.as_ref().map(|h| h.as_str()).unwrap_or("?");
                    // Failures the harness retried away inside this run.
                    let before = format!("fail@{host} ").repeat(a.prior_failures.min(9) as usize);
                    format!("{before}{}@{host}", kebab(&a.status))
                })
                .collect();
            vec![
                r.leg.clone(),
                r.command.clone(),
                r.verdict.clone(),
                r.story(),
                tries.join(" "),
                r.attempts
                    .last()
                    .map(|a| a.task.to_string())
                    .unwrap_or_default(),
            ]
        })
        .collect();
    table(
        &["LEG", "COMMAND", "VERDICT", "WHAT", "ATTEMPTS", "LAST TASK"],
        &lines,
    )
}

/// Four digits are enough to compare two numbers.
fn digits(v: f64) -> String {
    let whole = (v.abs().log10().floor() as i32 + 1).max(0);
    format!("{v:.*}", (4 - whole).max(0) as usize)
}

pub fn perf_text(p: &PerfReport) -> String {
    let pc = |r: f64| format!("{:+.1}%", (r - 1.0) * 100.0);
    let rows: Vec<Vec<String>> = p
        .rows
        .iter()
        .map(|r| {
            vec![
                r.verdict.as_str().to_string(),
                r.metric.clone(),
                digits(r.base),
                digits(r.commit),
                pc(r.ratio),
                r.interval
                    .map_or("-".into(), |(a, b)| format!("{} to {}", pc(a), pc(b))),
                r.control.map_or("-".into(), pc),
                r.pairs.to_string(),
                r.why.clone().unwrap_or_default(),
            ]
        })
        .collect();
    let head = [
        "VERDICT",
        "METRIC",
        "BASE",
        "COMMIT",
        "CHANGE",
        "95%",
        "BASE/BASE",
        "PAIRS",
        "",
    ];
    format!(
        "{} against {} on {} (images of {}): {}{}\nlower is better, limit {}%, {} boots{}{}\n\n{}",
        short(p.commit.as_str()),
        short(p.base.as_str()),
        p.machine,
        p.built_on,
        p.command,
        p.options().map_or(String::new(), |o| format!("\n{o}")),
        p.limit * 100.0,
        p.boots.len(),
        match p.dropped {
            0 => String::new(),
            n => format!(", {n} of them did not count"),
        },
        p.placement
            .as_ref()
            .map_or(String::new(), |p| format!("\n{p}")),
        table(&head, &rows)
    )
}

pub fn result_text(r: &JobResult, bad_only: bool) -> String {
    let j = &r.job;
    let mut s = format!(
        "job {}  {}  {}\n",
        j.id,
        short(j.spec.sha.as_str()),
        verdict_text(j)
    );
    if j.spec.perf.is_none() {
        s += &format!("{}\n", r.ledger.text());
    }
    if let Some(n) = &j.note {
        s += &format!("note: {n}\n");
    }
    let on_main: Vec<String> = r
        .legs
        .iter()
        .flat_map(|l| l.on_base.iter().map(move |f| (l, f)))
        .map(|(l, f)| {
            let end = if f.tolerated { "; did not stop it" } else { "" };
            format!("  {}: {}{end}\n", l.leg, f.text())
        })
        .collect();
    if !on_main.is_empty() {
        s += &format!("\nFAILED COMMANDS, RUN ON MAIN:\n{}", on_main.concat());
    }
    if let Some(p) = &r.perf {
        s += &format!("\n{}", perf_text(p));
        return s;
    }
    if !bad_only {
        s += "\n";
        s += &legs_table(&r.legs);
    }
    if !r.bad.is_empty() {
        s += "\nbad commands:\n";
        s += &ledger_table(&r.bad);
    } else if bad_only {
        s += "no bad commands\n";
    }
    if !bad_only {
        for (title, rows) in [
            ("flaky-ok", &r.flaky_ok),
            ("skipped, not tested", &r.skipped),
            ("not applicable, not tested", &r.not_applicable),
        ] {
            if !rows.is_empty() {
                s += &format!("\n{title}:\n{}", ledger_table(rows));
            }
        }
    }
    s
}

/// The state of a stage; while it is tested, that of its job.
fn stage_text(st: &TrainStage) -> String {
    match (st.state, st.job_state) {
        (StageState::Testing, Some(JobState::Queued)) => "queued".to_string(),
        (s, _) => kebab(&s),
    }
}

pub fn queue_text(q: &QueueStatus) -> String {
    let mut s = format!(
        "queue: {}{}  batch size {}  main {}\n",
        q.mode,
        if q.view.paused {
            format!(
                ", PAUSED ({})",
                q.pause_reason.as_deref().unwrap_or("no reason given")
            )
        } else {
            String::new()
        },
        q.view.batch_size,
        q.main
            .as_ref()
            .map(|m| short(m.as_str()).to_string())
            .unwrap_or_else(|| "?".into()),
    );
    if let Some(p) = &q.last_push {
        s += &format!("last push: {}\n", short(p.as_str()));
    }
    if let Some(t) = &q.view.train {
        s += &format!("train {} on {}:\n", t.id, short(t.base.as_str()));
        for (i, st) in t.stages.iter().enumerate() {
            s += &format!(
                "  {}. {}  [{}]{}{}{}\n",
                i + 1,
                stage_text(st),
                st.lanes.join(" "),
                st.tip
                    .as_ref()
                    .map(|t| format!("  tip {}", short(t.as_str())))
                    .unwrap_or_default(),
                st.job
                    .as_ref()
                    .map(|j| format!("  {j}"))
                    .unwrap_or_default(),
                if st.extra_legs.is_empty() {
                    String::new()
                } else {
                    format!("  + {}", st.extra_legs.join(" "))
                },
            );
            if let Some(why) = &st.why {
                s += &format!("     {why}\n");
            }
        }
    }
    if !q.view.groups.is_empty() {
        s += "left from failed batches, tested together (a waiting lane with a higher priority goes first):\n";
        for g in &q.view.groups {
            s += &format!("  [{}]  priority {}\n", g.lanes.join(" "), g.priority);
        }
    }
    let rows: Vec<Vec<String>> = q
        .view
        .entries
        .iter()
        .map(|e| {
            vec![
                e.lane.clone(),
                short(e.sha.as_str()).to_string(),
                q.view
                    .train
                    .iter()
                    .flat_map(|t| &t.stages)
                    .find(|s| e.state == EntryState::Testing && s.lanes.contains(&e.lane))
                    .map_or_else(|| kebab(&e.state), stage_text),
                e.priority.to_string(),
                e.strikes.to_string(),
                e.added_by.clone(),
                e.reason
                    .clone()
                    .unwrap_or_else(|| e.desc.clone())
                    .chars()
                    .take(70)
                    .collect(),
            ]
        })
        .collect();
    if rows.is_empty() {
        s += "the queue is empty\n";
    } else {
        s += &table(
            &[
                "LANE",
                "SHA",
                "STATE",
                "PRIO",
                "STRIKES",
                "BY",
                "DESC / REASON",
            ],
            &rows,
        );
    }
    if !q.perf.is_empty() {
        s += "speed tests (for information):\n";
    }
    for (lane, notes) in &q.perf {
        for n in notes {
            s += &format!(
                "  {lane}  {}  {}  {}  {}\n",
                n.arch.as_str(),
                n.job,
                short(n.commit.as_str()),
                n.text
            );
        }
    }
    s
}

pub fn push_report(r: &PushCheckReport) -> String {
    let mut s = format!(
        "push-check {}: {}  ({} commit{} since {})\n",
        short(r.sha.as_str()),
        if r.ok { "CLEAN" } else { "REFUSED" },
        r.commits,
        if r.commits == 1 { "" } else { "s" },
        r.base
            .as_ref()
            .map(|b| short(b.as_str()).to_string())
            .unwrap_or_else(|| "the beginning".into()),
    );
    for c in &r.checks {
        s += &format!("  {} {}\n", if c.ok { "ok  " } else { "FAIL" }, c.name);
        for d in &c.detail {
            s += &format!("       {d}\n");
        }
    }
    s
}

pub fn artifacts_table(list: &[ArtifactView], now: Ts) -> String {
    let rows: Vec<Vec<String>> = list
        .iter()
        .map(|a| {
            vec![
                a.key.to_string(),
                a.arch.as_str().to_string(),
                a.board.clone().unwrap_or_else(|| "-".into()),
                kebab(&a.kind),
                render::gb(a.size / (1024 * 1024)),
                a.files.to_string(),
                a.built_on
                    .as_ref()
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| "-".into()),
                a.gc_state.clone(),
                age(now - a.created),
            ]
        })
        .collect();
    table(
        &[
            "KEY", "ARCH", "BOARD", "KIND", "SIZE", "FILES", "BUILT ON", "GC", "AGE",
        ],
        &rows,
    )
}

/// Unpacks an archive below `to`; names that lead elsewhere are refused.
fn unpack(data: &[u8], to: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    let mut a = tar::Archive::new(zstd::Decoder::new(data)?);
    a.set_overwrite(true);
    a.unpack(to)
}

pub fn evidence_table(all: &[EvidenceInfo]) -> String {
    let rows: Vec<Vec<String>> = all
        .iter()
        .map(|e| {
            vec![
                e.task.to_string(),
                e.name.clone(),
                e.meta.status.clone(),
                e.machine.as_ref().map_or("-".into(), |m| m.to_string()),
                e.meta.files.to_string(),
                format!("{} KB", e.bytes.div_ceil(1024)),
                e.meta.command.clone(),
            ]
        })
        .collect();
    let head = ["TASK", "NAME", "HOW", "MACHINE", "FILES", "SIZE", "COMMAND"];
    table(&head, &rows)
}

pub fn flow_text(r: &FlowReport) -> String {
    let mut s = String::new();
    if let Some(t) = &r.stands {
        s += &format!("ALERT: {t}\n");
    }
    let wait = r.median_wait_s.map_or("-".to_string(), age);
    s += &format!(
        "{} commits in {} lanes merged in {} h, median time from queueing to merge {wait}\n",
        r.commits, r.merges, r.hours
    );
    let day = |ts| utc(ts).split(' ').next().unwrap_or_default().to_string();
    let days: Vec<String> = r
        .per_day
        .iter()
        .map(|d| match d.before_fleetci {
            true => format!("{} before FleetCI", day(d.day)),
            false => format!("{} {} in {}", day(d.day), d.commits, d.merges),
        })
        .collect();
    s += &format!(
        "per day (commits in lanes): {}\n\nmachine time (hours of tasks, side by side ones add up):\n",
        days.join(", ")
    );
    for t in &r.time {
        s += &format!(
            "  {:<30} {:>6.1} h  {:>3.0} %\n",
            t.what, t.hours, t.percent
        );
    }
    if let Some(o) = &r.oldest {
        s += &format!(
            "\nwaits longest: {} ({}) for {}\n",
            o.task,
            o.kind,
            age(o.waiting_s)
        );
        for l in &o.why {
            s += &format!("  {l}\n");
        }
    }
    let rows: Vec<Vec<String>> = r
        .lanes
        .iter()
        .map(|l| vec![l.lane.clone(), l.running.to_string(), l.queued.to_string()])
        .collect();
    s + "\n" + &table(&["LANE", "RUNNING", "QUEUED"], &rows)
}

pub fn main_tests_table(list: &[MainTestView], now: Ts) -> String {
    if list.is_empty() {
        return "none (the scheduled run of main's tests may be off)\n".to_string();
    }
    let age = |t: Option<Ts>| match t.map(|t| now - t) {
        None => "never".to_string(),
        Some(s) if s >= 86_400 => format!("{}d", s / 86_400),
        Some(s) => format!("{}h", s / 3600),
    };
    let mut out = String::from("PASSED  RAN     ARCH     SUITE             RESULT   TEST\n");
    for t in list {
        let result = if t.applies { t.result.as_str() } else { "-" };
        out += &format!(
            "{:<7} {:<7} {:<8} {:<17} {:<8} {}{}\n",
            age(t.last_pass),
            age(t.last_run),
            t.arch.as_str(),
            t.suite,
            result,
            t.command,
            t.note
                .as_ref()
                .map_or(String::new(), |n| format!("  ({n})"))
        );
    }
    out
}

pub fn machine_flakes_table(list: &[MachineFlakes]) -> String {
    let mut rows: Vec<Vec<String>> = Vec::new();
    for f in list {
        for (i, h) in f.hosts.iter().enumerate() {
            let first = |s: String| if i == 0 { s } else { String::new() };
            rows.push(vec![
                first(f.command.clone()),
                first(f.arch.as_str().to_string()),
                h.machine.to_string(),
                h.tries.to_string(),
                h.failures.to_string(),
                first(f.pattern()),
            ]);
        }
    }
    table(
        &["COMMAND", "ARCH", "MACHINE", "TRIES", "FAILED", ""],
        &rows,
    )
}

/// `2.6`, or `-` without tries.
fn per_1000(flaky: u32, tries: u32) -> String {
    if tries == 0 {
        return "-".into();
    }
    format!("{:.1}", f64::from(flaky) * 1000.0 / f64::from(tries))
}

/// One row per day with the causes, then the rate of every machine.
pub fn flake_days_table(list: &[FlakeDay]) -> String {
    let machines: BTreeSet<&str> = list.iter().map(|d| d.machine.as_str()).collect();
    let mut days: BTreeMap<Ts, Vec<&FlakeDay>> = BTreeMap::new();
    for d in list {
        days.entry(d.day).or_default().push(d);
    }
    let row = |name: String, of: &[&FlakeDay]| {
        let sum = |f: fn(&FlakeDay) -> u32| of.iter().map(|d| f(d)).sum::<u32>();
        let (tries, flaky) = (sum(|d| d.tries), sum(|d| d.flaky));
        let causes = [
            sum(|d| d.host_stall),
            sum(|d| d.qemu_died),
            sum(|d| d.time_limit),
        ];
        let other = flaky.saturating_sub(causes.iter().sum());
        let mut row = vec![
            name,
            tries.to_string(),
            flaky.to_string(),
            per_1000(flaky, tries),
        ];
        row.extend(causes.iter().map(u32::to_string));
        row.push(other.to_string());
        for m in &machines {
            let on = of.iter().filter(|d| d.machine.as_str() == *m);
            let (f, t) = on.fold((0, 0), |(f, t), d| (f + d.flaky, t + d.tries));
            row.push(per_1000(f, t));
        }
        row
    };
    let mut rows: Vec<Vec<String>> = days
        .iter()
        .map(|(day, of)| row(utc(*day).chars().take(10).collect(), of))
        .collect();
    rows.push(row("all".into(), &list.iter().collect::<Vec<_>>()));
    let mut head = vec![
        "DAY",
        "TRIES",
        "FLAKY",
        "PER 1000",
        "HOST STALL",
        "QEMU DIED",
        "TIME LIMIT",
        "OTHER",
    ];
    head.extend(&machines);
    table(&head, &rows)
}

pub fn flakes_table(list: &[FlakeView], now: Ts) -> String {
    let rows: Vec<Vec<String>> = list
        .iter()
        .map(|f| {
            vec![
                f.command.clone(),
                f.arch.as_str().to_string(),
                f.count_7d.to_string(),
                f.total.to_string(),
                if f.chronic {
                    "CHRONIC".into()
                } else {
                    String::new()
                },
                age(now - f.last),
                match (f.last_tries, f.last_failures) {
                    (0, _) => "-".into(),
                    (t, n) => format!("failed {n} of {t}"),
                },
                f.hosts
                    .iter()
                    .map(|h| h.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
                f.last_job
                    .as_ref()
                    .map(|j| j.to_string())
                    .unwrap_or_default(),
            ]
        })
        .collect();
    table(
        &[
            "COMMAND", "ARCH", "7D", "TOTAL", "", "LAST", "TRIES", "HOSTS", "LAST JOB",
        ],
        &rows,
    )
}

fn files_of(r: &ArtifactRecord) -> BTreeMap<&str, (u64, &str)> {
    r.files
        .iter()
        .map(|f| (f.path.as_str(), (f.size, f.sha256.as_str())))
        .collect()
}

/// The differences between what `hosts` (or, for one host, that host and
/// everyone else) reported for a key. `Err` names a host without a record.
pub fn manifest_diff(m: &ArtifactManifest, hosts: &[String]) -> Result<Vec<String>, String> {
    let mut named: Vec<(String, &ArtifactRecord)> = Vec::new();
    for h in hosts {
        let recs: Vec<_> = m.hosts.iter().filter(|x| x.machine.as_str() == h).collect();
        if recs.is_empty() {
            return Err(format!("{h} reported nothing for key {}", m.key));
        }
        named.extend(recs.into_iter().map(|x| (h.clone(), &x.record)));
    }
    // One host: it against everyone else. Several: each pair of them.
    let mut pairs: Vec<(&(String, &ArtifactRecord), (String, &ArtifactRecord))> = Vec::new();
    if hosts.len() == 1 {
        for subject in &named {
            for x in m.hosts.iter().filter(|x| x.machine.as_str() != hosts[0]) {
                pairs.push((subject, (x.machine.to_string(), &x.record)));
            }
            for r in &m.store {
                pairs.push((subject, ("store".to_string(), r)));
            }
        }
    } else {
        for (i, a) in named.iter().enumerate() {
            for b in named.iter().skip(i + 1) {
                pairs.push((a, b.clone()));
            }
        }
    }
    let mut diffs = Vec::new();
    {
        for ((an, a), (bn, b)) in &pairs {
            if a.arch != b.arch || a.board != b.board || an == bn {
                continue;
            }
            let (fa, fb) = (files_of(a), files_of(b));
            for (path, (size, sha)) in &fa {
                match fb.get(path) {
                    None => diffs.push(format!("{path}: on {an}, not on {bn}")),
                    Some((s2, h2)) if s2 != size || h2 != sha => diffs.push(format!(
                        "{path}: {an} {size} bytes {}, {bn} {s2} bytes {}",
                        short(sha),
                        short(h2)
                    )),
                    _ => {}
                }
            }
            for path in fb.keys().filter(|p| !fa.contains_key(*p)) {
                diffs.push(format!("{path}: on {bn}, not on {an}"));
            }
        }
    }
    diffs.sort();
    diffs.dedup();
    Ok(diffs)
}

/// Prints text line by line through an optional filter; keeps an
/// unfinished last line for the next piece.
struct LineOut {
    re: Option<regex::Regex>,
    pending: String,
    /// Without `--raw` and `--grep`: leaves out warnings.
    quiet: Option<fleet_proto::quiet::Quiet>,
}

impl LineOut {
    fn new(grep: Option<&str>, raw: bool) -> Result<Self, CliError> {
        let re = match grep {
            Some(g) => {
                Some(regex::Regex::new(g).map_err(|e| CliError::usage(format!("--grep: {e}")))?)
            }
            None => None,
        };
        Ok(Self {
            quiet: (!raw && re.is_none()).then(Default::default),
            re,
            pending: String::new(),
        })
    }

    fn push(&mut self, out: &mut dyn Write, text: &str) -> Result<(), CliError> {
        self.pending.push_str(text);
        while let Some(i) = self.pending.find('\n') {
            let line: String = self.pending.drain(..=i).collect();
            if let Some(q) = &mut self.quiet {
                let mut text = String::new();
                q.line(&line, &mut |l| text += l);
                w(out, &text)?;
                continue;
            }
            if self
                .re
                .as_ref()
                .is_none_or(|r| r.is_match(line.trim_end_matches('\n')))
            {
                w(out, &line)?;
            }
        }
        Ok(())
    }

    fn finish(&mut self, out: &mut dyn Write) -> Result<(), CliError> {
        if !self.pending.is_empty() {
            let line = std::mem::take(&mut self.pending);
            if self.quiet.is_some() {
                self.push(out, &format!("{line}\n"))?;
            } else if self.re.as_ref().is_none_or(|r| r.is_match(&line)) {
                w(out, format!("{line}\n"))?;
            }
        }
        if let Some(q) = &mut self.quiet {
            let mut text = String::new();
            let end = q.end(&mut |l| text += l);
            w(out, &text)?;
            if let Some(end) = end {
                w(out, format!("{end}\n"))?;
            }
        }
        out.flush().map_err(io_err)
    }
}

pub async fn run(
    json_out: bool,
    cmd: &WorkCmd,
    client: &Client,
    out: &mut dyn Write,
) -> Result<i32, CliError> {
    match cmd {
        WorkCmd::Run {
            sha,
            suites,
            full,
            fresh,
            lane,
            arch,
            kcfg,
            board,
            checks,
            cmdline,
            machine,
            card,
            keep,
            keep_output,
            priority,
        } => {
            let arches: Vec<&str> = match arch.as_str() {
                "both" | "all" => vec![],
                "x86_64" | "x86" | "amd64" => vec!["x86_64"],
                "aarch64" | "arm64" | "a64" => vec!["aarch64"],
                other => {
                    return Err(CliError::usage(format!(
                        "--arch {other:?}: want both, x86_64 or aarch64"
                    )))
                }
            };
            let kind = match (board, checks.is_empty()) {
                (_, false) => "cargo-check",
                (Some(_), _) => "build",
                _ => "lane-run",
            };
            let body = json!({
                "kind": kind, "checks": checks,
                "ref": sha, "suites": suites, "arches": arches, "kcfg": kcfg, "board": board,
                "cmdline": cmdline, "machine": machine, "priority": priority, "card_key": card, "keep": keep,
            });
            let mut body = body;
            if *full {
                body["full"] = json!(true);
            }
            if *fresh {
                body["fresh"] = json!(true);
            }
            if *keep_output {
                body["keep_output"] = json!(true);
            }
            if let Some(l) = lane {
                body["lane"] = json!(l);
            }
            let job: Job = client.post("/jobs", &body).await?;
            if json_out {
                put_json(out, &job)?;
            } else {
                w(out, format!("{}\n", job.id))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::Jobs {
            state,
            kind,
            sha,
            lane,
            card,
            limit,
        } => {
            let mut q = vec![("limit", limit.to_string())];
            for (k, v) in [
                ("state", state),
                ("kind", kind),
                ("sha", sha),
                ("lane", lane),
                ("card", card),
            ] {
                if let Some(v) = v.as_ref().filter(|v| !v.is_empty()) {
                    q.push((k, v.clone()));
                }
            }
            let jobs: Vec<Job> = client.get("/jobs", &q).await?;
            if json_out {
                put_json(out, &jobs)?;
            } else {
                let now = server_now(client).await;
                w(out, jobs_table(&jobs, now))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::Job { id } => {
            let d: JobDetail = client
                .get(&format!("/jobs/{}", seg("job id", id)?), &[])
                .await?;
            if json_out {
                put_json(out, &d)?;
            } else {
                w(out, job_detail(&d))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::Result { id, bad_only } => {
            let r: JobResult = client
                .get(&format!("/jobs/{}/result", seg("job id", id)?), &[])
                .await?;
            if json_out {
                if *bad_only {
                    put_json(
                        out,
                        &json!({"job": r.job, "verdict": r.verdict, "bad": r.bad}),
                    )?;
                } else {
                    put_json(out, &r)?;
                }
            } else {
                w(out, result_text(&r, *bad_only))?;
            }
            Ok(verdict_exit(r.verdict))
        }
        WorkCmd::Logs {
            id,
            task,
            follow,
            grep,
            raw,
        } => {
            let id = seg("job id", id)?;
            let mut lines = LineOut::new(grep.as_deref(), *raw)?;
            let logs: Vec<LogInfo> = client.get(&format!("/jobs/{id}/logs"), &[]).await?;
            let task = match (task, follow) {
                (Some(t), _) => Some(seg("task id", t)?),
                (None, true) => {
                    // Follow the one log that is still growing.
                    let open: Vec<&LogInfo> = logs.iter().filter(|l| !l.closed).collect();
                    match open.as_slice() {
                        [one] => Some(one.task.to_string()),
                        _ => {
                            let names: Vec<String> = logs
                                .iter()
                                .map(|l| {
                                    format!(
                                        "{}{}",
                                        l.task,
                                        if l.closed { "" } else { " (running)" }
                                    )
                                })
                                .collect();
                            return Err(CliError::usage(format!(
                                "--follow needs --task; the job's logs: {}",
                                if names.is_empty() {
                                    "none yet".to_string()
                                } else {
                                    names.join(", ")
                                }
                            )));
                        }
                    }
                }
                (None, false) => None,
            };
            if json_out && task.is_none() {
                put_json(out, &logs)?;
                return Ok(exit::OK);
            }
            match task {
                Some(t) if *follow => {
                    let mut err = None;
                    // Where to go on when the server restarts meanwhile.
                    let (mut next, mut ended) = (0u64, false);
                    loop {
                        let query = [("follow", "1".to_string()), ("offset", next.to_string())];
                        let mut on = |data: &str| -> Result<bool, CliError> {
                            let chunk: LogChunk = match serde_json::from_str(data) {
                                Ok(c) => c,
                                Err(e) => {
                                    err = Some(CliError::infra(format!(
                                        "unexpected log message: {e}"
                                    )));
                                    return Ok(false);
                                }
                            };
                            lines.push(out, &chunk.data)?;
                            out.flush().map_err(io_err)?;
                            next = chunk.offset + chunk.data.len() as u64;
                            ended = chunk.end;
                            Ok(!chunk.end)
                        };
                        match client
                            .get_events(&format!("/jobs/{id}/logs/{t}"), &query, &mut on)
                            .await
                        {
                            Err(e) if e.code != crate::client::STREAM_BROKE => return Err(e),
                            _ if ended || err.is_some() => break,
                            // Ended without the last message: a restart.
                            _ => tokio::time::sleep(Duration::from_millis(500)).await,
                        }
                    }
                    if let Some(e) = err {
                        return Err(e);
                    }
                    lines.finish(out)?;
                }
                Some(t) => {
                    let text = client
                        .get_text(&format!("/jobs/{id}/logs/{t}"), &[])
                        .await?;
                    lines.push(out, &text)?;
                    lines.finish(out)?;
                }
                None => {
                    for l in &logs {
                        w(
                            out,
                            format!(
                                "== {} {} on {} ({} bytes{}) ==\n",
                                l.task,
                                kebab(&l.kind),
                                l.machine.as_ref().map(|m| m.as_str()).unwrap_or("?"),
                                l.bytes,
                                if l.closed { "" } else { ", running" }
                            ),
                        )?;
                        let text = client
                            .get_text(&format!("/jobs/{id}/logs/{}", l.task), &[])
                            .await?;
                        lines.push(out, &text)?;
                        lines.finish(out)?;
                    }
                }
            }
            Ok(exit::OK)
        }
        WorkCmd::Cancel { id, force, reason } => {
            let body = json!({"force": force, "reason": reason});
            let job: Job = client
                .post(&format!("/jobs/{}/cancel", seg("job id", id)?), &body)
                .await?;
            job_line(json_out, out, &job, "cancelled")
        }
        WorkCmd::Retry { id, only_bad } => {
            let job: Job = client
                .post(
                    &format!("/jobs/{}/retry", seg("job id", id)?),
                    &json!({"only_bad": only_bad}),
                )
                .await?;
            job_line(json_out, out, &job, &format!("retries {id}"))
        }
        WorkCmd::Compare { id, against } => {
            let job: Job = client
                .post(
                    &format!("/jobs/{}/compare", seg("job id", id)?),
                    &json!({"against": against}),
                )
                .await?;
            job_line(
                json_out,
                out,
                &job,
                &format!(
                    "runs the bad commands of {id} at {}",
                    short(job.spec.sha.as_str())
                ),
            )
        }
        WorkCmd::Wait { id, timeout } => {
            let id = seg("job id", id)?;
            let parse = |t: &String| {
                let bad = || format!("--timeout {t:?}: want a duration like 90s, 15m, 4h");
                let s = render::parse_duration(t).ok_or_else(|| CliError::usage(bad()))?;
                Ok::<_, CliError>(Duration::from_secs(s as u64))
            };
            let total = timeout.as_ref().map(parse).transpose()?;
            let deadline = total.and_then(|t| std::time::Instant::now().checked_add(t));
            let res: WaitResult = loop {
                let left = deadline.map_or(u64::MAX, |d| {
                    d.saturating_duration_since(std::time::Instant::now())
                        .as_secs()
                });
                let slice = left.min(50);
                let r: WaitResult = client
                    .get_slow(
                        &format!("/jobs/{id}/wait"),
                        &[("timeout", slice.to_string())],
                        Duration::from_secs(slice + 30),
                    )
                    .await?;
                if !r.timed_out || left <= slice {
                    break r;
                }
            };
            if json_out {
                put_json(out, &res)?;
            } else if res.timed_out {
                w(
                    out,
                    format!(
                        "{} still {} after {}\n",
                        res.job.id,
                        kebab(&res.job.state),
                        timeout.as_deref().unwrap_or("-")
                    ),
                )?;
            } else {
                w(
                    out,
                    format!(
                        "{} {}{}{}\n",
                        res.job.id,
                        verdict_text(&res.job),
                        res.ledger
                            .as_ref()
                            .map(|l| format!(" ({})", l.text()))
                            .unwrap_or_default(),
                        res.job
                            .note
                            .as_ref()
                            .map(|n| format!(": {n}"))
                            .unwrap_or_default()
                    ),
                )?;
            }
            Ok(if res.timed_out {
                exit::INFRA
            } else {
                verdict_exit(res.job.verdict)
            })
        }
        WorkCmd::Queue { cmd } => {
            queue(
                json_out,
                cmd.as_ref().unwrap_or(&QueueCmd::List),
                client,
                out,
            )
            .await
        }
        WorkCmd::Artifacts { key, arch } => {
            let mut q = Vec::new();
            if let Some(k) = key.as_ref().filter(|k| !k.is_empty()) {
                q.push(("key", k.clone()));
            }
            if let Some(a) = arch.as_ref().filter(|a| !a.is_empty()) {
                q.push(("arch", a.clone()));
            }
            let list: Vec<ArtifactView> = client.get("/artifacts", &q).await?;
            if json_out {
                put_json(out, &list)?;
            } else {
                let now = server_now(client).await;
                w(out, artifacts_table(&list, now))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::ManifestCompare { key, hosts } => {
            let m: ArtifactManifest = client
                .get(&format!("/artifacts/{}/manifest", seg("key", key)?), &[])
                .await?;
            let diffs = manifest_diff(&m, hosts).map_err(|e| CliError {
                exit: exit::NOT_FOUND,
                code: "not-found".into(),
                message: e,
            })?;
            if json_out {
                put_json(
                    out,
                    &json!({"key": m.key, "hosts": hosts, "same": diffs.is_empty(), "differences": diffs}),
                )?;
            } else if diffs.is_empty() {
                w(out, format!("{}: the same on every host compared\n", m.key))?;
            } else {
                w(out, format!("{}: {} difference(s)\n", m.key, diffs.len()))?;
                for d in &diffs {
                    w(out, format!("  {d}\n"))?;
                }
            }
            Ok(if diffs.is_empty() {
                exit::OK
            } else {
                exit::FAIL
            })
        }
        WorkCmd::Perf {
            base,
            sha,
            arch,
            pairs,
            machine,
            timeout,
            lines,
            base_cmdline,
            commit_cmdline,
            lane,
            card,
            command,
        } => {
            let arch = match arch.as_str() {
                "x86_64" | "x86" | "amd64" => "x86_64",
                "aarch64" | "arm64" | "a64" => "aarch64",
                other => {
                    return Err(CliError::usage(format!(
                        "--arch {other:?}: want x86_64 or aarch64"
                    )))
                }
            };
            let mut perf = json!({"base": base, "command": command.join(" "), "pairs": pairs});
            if let Some(t) = timeout {
                perf["timeout_s"] = json!(t);
            }
            if let Some(l) = lines {
                perf["lines"] = json!(l);
            }
            if let Some(c) = base_cmdline {
                perf["base_cmdline"] = json!(c);
            }
            if let Some(c) = commit_cmdline {
                perf["commit_cmdline"] = json!(c);
            }
            let mut body = json!({"kind": "perf", "ref": sha, "arches": [arch],
                "machine": machine, "card_key": card, "perf": perf});
            if let Some(l) = lane {
                body["lane"] = json!(l);
            }
            let job: Job = client.post("/jobs", &body).await?;
            if json_out {
                put_json(out, &job)?;
            } else {
                w(out, format!("{}\n", job.id))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::Evidence { id, out: dir } => {
            let id = seg("task or job id", id)?;
            let job = id.split(".t").next().unwrap_or(&id).to_string();
            let mut all: Vec<EvidenceInfo> =
                client.get(&format!("/jobs/{job}/evidence"), &[]).await?;
            all.retain(|e| id == job || e.task.as_str() == id);
            if let Some(dir) = dir {
                for e in &all {
                    let (task, name) = (seg("task id", e.task.as_str())?, seg("name", &e.name)?);
                    let path = format!("/jobs/{job}/evidence/{task}/{name}");
                    let data = client.get_bytes(&path).await?;
                    let to = dir.join(&task).join(&name);
                    unpack(&data, &to).map_err(|x| {
                        CliError::infra(format!("unpacking to {}: {x}", to.display()))
                    })?;
                    if !json_out {
                        w(out, format!("{}  {}\n", to.display(), e.meta.command))?;
                    }
                }
            }
            if json_out {
                put_json(out, &all)?;
            } else if all.is_empty() {
                w(
                    out,
                    "none: no command failed (fleet run --keep-output keeps the others too), or it was too long ago (the oldest goes first)\n",
                )?;
            } else if dir.is_none() {
                w(out, evidence_table(&all))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::Flow { hours } => {
            let q = [("hours", hours.to_string())];
            let r: FlowReport = client.get("/flow", &q).await?;
            if json_out {
                put_json(out, &r)?;
            } else {
                w(out, flow_text(&r))?;
            }
            Ok(if r.stands.is_some() {
                exit::FAIL
            } else {
                exit::OK
            })
        }
        WorkCmd::Tests { older } => {
            let mut list: Vec<MainTestView> = client.get("/main-tests", &[]).await?;
            let now = server_now(client).await;
            let before = now - i64::from(*older) * 86_400;
            list.retain(|t| *older == 0 || t.applies && t.last_pass.is_none_or(|p| p < before));
            if json_out {
                put_json(out, &list)?;
            } else {
                w(out, main_tests_table(&list, now))?;
            }
            Ok(exit::OK)
        }
        WorkCmd::Flakes {
            chronic,
            machines,
            days,
        } => {
            let q: Vec<(&str, String)> = if *chronic {
                vec![("chronic", "1".to_string())]
            } else {
                vec![]
            };
            if !machines && days.is_none() {
                let list: Vec<FlakeView> = client.get("/flakes", &q).await?;
                if json_out {
                    put_json(out, &list)?;
                } else if list.is_empty() {
                    w(
                        out,
                        if *chronic {
                            "no chronic flakes\n"
                        } else {
                            "no flakes recorded\n"
                        },
                    )?;
                } else {
                    let now = server_now(client).await;
                    w(out, flakes_table(&list, now))?;
                }
            }
            let all = !(*chronic || json_out || days.is_some());
            if *machines || all {
                let list: Vec<MachineFlakes> = client.get("/flakes/machines", &[]).await?;
                if json_out {
                    put_json(out, &list)?;
                } else if !list.is_empty() {
                    let gap = if *machines { "" } else { "\n" };
                    w(
                        out,
                        format!(
                            "{gap}failures per machine, last 7 days:\n{}",
                            machine_flakes_table(&list)
                        ),
                    )?;
                } else if *machines {
                    w(out, "nothing failed in the last 7 days\n")?;
                }
            }
            if days.is_some() || all {
                let n = days.unwrap_or(7);
                let q = [("days", n.to_string())];
                let list: Vec<FlakeDay> = client.get("/flakes/days", &q).await?;
                if json_out {
                    put_json(out, &list)?;
                } else if list.is_empty() {
                    w(out, "no tests ran in these days\n")?;
                } else {
                    let gap = if all { "\n" } else { "" };
                    w(
                        out,
                        format!(
                            "{gap}failed tries of commands that passed on another try of their \
                             job, per day (UTC), and per 1000 tries on each machine:\n{}",
                            flake_days_table(&list)
                        ),
                    )?;
                }
            }
            Ok(exit::OK)
        }
    }
}

fn job_line(json_out: bool, out: &mut dyn Write, job: &Job, what: &str) -> Result<i32, CliError> {
    if json_out {
        put_json(out, job)?;
    } else {
        w(out, format!("{} {what}\n", job.id))?;
    }
    Ok(exit::OK)
}

async fn queue(
    json_out: bool,
    cmd: &QueueCmd,
    client: &Client,
    out: &mut dyn Write,
) -> Result<i32, CliError> {
    let show = |out: &mut dyn Write, q: &QueueStatus| -> Result<i32, CliError> {
        if json_out {
            put_json(out, q)?;
        } else {
            w(out, queue_text(q))?;
        }
        Ok(exit::OK)
    };
    // One line about what changed; the list on request.
    let done = |out: &mut dyn Write, q: &QueueStatus, list: bool, line: String| {
        if json_out || list {
            return show(out, q);
        }
        w(out, format!("{line}\n"))?;
        Ok(exit::OK)
    };
    match cmd {
        QueueCmd::List => show(out, &client.get("/queue", &[]).await?),
        QueueCmd::Add {
            lane,
            sha,
            desc,
            priority,
            card,
            list,
        } => {
            let body = json!({"lane": lane, "sha": sha, "desc": desc, "priority": priority, "card_key": card});
            let q: QueueStatus = client.post("/queue", &body).await?;
            let mut live = q.view.entries.iter();
            let e = live.find(|e| {
                e.lane == *lane && matches!(e.state, EntryState::Waiting | EntryState::Testing)
            });
            let line = match e {
                Some(e) => format!(
                    "{lane} {} is in the queue, priority {}, {}",
                    short(e.sha.as_str()),
                    e.priority,
                    kebab(&e.state)
                ),
                None => format!("{lane} is not in the queue: see fleet queue"),
            };
            done(out, &q, *list, line)
        }
        QueueCmd::Rm { lane, list } => {
            if lane.is_empty() || lane.contains("..") || lane.contains(['?', '#', '%']) {
                return Err(CliError::usage(format!("lane name {lane:?} is not usable")));
            }
            let q = client.delete(&format!("/queue/{lane}")).await?;
            done(out, &q, *list, format!("{lane} is removed from the queue"))
        }
        QueueCmd::Pause { reason, list } => {
            let body = json!({"reason": reason});
            let q: QueueStatus = client.post("/queue/pause", &body).await?;
            let why = q.pause_reason.as_deref().unwrap_or("no reason given");
            let line = format!("the queue is paused ({why})");
            done(out, &q, *list, line)
        }
        QueueCmd::Resume { list } => {
            let q = client.post("/queue/resume", &json!({})).await?;
            done(out, &q, *list, "the queue goes on".into())
        }
        QueueCmd::BatchSize { k, list } => {
            let k: Option<u32> = match k.as_str() {
                "auto" => None,
                n => Some(n.parse().ok().filter(|n| *n >= 1).ok_or_else(|| {
                    CliError::usage(format!("batch size {n:?}: want a number from 1, or auto"))
                })?),
            };
            let body = json!({"k": k});
            let q: QueueStatus = client.post("/queue/batch-size", &body).await?;
            let line = format!("batch size {}", q.view.batch_size);
            done(out, &q, *list, line)
        }
        QueueCmd::History { since, limit } => {
            let events: Vec<Event> = client
                .get(
                    "/events",
                    &[
                        ("since", duration_arg("--since", since)?),
                        ("type", "queue.".to_string()),
                        ("limit", limit.to_string()),
                    ],
                )
                .await?;
            if json_out {
                put_json(out, &events)?;
            } else {
                w(out, render::events_table(&events))?;
            }
            Ok(exit::OK)
        }
        QueueCmd::PushCheck { sha } => {
            let r: PushCheckReport = client
                .post("/queue/push-check", &json!({"sha": sha}))
                .await?;
            if json_out {
                put_json(out, &r)?;
            } else {
                w(out, push_report(&r))?;
            }
            Ok(if r.ok { exit::OK } else { exit::FAIL })
        }
        QueueCmd::PushDone { sha } => {
            let d: PushDone = client
                .post("/queue/push-done", &json!({"sha": sha}))
                .await?;
            if json_out {
                put_json(out, &d)?;
            } else {
                w(
                    out,
                    format!("recorded: {} is pushed\n", short(d.sha.as_str())),
                )?;
            }
            Ok(exit::OK)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::{Arch, ArtifactFile, ArtifactKind, BuildKey, HostArtifact};

    #[test]
    fn the_flaky_rate_is_shown_per_day_cause_and_machine() {
        let day = |day: Ts, machine: &str, tries, flaky, stall| FlakeDay {
            day: day * 86400,
            machine: machine.into(),
            tries,
            flaky,
            host_stall: stall,
            qemu_died: 0,
            time_limit: 1,
        };
        let t = flake_days_table(&[
            day(0, "a", 1000, 3, 0),
            day(0, "b", 500, 6, 4),
            day(1, "a", 1000, 1, 0),
        ]);
        let lines: Vec<Vec<&str>> = t.lines().map(|l| l.split_whitespace().collect()).collect();
        assert_eq!(
            lines[1],
            [
                "1970-01-01",
                "1500",
                "9",
                "6.0",
                "4",
                "0",
                "2",
                "3",
                "3.0",
                "12.0"
            ]
        );
        assert_eq!(
            lines[2],
            [
                "1970-01-02",
                "1000",
                "1",
                "1.0",
                "0",
                "0",
                "1",
                "0",
                "1.0",
                "-"
            ]
        );
        assert_eq!(lines[3][..4], ["all", "2500", "10", "4.0"]);
    }

    fn rec(host: &str, files: &[(&str, u64, &str)]) -> HostArtifact {
        HostArtifact {
            machine: host.into(),
            ts: 0,
            record: ArtifactRecord {
                key: BuildKey::new("0123456789abcdef"),
                arch: Arch::Aarch64,
                board: None,
                kind: ArtifactKind::ImageSet,
                built_on: host.into(),
                files: files
                    .iter()
                    .map(|(p, s, h)| ArtifactFile {
                        path: p.to_string(),
                        size: *s,
                        sha256: h.to_string(),
                        written: None,
                    })
                    .collect(),
                kernel_tag: None,
            },
        }
    }

    #[test]
    fn manifest_diff_names_what_differs() {
        let m = ArtifactManifest {
            key: BuildKey::new("0123456789abcdef"),
            inputs: vec![],
            store: vec![],
            hosts: vec![
                rec("mac", &[("disk.img", 10, "aaaa"), ("kernel", 5, "kkkk")]),
                rec(
                    "desktop",
                    &[
                        ("disk.img", 10, "bbbb"),
                        ("kernel", 5, "kkkk"),
                        ("extra", 1, "e"),
                    ],
                ),
                rec("pi1", &[("disk.img", 10, "aaaa"), ("kernel", 5, "kkkk")]),
            ],
        };
        assert!(manifest_diff(&m, &["mac".into(), "pi1".into()])
            .unwrap()
            .is_empty());
        let d = manifest_diff(&m, &["mac".into()]).unwrap();
        assert_eq!(d.len(), 2, "{d:?}");
        assert!(d[0].starts_with("disk.img: mac 10 bytes aaaa, desktop 10 bytes bbbb"));
        assert_eq!(d[1], "extra: on desktop, not on mac");
        assert!(manifest_diff(&m, &["ghost".into()]).is_err());
    }

    #[test]
    fn exit_codes_of_verdicts() {
        assert_eq!(verdict_exit(Some(Verdict::Pass)), 0);
        assert_eq!(verdict_exit(Some(Verdict::Fail)), 1);
        assert_eq!(verdict_exit(Some(Verdict::InfraError)), 3);
        assert_eq!(verdict_exit(Some(Verdict::Cancelled)), 3);
        assert_eq!(verdict_exit(None), 3);
        assert!(seg("job id", "j-000001").is_ok());
        assert!(seg("job id", "../x").is_err());
        assert!(seg("job id", "a/b").is_err());
    }

    #[test]
    fn grep_filters_whole_lines_across_pieces() {
        let mut out = Vec::new();
        let mut l = LineOut::new(Some("^ok"), false).unwrap();
        l.push(&mut out, "ok one\nfail two\no").unwrap();
        l.push(&mut out, "k three\nlast").unwrap();
        l.finish(&mut out).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "ok one\nok three\n");
        assert!(LineOut::new(Some("("), false).is_err());
        // Warnings are left out, unless asked for or searched.
        let log = "a\nwarning: unused\n --> x.rs:1:1\n  |\n\nb";
        let print = |grep, raw| {
            let (mut l, mut out) = (LineOut::new(grep, raw).unwrap(), Vec::new());
            l.push(&mut out, log).unwrap();
            l.finish(&mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        let end = "1 warning, 4 lines hidden (--raw shows them)";
        assert_eq!(print(None, false), format!("a\nb\n{end}\n"));
        assert_eq!(print(None, true), format!("{log}\n"));
        assert_eq!(print(Some("unused"), false), "warning: unused\n");
    }
}
