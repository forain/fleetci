//! The Jobs pages (design section 17): the list, one job, and a task's log.

use crate::{fmt_age, fmt_ts, kebab, Error};
use askama::Template;
use fleet_proto::{
    CommandStatus, EvidenceInfo, Job, JobDetail, JobState, LedgerRow, LedgerSummary, PerfRow,
    PerfVerdict, TaskOutcome, TaskState, TaskView, Ts, Verdict,
};

/// How much of a finished or long log the log page starts with, in bytes.
pub const LOG_TAIL_BYTES: u64 = 256 * 1024;

/// One row of the list. `ledger` is only loaded for jobs that still run.
#[derive(Clone, Debug)]
pub struct JobInput {
    pub job: Job,
    pub ledger: Option<LedgerSummary>,
    /// Seconds left, and whether a task runs longer than expected.
    pub remaining_s: Option<i64>,
    pub late: bool,
}

#[derive(Clone, Debug)]
pub struct JobsInput {
    pub jobs: Vec<JobInput>,
    /// The filter as given: a job state, or empty for all.
    pub state: String,
    /// The filter as given: a sha prefix, or empty.
    pub sha: String,
    pub now: Ts,
}

pub const STATE_CHOICES: [(&str, &str); 6] = [
    ("", "All"),
    ("open", "Open"),
    ("running", "Running"),
    ("queued", "Queued"),
    ("finished", "Finished"),
    ("cancelled", "Cancelled"),
];

struct Bar {
    ok: u32,
    bad: u32,
    text: String,
}

fn bar(l: &LedgerSummary) -> Option<Bar> {
    if l.planned == 0 {
        return None;
    }
    let share = |n: u32| (u64::from(n) * 100 / u64::from(l.planned)) as u32;
    Some(Bar {
        ok: share(l.passed()),
        // A single failure among hundreds must still be visible.
        bad: if l.failed > 0 {
            share(l.failed).max(1)
        } else {
            0
        },
        text: l.text(),
    })
}

fn verdict_pill(job: &Job) -> (String, &'static str) {
    match (job.state, job.verdict) {
        (JobState::Running, _) => ("running".into(), "info"),
        (JobState::Queued, _) => ("queued".into(), "queued"),
        (_, Some(Verdict::Pass)) => ("pass".into(), "ok"),
        (_, Some(Verdict::Fail)) => ("fail".into(), "bad"),
        (_, Some(Verdict::InfraError)) => ("infra error".into(), "warn"),
        (_, Some(Verdict::Inconclusive)) => ("inconclusive".into(), "warn"),
        _ => ("cancelled".into(), ""),
    }
}

/// `about 12 min left`. Rounded up: a number to plan by, not a countdown.
pub fn fmt_left(secs: i64) -> String {
    let s = secs.max(0);
    if s < 60 {
        "less than a minute left".to_string()
    } else {
        let min = (s + 59) / 60;
        if min < 120 {
            format!("about {min} min left")
        } else {
            format!("about {} h {:02} min left", min / 60, min % 60)
        }
    }
}

/// What to say about the time left of an open job.
fn left(job: &Job, remaining_s: Option<i64>, late: bool) -> String {
    if !matches!(job.state, JobState::Running | JobState::Queued) {
        return String::new();
    }
    match (remaining_s, late) {
        (Some(s), false) => fmt_left(s),
        (Some(s), true) => format!("{}, but slower than expected", fmt_left(s)),
        (None, true) => "taking longer than expected".to_string(),
        (None, false) => "no estimate yet".to_string(),
    }
}

/// `took 22 min`, or how long the job has been going.
fn timing(job: &Job, now: Ts) -> String {
    match (job.started, job.finished) {
        (Some(s), Some(f)) => format!("took {}", fmt_age(f - s)),
        // Between two of its tasks.
        (Some(s), None) if job.state == JobState::Queued => {
            format!("started {} ago", fmt_age(now - s))
        }
        (Some(s), None) => format!("running for {}", fmt_age(now - s)),
        (None, None) => format!("waiting for {}", fmt_age(now - job.created)),
        (None, Some(_)) => "never started".to_string(),
    }
}

fn what(job: &Job) -> String {
    let s = &job.spec;
    let arches = s
        .effective_arches()
        .iter()
        .map(|a| a.as_str())
        .collect::<Vec<_>>()
        .join(" + ");
    let mut out = if s.suites.is_empty() {
        "default suites".to_string()
    } else {
        s.suites.join(", ")
    };
    if let Some(b) = &s.board {
        out = format!("{b} image build");
    }
    out.push_str(&format!(" · {arches}"));
    if let Some(m) = &s.machine {
        out.push_str(&format!(" · only on {m}"));
    }
    if let Some(k) = &s.kcfg {
        out.push_str(&format!(" · kernel config {k}"));
    }
    out
}

struct JobVm {
    id: String,
    pill: String,
    pill_class: &'static str,
    kind: String,
    sha: String,
    what: String,
    owner: String,
    age: String,
    timing: String,
    left: String,
    note: String,
    bar: Option<Bar>,
}

fn job_vm(
    job: &Job,
    ledger: Option<&LedgerSummary>,
    remaining_s: Option<i64>,
    late: bool,
    now: Ts,
) -> JobVm {
    let (pill, pill_class) = verdict_pill(job);
    JobVm {
        id: job.id.to_string(),
        pill,
        pill_class,
        kind: kebab(&job.spec.kind),
        sha: job.spec.sha.short().to_string(),
        what: what(job),
        owner: job.requested_by.clone(),
        age: format!("{} ago", fmt_age(now - job.created)),
        timing: timing(job, now),
        left: left(job, remaining_s, late),
        note: job.note.clone().unwrap_or_default(),
        bar: ledger.and_then(bar),
    }
}

#[derive(Template)]
#[template(path = "jobs_body.html")]
struct JobsBody {
    jobs: Vec<JobVm>,
}

struct Choice {
    value: &'static str,
    label: &'static str,
    selected: bool,
}

#[derive(Template)]
#[template(path = "jobs.html")]
struct JobsPage {
    page: &'static str,
    body: String,
    stream_url: String,
    states: Vec<Choice>,
    sha: String,
}

pub fn jobs_fragment(input: &JobsInput) -> Result<String, Error> {
    JobsBody {
        jobs: input
            .jobs
            .iter()
            .map(|j| job_vm(&j.job, j.ledger.as_ref(), j.remaining_s, j.late, input.now))
            .collect(),
    }
    .render()
}

pub fn jobs_page(input: &JobsInput) -> Result<String, Error> {
    JobsPage {
        page: "jobs",
        body: jobs_fragment(input)?,
        stream_url: format!(
            "/ui/jobs/stream?state={}&sha={}",
            crate::query_escape(&input.state),
            crate::query_escape(&input.sha)
        ),
        states: STATE_CHOICES
            .iter()
            .map(|(value, label)| Choice {
                value,
                label,
                selected: *value == input.state,
            })
            .collect(),
        sha: input.sha.clone(),
    }
    .render()
}

/// Input of the page of one job.
#[derive(Clone, Debug)]
pub struct JobPageInput {
    pub detail: JobDetail,
    pub commands: Vec<LedgerRow>,
    pub now: Ts,
}

struct LegVm {
    name: String,
    state: String,
    class: &'static str,
    bar: Option<Bar>,
    note: String,
}

struct TaskVm {
    id: String,
    kind: String,
    machine: String,
    state: String,
    class: &'static str,
    commands: String,
    elapsed: String,
    /// Time left, or for a waiting task what it should take.
    left: String,
    note: String,
}

struct CommandVm {
    name: String,
    leg: String,
    verdict: String,
    /// The tries, or why it did not run.
    story: String,
    class: &'static str,
    host: String,
    seconds: String,
    /// `(task id, label)` per attempt, newest last.
    logs: Vec<(String, String)>,
}

#[derive(Template)]
#[template(path = "job_body.html")]
struct JobBody {
    job: JobVm,
    created: String,
    /// Why a queued job waits.
    waits: String,
    links: Vec<(String, String)>,
    legs: Vec<LegVm>,
    /// Speed tests: metric, base, commit, change, interval, control,
    /// verdict, its class, why.
    perf: Vec<[String; 9]>,
    /// The boot options of its sides, when one had some.
    perf_options: String,
    tasks: Vec<TaskVm>,
    /// Failed, flaky and skipped commands, always shown.
    notable: Vec<CommandVm>,
    /// Everything else, folded.
    rest: Vec<CommandVm>,
}

#[derive(Template)]
#[template(path = "job.html")]
struct JobPage {
    page: &'static str,
    id: String,
    body: String,
}

fn task_vm(t: &TaskView, now: Ts) -> TaskVm {
    let r = t.result.as_ref();
    let failed = r.map_or(0, |r| {
        r.commands
            .iter()
            .filter(|c| matches!(c.status, CommandStatus::Fail | CommandStatus::Timeout))
            .count()
    });
    let (state, class, note) = match (t.state, r.map(|r| &r.outcome)) {
        (TaskState::Done, Some(TaskOutcome::Infra { detail, .. })) => {
            ("machine problem".to_string(), "warn", detail.clone())
        }
        (TaskState::Done, Some(TaskOutcome::Completed)) => match r.and_then(|r| r.rc) {
            _ if failed > 0 => (
                "done".to_string(),
                "bad",
                format!("{failed} test{} failed", if failed == 1 { "" } else { "s" }),
            ),
            Some(0) => (
                "done".to_string(),
                "ok",
                r.and_then(|r| r.how.clone()).unwrap_or_default(),
            ),
            Some(rc) => ("failed".to_string(), "bad", format!("exit code {rc}")),
            None => ("timed out".to_string(), "bad", String::new()),
        },
        (TaskState::Running, _) => ("running".to_string(), "info", String::new()),
        (s, _) => {
            let waits = match t.waits.is_empty() {
                true => String::new(),
                false => format!("waits for: {}", t.waits.join("; ")),
            };
            (kebab(&s), "", waits)
        }
    };
    TaskVm {
        id: t.spec.id.to_string(),
        kind: kebab(&t.spec.kind).replace('-', " "),
        machine: t
            .machine
            .as_ref()
            .map_or_else(|| "–".to_string(), |m| m.to_string()),
        state,
        class,
        commands: match t.spec.commands.len() {
            0 => String::new(),
            n if t.state == TaskState::Running => format!("{} of {n}", t.commands_done),
            n => n.to_string(),
        },
        elapsed: match (r, t.started) {
            (Some(r), _) => fmt_age(r.finished - r.started),
            (None, Some(s)) if t.state == TaskState::Running => fmt_age(now - s),
            _ => String::new(),
        },
        left: match (t.state, t.remaining_s, t.estimate_s) {
            (TaskState::Done | TaskState::Cancelled, _, _) => String::new(),
            (TaskState::Running, Some(s), _) => fmt_left(s),
            (TaskState::Running, None, Some(e)) => {
                format!("longer than the expected {}", fmt_age(e))
            }
            (TaskState::Running, None, None) => "no estimate yet".to_string(),
            (_, _, Some(e)) => format!("will take about {}", fmt_age(e)),
            _ => String::new(),
        },
        note,
    }
}

fn command_vm(c: &LedgerRow) -> CommandVm {
    let last = c.attempts.last();
    CommandVm {
        name: c.command.clone(),
        leg: c.leg.clone(),
        verdict: c.verdict.replace('-', " "),
        story: c.story(),
        class: match c.verdict.as_str() {
            "ok" => "ok",
            // Not tested, and never shown like a pass.
            "flaky-ok" | "skipped" => "warn",
            "failed" | "unrunnable" | "unexpected-skip" => "bad",
            _ => "",
        },
        host: last
            .and_then(|a| a.host.as_ref())
            .map_or(String::new(), |h| h.to_string()),
        seconds: last.map_or(String::new(), |a| format!("{:.1} s", a.seconds)),
        logs: c
            .attempts
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let label = if c.attempts.len() == 1 {
                    "log".to_string()
                } else {
                    format!("run {}: {}", i + 1, kebab(&a.status))
                };
                (a.task.to_string(), label)
            })
            .collect(),
    }
}

fn perf_vm(r: &PerfRow) -> [String; 9] {
    let pc = |r: f64| format!("{:+.1} %", (r - 1.0) * 100.0);
    let class = match r.verdict {
        PerfVerdict::Pass => "ok",
        PerfVerdict::Fail => "bad",
        PerfVerdict::Inconclusive => "warn",
    };
    [
        r.metric.clone(),
        format!("{:.4}", r.base),
        format!("{:.4}", r.commit),
        pc(r.ratio),
        r.interval
            .map_or("–".into(), |(a, b)| format!("{} to {}", pc(a), pc(b))),
        r.control.map_or("–".into(), pc),
        r.verdict.as_str().to_lowercase(),
        class.to_string(),
        r.why.clone().unwrap_or_default(),
    ]
}

pub fn job_fragment(input: &JobPageInput) -> Result<String, Error> {
    let d = &input.detail;
    let mut links = Vec::new();
    if let Some(j) = &d.retry_of {
        links.push(("Retry of".to_string(), j.to_string()));
    }
    if let Some(j) = &d.compare_of {
        links.push(("Comparison for".to_string(), j.to_string()));
    }
    let (notable, rest): (Vec<_>, Vec<_>) = input
        .commands
        .iter()
        .map(command_vm)
        .partition(|c| matches!(c.class, "bad" | "warn"));
    JobBody {
        job: job_vm(&d.job, Some(&d.ledger), d.remaining_s, d.late, input.now),
        created: fmt_ts(d.job.created),
        waits: d.waits.clone().unwrap_or_default(),
        links,
        legs: d
            .legs
            .iter()
            .map(|l| LegVm {
                name: l.leg.clone(),
                state: l
                    .verdict
                    .as_ref()
                    .map_or_else(|| l.state.clone(), |v| kebab(v).replace('-', " ")),
                class: match l.verdict {
                    Some(Verdict::Pass) => "ok",
                    Some(Verdict::Fail) => "bad",
                    Some(Verdict::InfraError | Verdict::Inconclusive) => "warn",
                    Some(Verdict::Cancelled) => "",
                    None if l.state == "queued" => "queued",
                    None => "info",
                },
                bar: bar(&l.ledger),
                note: l.note.clone().unwrap_or_default(),
            })
            .collect(),
        perf: d.perf.iter().flat_map(|p| &p.rows).map(perf_vm).collect(),
        perf_options: d
            .perf
            .as_ref()
            .and_then(|p| p.options())
            .unwrap_or_default(),
        tasks: d.tasks.iter().map(|t| task_vm(t, input.now)).collect(),
        notable,
        rest,
    }
    .render()
}

pub fn job_page(input: &JobPageInput) -> Result<String, Error> {
    JobPage {
        page: "jobs",
        id: input.detail.job.id.to_string(),
        body: job_fragment(input)?,
    }
    .render()
}

#[derive(Template)]
#[template(path = "log.html")]
struct LogPage {
    page: &'static str,
    job: String,
    task: String,
    title: String,
    skipped: String,
    offset: u64,
    /// Name of the archive, command, and how it ended with the size.
    evidence: Vec<(String, String, String)>,
}

/// The log of one task. The text itself comes from the API's log stream and
/// is inserted as text, never as markup.
pub fn log_page(
    t: &TaskView,
    bytes: u64,
    whole: bool,
    evidence: &[EvidenceInfo],
) -> Result<String, Error> {
    let offset = if whole {
        0
    } else {
        bytes.saturating_sub(LOG_TAIL_BYTES)
    };
    LogPage {
        page: "jobs",
        job: t.spec.job.to_string(),
        task: t.spec.id.to_string(),
        title: format!(
            "{}{}",
            kebab(&t.spec.kind).replace('-', " "),
            t.machine
                .as_ref()
                .map_or(String::new(), |m| format!(" on {m}"))
        ),
        skipped: if offset > 0 {
            format!("{} KB", offset / 1024)
        } else {
            String::new()
        },
        offset,
        evidence: evidence
            .iter()
            .map(|e| {
                let kb = e.bytes.div_ceil(1024);
                let how = format!("{}, {kb} KB", e.meta.status);
                (e.name.clone(), e.meta.command.clone(), how)
            })
            .collect(),
    }
    .render()
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleet_proto::LedgerAttempt;

    fn job(state: &str, verdict: Option<&str>) -> Job {
        serde_json::from_value(serde_json::json!({
            "id": "j-000007", "state": state, "verdict": verdict,
            "requested_by": "<tester>", "created": 1_000, "started": 1_010,
            "finished": verdict.map(|_| 2_330), "note": null,
            "spec": {"kind": "lane-run", "ref": "a".repeat(40), "suites": ["vfs"], "arches": ["aarch64"]},
        }))
        .unwrap()
    }

    fn list(j: Job, ledger: Option<LedgerSummary>) -> String {
        jobs_page(&JobsInput {
            jobs: vec![JobInput {
                job: j,
                ledger,
                remaining_s: Some(700),
                late: false,
            }],
            state: "running".into(),
            sha: "a&b".into(),
            now: 3_000,
        })
        .unwrap()
    }

    #[test]
    fn the_list_shows_progress_and_verdicts() {
        let l = LedgerSummary {
            planned: 229,
            ok: 100,
            flaky_ok: 1,
            failed: 1,
            pending: 120,
            not_applicable: 7,
            ..Default::default()
        };
        let html = list(job("running", None), Some(l));
        assert!(html.contains("pill info\">running<"));
        assert!(html.contains(
            "229 planned: 101 passed (1 only on a re-run), 1 failed, 7 not applicable, 120 pending"
        ));
        assert!(html.contains("vfs · aarch64"));
        assert!(html.contains("href=\"/jobs/j-000007\""));
        assert!(!html.contains("<tester>"), "names are escaped");
        assert!(html.contains("state=running&#38;sha=a%26b"), "{html}");
        assert!(list(job("finished", Some("pass")), None).contains("pill ok\">pass<"));
        let infra = list(job("finished", Some("infra-error")), None);
        assert!(infra.contains("pill warn\">infra error<"));
        assert!(infra.contains("took 22 min"));
        assert!(html.contains("running for 33 min") && html.contains("about 12 min left"));
        assert!(!infra.contains("min left"), "an ended job has no time left");
    }

    #[test]
    fn time_left_is_honest() {
        assert_eq!(fmt_left(20), "less than a minute left");
        assert_eq!(fmt_left(61), "about 2 min left");
        assert_eq!(fmt_left(3 * 3600), "about 3 h 00 min left");
        let running = job("running", None);
        assert_eq!(left(&running, None, false), "no estimate yet");
        assert_eq!(left(&running, None, true), "taking longer than expected");
        assert!(left(&running, Some(90), true).contains("slower than expected"));

        let task = |state: &str, started: Option<i64>, left: Option<i64>, est: Option<i64>| {
            let v: TaskView = serde_json::from_value(serde_json::json!({
                "state": state, "machine": "mac", "lease_expires": null, "result": null,
                "started": started, "remaining_s": left, "estimate_s": est,
                "spec": {
                    "id": "j-1.t2", "job": "j-1", "kind": "build", "sha": "a", "timeout_s": 9,
                    "attempt": 1,
                    "requirements": {"arch": "aarch64", "cpus": 1, "mem_mb": 1, "disk_mb": 1,
                        "image_policy": "no-images"},
                },
            }))
            .unwrap();
            let t = task_vm(&v, 1_600);
            (t.elapsed, t.left)
        };
        let s = |a: &str, b: &str| (a.to_string(), b.to_string());
        let run = task("running", Some(1_000), Some(300), Some(900));
        assert_eq!(run, s("10 min", "about 5 min left"));
        let late = task("running", Some(1_000), None, Some(300));
        assert_eq!(late, s("10 min", "longer than the expected 5 min"));
        let waiting = task("queued", None, Some(300), Some(300));
        assert_eq!(waiting, s("", "will take about 5 min"));
    }

    #[test]
    fn an_empty_list_says_so() {
        let html = jobs_fragment(&JobsInput {
            jobs: vec![],
            state: String::new(),
            sha: String::new(),
            now: 0,
        })
        .unwrap();
        assert!(html.contains("No jobs match."));
    }

    #[test]
    fn a_job_lists_failures_before_the_folded_rest() {
        let attempt = |status| LedgerAttempt {
            task: "j-000007.t2".into(),
            host: Some("mac".into()),
            status,
            rc: Some(1),
            seconds: 12.34,
            log: String::new(),
            prior_failures: 0,
            detail: None,
            runs: 1,
        };
        let row = |c: &str, v: &str, a| LedgerRow {
            taken_from: None,
            leg: "aarch64".into(),
            arch: fleet_proto::Arch::Aarch64,
            command: c.into(),
            suite: "vfs".into(),
            verdict: v.into(),
            attempts: a,
            reason: Some("x86_64 only".into()),
        };
        let html = job_page(&JobPageInput {
            detail: JobDetail {
                perf: None,
                job: job("finished", Some("fail")),
                legs: vec![],
                tasks: vec![],
                ledger: LedgerSummary::default(),
                lanes: vec![],
                compare_of: None,
                retry_of: Some("j-000003".into()),
                only_commands: vec![],
                age_s: 0,
                remaining_s: None,
                late: false,
                waits: None,
            },
            commands: vec![
                row("good", "ok", vec![attempt(CommandStatus::Ok)]),
                row("other arch", "not-applicable", vec![]),
                row(
                    "third time",
                    "flaky-ok",
                    vec![
                        attempt(CommandStatus::Fail),
                        attempt(CommandStatus::Fail),
                        attempt(CommandStatus::Ok),
                    ],
                ),
                row(
                    "no gpu",
                    "unexpected-skip",
                    vec![attempt(CommandStatus::Skip)],
                ),
                row(
                    "/bin/sh -c '<bad>'",
                    "failed",
                    vec![
                        attempt(CommandStatus::Fail),
                        attempt(CommandStatus::Timeout),
                    ],
                ),
            ],
            now: 3_000,
        })
        .unwrap();
        assert!(!html.contains("<bad>"), "commands are escaped");
        let (bad, fold, good) = (
            html.find("run 2: timeout").unwrap(),
            html.find("<details").unwrap(),
            html.find(">good<").unwrap(),
        );
        assert!(bad < fold && fold < good);
        let (na, skip) = (
            html.find(">other arch<").unwrap(),
            html.find(">no gpu<").unwrap(),
        );
        assert!(skip < fold && fold < na, "a skip is never folded away");
        assert!(html.contains("passed on try 3 of 3") && html.contains("x86_64 only"));
        assert!(html.contains(r#"pill bad">unexpected skip<"#));
        assert!(
            html.contains(r#"pill ">not applicable<"#),
            "not shown as a pass"
        );
        assert!(html.contains("/jobs/j-000007/logs/j-000007.t2"));
        assert!(html.contains("href=\"/jobs/j-000003\""));
    }
}
