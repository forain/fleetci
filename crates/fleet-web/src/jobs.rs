//! The Jobs pages (design section 17): the list, one job, and a task's log.

use crate::{fmt_age, fmt_ts, kebab, Error};
use askama::Template;
use fleet_proto::{
    CommandStatus, Job, JobDetail, JobState, LedgerRow, LedgerSummary, TaskOutcome, TaskState,
    TaskView, Ts, Verdict,
};

/// How much of a finished or long log the log page starts with, in bytes.
pub const LOG_TAIL_BYTES: u64 = 256 * 1024;

/// One row of the list. `ledger` is only loaded for jobs that still run.
#[derive(Clone, Debug)]
pub struct JobInput {
    pub job: Job,
    pub ledger: Option<LedgerSummary>,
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

pub const STATE_CHOICES: [(&str, &str); 5] = [
    ("", "All"),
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
    let mut text = format!("{} of {} passed", l.ok + l.flaky_ok, l.planned);
    if l.failed > 0 {
        text.push_str(&format!(" · {} failed", l.failed));
    }
    if l.flaky_ok > 0 {
        text.push_str(&format!(" · {} flaky", l.flaky_ok));
    }
    Some(Bar {
        ok: share(l.ok + l.flaky_ok),
        // A single failure among hundreds must still be visible.
        bad: if l.failed > 0 {
            share(l.failed).max(1)
        } else {
            0
        },
        text,
    })
}

fn verdict_pill(job: &Job) -> (String, &'static str) {
    match (job.state, job.verdict) {
        (JobState::Running, _) => ("running".into(), "info"),
        (JobState::Queued, _) => ("queued".into(), ""),
        (_, Some(Verdict::Pass)) => ("pass".into(), "ok"),
        (_, Some(Verdict::Fail)) => ("fail".into(), "bad"),
        (_, Some(Verdict::InfraError)) => ("infra error".into(), "warn"),
        _ => ("cancelled".into(), ""),
    }
}

/// `took 22 min`, or how long the job has been going.
fn timing(job: &Job, now: Ts) -> String {
    match (job.started, job.finished) {
        (Some(s), Some(f)) => format!("took {}", fmt_age(f - s)),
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
    note: String,
    bar: Option<Bar>,
}

fn job_vm(job: &Job, ledger: Option<&LedgerSummary>, now: Ts) -> JobVm {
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
            .map(|j| job_vm(&j.job, j.ledger.as_ref(), input.now))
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
    time: String,
    note: String,
}

struct CommandVm {
    name: String,
    leg: String,
    verdict: String,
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
    links: Vec<(String, String)>,
    legs: Vec<LegVm>,
    tasks: Vec<TaskVm>,
    /// Failed and flaky commands, always shown.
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
            Some(0) => ("done".to_string(), "ok", String::new()),
            Some(rc) => ("failed".to_string(), "bad", format!("exit code {rc}")),
            None => ("timed out".to_string(), "bad", String::new()),
        },
        (TaskState::Running, _) => ("running".to_string(), "info", String::new()),
        (s, _) => (kebab(&s), "", String::new()),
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
            n => n.to_string(),
        },
        time: r.map_or(String::new(), |r| {
            fmt_age((r.finished - r.started).min(now))
        }),
        note,
    }
}

fn command_vm(c: &LedgerRow) -> CommandVm {
    let last = c.attempts.last();
    CommandVm {
        name: c.command.clone(),
        leg: c.leg.clone(),
        verdict: c.verdict.clone(),
        class: match c.verdict.as_str() {
            "ok" => "ok",
            "flaky-ok" => "warn",
            "failed" | "unrunnable" => "bad",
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
        job: job_vm(&d.job, Some(&d.ledger), input.now),
        created: fmt_ts(d.job.created),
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
                    Some(Verdict::InfraError) => "warn",
                    Some(Verdict::Cancelled) => "",
                    None => "info",
                },
                bar: bar(&l.ledger),
                note: l.note.clone().unwrap_or_default(),
            })
            .collect(),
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
}

/// The log of one task. The text itself comes from the API's log stream and
/// is inserted as text, never as markup.
pub fn log_page(t: &TaskView, bytes: u64, whole: bool) -> Result<String, Error> {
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
            jobs: vec![JobInput { job: j, ledger }],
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
            pending: 127,
        };
        let html = list(job("running", None), Some(l));
        assert!(html.contains("pill info\">running<"));
        assert!(html.contains("101 of 229 passed · 1 failed · 1 flaky"));
        assert!(html.contains("vfs · aarch64"));
        assert!(html.contains("href=\"/jobs/j-000007\""));
        assert!(!html.contains("<tester>"), "names are escaped");
        assert!(html.contains("state=running&#38;sha=a%26b"), "{html}");
        assert!(list(job("finished", Some("pass")), None).contains("pill ok\">pass<"));
        let infra = list(job("finished", Some("infra-error")), None);
        assert!(infra.contains("pill warn\">infra error<"));
        assert!(infra.contains("took 22 min"));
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
        };
        let row = |c: &str, v: &str, a| LedgerRow {
            leg: "aarch64".into(),
            arch: fleet_proto::Arch::Aarch64,
            command: c.into(),
            suite: "vfs".into(),
            verdict: v.into(),
            attempts: a,
        };
        let html = job_page(&JobPageInput {
            detail: JobDetail {
                job: job("finished", Some("fail")),
                legs: vec![],
                tasks: vec![],
                ledger: LedgerSummary::default(),
                lanes: vec![],
                compare_of: None,
                retry_of: Some("j-000003".into()),
                only_commands: vec![],
                age_s: 0,
            },
            commands: vec![
                row("good", "ok", vec![attempt(CommandStatus::Ok)]),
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
        assert!(html.contains("/jobs/j-000007/logs/j-000007.t2"));
        assert!(html.contains("href=\"/jobs/j-000003\""));
    }
}
