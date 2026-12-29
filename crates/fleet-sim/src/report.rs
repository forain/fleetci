//! The simulator's reports. Each is a plain structure computed from a
//! finished [`Sim`]; tests assert on them and the binary prints them.

use crate::engine::Sim;
use fleet_proto::{EntryState, JobKind, Verdict};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt;

/// A job whose verdict contradicts the ground truth.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Violation {
    pub job: String,
    pub why: String,
}

/// Assertion (a): no false PASS (and no false FAIL) under injected faults.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct VerdictReport {
    pub jobs: usize,
    pub pass: usize,
    pub fail: usize,
    pub infra_error: usize,
    pub cancelled: usize,
    pub unfinished: usize,
    pub flaky_ok: usize,
    /// PASS although a planned command fails every time, or never really
    /// ran and passed.
    pub false_pass: Vec<Violation>,
    /// FAIL although no planned command really fails.
    pub false_fail: Vec<Violation>,
    pub faults_applied: BTreeMap<String, u64>,
}

impl VerdictReport {
    pub fn ok(&self) -> bool {
        self.false_pass.is_empty() && self.false_fail.is_empty()
    }
}

/// Host-seconds for one (machine, reason).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct IdleRow {
    pub machine: String,
    /// The scheduler's own reason for a task that waited meanwhile.
    pub reason: String,
    pub host_seconds: f64,
}

/// Assertion (b): no idle host while eligible work waits.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct IdleReport {
    /// Host-seconds the scheduler itself flagged `idle_while_work_waits`.
    pub flagged_host_seconds: f64,
    pub flagged: Vec<IdleRow>,
    /// Host-seconds an online machine with nothing on it was passed over
    /// for a waiting task it was eligible and admissible for.
    pub held_back_host_seconds: f64,
    pub held_back: Vec<IdleRow>,
    pub max_queue_wait_s: f64,
    pub max_wait_task: String,
    pub scheduler_ticks: u64,
    /// Jobs given up because nothing could ever take their tasks.
    pub stalled_jobs: Vec<String>,
}

impl IdleReport {
    pub fn ok(&self) -> bool {
        self.flagged_host_seconds == 0.0 && self.held_back_host_seconds == 0.0
    }
}

/// Assertion (c): queue throughput.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct QueueReport {
    pub entries: usize,
    pub merged: usize,
    /// Lanes taken out with strikes: the culprits found.
    pub culprits: Vec<String>,
    pub waiting: usize,
    /// Bad lanes that merged, and good lanes that were struck out: both
    /// must stay empty.
    pub bad_merged: Vec<String>,
    pub good_struck: Vec<String>,
    pub batch_jobs: u64,
    pub span_days: f64,
    pub merges_per_day: f64,
    pub mean_add_to_merge_s: Option<f64>,
    pub mean_batch_s: Option<f64>,
    pub paused: bool,
    pub pause_reason: Option<String>,
    pub alerts: Vec<String>,
    pub rejected_events: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct HostRow {
    pub machine: String,
    /// Share of the run with at least one task running.
    pub utilisation: f64,
    /// Guest-seconds over `max_guests` times the run.
    pub guest_utilisation: f64,
    pub busy_s: f64,
    pub shards: u64,
    pub builds: u64,
    pub fetches: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct MakespanRow {
    pub kind: JobKind,
    pub jobs: usize,
    pub mean_sim_s: f64,
    pub max_sim_s: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct JobMakespan {
    pub job: String,
    pub sim_s: f64,
}

/// Report (d): utilisation per host and makespans.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct UsageReport {
    pub span_s: f64,
    pub hosts: Vec<HostRow>,
    pub makespan: Vec<MakespanRow>,
    pub jobs: Vec<JobMakespan>,
}

/// Everything one run reports.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Report {
    pub seed: u64,
    pub verdicts: VerdictReport,
    pub idle: IdleReport,
    pub queue: QueueReport,
    pub usage: UsageReport,
}

fn mean(xs: &[f64]) -> Option<f64> {
    if xs.is_empty() {
        None
    } else {
        Some(xs.iter().sum::<f64>() / xs.len() as f64)
    }
}

fn rows(map: &BTreeMap<(String, String), f64>) -> (f64, Vec<IdleRow>) {
    let rows: Vec<IdleRow> = map
        .iter()
        .map(|((machine, reason), s)| IdleRow {
            machine: machine.clone(),
            reason: reason.clone(),
            host_seconds: *s,
        })
        .collect();
    (rows.iter().map(|r| r.host_seconds).sum(), rows)
}

impl Sim {
    /// (a) Verdicts against the ground truth.
    pub fn verdict_report(&self) -> VerdictReport {
        let mut r = VerdictReport {
            faults_applied: self.faults_applied.clone(),
            ..Default::default()
        };
        for j in self.jobs() {
            r.jobs += 1;
            if j.flaky_ok {
                r.flaky_ok += 1;
            }
            match j.verdict {
                Some(Verdict::Pass) => {
                    r.pass += 1;
                    if j.truth_failing || j.truth_missing > 0 {
                        let why = if j.truth_failing {
                            "a planned command fails every time".to_string()
                        } else {
                            format!(
                                "{} planned command(s) never ran and passed",
                                j.truth_missing
                            )
                        };
                        r.false_pass.push(Violation { job: j.name, why });
                    }
                }
                Some(Verdict::Fail) => {
                    r.fail += 1;
                    if !j.truth_failing {
                        r.false_fail.push(Violation {
                            job: j.name,
                            why: format!(
                                "no command really fails; blamed: {}",
                                j.culprits.join(", ")
                            ),
                        });
                    }
                }
                Some(Verdict::InfraError | Verdict::Inconclusive) => r.infra_error += 1,
                Some(Verdict::Cancelled) => r.cancelled += 1,
                None => r.unfinished += 1,
            }
        }
        r
    }

    /// (b) Idle hosts while work waits.
    pub fn idle_report(&self) -> IdleReport {
        let (flagged_host_seconds, flagged) = rows(&self.idle_flag_s);
        let (held_back_host_seconds, held_back) = rows(&self.held_back_s);
        IdleReport {
            flagged_host_seconds,
            flagged,
            held_back_host_seconds,
            held_back,
            max_queue_wait_s: self.max_wait.0,
            max_wait_task: self.max_wait.1.clone(),
            scheduler_ticks: self.plans,
            stalled_jobs: self.stalled.clone(),
        }
    }

    /// Of every merged lane: seconds it waited, and when it merged.
    pub fn merge_waits(&self) -> Vec<(i64, i64)> {
        self.entries()
            .iter()
            .filter_map(|e| e.merged.map(|m| (m - e.arrival, m)))
            .collect()
    }

    /// (c) Queue throughput.
    pub fn queue_report(&self) -> QueueReport {
        let entries = self.entries();
        let mut r = QueueReport {
            entries: entries.len(),
            batch_jobs: self.batch_jobs,
            paused: self.queue().is_paused(),
            pause_reason: self.queue().pause_reason().map(str::to_string),
            alerts: self.alerts.clone(),
            rejected_events: self.queue_errors,
            ..Default::default()
        };
        let mut waits = Vec::new();
        let mut last = None;
        for e in &entries {
            if let Some(m) = e.merged {
                r.merged += 1;
                waits.push((m - e.arrival) as f64);
                last = last.max(Some(m));
                if e.bad {
                    r.bad_merged.push(e.lane.clone());
                }
            } else if e.state == Some(EntryState::Removed) && e.strikes > 0 {
                r.culprits.push(e.lane.clone());
                if !e.bad {
                    r.good_struck.push(e.lane.clone());
                }
            } else if matches!(e.state, Some(EntryState::Waiting | EntryState::Testing)) {
                r.waiting += 1;
            }
        }
        r.mean_add_to_merge_s = mean(&waits);
        let first = entries.iter().map(|e| e.arrival).min();
        if let (Some(a), Some(b)) = (first, last) {
            r.span_days = (b - a).max(0) as f64 / 86_400.0;
        }
        if r.span_days > 0.0 {
            r.merges_per_day = r.merged as f64 / r.span_days;
        }
        let batch: Vec<f64> = self
            .jobs()
            .iter()
            .filter(|j| j.kind == JobKind::QueueBatch && j.verdict != Some(Verdict::Cancelled))
            .filter_map(|j| j.finished.map(|f| (f - j.created) as f64))
            .collect();
        r.mean_batch_s = mean(&batch);
        r
    }

    /// (d) Utilisation per host and makespans.
    pub fn usage_report(&self) -> UsageReport {
        let span_s = (self.end_time() - self.start_time()).max(1) as f64;
        let hosts = self
            .host_rows()
            .into_iter()
            .map(
                |(machine, busy_s, guest_s, max_guests, shards, builds, fetches)| HostRow {
                    machine,
                    utilisation: busy_s / span_s,
                    guest_utilisation: guest_s / (span_s * f64::from(max_guests.max(1))),
                    busy_s,
                    shards,
                    builds,
                    fetches,
                },
            )
            .collect();
        let mut by_kind: BTreeMap<String, (JobKind, Vec<f64>)> = BTreeMap::new();
        let mut jobs = Vec::new();
        for j in self.jobs() {
            let Some(done) = j.finished else { continue };
            if j.verdict == Some(Verdict::Cancelled) {
                continue;
            }
            let sim_s = (done - j.created) as f64;
            by_kind
                .entry(format!("{:?}", j.kind))
                .or_insert((j.kind, vec![]))
                .1
                .push(sim_s);
            if j.kind != JobKind::QueueBatch {
                jobs.push(JobMakespan { job: j.name, sim_s });
            }
        }
        let makespan = by_kind
            .into_values()
            .map(|(kind, sims)| MakespanRow {
                kind,
                jobs: sims.len(),
                mean_sim_s: mean(&sims).unwrap_or(0.0),
                max_sim_s: sims.iter().copied().fold(0.0, f64::max),
            })
            .collect();
        UsageReport {
            span_s,
            hosts,
            makespan,
            jobs,
        }
    }

    /// All four reports.
    pub fn report(&self) -> Report {
        Report {
            seed: self.cfg.seed,
            verdicts: self.verdict_report(),
            idle: self.idle_report(),
            queue: self.queue_report(),
            usage: self.usage_report(),
        }
    }
}

fn opt(x: Option<f64>) -> String {
    x.map_or("-".to_string(), |v| format!("{v:.0}"))
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = &self.verdicts;
        writeln!(f, "(a) verdicts against ground truth (seed {})", self.seed)?;
        writeln!(
            f,
            "  jobs {}: pass {} (flaky-ok {}), fail {}, infra-error {}, cancelled {}, unfinished {}",
            v.jobs, v.pass, v.flaky_ok, v.fail, v.infra_error, v.cancelled, v.unfinished
        )?;
        if !v.faults_applied.is_empty() {
            writeln!(f, "  faults injected: {:?}", v.faults_applied)?;
        }
        writeln!(
            f,
            "  false PASS: {}   false FAIL: {}",
            v.false_pass.len(),
            v.false_fail.len()
        )?;
        for x in v.false_pass.iter().chain(&v.false_fail).take(10) {
            writeln!(f, "    {}: {}", x.job, x.why)?;
        }
        let i = &self.idle;
        writeln!(f, "(b) idle while work waits")?;
        writeln!(
            f,
            "  flagged by the scheduler: {:.0} host-seconds; passed over while empty: {:.0} host-seconds",
            i.flagged_host_seconds.abs(),
            i.held_back_host_seconds.abs()
        )?;
        for r in i.flagged.iter().chain(&i.held_back) {
            writeln!(
                f,
                "    {:<8} {:<28} {:>9.0} s",
                r.machine, r.reason, r.host_seconds
            )?;
        }
        writeln!(
            f,
            "  longest wait for a host: {:.0} s ({}); scheduler ticks: {}",
            i.max_queue_wait_s, i.max_wait_task, i.scheduler_ticks
        )?;
        if !i.stalled_jobs.is_empty() {
            writeln!(f, "  given up as unplaceable: {}", i.stalled_jobs.len())?;
        }
        let q = &self.queue;
        if q.entries > 0 {
            writeln!(f, "(c) merge queue")?;
            writeln!(
                f,
                "  simulated: {} of {} entries merged in {:.2} days = {:.1}/day; mean add-to-merge {} s; {} batch jobs, mean {} s",
                q.merged,
                q.entries,
                q.span_days,
                q.merges_per_day,
                opt(q.mean_add_to_merge_s),
                q.batch_jobs,
                opt(q.mean_batch_s)
            )?;
            writeln!(
                f,
                "  culprits struck out: {}; still waiting: {}; bad merged: {}; good struck: {}",
                q.culprits.len(),
                q.waiting,
                q.bad_merged.len(),
                q.good_struck.len()
            )?;
            if q.paused {
                writeln!(
                    f,
                    "  queue ended paused: {}",
                    q.pause_reason.as_deref().unwrap_or("?")
                )?;
            }
            for a in q.alerts.iter().take(5) {
                writeln!(f, "  alert: {a}")?;
            }
            if q.rejected_events > 0 {
                writeln!(f, "  events the queue rejected: {}", q.rejected_events)?;
            }
        }
        let u = &self.usage;
        writeln!(f, "(d) utilisation over {:.2} days", u.span_s / 86_400.0)?;
        for h in &u.hosts {
            writeln!(
                f,
                "  {:<8} busy {:>5.1}%  guests {:>5.1}%  shards {:>6}  builds {:>5}  fetches {:>5}",
                h.machine,
                h.utilisation * 100.0,
                h.guest_utilisation * 100.0,
                h.shards,
                h.builds,
                h.fetches
            )?;
        }
        for m in &u.makespan {
            writeln!(
                f,
                "  makespan {:?}: {} jobs, mean {:.0} s, max {:.0} s",
                m.kind, m.jobs, m.mean_sim_s, m.max_sim_s
            )?;
        }
        Ok(())
    }
}
