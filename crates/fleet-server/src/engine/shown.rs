//! What an open job is doing right now, derived from its tasks each time it
//! is asked for.
//!
//! The stored state of an open job only says whether it has ever started
//! ([`Job::started`]); between its tasks nobody updates it. A job is shown
//! as `running` while at least one of its tasks runs and as `queued` while
//! none does and it has not ended. A leg follows the same rule. "Not
//! finished" is both: the filter `open`.

use super::base::BaseCheck;
use super::store::JobFilter;
use super::types::{JobRec, Leg, LegState};
use super::{Engine, EngineError};
use crate::hub::Core;
use fleet_proto::{Job, JobId, JobState, TaskState};
use fleet_sched::WhyNot;

/// Open jobs looked through for one that matches `running` or `queued`.
const OPEN_MAX: u32 = 10_000;

impl JobRec {
    /// The job as it is shown.
    pub fn shown(&self) -> Job {
        let mut job = self.job.clone();
        if matches!(job.state, JobState::Queued | JobState::Running) {
            job.state = if self.tasks.values().any(|t| t.state == TaskState::Running) {
                JobState::Running
            } else {
                JobState::Queued
            };
        }
        job
    }

    /// `testing` and the like only while a task of the leg runs.
    pub fn leg_shown(&self, leg: &Leg) -> &'static str {
        let runs = || {
            self.tasks
                .values()
                .any(|t| t.meta.leg == leg.leg && t.state == TaskState::Running)
        };
        if leg.state == LegState::Done || runs() {
            leg.state.as_str()
        } else {
            JobState::Queued.as_str()
        }
    }
}

/// `about 3 min`, for an expected start.
pub(super) fn about(secs: f64) -> String {
    let min = (secs.max(0.0) / 60.0).ceil() as i64;
    match min {
        0 | 1 => "about a minute".to_string(),
        2..=119 => format!("about {min} min"),
        _ => format!("about {} h {:02} min", min / 60, min % 60),
    }
}

fn base_jobs(check: &BaseCheck, eng: &Engine) -> Vec<String> {
    let all = check.jobs.values().flatten();
    all.filter(|j| eng.jobs.contains_key(j))
        .map(JobId::to_string)
        .collect()
}

impl Core {
    /// The main reason a queued job waits: that of the task expected to
    /// start first. `None` when it does not wait.
    pub(crate) async fn job_waits(&self, rec: &JobRec) -> Option<String> {
        if rec.shown().state != JobState::Queued {
            return None;
        }
        // Nobody can run it: that matters more than any expected time.
        let stuck = self.stuck_tasks().await;
        if let Some(s) = stuck.iter().find(|s| &s.job == rec.id()) {
            return Some(s.why.clone());
        }
        let eng = self.engine.lock().await;
        if let Some(why) = self.held_jobs(&eng).remove(rec.id()) {
            return Some(why);
        }
        if let Some(why) = super::perf::why_waits(self, &eng, rec, self.clock.now()) {
            return Some(why);
        }
        let open = || rec.tasks.values().filter(|t| t.is_open());
        if let Some(m) = open()
            .find(|t| t.state == TaskState::Leased)
            .and_then(|t| t.machine.as_ref())
        {
            return Some(format!("starts on {m}"));
        }
        let next = open()
            .filter_map(|t| {
                let w = eng.waiting.get(t.id())?;
                let machine = w.intended.as_ref()?;
                let behind = w.why.iter().find_map(|(m, why)| match why {
                    WhyNot::Draining { behind, .. } if m == machine => behind.as_ref(),
                    _ => None,
                });
                Some((w.est_start_s, machine, behind))
            })
            .min_by(|a, b| {
                let s = |x: Option<f64>| x.unwrap_or(f64::INFINITY);
                s(a.0).total_cmp(&s(b.0))
            });
        if let Some((secs, machine, behind)) = next {
            let when = secs.map_or(String::new(), |s| format!(", {}", about(s)));
            let what = behind.map_or(machine.to_string(), |t| format!("{t} on {machine}"));
            return Some(format!("waits for {what}{when}"));
        }
        if let Some(why) = rec
            .legs
            .values()
            .find_map(|l| l.perf.as_ref()?.waits.clone())
        {
            return Some(format!("waits: {why}"));
        }
        // Its own tasks wait for one of another job.
        if let Some((on, prep)) =
            open().find_map(|t| t.meta.bound.as_ref().zip(t.meta.wait_for.as_ref()))
        {
            return Some(format!("waits for its images on {on} ({prep})"));
        }
        if let Some((c, j)) = rec.legs.values().find_map(|l| l.awaits.iter().next()) {
            return Some(format!("waits for the result of {c} in {j}"));
        }
        let on_main: Vec<String> = rec
            .legs
            .values()
            .filter(|l| l.state == LegState::BaseCheck)
            .filter_map(|l| l.base.as_ref())
            .flat_map(|b| base_jobs(b, &eng))
            .collect();
        if !on_main.is_empty() {
            let jobs = on_main.join(", ");
            return Some(format!("waits for its failed commands on main ({jobs})"));
        }
        drop(eng);
        let first = self.waits_of(rec).await.into_values().flatten().next();
        Some(match first {
            Some(why) => format!("waits for {why}"),
            None => "waits for the next scheduling pass".to_string(),
        })
    }

    /// Jobs as they are shown, newest first. The filter's state may also be
    /// `open`: whatever has not ended.
    pub async fn list_jobs(&self, f: &JobFilter) -> Result<Vec<Job>, EngineError> {
        let wanted = match f.state.as_deref() {
            None | Some("open" | "finished" | "cancelled") => None,
            Some("running") => Some(JobState::Running),
            Some("queued") => Some(JobState::Queued),
            Some(other) => {
                return Err(EngineError::Usage(format!(
                    "no job state {other:?}: want queued, running, open, finished or cancelled"
                )))
            }
        };
        let mut filter = f.clone();
        if wanted.is_some() {
            filter.state = Some("open".to_string());
            filter.limit = OPEN_MAX;
        }
        let mut out = Vec::new();
        for (job, _) in self.db.list_jobs(&filter).await? {
            let job = match job.state {
                JobState::Finished | JobState::Cancelled => job,
                _ => self.job_rec(&job.id).await?.job,
            };
            if wanted.is_none_or(|w| w == job.state) {
                out.push(job);
            }
        }
        if wanted.is_some() {
            out.truncate(f.limit.max(1) as usize);
        }
        Ok(out)
    }

    /// Open jobs: how many run and how many are queued.
    pub async fn open_jobs(&self) -> (usize, usize) {
        let eng = self.engine.lock().await;
        let runs = |r: &&JobRec| r.shown().state == JobState::Running;
        let running = eng.jobs.values().filter(runs).count();
        (running, eng.jobs.len() - running)
    }
}

#[cfg(test)]
mod tests {
    use super::about;

    #[test]
    fn an_expected_start_is_rounded_up() {
        assert_eq!(about(0.0), "about a minute");
        assert_eq!(about(61.0), "about 2 min");
        assert_eq!(about(3.0 * 3600.0), "about 3 h 00 min");
    }
}
