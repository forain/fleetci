//! `fleet flow`: does finished work come out steadily, and if not, why?

use super::base::class_of;
use super::types::{wire_name, JobMeta};
use crate::git::Git;
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    EntryState, FlowDay, FlowLane, FlowReport, FlowShare, FlowWait, Job, JobKind, JobState,
    PriorityClass, TaskState, Ts, Verdict,
};
use serde_json::json;
use std::collections::{BTreeMap, HashMap};
use std::sync::{LazyLock, Mutex};

/// The queue stands when nothing below has happened for this long.
pub const STANDS_S: i64 = 1800;
/// Events that move the queue on.
const MOVES: &[&str] = &[
    "queue.testing",
    "queue.merged",
    "queue.strike",
    "queue.split",
    "queue.base-held",
    "queue.resumed",
];
const KV_STANDS: &str = "queue_stands";

/// What the machine time of a job was for.
fn purpose(job: &Job, meta: &JobMeta) -> &'static str {
    if meta.base_of.is_some() {
        return "queue: does main fail too";
    }
    if meta.stage.is_some() && !meta.only.is_empty() {
        return "queue: which lane fails";
    }
    match (job.spec.kind, job.verdict) {
        (JobKind::QueueBatch, Some(Verdict::Pass)) => "queue: passed",
        (JobKind::QueueBatch, None) => "queue: at work",
        (JobKind::QueueBatch, _) => "queue: failed or thrown away",
        (JobKind::LaneRun, _) if job.spec.suites.is_empty() => "lanes: every suite",
        (JobKind::LaneRun, _) => "lanes: chosen suites",
        (JobKind::CargoCheck, _) => "compile checks",
        (JobKind::Build, _) => "image builds",
        (JobKind::Perf, _) => "speed tests",
        _ => "other",
    }
}

/// Seconds the server's local time is ahead of UTC, now.
fn local_offset() -> i64 {
    let out = std::process::Command::new("date").arg("+%z").output();
    out.ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|z| offset_of(z.trim()))
        .unwrap_or(0)
}

/// Seconds of an offset as `date +%z` writes it: `-0300`.
fn offset_of(z: &str) -> Option<i64> {
    let (sign, digits) = match z.split_at_checked(1)? {
        ("+", d) => (1, d),
        ("-", d) => (-1, d),
        _ => return None,
    };
    let (h, m) = digits.split_at_checked(2)?;
    Some(sign * (h.parse::<i64>().ok()? * 3600 + m.parse::<i64>().ok()? * 60))
}

/// Commits each merge brought to main. A merge does not change, so git is asked once.
fn commits_of(git: &Git, merges: &[(String, String)]) -> Vec<u32> {
    static KNOWN: LazyLock<Mutex<HashMap<(String, String), u32>>> = LazyLock::new(Default::default);
    let mut known = KNOWN.lock().expect("not poisoned");
    let count = |m: &(String, String)| match known.get(m) {
        Some(n) => *n,
        // Unknown to git (say, another repository now): not kept, shown as none.
        None => git.count_commits(&m.0, &m.1).map_or(0, |n| {
            known.insert(m.clone(), n);
            n
        }),
    };
    merges.iter().map(count).collect()
}

fn median(mut v: Vec<i64>) -> Option<i64> {
    v.sort_unstable();
    v.get(v.len() / 2).copied()
}

impl Core {
    /// The report over the last `hours`.
    pub async fn flow_report(&self, hours: u32) -> Result<FlowReport> {
        let now = self.clock.now();
        let hours = hours.clamp(1, 24 * 31);
        let from = now - i64::from(hours) * 3600;

        // Merges with the time since the lane was queued.
        let (mut added, mut waits) = (BTreeMap::<String, Ts>::new(), Vec::new());
        let mut days: BTreeMap<i64, (u32, u32)> = BTreeMap::new();
        let (mut merges, mut commits) = (0, 0);
        let (mut when, mut ranges) = (Vec::new(), Vec::new());
        let offset = tokio::task::spawn_blocking(local_offset).await?;
        let date = |ts: Ts| (ts + offset).div_euclid(86_400);
        let week = now - 7 * 86_400;
        let events: Vec<(Ts, String, serde_json::Value)> = self
            .db
            .queue_events(week.min(from))
            .await?
            .into_iter()
            .map(|(ts, kind, detail)| (ts, kind, serde_json::from_str(&detail).unwrap_or_default()))
            .collect();
        // What the queue only tried in shadow mode moved no ref: not a merge.
        // (The verdict follows its `queue.merged` in the log.)
        let shadow: std::collections::BTreeSet<&str> = events
            .iter()
            .filter(|(_, k, _)| k == "queue.shadow-verdict")
            .filter_map(|(_, _, v)| v["to"].as_str())
            .collect();
        for (ts, kind, v) in &events {
            let (ts, v) = (*ts, v);
            if kind == "queue.shadow-verdict" {
                continue;
            }
            if kind == "queue.merged" && v["main"].as_str().is_some_and(|m| shadow.contains(m)) {
                continue;
            }
            if kind == "queue.add" {
                if let Some(l) = v["lane"].as_str() {
                    added.entry(l.to_string()).or_insert(ts);
                }
                continue;
            }
            if let (Some(base), Some(main)) = (v["base"].as_str(), v["main"].as_str()) {
                when.push(ts);
                ranges.push((base.to_string(), main.to_string()));
            }
            for l in v["lanes"].as_array().into_iter().flatten() {
                let queued = l["lane"].as_str().and_then(|l| added.remove(l));
                days.entry(date(ts)).or_default().0 += 1;
                if ts >= from {
                    merges += 1;
                    waits.extend(queued.map(|q| ts - q));
                }
            }
        }
        if let (false, Some(dir)) = (ranges.is_empty(), self.cfg.queue.git_dir.clone()) {
            let ask = move || commits_of(&Git::new(dir), &ranges);
            let counts = tokio::task::spawn_blocking(ask).await?;
            for (ts, n) in when.into_iter().zip(counts) {
                days.entry(date(ts)).or_default().1 += n;
                if ts >= from {
                    commits += n;
                }
            }
        }
        let today = date(now);
        let live = self.db.first_event("queue.fast-forward").await?.map(date);
        let per_day = (today - 6..=today)
            .map(|d| {
                let (merges, commits) = days.get(&d).copied().unwrap_or_default();
                FlowDay {
                    day: d * 86_400,
                    merges,
                    commits,
                    before_fleetci: live.is_some_and(|l| d < l),
                }
            })
            .collect();

        // Machine time.
        let mut spent: BTreeMap<&str, i64> = BTreeMap::new();
        for (job, meta, secs) in self.db.machine_time(from, now).await? {
            *spent.entry(purpose(&job, &meta)).or_default() += secs;
        }
        let total: i64 = spent.values().sum();
        let mut time: Vec<FlowShare> = spent
            .into_iter()
            .map(|(what, s)| FlowShare {
                what: what.to_string(),
                hours: s as f64 / 3600.0,
                percent: 100.0 * s as f64 / total.max(1) as f64,
            })
            .collect();
        time.sort_by(|a, b| b.hours.total_cmp(&a.hours));

        // What waits now.
        let (mut lanes, mut oldest) = (BTreeMap::<String, FlowLane>::new(), None);
        {
            let eng = self.engine.lock().await;
            for j in eng.jobs.values() {
                let name = match class_of(j) {
                    PriorityClass::Queue => "(merge queue)".to_string(),
                    // A run without a lane name is called by its commit.
                    _ => j
                        .meta
                        .lane
                        .clone()
                        .filter(|l| l != j.job.spec.sha.short())
                        .unwrap_or_else(|| "(no lane name)".to_string()),
                };
                let l = lanes.entry(name.clone()).or_insert_with(|| FlowLane {
                    lane: name,
                    running: 0,
                    queued: 0,
                });
                if j.shown().state == JobState::Running {
                    l.running += 1;
                } else {
                    l.queued += 1;
                }
                for t in j.tasks.values().filter(|t| t.state == TaskState::Queued) {
                    if oldest.as_ref().is_none_or(|(at, _)| t.created < *at) {
                        oldest = Some((t.created, t.id().clone()));
                    }
                }
            }
        }
        let oldest = match oldest {
            None => None,
            Some((since, task)) => {
                let job = task.as_str().split(".t").next().unwrap_or_default();
                let rec = self.job_rec(&job.into()).await.ok();
                let why = match &rec {
                    Some(r) => self.waits_of(r).await.remove(&task),
                    None => None,
                };
                Some(FlowWait {
                    kind: rec
                        .and_then(|r| r.tasks.get(&task).map(|t| t.spec.kind))
                        .map(|k| wire_name(&k))
                        .unwrap_or_default(),
                    task,
                    waiting_s: now - since,
                    why: why.unwrap_or_default(),
                })
            }
        };
        let mut lanes: Vec<FlowLane> = lanes.into_values().collect();
        lanes.sort_by_key(|l| (std::cmp::Reverse(l.running + l.queued), l.lane.clone()));
        Ok(FlowReport {
            hours,
            merges,
            commits,
            per_day,
            median_wait_s: median(waits),
            time,
            oldest,
            lanes,
            stands: self.queue_stands().await?,
        })
    }

    /// Since when the queue has had work and not moved. `None` without work,
    /// or when somebody has stopped it.
    async fn queue_idle_since(&self, st: &fleet_proto::QueueStatus) -> Result<Option<Ts>> {
        if st.view.paused || st.mode == "off" {
            return Ok(None);
        }
        // An empty queue does not stand: time counts from the first lane.
        let open = |e: &&fleet_proto::QueueEntry| {
            matches!(e.state, EntryState::Waiting | EntryState::Testing)
        };
        let Some(first) = st.view.entries.iter().filter(open).map(|e| e.added).min() else {
            return Ok(None);
        };
        Ok(self.db.last_event(MOVES).await?.max(Some(first)))
    }

    /// Set when the merge queue has not moved for too long, with the reason.
    async fn queue_stands(&self) -> Result<Option<String>> {
        let st = self.queue_status().await?;
        let now = self.clock.now();
        let since = match self.queue_idle_since(&st).await? {
            Some(t) if now - t >= STANDS_S => t,
            _ => return Ok(None),
        };
        let mut text = format!(
            "the merge queue has not moved for {} min",
            (now - since) / 60
        );
        let Some(stage) = st.view.train.as_ref().and_then(|t| t.stages.first()) else {
            return Ok(Some(text + ": lanes wait and nothing is under test"));
        };
        text += &format!(": [{}]", stage.lanes.join(" "));
        if let Some(id) = &stage.job {
            text += &format!(" {id}");
            if let Ok(rec) = self.job_rec(id).await {
                if let Some(why) = self.job_waits(&rec).await {
                    text += &format!(" {why}");
                }
            }
        }
        Ok(Some(text))
    }

    /// One alert each time the queue comes to a stand.
    pub(crate) async fn watch_queue(&self) -> Result<()> {
        let stands = self.queue_stands().await?;
        *self.queue_stands.lock().expect("not poisoned") = stands.clone();
        let Some(text) = stands else {
            return Ok(());
        };
        let last = self.db.last_event(MOVES).await?.unwrap_or(0).to_string();
        if self.db.kv_get(KV_STANDS).await?.as_deref() == Some(last.as_str()) {
            return Ok(());
        }
        self.db.kv_set(KV_STANDS, &last).await?;
        let detail = json!({ "message": text });
        self.emit("alert.queue-stands", None, "queue", detail)
            .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::offset_of;

    #[test]
    fn the_offset_of_the_time_zone() {
        assert_eq!(offset_of("-0300"), Some(-10_800));
        assert_eq!(offset_of("+0545"), Some(20_700));
        assert_eq!(offset_of("+0000"), Some(0));
        assert_eq!((offset_of(""), offset_of("UTC")), (None, None));
    }
}
