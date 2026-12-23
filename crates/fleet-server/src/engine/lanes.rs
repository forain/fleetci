//! What one lane may take of the fleet, and what tasks really use.
//!
//! **Lane limits.** Each lane run belongs to a lane: the one it names, else
//! its card, else the lane branch its commit is on, else the commit. Of a
//! lane's open runs only the first `lanes.max_open_jobs` are worked on; the
//! others keep all their tasks queued and say so. And at most
//! `lanes.max_running_shards` of its shards run at once, and more only on
//! machines that are still free when everything else has its place. Those
//! are the first to be stopped when other work wants the machine.
//!
//! **Disk.** Tasks declare the most they could need. What they did use is
//! measured on those that ran without another task beside them, from the
//! free space their machine reported, and the scheduler then goes by that.

use super::base::class_of;
use super::types::{JobMeta, JobRec, TaskRow};
use super::Engine;
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{
    JobId, JobKind, JobSpec, JobState, MachineId, PriorityClass, TaskId, TaskKind, Ts,
};
use fleet_sched::state::LaneRoom;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

const KV_DISK: &str = "disk_use";
/// Measurements kept per kind of task, and needed before they count.
const DISK_KEEP: usize = 50;
const DISK_MIN: usize = 10;
/// No task is taken to need less than this.
const DISK_FLOOR_MB: u64 = 512;

/// MB used by tasks that ran alone, newest last, by kind.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DiskUse(BTreeMap<String, Vec<u64>>);

/// The shards of a lane that hold a machine.
fn running_shards<'a>(eng: &'a Engine, lane: &'a str) -> impl Iterator<Item = &'a TaskRow> {
    eng.jobs
        .values()
        .filter(move |j| lane_of(j) == Some(lane))
        .flat_map(|j| j.tasks.values())
        .filter(|t| t.is_active() && t.spec.kind == TaskKind::TestShard)
}

impl DiskUse {
    fn add(&mut self, kind: TaskKind, mb: u64) {
        let v = self.0.entry(super::types::wire_name(&kind)).or_default();
        v.push(mb);
        if v.len() > DISK_KEEP {
            v.remove(0);
        }
    }

    /// What a task of the kind should be taken to need: nine in ten used
    /// less, and a quarter on top; never more than it declares.
    pub fn need_mb(&self, kind: TaskKind, declared: u64) -> u64 {
        let Some(v) = self
            .0
            .get(&super::types::wire_name(&kind))
            .filter(|v| v.len() >= DISK_MIN)
        else {
            return declared;
        };
        let mut v = v.clone();
        v.sort_unstable();
        let p90 = v[(v.len() * 9 / 10).min(v.len() - 1)];
        (p90 + p90 / 4).max(DISK_FLOOR_MB).min(declared)
    }
}

/// The lane of a job the limits are for.
pub(crate) fn lane_of(j: &JobRec) -> Option<&str> {
    let limited = j.job.spec.kind == JobKind::LaneRun && class_of(j) == PriorityClass::Lane;
    j.meta.lane.as_deref().filter(|_| limited)
}

impl Core {
    /// Names the lane of a new job, for the limits.
    pub(super) async fn name_lane(&self, spec: &JobSpec, meta: &mut JobMeta) {
        if spec.kind != JobKind::LaneRun || meta.base_of.is_some() || meta.lane.is_some() {
            return;
        }
        let given = spec.lane.clone().or_else(|| spec.card_key.clone());
        let name = match (given, self.git()) {
            (Some(l), _) => Some(l),
            (None, Ok(git)) => {
                let prefix = self.cfg.queue.lane_ref_prefix.clone();
                let sha = spec.sha.clone();
                let find = move || git.branch_of(&prefix, &sha);
                tokio::task::spawn_blocking(find).await.unwrap_or(None)
            }
            _ => None,
        };
        meta.lane = Some(name.unwrap_or_else(|| spec.sha.short().to_string()));
    }

    /// Jobs over the limit of their lane, with the reason. Those that have
    /// begun go first, then by priority and age.
    pub(crate) fn held_jobs(&self, eng: &Engine) -> BTreeMap<JobId, String> {
        let max = self.cfg.lanes.max_open_jobs as usize;
        let mut held = BTreeMap::new();
        if max == 0 {
            return held;
        }
        let mut by_lane: BTreeMap<&str, Vec<&JobRec>> = BTreeMap::new();
        for j in eng.jobs.values() {
            if let Some(l) = lane_of(j) {
                by_lane.entry(l).or_default().push(j);
            }
        }
        for (lane, mut jobs) in by_lane.into_iter().filter(|(_, j)| j.len() > max) {
            jobs.sort_by_key(|j| {
                let begun = j.job.state != JobState::Queued;
                (!begun, -j.job.spec.priority, j.job.created, &j.job.id)
            });
            let first: Vec<&str> = jobs[..max].iter().map(|j| j.job.id.as_str()).collect();
            let why = format!("lane limit: {} of {lane} go first", first.join(", "));
            for j in &jobs[max..] {
                held.insert(j.job.id.clone(), why.clone());
            }
        }
        held
    }

    /// How many more shards each lane may start.
    pub(crate) fn lane_room(&self, eng: &Engine, j: &JobRec) -> Option<LaneRoom> {
        let max = self.cfg.lanes.max_running_shards;
        let lane = lane_of(j).filter(|_| max > 0)?;
        let running = running_shards(eng, lane).count() as u32;
        Some(LaneRoom {
            name: lane.to_string(),
            shards: max.saturating_sub(running),
            running,
            extra: running.saturating_sub(max),
        })
    }

    /// The shards that run beyond the limit of their lane: of those that
    /// started that way the youngest, as many as there are too many.
    pub(crate) fn extra_shards(&self, eng: &Engine) -> BTreeSet<TaskId> {
        let max = self.cfg.lanes.max_running_shards as usize;
        let lanes: BTreeSet<&str> = eng.jobs.values().filter_map(lane_of).collect();
        let mut extra = BTreeSet::new();
        for lane in lanes.into_iter().filter(|_| max > 0) {
            let over = running_shards(eng, lane).count().saturating_sub(max);
            let mut late: Vec<&TaskRow> =
                running_shards(eng, lane).filter(|t| t.meta.extra).collect();
            late.sort_by_key(|t| std::cmp::Reverse((t.started.unwrap_or(Ts::MAX), t.id())));
            extra.extend(late.iter().take(over).map(|t| t.id().clone()));
        }
        extra
    }

    pub(super) async fn load_disk_use(&self) -> Result<DiskUse> {
        let s = self.db.kv_get(KV_DISK).await?;
        Ok(s.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default())
    }

    /// A task starts: those that run beside another say nothing about disk.
    pub(super) fn note_beside(eng: &mut Engine, machine: &MachineId, id: &fleet_proto::TaskId) {
        let there: Vec<_> = eng
            .all_tasks()
            .filter(|t| t.is_active() && t.machine.as_ref() == Some(machine))
            .map(|t| t.id().clone())
            .collect();
        if there.iter().any(|t| t != id) {
            for t in &there {
                if let Some(t) = eng.task_mut(t) {
                    t.meta.beside = true;
                }
            }
        }
    }

    /// Learns from a task that ran alone.
    pub(super) async fn learn_disk(&self, eng: &mut Engine, t: &TaskRow, now: Ts) -> Result<()> {
        let (Some(m), Some(started)) = (&t.machine, t.started) else {
            return Ok(());
        };
        if t.meta.beside
            || !matches!(
                t.spec.kind,
                TaskKind::TestShard | TaskKind::Build | TaskKind::FetchArtifact
            )
        {
            return Ok(());
        }
        let free = self.db.free_disk(m, started - 60, now).await?;
        let Some((_, before)) = free.iter().rev().find(|(ts, _)| *ts <= started) else {
            return Ok(());
        };
        let during = free.iter().filter(|(ts, _)| *ts > started).map(|x| x.1);
        let Some(low) = during.min() else {
            return Ok(());
        };
        eng.disk_use.add(t.spec.kind, before.saturating_sub(low));
        let text = serde_json::to_string(&eng.disk_use)?;
        self.db.kv_set(KV_DISK, &text).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_use_counts_once_there_is_enough_of_it() {
        let mut u = DiskUse::default();
        let shard = TaskKind::TestShard;
        for i in 0..9 {
            u.add(shard, 100 + i);
        }
        assert_eq!(u.need_mb(shard, 4096), 4096);
        u.add(shard, 2000);
        assert_eq!(u.need_mb(shard, 4096), 2500);
        assert_eq!(u.need_mb(shard, 1000), 1000, "never more than declared");
        for _ in 0..DISK_KEEP {
            u.add(shard, 10);
        }
        assert_eq!(u.need_mb(shard, 4096), DISK_FLOOR_MB);
        assert_eq!(u.need_mb(TaskKind::Build, 20_000), 20_000);
    }
}
