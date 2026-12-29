//! Replays a recorded stretch of a real fleet: its machines, jobs, queue
//! entries and measured times, as one JSON file.
//!
//! The file is made from a copy of the server's database and is private;
//! nothing of it belongs into the repository.

use crate::engine::{Needs, Sim, SimConfig};
use crate::fleet::{FleetModel, MachineModel};
use crate::workload::DurationSample;
use crate::workload::{EntryInput, JobInput, Truth, Workload};
use fleet_proto::{Accel, Arch, PlannedCommand, Ts};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// One measured time: what a command takes on a class of machines.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Measured {
    pub command: String,
    pub arch: Arch,
    pub class: String,
    pub accel: Accel,
    pub seconds: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Night {
    pub machines: Vec<MachineModel>,
    pub jobs: Vec<JobInput>,
    pub entries: Vec<EntryInput>,
    pub queue_commands: BTreeMap<Arch, Vec<PlannedCommand>>,
    pub queue_exclusive: BTreeSet<String>,
    pub measured: Vec<Measured>,
    /// What the scheduler had recorded when the stretch began.
    pub known: Vec<DurationSample>,
    pub build_s: BTreeMap<Arch, f64>,
    #[serde(default)]
    pub needs: Needs,
}

/// Which rules the replay runs with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rules {
    /// Those up to 0.2.6.
    Before,
    /// The merge queue first, and disk and memory counted right.
    QueueFirst,
    /// ... and at most two jobs and eight shards per lane.
    LaneLimits,
}

/// What a replay gave.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NightReport {
    pub merged: usize,
    /// Hours from the first queue entry to the last merge.
    pub hours: f64,
    pub merges_per_hour: f64,
    pub mean_wait_min: f64,
    pub jobs_done: usize,
    pub mean_job_min: f64,
    /// Lane tasks stopped, and the hours they had run.
    pub stopped: u32,
    pub stopped_h: f64,
    /// Must be 0: see [`Sim::standstills`].
    pub standstills: u32,
}

impl Night {
    pub fn run(&self, rules: Rules, seed: u64) -> Sim {
        self.run_with(rules, seed, &Default::default(), &Default::default())
    }

    /// [`Night::run`] with single settings of the scheduler and of the
    /// merge queue changed.
    pub fn run_with(
        &self,
        rules: Rules,
        seed: u64,
        set: &serde_json::Map<String, serde_json::Value>,
        queue: &serde_json::Map<String, serde_json::Value>,
    ) -> Sim {
        let mut truth = Truth::new(30.0);
        for m in &self.measured {
            truth.set(&m.command, m.arch, &m.class, m.accel, m.seconds);
        }
        truth.build_s = self.build_s.clone();
        let w = Workload {
            jobs: self.jobs.clone(),
            entries: self.entries.clone(),
            queue_commands: self.queue_commands.clone(),
            queue_exclusive: self.queue_exclusive.clone(),
            truth,
            samples: self.known.clone(),
            ..Default::default()
        };
        let mut cfg = SimConfig {
            seed,
            needs: self.needs,
            command_cap_s: Some(3600),
            ..Default::default()
        };
        if rules == Rules::Before {
            cfg.sched.before_0_2_7();
        }
        if rules == Rules::LaneLimits {
            cfg.lane_jobs = 2;
            cfg.lane_shards = 8;
        }
        if !set.is_empty() {
            let mut v = serde_json::to_value(&cfg.sched).expect("plain data");
            for (k, x) in set {
                v[k] = x.clone();
            }
            cfg.sched = serde_json::from_value(v).expect("settings of the scheduler");
        }
        if !queue.is_empty() {
            let mut v = serde_json::to_value(&cfg.queue).expect("plain data");
            for (k, x) in queue {
                v[k] = x.clone();
            }
            cfg.queue = serde_json::from_value(v).expect("settings of the merge queue");
        }
        let fleet = FleetModel {
            machines: self.machines.clone(),
            availability: vec![],
        };
        let mut sim = Sim::new(&fleet, w, cfg);
        sim.run();
        sim
    }

    pub fn report(&self, sim: &Sim) -> NightReport {
        let waits = sim.merge_waits();
        let first: Ts = self.entries.iter().map(|e| e.arrival).min().unwrap_or(0);
        let last = waits.iter().map(|w| w.1).max().unwrap_or(first);
        let hours = (last - first) as f64 / 3600.0;
        let mean = |x: &[f64]| x.iter().sum::<f64>() / x.len().max(1) as f64 / 60.0;
        let wait: Vec<f64> = waits.iter().map(|w| w.0 as f64).collect();
        let kept: BTreeSet<&str> = self
            .jobs
            .iter()
            .filter(|j| j.cancel_at.is_none())
            .map(|j| j.name.as_str())
            .collect();
        let jobs: Vec<f64> = sim
            .jobs()
            .iter()
            .filter(|j| kept.contains(j.name.as_str()))
            .filter_map(|j| Some((j.finished? - j.created) as f64))
            .collect();
        NightReport {
            merged: waits.len(),
            hours,
            merges_per_hour: waits.len() as f64 / hours.max(0.01),
            mean_wait_min: mean(&wait),
            jobs_done: jobs.len(),
            mean_job_min: mean(&jobs),
            stopped: sim.stopped.0,
            stopped_h: sim.stopped.1 / 3600.0,
            standstills: sim.standstills,
        }
    }
}
