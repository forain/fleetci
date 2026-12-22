//! How long the open tasks of a job still take, for people to read. All of
//! it comes from recorded runs: without history there is no number, and the
//! scheduler never uses these.

use super::types::{JobRec, TaskRow};
use super::Engine;
use crate::hub::Core;
use fleet_proto::{
    Accel, Job, MachineId, MachineState, MachineView, TaskId, TaskKind, TaskSpec, Ts,
};
use fleet_sched::estimate::EstimateSource;
use fleet_sched::{Estimator, HostClass};
use std::collections::{BTreeMap, BTreeSet};

/// What a test shard takes beside its commands: checking the images, the
/// first boot, the summary. Measured: 13 to 30 s.
const SHARD_OVERHEAD_S: f64 = 25.0;

/// Time of one task as a person wants to see it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Timing {
    /// What the whole task should take where it runs or will run.
    pub estimate_s: Option<f64>,
    /// What is left of it. `None` when unknown.
    pub remaining_s: Option<f64>,
    /// It has already run longer than expected.
    pub late: bool,
    pub commands_done: u32,
}

/// The times of a job.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct JobTiming {
    pub tasks: BTreeMap<TaskId, Timing>,
    pub remaining_s: Option<f64>,
    pub late: bool,
}

/// One open task for [`finish_after`].
struct Item {
    id: TaskId,
    build: bool,
    running: bool,
    /// Machine and seconds left there, for every machine it may run on.
    options: Vec<(MachineId, f64)>,
    after: Vec<TaskId>,
    /// Seconds before which the scheduler does not expect it to start: the
    /// work of other jobs before it, a machine that empties, or the pause
    /// before one may be emptied again.
    not_before: f64,
    /// It runs while nothing else runs on its machine: `not_before` is when
    /// that is, and it takes no place beside others.
    alone: bool,
}

/// Room on a machine for one sort of task: when each place becomes free.
type Places = BTreeMap<(MachineId, bool), Vec<f64>>;

fn earliest(places: &[f64]) -> usize {
    let mut best = 0;
    for (i, t) in places.iter().enumerate() {
        if *t < places[best] {
            best = i;
        }
    }
    best
}

/// Seconds until all `items` are done when every machine fills its places
/// as they become free, longest task first. `None` when an item has nowhere
/// to run or waits for something that never ends.
fn finish_after(mut items: Vec<Item>, mut places: Places) -> Option<f64> {
    let mut done: BTreeMap<TaskId, f64> = BTreeMap::new();
    let open: BTreeSet<TaskId> = items.iter().map(|i| i.id.clone()).collect();
    items.sort_by(|a, b| {
        let len = |i: &Item| i.options.first().map_or(0.0, |o| o.1);
        b.running
            .cmp(&a.running)
            .then(len(b).total_cmp(&len(a)))
            .then(a.id.cmp(&b.id))
    });
    while !items.is_empty() {
        let next = items.iter().position(|i| {
            i.after
                .iter()
                .all(|d| done.contains_key(d) || !open.contains(d))
        })?;
        let item = items.remove(next);
        let ready = item
            .after
            .iter()
            .filter_map(|d| done.get(d))
            .fold(item.not_before, |a: f64, b| a.max(*b));
        let end = if item.running {
            // Its place is already taken in `places`.
            item.options.first()?.1
        } else if item.alone {
            ready + item.options.first()?.1
        } else {
            let (machine, place, end) = item
                .options
                .iter()
                .filter_map(|(m, secs)| {
                    let p = places.get(&(m.clone(), item.build))?;
                    let i = (!p.is_empty()).then(|| earliest(p))?;
                    Some((m.clone(), i, p[i].max(ready) + secs))
                })
                .min_by(|a, b| a.2.total_cmp(&b.2))?;
            places.get_mut(&(machine, item.build)).expect("found above")[place] = end;
            end
        };
        done.insert(item.id, end);
    }
    Some(done.values().fold(0.0, |a: f64, b| a.max(*b)))
}

impl Engine {
    /// Expected seconds of `spec` on `machine`, without the commands in
    /// `skip`. `None` unless recorded runs back it.
    fn expected_s(
        &self,
        core: &Core,
        spec: &TaskSpec,
        machine: &MachineId,
        accel: Option<Accel>,
        skip: &BTreeSet<String>,
    ) -> Option<f64> {
        let est = Estimator::new(&self.history, &self.speeds, &core.cfg.admission);
        let class = core
            .cfg
            .machine(machine)
            .map(|c| c.host_class())
            .unwrap_or_else(|| HostClass::new(machine.to_string()));
        if spec.commands.is_empty() {
            let e = est.task(spec, machine, &class, None);
            return (e.source != EstimateSource::Default).then_some(e.seconds);
        }
        let speed = fleet_sched::SpeedClass::of(spec, accel);
        let (mut total, mut unknown) = (SHARD_OVERHEAD_S, 0);
        for c in &spec.commands {
            let e = est.command(&c.name, machine, &class, accel, speed);
            unknown += usize::from(e.source == EstimateSource::Default);
            if !skip.contains(&c.name) {
                total += e.seconds * f64::from(c.repeat.max(1));
            }
        }
        // A few new commands among known ones do not spoil the sum.
        (unknown * 5 <= spec.commands.len()).then_some(total)
    }

    fn timing(
        &self,
        core: &Core,
        t: &TaskRow,
        machine: &MachineId,
        accel: Option<Accel>,
        done: &BTreeSet<String>,
        now: Ts,
    ) -> Timing {
        let none = BTreeSet::new();
        let whole = self.expected_s(core, &t.spec, machine, accel, &none);
        let elapsed = t
            .started
            .filter(|_| t.is_active())
            .map(|s| (now - s).max(0) as f64);
        let mut out = Timing {
            estimate_s: whole,
            remaining_s: whole,
            late: false,
            commands_done: done.len() as u32,
        };
        if let (Some(whole), Some(elapsed)) = (whole, elapsed) {
            out.late = elapsed > whole;
            let mut left = whole - elapsed;
            if !done.is_empty() {
                // Commands that ended say more than the clock does.
                left = self
                    .expected_s(core, &t.spec, machine, accel, done)
                    .map_or(left, |s| s - SHARD_OVERHEAD_S);
            }
            // Late: nobody knows how much longer. A tenth of the task keeps
            // its place taken for other jobs; it is not shown to anyone.
            out.remaining_s = Some(left.max(whole * 0.1));
        }
        out
    }
}

fn accel_on(machine: &MachineView, spec: &TaskSpec) -> Option<Accel> {
    let caps = &machine.info.as_ref()?.guest_caps;
    spec.requirements.accel.iter().copied().find(|a| {
        caps.iter()
            .any(|c| c.accel == *a && c.arch == spec.requirements.arch)
    })
}

impl Core {
    /// The times of an open job. Empty for a job that has ended.
    pub(crate) async fn job_timing(
        &self,
        rec: &JobRec,
        done: &BTreeMap<TaskId, BTreeSet<String>>,
    ) -> JobTiming {
        let mut out = JobTiming::default();
        if !rec.tasks.values().any(|t| t.is_open()) {
            return out;
        }
        let now = self.now();
        let machines = self.machines().await;
        let view = |m: &MachineId| machines.iter().find(|v| &v.id == m);
        let none = BTreeSet::new();
        let eng = self.engine.lock().await;

        let mut places: Places = BTreeMap::new();
        for m in &machines {
            let p = &m.policy;
            let room = |n: u32| vec![0.0; n.max(1) as usize];
            places.insert((m.id.clone(), false), room(p.max_guests));
            places.insert((m.id.clone(), true), room(p.max_parallel_builds));
        }
        // Tasks of every job hold places until they end.
        for t in eng.all_tasks().filter(|t| t.is_active()) {
            let Some(m) = t.machine.as_ref().and_then(view) else {
                continue;
            };
            let d = done.get(t.id()).unwrap_or(&none);
            let left = eng
                .timing(self, t, &m.id, accel_on(m, &t.spec), d, now)
                .remaining_s;
            let build = t.spec.kind == TaskKind::Build;
            if let Some(p) = places.get_mut(&(m.id.clone(), build)) {
                let i = earliest(p);
                p[i] = p[i].max(left.unwrap_or(0.0));
            }
        }

        let mut items = Vec::new();
        let mut known = true;
        for t in rec.tasks.values().filter(|t| t.is_open()) {
            let d = done.get(t.id()).unwrap_or(&none);
            let fixed = t.machine.as_ref().or(t.meta.bound.as_ref()).or(t
                .spec
                .requirements
                .pin
                .as_ref());
            let hosts: Vec<&MachineView> = match fixed {
                Some(m) => view(m).into_iter().collect(),
                None => {
                    let tag = match t.spec.kind {
                        TaskKind::Build => super::builder_tag(t.spec.requirements.arch),
                        _ => super::tester_tag(t.spec.requirements.arch),
                    };
                    let check = t.spec.kind == TaskKind::Check;
                    machines
                        .iter()
                        .filter(|m| m.state == MachineState::Online)
                        .filter(|m| check || m.tags.contains(&tag))
                        .filter(|m| super::extra::configured(m, &t.spec))
                        .collect()
                }
            };
            let times: Vec<(MachineId, Timing)> = hosts
                .into_iter()
                .map(|m| {
                    let x = eng.timing(self, t, &m.id, accel_on(m, &t.spec), d, now);
                    (m.id.clone(), x)
                })
                .collect();
            let best = times
                .iter()
                .filter(|(_, x)| x.remaining_s.is_some())
                .min_by(|a, b| {
                    let s = |x: &Timing| x.remaining_s.unwrap_or(f64::INFINITY);
                    s(&a.1).total_cmp(&s(&b.1))
                })
                .map(|(_, x)| *x);
            let mut shown = best.unwrap_or(Timing {
                commands_done: d.len() as u32,
                ..Timing::default()
            });
            // Planning takes seconds, but what follows is not known yet.
            known &= best.is_some() && t.spec.kind != TaskKind::Plan;
            let alone = fleet_sched::state::is_quiet_shard(&t.spec) && !t.is_active();
            let wait = eng.waiting.get(t.id()).filter(|_| !t.is_active());
            let not_before = wait.and_then(|w| w.est_start_s);
            // Without a machine in sight nobody knows when it starts.
            known &= !(alone && wait.is_some() && not_before.is_none());
            out.late |= shown.late;
            if shown.late && d.is_empty() {
                shown.remaining_s = None;
                known = false;
            }
            out.tasks.insert(t.id().clone(), shown);
            items.push(Item {
                id: t.id().clone(),
                build: t.spec.kind == TaskKind::Build,
                running: t.is_active(),
                not_before: not_before.unwrap_or(0.0),
                alone,
                options: times
                    .into_iter()
                    .filter(|(m, _)| {
                        let host = wait.filter(|_| alone).and_then(|w| w.intended.as_ref());
                        host.is_none_or(|h| h == m)
                    })
                    .filter_map(|(m, x)| x.remaining_s.map(|s| (m, s)))
                    .collect(),
                after: t
                    .spec
                    .depends_on
                    .iter()
                    .chain(&t.meta.wait_for)
                    .cloned()
                    .collect(),
            });
        }
        if known {
            out.remaining_s = finish_after(items, places);
        }
        out
    }

    /// Which commands of each running task have ended.
    pub(crate) async fn commands_done(
        &self,
        job: &Job,
    ) -> anyhow::Result<BTreeMap<TaskId, BTreeSet<String>>> {
        let mut out: BTreeMap<TaskId, BTreeSet<String>> = BTreeMap::new();
        for row in self.db.commands_of_job(&job.id).await? {
            out.entry(row.task).or_default().insert(row.result.name);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, build: bool, running: bool, on: &[(&str, f64)], after: &[&str]) -> Item {
        Item {
            id: id.into(),
            build,
            running,
            options: on.iter().map(|(m, s)| (MachineId::from(*m), *s)).collect(),
            after: after.iter().map(|a| TaskId::from(*a)).collect(),
            not_before: 0.0,
            alone: false,
        }
    }

    fn places(p: &[(&str, bool, &[f64])]) -> Places {
        p.iter()
            .map(|(m, b, f)| ((MachineId::from(*m), *b), f.to_vec()))
            .collect()
    }

    #[test]
    fn tests_wait_for_their_build_and_share_the_places() {
        // A build with 100 s left, then four tests of 60 s in two places.
        let mut items = vec![item("b", true, true, &[("desktop", 100.0)], &[])];
        for i in 0..4 {
            items.push(item(
                &format!("t{i}"),
                false,
                false,
                &[("desktop", 60.0)],
                &["b"],
            ));
        }
        let p = places(&[("desktop", true, &[100.0]), ("desktop", false, &[0.0, 0.0])]);
        assert_eq!(finish_after(items, p), Some(220.0));
    }

    #[test]
    fn a_task_goes_where_it_ends_first() {
        // The faster machine is busy for 500 s.
        let items = vec![item(
            "t",
            false,
            false,
            &[("mac", 50.0), ("desktop", 200.0)],
            &[],
        )];
        let p = places(&[("mac", false, &[500.0]), ("desktop", false, &[0.0])]);
        assert_eq!(finish_after(items, p), Some(200.0));
    }

    #[test]
    fn a_dependency_that_has_ended_costs_nothing() {
        let items = vec![item("t", false, false, &[("mac", 50.0)], &["gone"])];
        assert_eq!(
            finish_after(items, places(&[("mac", false, &[0.0])])),
            Some(50.0)
        );
    }

    #[test]
    fn no_machine_or_a_circle_gives_no_number() {
        let p = || places(&[("mac", false, &[0.0])]);
        assert_eq!(
            finish_after(vec![item("t", false, false, &[], &[])], p()),
            None
        );
        let circle = vec![
            item("a", false, false, &[("mac", 1.0)], &["b"]),
            item("b", false, false, &[("mac", 1.0)], &["a"]),
        ];
        assert_eq!(finish_after(circle, p()), None);
    }
}
