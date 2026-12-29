//! Nothing eligible sits idle beside waiting work: the recorded stall of
//! 2026-12-22 as a regression test, and a property test over random fleets.

use crate::state::PrepNeeds;
use crate::testkit::*;
use crate::*;
use fleet_proto::{Arch, BuildKey, Exclusive, MachineId, PriorityClass, TaskId, TaskKind, Ts};
use std::collections::{BTreeMap, BTreeSet};

/// The scheduler's snapshot from the stall, without names, paths and
/// commits. pi2 had 19.4 GB free; its reserve plus a whole image set is
/// 19.5 GB. The laptop was as little short of room for a build.
fn stall() -> SchedState {
    serde_json::from_str(include_str!("stall.json")).expect("the fixture")
}

/// The state without the preparing tasks: how the shards are placed anew.
fn shards_only(mut s: SchedState) -> SchedState {
    s.queued.retain(|q| q.spec.kind == TaskKind::TestShard);
    s
}

fn on(p: &Plan, task: &str) -> Option<String> {
    let waits = || p.waiting_for(task).and_then(|w| w.intended.as_ref());
    p.placed_on(task).or_else(waits).map(|m| m.to_string())
}

#[test]
fn no_shard_goes_where_its_images_have_no_room() {
    let s = shards_only(stall());
    let p = plan(&s);
    for d in &p.decisions {
        if let Decision::Place { task, machine, .. } = d {
            assert_ne!(machine.as_str(), "pi2", "{task}");
            assert_ne!(machine.as_str(), "laptop", "{task}");
        }
    }
    // The queue batch has a place, and is served before the lane runs.
    for t in ["j-000187.t29", "j-000187.t41"] {
        assert!(on(&p, t).is_some(), "{t}: {:?}", p.waiting_for(t));
    }

    // With the need of a transfer that only sends what differs, pi2 has room
    // for it.
    let mut s = s;
    s.prep.fetch_delta_disk_mb = 2048;
    s.hosts.retain(|h| h.id().as_str() == "pi2");
    let p = plan(&s);
    assert_eq!(p.placed_on("j-000187.t29"), Some(&"pi2".into()));
}

#[test]
fn what_nobody_can_take_is_named_with_the_idle_machine() {
    let p = plan(&stall());
    let named = |task: &str| -> Vec<(String, String)> {
        p.stalled
            .iter()
            .filter(|s| s.task.as_str() == task)
            .map(|s| (s.machine.to_string(), s.why.to_string()))
            .collect()
    };
    let fetch = named("j-000187.t37");
    assert_eq!(fetch.len(), 1, "{:?}", p.stalled);
    assert_eq!(fetch[0].0, "pi2");
    assert!(
        fetch[0].1.contains("lacks disk: 18.9 GB free, 19.0 GB"),
        "{fetch:?}"
    );
    // Two shards for pi1 only, with commands pi1 may not run.
    for (task, command) in [
        ("j-000166.t3", "host:portalshottest.py"),
        ("j-000166.t4", "host:blanktest.py"),
    ] {
        let why = named(task);
        assert_eq!((why.len(), why[0].0.as_str()), (1, "pi1"), "{why:?}");
        assert!(
            why[0].1.contains(&format!("may not run {command}")),
            "{why:?}"
        );
    }
}

// ---- the property

struct Rng(u64);

impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % n
    }
    fn one_in(&mut self, n: u64) -> bool {
        self.next(n) == 0
    }
}

const TICK: Ts = 10;
const NEEDS: PrepNeeds = PrepNeeds {
    build_disk_mb: 10_240,
    fetch_disk_mb: 7_168,
    fetch_delta_disk_mb: 2_048,
};

/// A small stand-in for the server: it places what the plan says, binds
/// shards to the build or transfer they need, and frees them again when no
/// machine can start that.
struct World {
    state: SchedState,
    /// Bound shards: the task, its machine, the preparing task, since when.
    bound: Vec<(QueuedTask, MachineId, TaskId, Ts)>,
    ends: BTreeMap<TaskId, Ts>,
    refused: Vec<(TaskId, MachineId, Ts)>,
    preps: u32,
    started: BTreeMap<TaskId, Ts>,
}

impl World {
    fn free_disk(&mut self, host: usize, mb: u64) {
        snap(&mut self.state.hosts[host]).disks[0].free_mb = mb;
    }

    fn start(&mut self, t: &QueuedTask, machine: &MachineId, run_s: f64) {
        let now = self.state.now;
        let h = self
            .state
            .hosts
            .iter_mut()
            .find(|h| h.id() == machine)
            .unwrap();
        run_on(h, t, 0);
        let a = h.active.last_mut().unwrap();
        a.started = Some(now);
        a.lease_expires = None;
        self.ends
            .insert(t.spec.id.clone(), now + run_s.ceil() as Ts);
        self.started.insert(t.spec.id.clone(), now);
    }

    fn finish_due(&mut self) {
        let now = self.state.now;
        for h in &mut self.state.hosts {
            let over: Vec<ActiveTask> = h
                .active
                .iter()
                .filter(|a| self.ends[&a.spec.id] <= now)
                .cloned()
                .collect();
            for a in over {
                h.active.retain(|x| x.spec.id != a.spec.id);
                let s = snap(h);
                s.running_tasks.retain(|x| x != &a.spec.id);
                s.guest_count -= a.spec.requirements.guests;
                s.mem_free_mb += a.spec.requirements.mem_mb;
                s.mem_used_mb -= a.spec.requirements.mem_mb;
                if matches!(a.spec.kind, TaskKind::Build | TaskKind::FetchArtifact) {
                    h.local_artifacts.push(LocalArtifact {
                        key: a.spec.key.clone().unwrap(),
                        arch: a.spec.requirements.arch,
                        board: None,
                    });
                }
            }
            // The holder of a drain ran or went elsewhere.
            let queued = &self.state.queued;
            h.leases.retain(|l| {
                queued.iter().any(|q| q.spec.id == l.holder)
                    || h.active.iter().any(|a| a.spec.id == l.holder)
            });
            snap(h).ts = now;
        }
        // Whatever waited for a build or transfer that is done now.
        let hosts = &self.state.hosts;
        let (ready, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.bound)
            .into_iter()
            .partition(|(t, m, _, _)| {
                hosts
                    .iter()
                    .any(|h| h.id() == m && h.has_artifact_of(&t.spec))
            });
        self.bound = rest;
        self.state.queued.extend(ready.into_iter().map(|b| b.0));
    }

    fn prep(&mut self, t: &QueuedTask, machine: &MachineId, image: ImageSource) -> TaskId {
        let kind = match image {
            ImageSource::BuildHere => TaskKind::Build,
            _ => TaskKind::FetchArtifact,
        };
        let same = |s: &fleet_proto::TaskSpec| {
            s.kind == kind && s.key == t.spec.key && s.requirements.pin.as_ref() == Some(machine)
        };
        let open = self.state.queued.iter().map(|q| &q.spec);
        let active = self
            .state
            .hosts
            .iter()
            .flat_map(|h| h.active.iter().map(|a| &a.spec));
        if let Some(s) = open.chain(active).find(|s| same(s)) {
            return s.id.clone();
        }
        self.preps += 1;
        let mut p = t.clone();
        p.spec.id = TaskId::new(format!("prep{}", self.preps));
        p.spec.kind = kind;
        p.spec.commands.clear();
        p.excluded_hosts.clear();
        p.avoid_hosts.clear();
        let r = &mut p.spec.requirements;
        r.accel.clear();
        r.guests = 0;
        r.exclusive = Exclusive::None;
        r.pin = Some(machine.clone());
        r.disk_mb = if kind == TaskKind::Build {
            NEEDS.build_disk_mb
        } else {
            let h = self.state.hosts.iter().find(|h| h.id() == machine).unwrap();
            NEEDS.fetch_mb(h, r.arch)
        };
        let id = p.spec.id.clone();
        self.state.queued.push(p);
        id
    }

    fn tick(&mut self) -> Plan {
        self.finish_due();
        let now = self.state.now;
        self.refused.retain(|r| r.2 > now);
        for q in &mut self.state.queued {
            q.excluded_hosts = self
                .refused
                .iter()
                .filter(|r| r.0 == q.spec.id)
                .map(|r| r.1.clone())
                .collect();
        }
        // Like the server: a transfer needs less once an image set is there.
        for i in 0..self.state.queued.len() {
            let q = &self.state.queued[i];
            if q.spec.kind == TaskKind::FetchArtifact {
                let pin = q.spec.requirements.pin.clone().unwrap();
                let h = self.state.host(&pin).unwrap();
                let mb = NEEDS.fetch_mb(h, q.spec.requirements.arch);
                self.state.queued[i].spec.requirements.disk_mb = mb;
            }
        }
        let p = plan(&self.state);
        for d in &p.decisions {
            match d {
                Decision::Place {
                    task,
                    machine,
                    image,
                    est_run_s,
                    ..
                } => {
                    let i = self.state.queued.iter().position(|q| &q.spec.id == task);
                    let t = self.state.queued.remove(i.unwrap());
                    let needs = matches!(image, ImageSource::BuildHere | ImageSource::Transfer);
                    if t.spec.kind == TaskKind::TestShard && needs {
                        let prep = self.prep(&t, machine, *image);
                        self.bound.push((t, machine.clone(), prep, now));
                    } else {
                        self.start(&t, machine, *est_run_s);
                    }
                }
                Decision::Lease {
                    task,
                    machine,
                    kind,
                } => {
                    let h = self
                        .state
                        .hosts
                        .iter_mut()
                        .find(|h| h.id() == machine)
                        .unwrap();
                    h.leases.retain(|l| !l.shards);
                    h.leases.push(crate::state::HeldLease {
                        kind: *kind,
                        holder: task.clone(),
                        expires: Ts::MAX,
                        since: now,
                        shards: true,
                        class: None,
                        measures: false,
                    });
                }
                other => panic!("{other:?}"),
            }
        }
        // The server's rule for dead ends.
        let dead = |id: &TaskId| {
            p.waiting_for(id.as_str())
                .is_some_and(|w| w.intended.is_none())
        };
        let (free, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.bound)
            .into_iter()
            .partition(|b| now - b.3 >= 30 && dead(&b.2) && b.0.spec.requirements.pin.is_none());
        self.bound = rest;
        for (t, m, prep, _) in free {
            self.refused.push((t.spec.id.clone(), m, now + 600));
            self.state.queued.push(t);
            if !self.bound.iter().any(|b| b.2 == prep) {
                self.state.queued.retain(|q| q.spec.id != prep);
            }
        }
        p
    }

    /// Whether some machine, empty, could take the task (and prepare it).
    fn possible(&self, t: &QueuedTask) -> bool {
        let mut alone = self.state.clone();
        for h in &mut alone.hosts {
            h.leases.clear();
            let s = snap(h);
            s.guest_count = 0;
            s.running_tasks.clear();
            for a in std::mem::take(&mut h.active) {
                snap(h).mem_free_mb += a.spec.requirements.mem_mb;
            }
            snap(h).load1 = 0.0;
        }
        let mut t = t.clone();
        t.excluded_hosts.clear();
        let id = t.spec.id.clone();
        alone.queued = vec![t];
        plan(&alone).placed_on(id.as_str()).is_some()
    }
}

fn world(seed: u64) -> World {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut hosts = fleet();
    hosts.retain(|_| !r.one_in(5));
    if hosts.is_empty() {
        hosts = fleet();
    }
    // Machines kept for speed tests hold nothing up either.
    for h in &mut hosts {
        h.view.policy.speed_first = r.one_in(4);
    }
    let mut queued = Vec::new();
    let mut skips = SkipLists::default();
    for i in 0..(8 + r.next(25)) {
        let arch = if r.one_in(2) {
            Arch::X86_64
        } else {
            Arch::Aarch64
        };
        let n = 1 + r.next(12);
        let names: Vec<String> = (0..n).map(|k| format!("c{}", (i + k) % 20)).collect();
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut q = shard(&format!("s{i:02}"), arch, &refs);
        q.spec.key = Some(BuildKey::new(format!("key{}-{}", r.next(4), arch.as_str())));
        q.created = NOW - r.next(4000) as Ts;
        q.class = [
            PriorityClass::Lane,
            PriorityClass::Lane,
            PriorityClass::Queue,
        ][r.next(3) as usize];
        if r.one_in(5) {
            q.spec.requirements.exclusive = Exclusive::Quiet;
        }
        if r.one_in(6) {
            let h = &hosts[r.next(hosts.len() as u64) as usize];
            q.spec.requirements.pin = Some(h.id().clone());
        }
        queued.push(q);
    }
    for _ in 0..r.next(4) {
        let h = &hosts[r.next(hosts.len() as u64) as usize];
        let c = format!("c{}", r.next(20));
        skips.add(c, SkipScope::Machine(h.id().clone()), "not here");
    }
    let mut s = state(hosts, queued);
    s.skips = skips;
    s.prep = NEEDS;
    let mut w = World {
        state: s,
        bound: vec![],
        ends: BTreeMap::new(),
        refused: vec![],
        preps: 0,
        started: BTreeMap::new(),
    };
    for i in 0..w.state.hosts.len() {
        // Around every threshold there is: reserve plus shard, transfer, build.
        let floor = u64::from(w.state.hosts[i].view.policy.disk_floor_gb) * 1024;
        let above = [1_000, 5_000, 7_000, 7_200, 10_200, 10_300, 60_000][r.next(7) as usize];
        w.free_disk(i, floor + above);
        w.state.hosts[i].last_drain = r.one_in(3).then_some(NOW - 60);
    }
    w
}

/// For random fleets, disks, pins, rules, classes and shards that run alone:
/// - every machine that did not take a waiting task gives a reason;
/// - the fleet is never empty while a task waits that a machine could take;
/// - all such tasks are started in the time the work itself needs, plus the
///   longest wait there is on purpose (the patience of quiet shards);
/// - what is left at the end is what no machine can take.
#[test]
fn a_task_that_fits_somewhere_starts_in_bounded_time() {
    for seed in 1..=400 {
        let mut w = world(seed);
        let mut r = Rng(seed | 1 << 40);
        let all: BTreeSet<TaskId> = w.state.queued.iter().map(|q| q.spec.id.clone()).collect();
        let work: f64 = {
            let est = w.state.estimator();
            // The slowest way to do each task, one after the other.
            w.state
                .queued
                .iter()
                .map(|q| {
                    w.state
                        .hosts
                        .iter()
                        .filter_map(|h| {
                            let a = h.accel_for(&q.spec.requirements)?;
                            Some(est.task(&q.spec, h.id(), &h.class, Some(a)).seconds)
                        })
                        .fold(0.0, f64::max)
                        + 1_500.0
                })
                .sum()
        };
        let bound = NOW + work as Ts + 2 * w.state.config.quiet_patience_s;
        let mut empty_since: Option<Ts> = None;
        loop {
            // Now and then a disk fills up under a shard that is bound there.
            if r.one_in(40) && w.state.now < NOW + 3_600 {
                let i = r.next(w.state.hosts.len() as u64) as usize;
                let floor = u64::from(w.state.hosts[i].view.policy.disk_floor_gb) * 1024;
                w.free_disk(i, floor + 6_000);
            }
            let p = w.tick();
            for x in &p.waiting {
                let named: BTreeSet<&MachineId> = x.why.iter().map(|(m, _)| m).collect();
                assert_eq!(named.len(), w.state.hosts.len(), "seed {seed}: {x:?}");
            }
            let running = w.state.hosts.iter().any(|h| !h.active.is_empty());
            let left: Vec<QueuedTask> = w
                .state
                .queued
                .iter()
                .chain(w.bound.iter().map(|b| &b.0))
                .filter(|q| q.spec.kind == TaskKind::TestShard)
                .cloned()
                .collect();
            if running {
                empty_since = None;
            } else {
                let could: Vec<&QueuedTask> = left.iter().filter(|q| w.possible(q)).collect();
                if could.is_empty() {
                    break;
                }
                let since = *empty_since.get_or_insert(w.state.now);
                // A dead end is left after 30 s, a refusal lasts 600 s.
                assert!(
                    w.state.now - since <= 700,
                    "seed {seed}: the fleet is idle beside {}: {:?} bound {:?}",
                    could[0].spec.id,
                    p.waiting_for(could[0].spec.id.as_str()),
                    w.bound
                        .iter()
                        .map(|b| (&b.0.spec.id, &b.1, &b.2))
                        .collect::<Vec<_>>()
                );
            }
            assert!(
                w.state.now < bound,
                "seed {seed}: not done in time: {:?}",
                left.iter().map(|q| &q.spec.id).collect::<Vec<_>>()
            );
            w.state.now += TICK;
        }
        let started: BTreeSet<TaskId> = all
            .iter()
            .filter(|t| w.started.contains_key(*t))
            .cloned()
            .collect();
        let left: BTreeSet<TaskId> = w
            .state
            .queued
            .iter()
            .chain(w.bound.iter().map(|b| &b.0))
            .map(|q| q.spec.id.clone())
            .filter(|t| all.contains(t))
            .collect();
        assert_eq!(started.len() + left.len(), all.len(), "seed {seed}");
    }
}
