use std::collections::{BTreeMap, BTreeSet, VecDeque};

use fleet_proto::{Arch, EntryState, JobId, Sha, StageState, Verdict};

use crate::*;

fn sha(n: u64) -> Sha {
    Sha::new(format!("{n:040x}"))
}

/// The sha a lane is queued with in these tests.
fn lane_sha(lane: &str) -> Sha {
    let n = lane
        .bytes()
        .fold(7u64, |a, b| a.wrapping_mul(131).wrapping_add(b as u64));
    sha(0x1_0000_0000 + n)
}

fn new_entry(lane: &str, priority: i32) -> NewEntry {
    NewEntry {
        lane: lane.into(),
        sha: lane_sha(lane),
        desc: format!("lane {lane}"),
        priority,
        added_by: "tester".into(),
        card_key: None,
        branch_tip: Some(lane_sha(lane)),
    }
}

#[derive(Clone, Debug)]
struct RunningJob {
    stage: StageId,
    lanes: Vec<String>,
    tip: Sha,
    legs: Vec<String>,
    only: Vec<String>,
}

/// A fake server: answers test merges at once, tracks jobs and main.
struct Sim {
    q: Queue,
    main: Sha,
    depth: u32,
    bad: BTreeSet<String>,
    conflict: BTreeSet<String>,
    hygiene: BTreeSet<String>,
    paths: BTreeMap<String, Vec<String>>,
    next_sha: u64,
    next_job: u64,
    jobs: Vec<RunningJob>,
    /// Every action ever returned, in order.
    log: Vec<Action>,
    merges: Vec<Vec<LaneRef>>,
}

impl Sim {
    fn new(cfg: QueueConfig) -> Self {
        Sim {
            q: Queue::new(cfg),
            main: sha(1),
            depth: 1,
            bad: BTreeSet::new(),
            conflict: BTreeSet::new(),
            hygiene: BTreeSet::new(),
            paths: BTreeMap::new(),
            next_sha: 100,
            next_job: 1,
            jobs: Vec::new(),
            log: Vec::new(),
            merges: Vec::new(),
        }
    }

    fn with_lanes(lanes: &[&str]) -> Self {
        let mut s = Sim::new(QueueConfig::default());
        for l in lanes {
            s.add(l, 0);
        }
        s
    }

    fn add(&mut self, lane: &str, priority: i32) {
        self.feed(Event::Add(new_entry(lane, priority)));
    }

    /// Feed an event and perform the resulting actions (and their answers).
    /// Returns the actions of this call, including those of the answers.
    fn feed(&mut self, ev: Event) -> Vec<Action> {
        let mut todo = VecDeque::from([ev]);
        let mut seen = Vec::new();
        while let Some(ev) = todo.pop_front() {
            let actions = self.q.step(1000, ev).expect("event accepted");
            for a in &actions {
                match a {
                    Action::TestMerge { stage, lanes, .. } => {
                        self.merges.push(lanes.clone());
                        let mut outcomes = Vec::new();
                        let mut merged = false;
                        let mut changed = Vec::new();
                        for l in lanes {
                            let outcome = if self.conflict.contains(&l.lane) {
                                MergeOutcome::Conflict {
                                    detail: "CONFLICT (content)".into(),
                                }
                            } else if self.hygiene.contains(&l.lane) {
                                MergeOutcome::Hygiene {
                                    detail: "diff touches ports/x/out".into(),
                                }
                            } else {
                                merged = true;
                                changed
                                    .extend(self.paths.get(&l.lane).cloned().unwrap_or_default());
                                MergeOutcome::Merged
                            };
                            outcomes.push(LaneMerge {
                                lane: l.lane.clone(),
                                outcome,
                            });
                        }
                        let tip = merged.then(|| {
                            self.next_sha += 1;
                            sha(self.next_sha)
                        });
                        todo.push_back(Event::TestMergeResult {
                            stage: *stage,
                            outcomes,
                            tip,
                            changed_paths: changed,
                        });
                    }
                    Action::StartBatchJob {
                        stage,
                        tip,
                        lanes,
                        arches,
                        extra_legs,
                        only,
                        ..
                    } => {
                        assert!(
                            arches == &Arch::ALL.to_vec() || !only.is_empty(),
                            "both arches are always requested"
                        );
                        self.jobs.retain(|j| j.stage != *stage);
                        self.jobs.push(RunningJob {
                            stage: *stage,
                            lanes: lanes.clone(),
                            tip: tip.clone(),
                            legs: extra_legs.clone(),
                            only: only.clone(),
                        });
                        self.next_job += 1;
                        todo.push_back(Event::JobStarted {
                            stage: *stage,
                            job: JobId::new(format!("j-{:06}", self.next_job)),
                        });
                    }
                    Action::CancelJob { stage, .. } => self.jobs.retain(|j| j.stage != *stage),
                    Action::FastForward {
                        main_from, main_to, ..
                    } => {
                        assert_eq!(
                            main_from, &self.main,
                            "fast-forward only from the current main"
                        );
                        self.main = main_to.clone();
                    }
                    _ => {}
                }
            }
            seen.extend(actions);
        }
        self.log.extend(seen.iter().cloned());
        seen
    }

    fn tick(&mut self) -> Vec<Action> {
        self.feed(Event::Tick {
            main: self.main.clone(),
            depth_limit: self.depth,
        })
    }

    fn finish_with(&mut self, idx: usize, verdict: Verdict, arches: &[Arch]) -> Vec<Action> {
        let job = self.jobs.remove(idx);
        self.feed(Event::JobFinished {
            blamed: Default::default(),
            base: Default::default(),
            summary: None,
            stage: job.stage,
            verdict,
            arches: arches.to_vec(),
            flaky_ok: false,
            culprit_commands: if verdict == Verdict::Fail {
                vec!["x86_64: pipetest".into()]
            } else {
                vec![]
            },
        })
    }

    /// Finish running job `idx` with the verdict its lanes deserve.
    fn finish(&mut self, idx: usize) -> Vec<Action> {
        let fail = self.jobs[idx].lanes.iter().any(|l| self.bad.contains(l));
        self.finish_with(
            idx,
            if fail { Verdict::Fail } else { Verdict::Pass },
            &Arch::ALL,
        )
    }

    /// Run until nothing is in flight. Returns the number of jobs run.
    fn run(&mut self) -> usize {
        let mut n = 0;
        self.tick();
        while !self.jobs.is_empty() {
            self.finish(0);
            self.tick();
            n += 1;
            assert!(n < 500, "queue does not converge");
        }
        n
    }

    fn state(&self, lane: &str) -> EntryState {
        self.entry(lane).state
    }

    fn entry(&self, lane: &str) -> fleet_proto::QueueEntry {
        // view() lists live entries before finished ones (newest first).
        self.q
            .view()
            .entries
            .into_iter()
            .find(|e| e.lane == lane)
            .expect("entry")
    }

    fn stages(&self) -> Vec<(Vec<String>, StageState)> {
        self.q
            .view()
            .train
            .map(|t| t.stages.into_iter().map(|s| (s.lanes, s.state)).collect())
            .unwrap_or_default()
    }
}

fn kinds(actions: &[Action]) -> Vec<&str> {
    actions
        .iter()
        .filter_map(|a| {
            if let Action::Record { kind, .. } = a {
                Some(kind.as_str())
            } else {
                None
            }
        })
        .collect()
}

fn ledger(actions: &[Action]) -> Vec<&str> {
    actions
        .iter()
        .filter_map(|a| {
            if let Action::Ledger { line } = a {
                Some(line.as_str())
            } else {
                None
            }
        })
        .collect()
}

fn records<'a>(actions: &'a [Action], want: &str) -> Vec<&'a serde_json::Value> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::Record { kind, detail } if kind == want => Some(detail),
            _ => None,
        })
        .collect()
}

fn names(v: &[&str]) -> Vec<String> {
    v.iter().map(|s| s.to_string()).collect()
}

fn merge_lanes(refs: &[LaneRef]) -> Vec<String> {
    refs.iter().map(|r| r.lane.clone()).collect()
}

#[test]
fn priority_order_higher_first_ties_by_insertion() {
    /// Entries as (lane, priority), batch size, expected first batch.
    type Case<'a> = (&'a [(&'a str, i32)], u32, &'a [&'a str]);
    let table: &[Case] = &[
        (&[("a", 0), ("b", 0), ("c", 0)], 3, &["a", "b", "c"]),
        (&[("a", 0), ("b", 5), ("c", 0)], 3, &["b", "a", "c"]),
        (
            &[("a", 1), ("b", 5), ("c", 5), ("d", -1)],
            4,
            &["b", "c", "a", "d"],
        ),
        (&[("a", 0), ("b", 0), ("c", 9)], 2, &["c", "a"]),
        (&[("a", 0), ("b", 0), ("c", 0)], 1, &["a"]),
    ];
    for (entries, k, want) in table {
        let mut s = Sim::new(QueueConfig::default());
        for (lane, p) in *entries {
            s.add(lane, *p);
        }
        s.feed(Event::SetBatchSize { size: Some(*k) });
        s.tick();
        assert_eq!(merge_lanes(&s.merges[0]), names(want), "{entries:?}");
    }
    // SetPriority reorders waiting entries.
    let mut s = Sim::with_lanes(&["a", "b", "c"]);
    s.feed(Event::SetPriority {
        lane: "c".into(),
        priority: 3,
    });
    s.tick();
    assert_eq!(merge_lanes(&s.merges[0]), names(&["c", "a"]));
    assert_eq!(
        s.merges[0][0].sha,
        lane_sha("c"),
        "the full sha is what gets merged"
    );
}

#[test]
fn add_rejects_non_full_shas_and_non_tips() {
    let full = lane_sha("a");
    let table: &[(&str, Option<Sha>, bool)] = &[
        (&full.0, Some(full.clone()), true),
        (&full.0[..8], Some(full.clone()), false),
        (&full.0[..39], Some(full.clone()), false),
        ("", Some(full.clone()), false),
        (
            "ABCDEF0123456789ABCDEF0123456789ABCDEF01",
            Some(full.clone()),
            false,
        ),
        (
            "g000000000000000000000000000000000000000",
            Some(full.clone()),
            false,
        ),
        (&full.0, Some(sha(77)), false),
        (&full.0, None, false),
    ];
    for (s, tip, ok) in table {
        let mut q = Queue::new(QueueConfig::default());
        let mut e = new_entry("a", 0);
        e.sha = Sha::new(*s);
        e.branch_tip = tip.clone();
        let before = q.clone();
        let r = q.step(1, Event::Add(e));
        assert_eq!(r.is_ok(), *ok, "sha {s:?} tip {tip:?}: {r:?}");
        if !ok {
            assert_eq!(q, before, "a rejected add changes nothing");
        }
    }
    let mut q = Queue::new(QueueConfig::default());
    let mut e = new_entry("a", 0);
    e.sha = Sha::new(&full.0[..8]);
    assert!(matches!(
        q.step(1, Event::Add(e)),
        Err(QueueError::NotFullSha(_))
    ));
    let mut e = new_entry("a", 0);
    e.branch_tip = Some(sha(5));
    assert!(matches!(
        q.step(1, Event::Add(e)),
        Err(QueueError::NotBranchTip { .. })
    ));
    let mut e = new_entry("a", 0);
    e.branch_tip = None;
    assert!(matches!(
        q.step(1, Event::Add(e)),
        Err(QueueError::BranchMissing(_))
    ));
}

#[test]
fn conflict_and_hygiene_remove_without_strike_and_batch_continues() {
    // (conflicting lanes, hygiene lanes, lanes expected in the job)
    let table: &[(&[&str], &[&str], &[&str])] = &[
        (&["b"], &[], &["a", "c", "d"]),
        (&[], &["a"], &["b", "c", "d"]),
        (&["a"], &["d"], &["b", "c"]),
        (&["a", "b", "c"], &[], &["d"]),
    ];
    for (conf, hyg, want) in table {
        let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
        s.feed(Event::SetBatchSize { size: Some(4) });
        s.conflict = conf.iter().map(|l| l.to_string()).collect();
        s.hygiene = hyg.iter().map(|l| l.to_string()).collect();
        let acts = s.tick();
        assert_eq!(s.jobs.len(), 1);
        assert_eq!(s.jobs[0].lanes, names(want));
        for l in conf.iter().chain(hyg.iter()) {
            let e = s.entry(l);
            assert_eq!(e.state, EntryState::Removed);
            assert_eq!(e.strikes, 0, "no strike for {l}");
            assert!(e.reason.is_some());
        }
        let removed = records(&acts, "queue.remove");
        assert_eq!(removed.len(), conf.len() + hyg.len());
        assert!(removed.iter().all(|d| d["strike"] == false));
        assert!(kinds(&acts).iter().all(|k| *k != "queue.strike"));
        s.run();
        for l in *want {
            assert_eq!(s.state(l), EntryState::Merged);
        }
    }
    // Everything conflicts: no job at all, queue idle.
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.conflict = ["a", "b"].iter().map(|l| l.to_string()).collect();
    s.tick();
    assert!(s.jobs.is_empty() && s.q.view().train.is_none());
    assert!(s.entry("a").reason.unwrap().contains("conflict"));
}

#[test]
fn bisect_finds_the_culprits() {
    // (number of lanes, culprits)
    let table: &[(usize, &[&str])] = &[
        (8, &["l4"]),
        (8, &["l0"]),
        (8, &["l7"]),
        (7, &["l3"]),
        (2, &["l1"]),
        (1, &["l0"]),
        (8, &["l2", "l5"]),
        (8, &["l0", "l1"]),
        (9, &["l0", "l8"]),
        (5, &["l0", "l1", "l2", "l3", "l4"]),
        (13, &["l3", "l4", "l11"]),
    ];
    for (n, culprits) in table {
        let lanes: Vec<String> = (0..*n).map(|i| format!("l{i}")).collect();
        let refs: Vec<&str> = lanes.iter().map(|s| s.as_str()).collect();
        let mut s = Sim::with_lanes(&refs);
        s.feed(Event::SetBatchSize {
            size: Some(*n as u32),
        });
        s.bad = culprits.iter().map(|l| l.to_string()).collect();
        s.run();
        for l in &lanes {
            let e = s.entry(l);
            if s.bad.contains(l) {
                assert_eq!(
                    (e.state, e.strikes),
                    (EntryState::Removed, 2),
                    "{l} of {n} {culprits:?}"
                );
                assert_eq!(e.reason.as_deref(), Some("2 strikes"));
            } else {
                assert_eq!(
                    (e.state, e.strikes),
                    (EntryState::Merged, 0),
                    "{l} of {n} {culprits:?}"
                );
            }
        }
        let struck: BTreeSet<String> = records(&s.log, "queue.strike")
            .iter()
            .map(|d| d["lane"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(struck, s.bad, "only culprits get strikes");
        assert_eq!(records(&s.log, "queue.strike").len(), 2 * culprits.len());
    }
}

#[test]
fn split_is_first_half_rounded_up_and_tested_in_order() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d", "e"]);
    s.feed(Event::SetBatchSize { size: Some(5) });
    s.bad.insert("d".into());
    s.tick();
    let acts = s.finish(0);
    assert!(ledger(&acts).contains(&"batch of 5 failed, splitting"));
    let split = records(&acts, "queue.split")[0];
    assert_eq!(split["first"], serde_json::json!(["a", "b", "c"]));
    assert_eq!(split["second"], serde_json::json!(["d", "e"]));
    assert_eq!(s.jobs[0].lanes, names(&["a", "b", "c"]));
    s.finish(0); // a b c pass and merge
    assert_eq!(s.jobs[0].lanes, names(&["d", "e"]));
    s.finish(0); // d e fail -> d alone
    assert_eq!(s.jobs[0].lanes, names(&["d"]));
    let acts = s.finish(0);
    assert!(ledger(&acts)
        .iter()
        .any(|l| l.starts_with("FAILED alone: d ") && l.ends_with("(1 of 2)")));
    assert_eq!(s.jobs[0].lanes, names(&["e"]));
}

#[test]
fn two_strikes_remove_with_reason_and_culprit_commands() {
    let mut s = Sim::with_lanes(&["a"]);
    s.bad.insert("a".into());
    s.tick();
    let first = s.finish(0);
    assert_eq!(kinds(&first)[..2], ["queue.batch-failed", "queue.strike"]);
    assert_eq!(
        (s.entry("a").state, s.entry("a").strikes),
        (EntryState::Testing, 1),
        "one strike: tested again"
    );
    let second = s.finish(0);
    let e = s.entry("a");
    assert_eq!(
        (e.state, e.strikes, e.reason.as_deref()),
        (EntryState::Removed, 2, Some("2 strikes"))
    );
    let removed = records(&second, "queue.remove")[0];
    assert_eq!(removed["reason"], "2 strikes");
    assert_eq!(removed["commands"], serde_json::json!(["x86_64: pipetest"]));
    assert_eq!(removed["sha"], lane_sha("a").0.as_str());
    assert_eq!(s.q.culprit_commands("a"), ["x86_64: pipetest".to_string()]);
    assert!(ledger(&second)
        .iter()
        .any(|l| l.starts_with("skip a ") && l.ends_with(": 2 strikes")));
    s.tick();
    assert!(s.jobs.is_empty(), "a removed entry is never tested again");
    // A new sha for the lane starts with a clean slate.
    let mut e = new_entry("a", 0);
    e.sha = sha(0xabc);
    e.branch_tip = Some(sha(0xabc));
    s.feed(Event::Add(e));
    assert_eq!(
        (s.entry("a").state, s.entry("a").strikes),
        (EntryState::Testing, 0)
    );
}

#[test]
fn infra_error_never_strikes_and_pauses_after_the_cap() {
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    let tip = s.jobs[0].tip.clone();
    let k = s.q.batch_size();
    for attempt in 1..=2 {
        let acts = s.finish_with(0, Verdict::InfraError, &[]);
        assert_eq!(records(&acts, "queue.infra-retry")[0]["attempt"], attempt);
        assert_eq!(s.jobs.len(), 1, "re-tested");
        assert_eq!(s.jobs[0].tip, tip, "same tip, no new test merge");
        assert!(!s.q.is_paused());
    }
    let acts = s.finish_with(0, Verdict::InfraError, &[]);
    assert!(s.q.is_paused());
    assert!(acts.iter().any(|a| matches!(a, Action::Alert { .. })));
    assert!(s.jobs.is_empty());
    for l in ["a", "b"] {
        assert_eq!(
            (s.entry(l).state, s.entry(l).strikes),
            (EntryState::Waiting, 0)
        );
    }
    assert_eq!(s.q.batch_size(), k, "infra errors do not touch K");
    let all = kinds(&s.log);
    assert!(
        !all.contains(&"queue.strike")
            && !all.contains(&"queue.batch-failed")
            && !all.contains(&"queue.split")
    );
    // After a resume the same entries are tested again and can merge.
    s.feed(Event::Resume);
    s.run();
    assert_eq!(s.state("a"), EntryState::Merged);
    assert_eq!(s.state("b"), EntryState::Merged);
}

#[test]
fn infra_retry_keeps_the_speculative_stage_valid() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
    s.depth = 2;
    s.tick();
    assert_eq!(s.jobs.len(), 2);
    let t2 = s.jobs[1].stage;
    s.finish_with(0, Verdict::InfraError, &[]);
    assert!(s.jobs.iter().any(|j| j.stage == t2), "t2 not cancelled");
    assert_eq!(s.stages().len(), 2);
}

#[test]
fn speculative_t2_is_valid_after_t1_passes() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
    s.depth = 2;
    let acts = s.tick();
    assert_eq!(s.jobs.len(), 2);
    let (t1, t2) = (s.jobs[0].clone(), s.jobs[1].clone());
    assert_eq!(
        (t1.lanes.clone(), t2.lanes.clone()),
        (names(&["a", "b"]), names(&["c", "d"]))
    );
    // t2 is merged on the tip of t1, not on main.
    let bases: Vec<&Sha> = acts
        .iter()
        .filter_map(|a| {
            if let Action::TestMerge { base, .. } = a {
                Some(base)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(bases, [&sha(1), &t1.tip]);
    assert!(ledger(&acts)
        .iter()
        .any(|l| l.ends_with("(speculative on the parent tip)")));

    // t2 finishes first: nothing may merge before t1.
    let acts = s.finish(1);
    assert!(!acts.iter().any(|a| matches!(a, Action::FastForward { .. })));
    assert_eq!(s.stages()[1].1, StageState::Passed);
    assert_eq!(s.main, sha(1));

    // t1 passes: both merge, in order, with no re-test of t2.
    let acts = s.finish(0);
    let ffs: Vec<(Sha, Sha)> = acts
        .iter()
        .filter_map(|a| {
            if let Action::FastForward {
                main_from, main_to, ..
            } = a
            {
                Some((main_from.clone(), main_to.clone()))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(
        ffs,
        [(sha(1), t1.tip.clone()), (t1.tip.clone(), t2.tip.clone())]
    );
    assert_eq!(s.main, t2.tip);
    assert!(s.jobs.is_empty());
    for l in ["a", "b", "c", "d"] {
        assert_eq!(s.state(l), EntryState::Merged);
    }
    assert_eq!(
        ledger(&acts),
        [
            format!(
                "MERGED [a b ] main={} (tested x86_64+aarch64)",
                &t1.tip.0[..8]
            ),
            format!(
                "MERGED [c d ] main={} (tested x86_64+aarch64)",
                &t2.tip.0[..8]
            ),
        ]
    );
}

#[test]
fn t1_passing_first_leaves_t2_running_and_speculates_further() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d", "e"]);
    s.depth = 2;
    s.tick();
    let t2 = s.jobs[1].clone();
    s.finish(0);
    // t2 is now the head; a new speculative stage starts on its tip.
    assert_eq!(s.jobs.len(), 2);
    assert_eq!(s.jobs[0].stage, t2.stage);
    assert_eq!(s.jobs[1].lanes, names(&["e"]));
    s.run();
    assert_eq!(s.state("e"), EntryState::Merged);
}

#[test]
fn t2_is_discarded_and_replanned_after_t1_fails() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
    s.depth = 2;
    s.bad.insert("a".into());
    s.tick();
    let t2 = s.jobs[1].clone();
    // Even a passed t2 is void once t1 fails.
    s.finish(1);
    let acts = s.finish(0);
    let discard = records(&acts, "queue.discard");
    assert_eq!(discard.len(), 1);
    assert_eq!(discard[0]["lanes"], serde_json::json!(["c", "d"]));
    assert!(!acts.iter().any(|a| matches!(a, Action::FastForward { .. })));
    assert_eq!(s.main, sha(1));
    assert_eq!((s.entry("c").strikes, s.entry("d").strikes), (0, 0));
    assert_eq!(s.state("c"), EntryState::Waiting);
    // Bisection of t1 runs at depth 1.
    assert_eq!(s.jobs.len(), 1);
    assert_eq!(s.jobs[0].lanes, names(&["a"]));
    s.run();
    assert_eq!(s.entry("a").reason.as_deref(), Some("2 strikes"));
    for l in ["b", "c", "d"] {
        assert_eq!(s.state(l), EntryState::Merged);
    }
    assert!(s.jobs.iter().all(|j| j.stage != t2.stage));

    // A still-running t2 is cancelled.
    let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
    s.depth = 2;
    s.bad.insert("b".into());
    s.tick();
    let t2 = s.jobs[1].stage;
    let acts = s.finish(0);
    assert!(acts
        .iter()
        .any(|a| matches!(a, Action::CancelJob { stage, job: Some(_) } if *stage == t2)));
    // A late answer from the cancelled job is ignored.
    let before = s.q.clone();
    let late = s.q.step(
        1,
        Event::JobFinished {
            blamed: Default::default(),
            base: Default::default(),
            summary: None,
            stage: t2,
            verdict: Verdict::Pass,
            arches: Arch::ALL.to_vec(),
            flaky_ok: false,
            culprit_commands: vec![],
        },
    );
    assert_eq!(late, Ok(vec![]));
    assert_eq!(s.q, before);
}

#[test]
fn a_failed_t2_gets_its_verdict_only_after_t1_merges() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
    s.depth = 2;
    s.bad.insert("c".into());
    s.tick();
    let acts = s.finish(1);
    assert!(
        kinds(&acts).is_empty(),
        "no strike, no split while the parent is undecided"
    );
    assert_eq!(s.stages()[1].1, StageState::Failed);
    let acts = s.finish(0);
    assert!(ledger(&acts).iter().any(|l| l.starts_with("MERGED [a b ]")));
    assert!(kinds(&acts).contains(&"queue.split"));
    s.run();
    assert_eq!(s.entry("c").reason.as_deref(), Some("2 strikes"));
    assert_eq!(s.state("d"), EntryState::Merged);
}

#[test]
fn depth_limit_bounds_the_train() {
    // (depth limit, stages started from 8 entries at K=2)
    let table = [(0u32, 0usize), (1, 1), (2, 2), (3, 3), (9, 4)];
    for (depth, want) in table {
        let mut s = Sim::with_lanes(&["a", "b", "c", "d", "e", "f", "g", "h"]);
        s.depth = depth;
        s.tick();
        s.tick();
        assert_eq!(s.jobs.len(), want, "depth {depth}");
        assert_eq!(s.stages().len(), want);
    }
    // Depth shrinks to 1 (a benchmark holds hosts): running stages finish,
    // no new speculative stage starts.
    let mut s = Sim::with_lanes(&["a", "b", "c", "d", "e", "f"]);
    s.depth = 2;
    s.tick();
    s.depth = 1;
    s.tick();
    assert_eq!(s.jobs.len(), 2);
    s.finish(0);
    assert_eq!(s.jobs.len(), 1, "t2 continues alone");
    s.finish(0);
    assert_eq!(s.jobs.len(), 1, "then one stage at a time");
    assert_eq!(s.jobs[0].lanes, names(&["e", "f"]));
}

#[test]
fn batch_size_grows_after_clean_batches_and_drops_after_a_failure() {
    let lanes: Vec<String> = (0..400).map(|i| format!("l{i:03}")).collect();
    let refs: Vec<&str> = lanes.iter().map(|s| s.as_str()).collect();
    let mut s = Sim::with_lanes(&refs);
    assert_eq!(s.q.batch_size(), 2);
    s.tick();
    let mut sizes = Vec::new();
    for _ in 0..16 {
        sizes.push(s.jobs[0].lanes.len());
        s.finish(0);
    }
    // M = 3 clean batches per doubling, capped at 40.
    assert_eq!(
        sizes,
        [2, 2, 2, 4, 4, 4, 8, 8, 8, 16, 16, 16, 32, 32, 32, 40]
    );
    assert_eq!(s.q.view().batch_size, 40);
    // A failure drops K back to the minimum.
    let culprit = s.jobs[0].lanes[0].clone();
    s.bad.insert(culprit);
    let acts = s.finish(0);
    assert_eq!(s.q.batch_size(), 2);
    assert_eq!(records(&acts, "queue.batch-size")[0]["size"], 2);
    // Bisect batches that pass do not count as clean batches: K is still
    // 2 when the culprit is out, and it takes 3 candidate batches to grow.
    let culprit = s.bad.iter().next().unwrap().clone();
    while s.state(&culprit) != EntryState::Removed {
        s.finish(0);
    }
    assert_eq!(s.q.batch_size(), 2);
    let sizes: Vec<usize> = (0..5)
        .map(|_| {
            let n = s.jobs[0].lanes.len();
            s.finish(0);
            n
        })
        .collect();
    assert_eq!(
        sizes,
        [1, 2, 2, 2, 4],
        "the leftover bisect half, then K=2 three times"
    );

    // Config: additive growth, other M and bounds.
    let table = [
        (
            QueueConfig {
                growth: Growth::Add(3),
                clean_batches_to_grow: 1,
                ..Default::default()
            },
            vec![2usize, 5, 8, 11],
        ),
        (
            QueueConfig {
                k_min: 1,
                k_max: 3,
                clean_batches_to_grow: 2,
                ..Default::default()
            },
            vec![1, 1, 2, 2, 3, 3, 3],
        ),
    ];
    for (cfg, want) in table {
        let mut s = Sim::new(cfg);
        for l in &refs {
            s.add(l, 0);
        }
        s.tick();
        let got: Vec<usize> = want
            .iter()
            .map(|_| {
                let n = s.jobs[0].lanes.len();
                s.finish(0);
                n
            })
            .collect();
        assert_eq!(got, want);
    }

    // Manual override pins K; None returns to the adaptive value.
    let mut s = Sim::with_lanes(&refs);
    s.feed(Event::SetBatchSize { size: Some(7) });
    s.tick();
    for _ in 0..5 {
        assert_eq!(s.jobs[0].lanes.len(), 7);
        s.finish(0);
    }
    s.feed(Event::SetBatchSize { size: None });
    assert_eq!(s.q.batch_size(), 4, "adaptive K kept counting underneath");
    assert!(s.q.step(1, Event::SetBatchSize { size: Some(0) }).is_err());
}

#[test]
fn pause_stops_new_batches_and_resume_continues() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d"]);
    s.feed(Event::Pause {
        reason: "maintenance".into(),
    });
    s.tick();
    assert!(s.jobs.is_empty() && s.q.view().paused);
    assert_eq!(s.q.pause_reason(), Some("maintenance"));
    s.feed(Event::Resume);
    assert_eq!(s.jobs.len(), 1);
    // Paused mid-batch: the running batch finishes and merges, nothing new starts.
    s.feed(Event::Pause {
        reason: "again".into(),
    });
    let acts = s.finish(0);
    assert!(acts.iter().any(|a| matches!(a, Action::FastForward { .. })));
    s.tick();
    assert!(s.jobs.is_empty());
    assert_eq!(s.state("c"), EntryState::Waiting);
    let acts = s.feed(Event::Resume);
    assert_eq!(kinds(&acts)[0], "queue.resumed");
    assert_eq!(s.jobs[0].lanes, names(&["c", "d"]));
}

#[test]
fn restart_mid_train_via_serialise_and_deserialise() {
    let mut s = Sim::with_lanes(&["a", "b", "c", "d", "e"]);
    s.depth = 2;
    s.bad.insert("d".into());
    s.tick();
    let json = serde_json::to_string(&s.q).unwrap();
    let restored: Queue = serde_json::from_str(&json).unwrap();
    assert_eq!(restored, s.q);
    assert_eq!(restored.view(), s.q.view());
    assert_eq!(restored.view().train.unwrap().stages.len(), 2);
    assert!(
        restored.pending_actions().is_empty(),
        "both jobs have ids: the server re-attaches"
    );
    s.q = restored;
    s.run();
    assert_eq!(s.entry("d").reason.as_deref(), Some("2 strikes"));
    for l in ["a", "b", "c", "e"] {
        assert_eq!(s.state(l), EntryState::Merged);
    }

    // Restart at every step of a run: the restored queue behaves the same.
    let mut a = Sim::with_lanes(&["a", "b", "c", "d", "e", "f"]);
    let mut b = Sim::with_lanes(&["a", "b", "c", "d", "e", "f"]);
    for x in [&mut a, &mut b] {
        x.depth = 2;
        x.bad.insert("c".into());
        x.tick();
    }
    let mut steps = 0;
    while !a.jobs.is_empty() {
        b.q = serde_json::from_value(serde_json::to_value(&b.q).unwrap()).unwrap();
        assert_eq!(a.finish(0), b.finish(0));
        assert_eq!(a.tick(), b.tick());
        steps += 1;
    }
    assert!(steps > 4);
    assert_eq!(a.q, b.q);

    // Restart before the answers arrived: the owed requests are listed.
    let mut q = Queue::new(QueueConfig::default());
    q.step(1, Event::Add(new_entry("a", 0))).unwrap();
    let acts = q
        .step(
            2,
            Event::Tick {
                main: sha(1),
                depth_limit: 2,
            },
        )
        .unwrap();
    let q2: Queue = serde_json::from_str(&serde_json::to_string(&q).unwrap()).unwrap();
    assert_eq!(q2.pending_actions(), acts);
    let Action::TestMerge { stage, .. } = &acts[0] else {
        panic!("want a test merge")
    };
    let mut q = q2;
    q.step(
        3,
        Event::TestMergeResult {
            stage: *stage,
            outcomes: vec![LaneMerge {
                lane: "a".into(),
                outcome: MergeOutcome::Merged,
            }],
            tip: Some(sha(2)),
            changed_paths: vec![],
        },
    )
    .unwrap();
    let q3: Queue = serde_json::from_str(&serde_json::to_string(&q).unwrap()).unwrap();
    assert!(
        matches!(&q3.pending_actions()[..], [Action::StartBatchJob { tip, .. }] if *tip == sha(2))
    );
}

#[test]
fn single_arch_verdict_never_merges() {
    let table: &[&[Arch]] = &[
        &[],
        &[Arch::X86_64],
        &[Arch::Aarch64],
        &[Arch::X86_64, Arch::X86_64],
    ];
    for arches in table {
        let mut s = Sim::with_lanes(&["a", "b"]);
        s.tick();
        // However often a partial PASS comes back, nothing merges; it ends
        // with a paused queue and no strikes.
        for _ in 0..3 {
            assert_eq!(s.main, sha(1));
            let acts = s.finish_with(0, Verdict::Pass, arches);
            assert!(
                !acts.iter().any(|a| matches!(a, Action::FastForward { .. })),
                "{arches:?}"
            );
            assert!(!ledger(&acts).iter().any(|l| l.starts_with("MERGED")));
        }
        assert!(s.q.is_paused());
        assert_eq!(s.main, sha(1));
        assert_eq!(
            (s.entry("a").state, s.entry("a").strikes),
            (EntryState::Waiting, 0)
        );
    }
    // Both arches: merges.
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    let acts = s.finish_with(0, Verdict::Pass, &[Arch::Aarch64, Arch::X86_64]);
    assert!(acts.iter().any(|a| matches!(a, Action::FastForward { .. })));
    // A FAIL is a failure whatever it covered (fail-fast stops the other leg).
    let mut s = Sim::with_lanes(&["a"]);
    s.tick();
    s.finish_with(0, Verdict::Fail, &[Arch::X86_64]);
    assert_eq!(s.entry("a").strikes, 1);
}

#[test]
fn pass_emits_fast_forward_ledger_and_event() {
    let mut s = Sim::with_lanes(&["buildtime", "tclock2"]);
    s.tick();
    let tip = s.jobs[0].tip.clone();
    let acts = s.finish(0);
    assert_eq!(
        acts[0],
        Action::FastForward {
            main_from: sha(1),
            main_to: tip.clone(),
            lanes: names(&["buildtime", "tclock2"])
        }
    );
    assert_eq!(
        ledger(&acts),
        [format!(
            "MERGED [buildtime tclock2 ] main={} (tested x86_64+aarch64)",
            &tip.0[..8]
        )]
    );
    let merged = records(&acts, "queue.merged")[0];
    assert_eq!(
        merged["main"],
        tip.0.as_str(),
        "the event carries the full sha"
    );
    assert_eq!(merged["lanes"][1]["sha"], lane_sha("tclock2").0.as_str());
    assert_eq!(merged["arches"], serde_json::json!(["x86_64", "aarch64"]));
    assert_eq!(s.q.main(), Some(&tip));
    assert!(s.q.view().train.is_none());
}

#[test]
fn flaky_ok_counts_as_passed() {
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    let job = s.jobs.remove(0);
    let acts = s.feed(Event::JobFinished {
        blamed: Default::default(),
        base: Default::default(),
        summary: None,
        stage: job.stage,
        verdict: Verdict::Pass,
        arches: Arch::ALL.to_vec(),
        flaky_ok: true,
        culprit_commands: vec![],
    });
    assert_eq!(kinds(&acts), ["queue.flaky-ok", "queue.merged"]);
    assert_eq!(records(&acts, "queue.merged")[0]["flaky_ok"], true);
    assert_eq!(s.state("a"), EntryState::Merged);
}

#[test]
fn extra_legs_follow_the_path_rules() {
    // (changed paths, expected extra legs)
    let table: &[(&[&str], &[&str])] = &[
        (&["kernel/src/sched.rs", "docs/x.md"], &[]),
        (&["kvm/src/vcpu.rs"], &["kvmgate"]),
        (&["kernel/src/kvm/mmu.rs"], &["kvmgate"]),
        (&["configs/kvm.config"], &["kvmgate", "rpi5-build"]),
        (&["arch/aarch64/src/smp.rs"], &["kvmgate", "rpi5-build"]),
        (&["arch/aarch64/src/boot/el2.s"], &["kvmgate", "rpi5-build"]),
        (&["arch/aarch64/src/mmu.rs"], &["rpi5-build"]),
        (&["kernel/src/entry_aarch64.s"], &["kvmgate"]),
        (&["drivers/src/rpi/gpio.rs"], &["rpi5-build"]),
        (&["drivers/src/sdhci.rs"], &["rpi5-build"]),
        (&["drivers/src/nvme.rs"], &[]),
        (&["scripts/build-all.sh"], &["rpi5-build"]),
        (&["scripts/mkfs-ext4.sh"], &["rpi5-build"]),
        (
            &["ports/mesa/build.sh", "kvm/x"],
            &["kvmgate", "rpi5-build"],
        ),
        (&["ports/brush/pin"], &[]),
    ];
    for (paths, want) in table {
        let mut s = Sim::with_lanes(&["a"]);
        s.paths.insert("a".into(), names(paths));
        s.tick();
        assert_eq!(s.jobs[0].legs, names(want), "{paths:?}");
    }
    // The rule set is config.
    let cfg = QueueConfig {
        leg_rules: vec![LegRule {
            leg: "docs".into(),
            globs: vec!["**/*.md".into()],
        }],
        ..Default::default()
    };
    let mut s = Sim::new(cfg);
    s.add("a", 0);
    s.paths
        .insert("a".into(), names(&["kvm/x.rs", "notes/a.md"]));
    s.tick();
    assert_eq!(s.jobs[0].legs, names(&["docs"]));
}

#[test]
fn conflict_on_a_speculative_base_is_not_a_removal() {
    let mut s = Sim::with_lanes(&["a", "b", "c"]);
    s.depth = 2;
    s.tick(); // t1 = [a b]; t2 would be [c]
    assert_eq!(s.jobs.len(), 2);
    // Start over with c conflicting on the speculative base only.
    let mut s = Sim::with_lanes(&["a", "b", "c"]);
    s.depth = 2;
    s.conflict.insert("c".into());
    let acts = s.tick();
    assert_eq!(s.jobs.len(), 1);
    assert_eq!(s.state("c"), EntryState::Waiting);
    assert!(ledger(&acts)
        .iter()
        .any(|l| l.starts_with("conflict (speculative base): c ")));
    s.tick();
    assert_eq!(s.merges.len(), 2, "not re-tried while main has not moved");
    // Once t1 merged, c is tested on main; a conflict there removes it.
    s.finish(0);
    let e = s.entry("c");
    assert_eq!((e.state, e.strikes), (EntryState::Removed, 0));
}

#[test]
fn remove_branch_moved_and_main_moved() {
    // Removing a waiting entry.
    let mut s = Sim::with_lanes(&["a", "b", "c"]);
    let acts = s.feed(Event::Remove {
        lane: "c".into(),
        reason: "not needed".into(),
        by: "user".into(),
    });
    assert_eq!(kinds(&acts), ["queue.remove"]);
    assert_eq!(s.entry("c").reason.as_deref(), Some("not needed"));
    assert!(matches!(
        s.q.step(
            1,
            Event::Remove {
                lane: "zz".into(),
                reason: "x".into(),
                by: "u".into()
            }
        ),
        Err(QueueError::UnknownLane(_))
    ));
    // Removing an entry under test discards its stage; the rest is re-batched.
    s.tick();
    let acts = s.feed(Event::Remove {
        lane: "a".into(),
        reason: "oops".into(),
        by: "user".into(),
    });
    assert!(acts.iter().any(|a| matches!(a, Action::CancelJob { .. })));
    assert_eq!(s.jobs.len(), 1);
    assert_eq!(s.jobs[0].lanes, names(&["b"]));
    assert!(matches!(
        s.q.step(1, Event::Add(new_entry("b", 0))),
        Err(QueueError::LaneInTest(_))
    ));

    // The branch moved or vanished: skipped with the batchq reason, no strike.
    let table: &[(Option<Sha>, &str)] = &[
        (None, "branch lane/a missing"),
        (Some(sha(0xdead)), "branch head 00000000 != queued 00000000"),
    ];
    for (tip, reason) in table {
        let mut s = Sim::with_lanes(&["a", "b"]);
        s.tick();
        let acts = s.feed(Event::BranchMoved {
            lane: "a".into(),
            tip: tip.clone(),
        });
        let e = s.entry("a");
        assert_eq!(
            (e.state, e.strikes, e.reason.as_deref()),
            (EntryState::Removed, 0, Some(*reason))
        );
        assert_eq!(
            kinds(&acts),
            ["queue.discard", "queue.skip", "queue.testing"]
        );
        assert_eq!(s.jobs[0].lanes, names(&["b"]));
    }
    let mut s = Sim::with_lanes(&["a"]);
    assert!(s
        .feed(Event::BranchMoved {
            lane: "a".into(),
            tip: Some(lane_sha("a"))
        })
        .is_empty());

    // Main moved outside the queue: the train is void and re-planned on the new main.
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    s.main = sha(50);
    let acts = s.tick();
    assert!(acts.iter().any(|a| matches!(a, Action::CancelJob { .. })));
    assert!(acts
        .iter()
        .any(|a| matches!(a, Action::TestMerge { base, .. } if *base == sha(50))));
    assert_eq!(s.jobs.len(), 1);
    assert_eq!(s.entry("a").strikes, 0);
}

#[test]
fn refused_fast_forward_undoes_the_merge_and_pauses() {
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    let tip = s.jobs[0].tip.clone();
    s.finish(0);
    assert_eq!(s.state("a"), EntryState::Merged);
    let acts =
        s.q.step(
            1,
            Event::FastForwardRefused {
                tip,
                reason: "main moved, not merging".into(),
            },
        )
        .unwrap();
    assert!(acts.iter().any(|a| matches!(a, Action::Alert { .. })));
    assert!(s.q.is_paused());
    assert_eq!(s.q.main(), Some(&sha(1)));
    assert_eq!(
        (s.entry("a").state, s.entry("a").strikes),
        (EntryState::Waiting, 0)
    );
}

#[test]
fn view_lists_testing_then_waiting_in_order_then_finished() {
    let mut s = Sim::new(QueueConfig::default());
    for (l, p) in [("a", 0), ("b", 0), ("c", 0), ("d", 4), ("e", 0)] {
        s.add(l, p);
    }
    s.conflict.insert("a".into());
    s.tick();
    let v = s.q.view();
    let got: Vec<(&str, EntryState)> = v
        .entries
        .iter()
        .map(|e| (e.lane.as_str(), e.state))
        .collect();
    assert_eq!(
        got,
        [
            ("d", EntryState::Testing),
            ("b", EntryState::Waiting),
            ("c", EntryState::Waiting),
            ("e", EntryState::Waiting),
            ("a", EntryState::Removed),
        ]
    );
    let train = v.train.clone().unwrap();
    assert_eq!((train.id, train.base.clone()), (1, sha(1)));
    assert_eq!(train.stages[0].state, StageState::Testing);
    assert!(train.stages[0].job.is_some() && train.stages[0].tip.is_some());
    assert!(v.entries.iter().all(|e| e.sha.is_full()));
    // The view round-trips through JSON (it is the API payload).
    let back: fleet_proto::QueueView =
        serde_json::from_str(&serde_json::to_string(&v).unwrap()).unwrap();
    assert_eq!(back, v);
    s.q.prune_finished(0);
    assert_eq!(s.q.view().entries.len(), 4);
}

#[test]
fn invalid_merge_results_are_rejected_without_changing_state() {
    let mut q = Queue::new(QueueConfig::default());
    q.step(1, Event::Add(new_entry("a", 0))).unwrap();
    q.step(1, Event::Add(new_entry("b", 0))).unwrap();
    let acts = q
        .step(
            2,
            Event::Tick {
                main: sha(1),
                depth_limit: 1,
            },
        )
        .unwrap();
    let Action::TestMerge { stage, .. } = &acts[0] else {
        panic!("want a test merge")
    };
    let ok = |l: &str| LaneMerge {
        lane: l.into(),
        outcome: MergeOutcome::Merged,
    };
    let table = [
        (vec![ok("a")], Some(sha(2))),                   // b missing
        (vec![ok("a"), ok("b")], None),                  // merged but no tip
        (vec![ok("a"), ok("b")], Some(sha(1))),          // tip == base
        (vec![ok("a"), ok("b")], Some(Sha::new("abc"))), // short tip
    ];
    for (outcomes, tip) in table {
        let before = q.clone();
        let r = q.step(
            3,
            Event::TestMergeResult {
                stage: *stage,
                outcomes,
                tip,
                changed_paths: vec![],
            },
        );
        assert!(r.is_err());
        assert_eq!(q, before);
    }
    assert!(q
        .step(
            3,
            Event::Tick {
                main: Sha::new("abc"),
                depth_limit: 1
            }
        )
        .is_err());
}

/// The rule `rpi5-build` against file names of the real repository. The
/// condition it stands for: `^(drivers/src/(rpi|bcm|v3d|sdhci)|
/// arch/aarch64/|configs/|scripts/build-all\.sh|scripts/mkfs-|ports/mesa/)`.
#[test]
fn pi_and_packaging_files_ask_for_the_full_pi_build() {
    let needs = |path: &str| {
        [
            "drivers/src/rpi",
            "drivers/src/bcm",
            "drivers/src/v3d",
            "drivers/src/sdhci",
            "arch/aarch64/",
            "configs/",
            "scripts/build-all.sh",
            "scripts/mkfs-",
            "ports/mesa/",
        ]
        .iter()
        .any(|p| path.starts_with(p))
    };
    let cfg = QueueConfig::default();
    let rule = cfg
        .leg_rules
        .iter()
        .find(|r| r.leg == "rpi5-build")
        .unwrap();
    let mut hits = 0;
    let names = [
        "arch/aarch64/Cargo.toml",
        "arch/aarch64/leandros-rpi5.ld",
        "arch/aarch64/src/kvm/vgic_hw.rs",
        "arch/aarch64/src/uart.rs",
        "configs/rpi5-batocera/tryboot.txt.in",
        "configs/rpi5_defconfig",
        "configs/x86_64_laptop_defconfig",
        "drivers/src/bcm2712_dma40/cb.rs",
        "drivers/src/bcm2712_gpio.rs",
        "drivers/src/rpi_hevc/testdata/stress/s2160c64.hevc",
        "drivers/src/rpi_misc_logic.rs",
        "drivers/src/sdhci.rs",
        "drivers/src/v3d/mmu.rs",
        "drivers/src/v3d_cpu.rs",
        "ports/mesa/README.md",
        "ports/mesa/ssp_guard.c",
        "scripts/build-all.sh",
        "scripts/mkfs-f2fs-populated.py",
        // Near misses.
        "arch/x86_64/src/lib.rs",
        "drivers/src/lib.rs",
        "drivers/src/nvme.rs",
        "drivers/Cargo.toml",
        "kernel/src/syscall.rs",
        "linkers/aarch64.ld",
        "ports/alpine/toolchain.lock",
        "scripts/check-rpi5.sh",
        "scripts/deploy-rpi5.sh",
        "scripts/fsck-f2fs.py",
        "servers/sysfs/src/tree.rs",
        "targets/aarch64-unknown-kernel.json",
    ];
    for n in names {
        let hit = rule.globs.iter().any(|g| glob_match(g, n));
        assert_eq!(hit, needs(n), "{n}");
        hits += usize::from(hit);
    }
    assert_eq!(hits, 18);
}

#[test]
fn a_leg_of_every_batch_comes_first_and_is_in_the_ledger() {
    let cfg = QueueConfig {
        always_legs: vec!["rpi5-check".into()],
        ..Default::default()
    };
    let mut s = Sim::new(cfg);
    s.add("a", 0);
    s.paths.insert("a".into(), names(&["docs/x.md"]));
    let acts = s.tick();
    assert_eq!(s.jobs[0].legs, names(&["rpi5-check"]));
    assert!(ledger(&acts).contains(&"rpi5-check on for [a ]"));
    let view = s.q.view().train.unwrap();
    assert_eq!(view.stages[0].extra_legs, names(&["rpi5-check"]));
    let job = s.jobs.remove(0);
    let acts = s.feed(Event::JobFinished {
        blamed: Default::default(),
        base: Default::default(),
        stage: job.stage,
        verdict: Verdict::Fail,
        arches: vec![],
        flaky_ok: false,
        culprit_commands: vec!["rpi5-check: check:rpi5".into()],
        summary: None,
    });
    assert!(
        ledger(&acts)
            .iter()
            .any(|l| l.starts_with("FAILED alone (rpi5-check): a ")),
        "{:?}",
        ledger(&acts)
    );
    // With a path rule: each leg once.
    let mut s = Sim::new(QueueConfig {
        always_legs: vec!["rpi5-check".into()],
        ..Default::default()
    });
    s.add("a", 0);
    s.paths.insert("a".into(), names(&["ports/mesa/x"]));
    s.tick();
    assert_eq!(s.jobs[0].legs, names(&["rpi5-check", "rpi5-build"]));
}

// ----- failures the base has too -----------------------------------------

/// Finishes the only running job as a failure, `real` of the lanes and
/// `base` of main.
fn fail_with(s: &mut Sim, real: &[&str], base: &[&str], mergeable: &[&str]) -> Vec<Action> {
    let job = s.jobs.remove(0);
    s.feed(Event::JobFinished {
        blamed: Default::default(),
        stage: job.stage,
        verdict: Verdict::Fail,
        arches: Arch::ALL.to_vec(),
        flaky_ok: false,
        culprit_commands: names(real),
        summary: None,
        base: BaseReport {
            commands: base
                .iter()
                .map(|c| OnBase {
                    command: c.to_string(),
                    text: format!("{c} on pi2"),
                })
                .collect(),
            only: real.is_empty(),
            mergeable: names(mergeable),
        },
    })
}

#[test]
fn a_broken_base_strikes_nobody_and_holds_the_lanes_until_main_moves() {
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    let acts = fail_with(&mut s, &[], &["aarch64: t"], &[]);
    assert_eq!(kinds(&acts), ["queue.base-broken", "queue.base-held"]);
    assert!(ledger(&acts)[0].contains("no strike") && ledger(&acts)[0].contains("t on pi2"));
    assert_eq!(s.q.broken_on_main().len(), 1);
    // Not split, not tested again on the same main, and it is said why.
    s.tick();
    assert!(s.jobs.is_empty());
    for e in s.q.view().entries {
        assert_eq!((e.state, e.strikes), (EntryState::Waiting, 0));
        assert!(e.reason.unwrap().contains("aarch64: t"));
    }
    // A lane added now is tested once; the alert is not repeated.
    s.add("c", 0);
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["c"]));
    let acts = fail_with(&mut s, &[], &["aarch64: t"], &[]);
    assert_eq!(kinds(&acts), ["queue.base-held"]);
    // Adding one again asks for another try.
    s.add("a", 0);
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["a"]));
    fail_with(&mut s, &[], &["aarch64: t"], &[]);
    // Main moves: all of them again, and the banner is gone.
    s.main = sha(77);
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["a", "b"]));
    assert!(s.q.broken_on_main().is_empty());
}

#[test]
fn bisection_blames_only_what_the_base_does_not_fail_of() {
    let mut s = Sim::with_lanes(&["good", "bad"]);
    s.tick();
    let acts = fail_with(&mut s, &["x86_64: r"], &["aarch64: t"], &[]);
    assert!(kinds(&acts).contains(&"queue.split"), "{:?}", kinds(&acts));
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["good"]));
    fail_with(&mut s, &[], &["aarch64: t"], &[]);
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["bad"]));
    let acts = fail_with(&mut s, &["x86_64: r"], &["aarch64: t"], &[]);
    let strike = records(&acts, "queue.strike")[0].clone();
    assert_eq!(strike["commands"], serde_json::json!(["x86_64: r"]));
    assert!(ledger(&acts)[0].contains("ALSO FAIL ON MAIN: aarch64: t"));
    let strikes = |l: &str| {
        let v = s.q.view().entries;
        v.iter().find(|e| e.lane == l).unwrap().strikes
    };
    assert_eq!((strikes("good"), strikes("bad")), (0, 1));
}

#[test]
fn lanes_that_may_merge_are_tested_again_without_the_others() {
    let mut s = Sim::with_lanes(&["a", "b"]);
    s.tick();
    fail_with(&mut s, &[], &["aarch64: t"], &["b"]);
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["b"]));
    let job = s.jobs.remove(0);
    let acts = s.feed(Event::JobFinished {
        blamed: Default::default(),
        stage: job.stage,
        verdict: Verdict::Pass,
        arches: Arch::ALL.to_vec(),
        flaky_ok: false,
        culprit_commands: vec![],
        summary: None,
        base: BaseReport {
            commands: vec![OnBase {
                command: "aarch64: t".into(),
                text: "t on pi2".into(),
            }],
            only: false,
            mergeable: vec![],
        },
    });
    let line = ledger(&acts)[0].to_string();
    assert!(
        line.starts_with("MERGED [b ]") && line.contains("ALSO FAIL ON MAIN: t on pi2"),
        "{line}"
    );
    assert_eq!(s.state("b"), EntryState::Merged);
    // All mergeable and still failed: held, not tried for ever.
    s.tick();
    assert_eq!(s.jobs[0].lanes, names(&["a"]));
    fail_with(&mut s, &[], &["aarch64: t"], &["a"]);
    s.tick();
    assert!(s.jobs.is_empty());
}

// ----- the search for the culprit of a failed batch -----------------------

fn searching(lanes: &[&str], k: u32) -> Sim {
    let mut s = Sim::new(QueueConfig {
        search_culprit: true,
        k_min: k,
        ..Default::default()
    });
    for l in lanes {
        s.add(l, 0);
    }
    s
}

/// Runs to the end; every job as its lanes and whether it was a try only.
fn jobs_run(s: &mut Sim) -> Vec<(String, bool)> {
    let mut out = Vec::new();
    s.tick();
    while !s.jobs.is_empty() {
        out.push((s.jobs[0].lanes.join(""), !s.jobs[0].only.is_empty()));
        s.finish(0);
        s.tick();
        assert!(out.len() < 100, "queue does not converge: {out:?}");
    }
    out
}

/// Every fast-forward went to a tip that a whole job had tested.
fn merged_tips(s: &Sim) -> Vec<Sha> {
    s.log
        .iter()
        .filter_map(|a| match a {
            Action::FastForward { main_to, .. } => Some(main_to.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn a_search_names_the_culprit_and_the_rest_is_tested_whole() {
    let mut s = searching(&["a", "b", "c", "d", "e", "f"], 6);
    s.bad.insert("e".into());
    let jobs = jobs_run(&mut s);
    let want = [
        ("abcdef", false),
        ("abc", true),
        ("abcd", true),
        ("abcde", true),
        ("abcdf", false),
        // Alone, with the whole suite, until its strikes are up.
        ("e", false),
        ("e", false),
    ];
    let got: Vec<(&str, bool)> = jobs.iter().map(|(l, t)| (l.as_str(), *t)).collect();
    assert_eq!(got, want);
    for l in ["a", "b", "c", "d", "f"] {
        assert_eq!(s.state(l), EntryState::Merged, "{l}");
        assert_eq!(s.entry(l).strikes, 0, "{l}");
    }
    assert_eq!(s.state("e"), EntryState::Removed);
}

#[test]
fn a_try_asks_only_for_the_failed_commands_and_never_merges() {
    let mut s = searching(&["a", "b"], 2);
    s.bad.insert("b".into());
    s.tick();
    s.finish(0);
    let acts = &s.log;
    let asked: Vec<_> = acts
        .iter()
        .filter_map(|a| match a {
            Action::StartBatchJob {
                lanes,
                arches,
                only,
                extra_legs,
                tip,
                ..
            } if !only.is_empty() => Some((lanes, arches, only, extra_legs, tip)),
            _ => None,
        })
        .collect();
    assert_eq!(asked.len(), 1);
    let (lanes, arches, only, extra, tip) = asked[0];
    assert_eq!(lanes, &["a"]);
    assert_eq!(arches, &[Arch::X86_64]);
    assert_eq!(only, &["x86_64: pipetest"]);
    assert!(extra.is_empty());
    let tip = tip.clone();
    // The try passes, even on both architectures: main stays.
    let main = s.main.clone();
    s.finish_with(0, Verdict::Pass, &Arch::ALL);
    assert_eq!(s.main, main);
    assert!(!merged_tips(&s).contains(&tip));
    // `a` is tested once more, with everything.
    assert_eq!(s.jobs[0].lanes, ["a"]);
    assert!(s.jobs[0].only.is_empty());
}

#[test]
fn without_the_setting_a_failed_batch_is_halved_as_before() {
    let mut s = Sim::new(QueueConfig {
        k_min: 4,
        ..Default::default()
    });
    for l in ["a", "b", "c", "d"] {
        s.add(l, 0);
    }
    s.bad.insert("a".into());
    let jobs = jobs_run(&mut s);
    assert!(jobs.iter().all(|(_, only)| !only));
    assert_eq!(jobs[1].0, "ab");
}

#[test]
fn two_culprits_of_the_same_failure_end_in_halving() {
    let mut s = searching(&["a", "b", "c", "d", "e", "f", "g", "h"], 8);
    s.bad.extend(["c".to_string(), "g".to_string()]);
    jobs_run(&mut s);
    for l in ["a", "b", "d", "e", "f", "h"] {
        assert_eq!(s.state(l), EntryState::Merged, "{l}");
    }
    for l in ["c", "g"] {
        assert_eq!(s.state(l), EntryState::Removed, "{l}");
    }
}

#[test]
fn what_no_command_of_a_test_leg_explains_is_not_searched() {
    for culprits in [
        vec![],
        vec!["rpi5-check: build".to_string()],
        vec!["x86_64: pipetest".to_string(), "kvmgate: x".to_string()],
    ] {
        let mut s = searching(&["a", "b"], 2);
        s.tick();
        let job = s.jobs.remove(0);
        s.feed(Event::JobFinished {
            blamed: Default::default(),
            base: Default::default(),
            summary: None,
            stage: job.stage,
            verdict: Verdict::Fail,
            arches: Arch::ALL.to_vec(),
            flaky_ok: false,
            culprit_commands: culprits.clone(),
        });
        assert_eq!(s.jobs[0].lanes, ["a"], "{culprits:?}");
        assert!(s.jobs[0].only.is_empty(), "{culprits:?}");
    }
}

#[test]
fn a_try_without_an_answer_ends_in_halving() {
    for verdict in [Verdict::InfraError, Verdict::Inconclusive] {
        let mut s = searching(&["a", "b", "c", "d"], 4);
        s.bad.insert("d".into());
        s.tick();
        s.finish(0);
        assert!(!s.jobs[0].only.is_empty());
        s.finish_with(0, verdict, &[]);
        assert_eq!(s.jobs[0].lanes, ["a", "b"]);
        assert!(s.jobs[0].only.is_empty());
        jobs_run(&mut s);
        for l in ["a", "b", "c"] {
            assert_eq!(s.state(l), EntryState::Merged, "{l}");
        }
        assert_eq!(s.state("d"), EntryState::Removed);
    }
}

#[test]
fn a_try_that_fails_of_something_else_blames_nobody() {
    let mut s = searching(&["a", "b", "c", "d"], 4);
    s.tick();
    s.finish_with(0, Verdict::Fail, &Arch::ALL);
    let job = s.jobs.remove(0);
    s.feed(Event::JobFinished {
        blamed: Default::default(),
        base: Default::default(),
        summary: None,
        stage: job.stage,
        verdict: Verdict::Fail,
        arches: vec![Arch::X86_64],
        flaky_ok: false,
        culprit_commands: vec![],
    });
    assert_eq!(s.jobs[0].lanes, ["a", "b"]);
    assert!(s.jobs[0].only.is_empty());
}

#[test]
fn a_lane_that_leaves_ends_the_search() {
    // In the running try, and outside it.
    for gone in ["a", "d"] {
        let mut s = searching(&["a", "b", "c", "d"], 4);
        s.tick();
        s.finish_with(0, Verdict::Fail, &Arch::ALL);
        s.feed(Event::Remove {
            lane: gone.into(),
            reason: "withdrawn".into(),
            by: "tester".into(),
        });
        jobs_run(&mut s);
        for l in ["a", "b", "c", "d"].iter().filter(|l| **l != gone) {
            assert_eq!(s.state(l), EntryState::Merged, "{l}, without {gone}");
        }
        assert_eq!(s.state(gone), EntryState::Removed);
    }
}

#[test]
fn a_search_survives_a_restart() {
    let mut s = searching(&["a", "b", "c", "d"], 4);
    s.bad.insert("c".into());
    s.tick();
    s.finish(0);
    let text = serde_json::to_string(&s.q).unwrap();
    s.q = serde_json::from_str(&text).unwrap();
    s.finish(0);
    jobs_run(&mut s);
    assert_eq!(s.state("c"), EntryState::Removed);
    assert_eq!(s.state("d"), EntryState::Merged);
}

#[test]
fn a_state_from_before_the_search_loads() {
    let s = Sim::with_lanes(&["a", "b"]);
    let mut v = serde_json::to_value(&s.q).unwrap();
    let q = v.as_object_mut().unwrap();
    q.remove("search");
    q.remove("searched");
    for slot in q["slots"].as_array_mut().unwrap() {
        slot.as_object_mut().unwrap().remove("suspect");
        slot.as_object_mut().unwrap().remove("passed_over");
    }
    let back: Queue = serde_json::from_value(v).unwrap();
    assert_eq!(back, s.q);
}

#[test]
fn a_suspect_waits_until_the_others_are_through() {
    let mut s = searching(&["a", "b", "c"], 3);
    s.bad.insert("a".into());
    s.tick();
    s.finish(0);
    s.add("x", 0);
    s.add("y", 0);
    let jobs = jobs_run(&mut s);
    let whole: Vec<&str> = jobs
        .iter()
        .filter(|(_, only)| !only)
        .map(|(l, _)| l.as_str())
        .collect();
    assert_eq!(whole, ["bc", "xy", "a", "a"]);
}

#[test]
fn lanes_that_fail_alone_get_their_strike_without_a_search() {
    fn fail(s: &mut Sim, lane: &str) {
        let job = s.jobs.remove(0);
        s.feed(Event::JobFinished {
            blamed: [(lane.to_string(), vec!["x86_64: check:seam".to_string()])].into(),
            base: Default::default(),
            summary: None,
            stage: job.stage,
            verdict: Verdict::Fail,
            arches: vec![Arch::X86_64],
            flaky_ok: false,
            culprit_commands: vec!["x86_64: check:seam".into()],
        });
    }
    for search_culprit in [false, true] {
        let mut s = Sim::new(QueueConfig {
            k_min: 4,
            search_culprit,
            ..Default::default()
        });
        for l in ["a", "b", "c", "d"] {
            s.add(l, 0);
        }
        s.tick();
        assert_eq!(s.jobs[0].lanes.len(), 4);
        fail(&mut s, "b");
        assert_eq!(s.entry("b").strikes, 1);
        assert_eq!(s.q.culprit_commands("b"), ["x86_64: check:seam"]);
        assert_eq!(s.q.batch_size(), 4);
        // The others go on at once, with everything; then it alone.
        assert_eq!(s.jobs[0].lanes, ["a", "c", "d"]);
        assert!(s.jobs[0].only.is_empty());
        s.finish(0);
        s.tick();
        assert_eq!(s.jobs[0].lanes, ["b"]);
        fail(&mut s, "b");
        assert_eq!(s.state("b"), EntryState::Removed);
        for l in ["a", "c", "d"] {
            assert_eq!((s.state(l), s.entry(l).strikes), (EntryState::Merged, 0));
        }
    }
}

/// A server from before the search would take a try for a whole test and
/// merge what passes: it must not be able to read the state.
#[test]
fn a_try_is_stored_so_that_older_servers_refuse_it() {
    let mut s = searching(&["a", "b"], 2);
    s.tick();
    s.finish_with(0, Verdict::Fail, &Arch::ALL);
    assert!(!s.jobs[0].only.is_empty());
    let v = serde_json::to_value(&s.q).unwrap();
    let old = ["planned", "testing", "passed", "failed", "discarded"];
    let state = v["stages"][0]["state"].as_str().unwrap();
    assert!(!old.contains(&state), "{state}");
    // Clients are told what they know.
    assert_eq!(s.stages()[0].1, StageState::Testing);
}

#[test]
fn a_suspect_waits_for_a_few_batches_only() {
    let mut s = searching(&["bad", "a"], 2);
    s.bad.insert("bad".into());
    s.tick();
    s.finish(0); // the batch
    s.finish(0); // [bad] is the culprit
    let mut order = Vec::new();
    for i in 0..12 {
        // There is always more to do.
        s.add(&format!("x{i}"), 0);
        s.add(&format!("y{i}"), 0);
        s.tick();
        order.push(s.jobs[0].lanes.join(" "));
        s.finish(0);
        if s.state("bad") == EntryState::Removed {
            break;
        }
    }
    let at: Vec<usize> = (0..order.len()).filter(|i| order[*i] == "bad").collect();
    assert_eq!(at, [4, 8], "{order:?}");
}

#[test]
fn a_suspect_of_higher_priority_does_not_wait() {
    let mut s = searching(&["a"], 2);
    s.add("bad", 0);
    s.bad.insert("bad".into());
    s.tick();
    s.finish(0);
    while s.jobs[0].lanes.contains(&"bad".to_string()) || !s.jobs[0].only.is_empty() {
        s.finish(0);
    }
    s.feed(Event::SetPriority {
        lane: "bad".into(),
        priority: 5,
    });
    s.add("x", 0);
    s.finish(0);
    s.tick();
    assert_eq!(s.jobs[0].lanes, ["bad"]);
}

#[test]
fn a_new_commit_is_under_no_suspicion() {
    let mut s = searching(&["bad", "a"], 2);
    s.bad.insert("bad".into());
    s.tick();
    s.finish(0);
    s.finish(0);
    assert_eq!(s.jobs[0].lanes, ["a"]);
    s.bad.clear();
    s.add("x", 0);
    let mut e = new_entry("bad", 0);
    e.sha = sha(9000);
    e.branch_tip = Some(sha(9000));
    s.feed(Event::Add(e));
    s.finish(0);
    s.tick();
    assert_eq!(s.jobs[0].lanes, ["bad", "x"]);
}

// ----- what a failed batch leaves ------------------------------------------

fn waiting_groups(s: &Sim) -> Vec<(Vec<String>, i32)> {
    let groups = s.q.view().groups;
    groups.into_iter().map(|g| (g.lanes, g.priority)).collect()
}

fn why(s: &Sim) -> String {
    let train = s.q.view().train.expect("a batch is tested");
    train.stages[0].why.clone().expect("it says why")
}

/// a..d (priority 28, 28, 27, 27) in one batch that has just failed; before
/// its verdict `urgent` was queued.
fn halved(urgent: &[(&str, i32)]) -> Sim {
    let cfg = QueueConfig {
        k_min: 4,
        ..Default::default()
    };
    let mut s = Sim::new(cfg);
    s.bad.insert("d".into());
    for (l, p) in [("a", 28), ("b", 28), ("c", 27), ("d", 27)] {
        s.add(l, p);
    }
    s.tick();
    assert_eq!(s.jobs[0].lanes, ["a", "b", "c", "d"]);
    for (l, p) in urgent {
        s.add(l, *p);
    }
    s.finish(0);
    s
}

#[test]
fn a_lane_above_the_halves_goes_first_and_the_halves_stay_together() {
    let mut s = halved(&[("low", 27), ("same", 28), ("fix", 31), ("next", 29)]);
    assert_eq!(s.jobs[0].lanes, ["fix", "next"]);
    assert_eq!(
        why(&s),
        "priority 31 goes before what a failed batch left (28)"
    );
    let two = |a: &str, b: &str, p| (vec![a.to_string(), b.to_string()], p);
    assert_eq!(waiting_groups(&s), [two("a", "b", 28), two("c", "d", 27)]);
    s.finish(0);
    assert_eq!(s.jobs[0].lanes, ["a", "b"], "no lane is above it any more");
    assert_eq!(why(&s), "left from a failed batch, priority 28");
    s.finish(0);
    // `same` is above what is left now.
    assert_eq!(s.jobs[0].lanes, ["same"]);
    s.finish(0);
    assert_eq!(s.jobs[0].lanes, ["c", "d"]);
    s.finish(0);
    assert_eq!(s.jobs[0].lanes, ["c"]);
    s.finish(0);
    s.finish(0);
    assert!(waiting_groups(&s).is_empty());
}

#[test]
fn a_higher_priority_for_one_lane_moves_its_whole_group() {
    let mut s = halved(&[("fix", 31)]);
    assert_eq!(s.jobs[0].lanes, ["fix"]);
    s.feed(Event::SetPriority {
        lane: "d".into(),
        priority: 30,
    });
    s.finish(0);
    assert_eq!(s.jobs[0].lanes, ["c", "d"]);
}

#[test]
fn a_lane_that_is_removed_and_queued_again_is_on_its_own() {
    for remove in [true, false] {
        let mut s = halved(&[("fix", 31)]);
        for l in ["a", "b"] {
            if remove {
                s.feed(Event::Remove {
                    lane: l.into(),
                    reason: "test".into(),
                    by: "tester".into(),
                });
            }
            s.add(l, 5);
        }
        let left = (vec!["c".to_string(), "d".to_string()], 27);
        assert_eq!(waiting_groups(&s), [left], "removed first: {remove}");
        s.finish(0);
        assert_eq!(s.jobs[0].lanes, ["c", "d"]);
        // Also while its group is being tested.
        s.feed(Event::Remove {
            lane: "c".into(),
            reason: "test".into(),
            by: "tester".into(),
        });
        s.add("c", 1);
        assert_eq!(s.jobs.last().unwrap().lanes, ["d"]);
    }
}

#[test]
fn a_search_ends_with_a_lane_that_leaves_the_queue() {
    let cfg = QueueConfig {
        k_min: 4,
        search_culprit: true,
        ..Default::default()
    };
    let mut s = Sim::new(cfg);
    s.bad.insert("d".into());
    for l in ["a", "b", "c", "d"] {
        s.add(l, 0);
    }
    s.tick();
    s.finish(0);
    assert_eq!(s.jobs.last().unwrap().lanes, ["a", "b"], "the first try");
    assert!(why(&s).starts_with("looks for the lane that fails"));
    s.feed(Event::Remove {
        lane: "d".into(),
        reason: "test".into(),
        by: "tester".into(),
    });
    s.add("d", 0);
    let job = s.jobs.last().unwrap();
    assert_eq!((job.lanes.len(), job.only.len()), (2, 0), "whole suite");
    let rest: Vec<String> = waiting_groups(&s).into_iter().flat_map(|g| g.0).collect();
    assert_eq!(rest, ["c"], "d is on its own");
}

#[test]
fn a_group_without_lanes_does_not_hold_up_the_train() {
    let mut s = halved(&[("x", 1), ("y", 1), ("z", 1), ("u", 1), ("v", 1)]);
    // As an older version may have stored it.
    let mut stored = serde_json::to_value(&s.q).unwrap();
    let groups = stored["bisect"].as_array_mut().unwrap();
    groups.push(serde_json::json!([]));
    groups.push(serde_json::json!(["long-gone"]));
    s.q = serde_json::from_value(stored).unwrap();
    s.bad.clear();
    s.depth = 2;
    while !waiting_groups(&s).is_empty() || s.jobs[0].lanes == ["c", "d"] {
        s.finish(0);
    }
    s.tick();
    assert_eq!(s.jobs.len(), 2, "one batch on top of the other");
}
