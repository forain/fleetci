//! Sharding (design 7.3): cutting a job's command list into shards.
//!
//! - Longest-processing-time-first over the duration estimates, with a
//!   target shard length, so shards are small enough to rebalance.
//! - Skip lists apply here, per host class: a shard never holds a command
//!   its class may not run. Such commands are handed back, never dropped.
//! - Commands that share a boot have the same cmdline (one boot group). A
//!   group longer than the target is cut over several shards, each of which
//!   boots it once; every boot costs `boot_overhead_s`.
//! - Commands that boot their own VM (`self_boots`) never share a shard
//!   with a shared-VM boot group.
//! - The same input always gives the same shards.

use crate::estimate::{Estimator, SpeedClass};
use crate::skip::{HostClass, SkipLists};
use fleet_proto::{Accel, Arch, MachineId, PlannedCommand};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The host class a set of shards is cut for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardClass {
    pub class: HostClass,
    /// A machine of the class, used for its speed factors when a command has
    /// no history on the class.
    pub machine: MachineId,
    pub arch: Arch,
    /// The acceleration guests get on the class.
    pub accel: Option<Accel>,
    /// Hosts of the class have a Rust toolchain.
    pub has_cargo: bool,
}

/// One shard: the commands of one future test task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Shard {
    /// In plan order, each boot group contiguous.
    pub commands: Vec<PlannedCommand>,
    pub estimate_s: f64,
    /// The shard holds only commands that boot their own VM.
    pub self_boots: bool,
}

/// A command a class may not run, with the reason.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Excluded {
    pub command: PlannedCommand,
    pub reason: String,
}

/// The shards for one class, and the commands that have to run elsewhere.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ShardPlan {
    pub shards: Vec<Shard>,
    /// Commands the class may not run. The caller must plan them on another
    /// class; they are never silently left out.
    pub excluded: Vec<Excluded>,
}

/// The shards of one class in a multi-class plan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassShards {
    pub class: HostClass,
    pub shards: Vec<Shard>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case")]
pub enum ShardError {
    /// An empty command list is an error, never "nothing to do" (8.4).
    #[error("the planned command list is empty")]
    EmptyPlan,
    #[error("command {name:?} is planned twice")]
    DuplicateCommand { name: String },
    /// No class may run these commands; the job cannot be complete.
    #[error("no host class may run: {}", commands.join(", "))]
    NoClassCanRun { commands: Vec<String> },
}

fn check(commands: &[PlannedCommand]) -> Result<(), ShardError> {
    if commands.is_empty() {
        return Err(ShardError::EmptyPlan);
    }
    let mut seen = BTreeSet::new();
    for c in commands {
        if !seen.insert(c.name.as_str()) {
            return Err(ShardError::DuplicateCommand {
                name: c.name.clone(),
            });
        }
    }
    Ok(())
}

/// Why `class` may not run `command`, if so.
fn exclusion(command: &PlannedCommand, class: &ShardClass, skips: &SkipLists) -> Option<String> {
    if let Some(reason) = skips.skip_reason(&command.name, &class.class, None) {
        return Some(reason.to_string());
    }
    if command.needs_cargo && !class.has_cargo {
        return Some("needs cargo".to_string());
    }
    None
}

/// Commands that are packed as one piece, with their estimated seconds.
struct Unit {
    /// Indexes into the plan, ascending.
    members: Vec<usize>,
    /// Command seconds plus, for a shared boot, the boot itself.
    seconds: f64,
}

/// The index of the least loaded bin; the lowest index on a tie.
fn least(load: &[f64]) -> usize {
    let mut least = 0;
    for i in 1..load.len() {
        if load[i] < load[least] {
            least = i;
        }
    }
    least
}

/// Cuts one boot group that is longer than the target into pieces, each of
/// which boots the group's cmdline once. LPT-first over the group's
/// commands, so the pieces are of similar length.
fn split_group(members: &[usize], seconds: &[f64], target_s: f64, boot_s: f64) -> Vec<Unit> {
    let total: f64 = members.iter().map(|&i| seconds[i]).sum();
    // What a piece can hold next to its own boot.
    let room = target_s - boot_s;
    let pieces = if room > 0.0 {
        ((total / room).ceil() as usize).clamp(1, members.len())
    } else {
        members.len()
    };
    let mut order: Vec<usize> = members.to_vec();
    order.sort_by(|&a, &b| seconds[b].total_cmp(&seconds[a]).then(a.cmp(&b)));
    let mut load = vec![0.0f64; pieces];
    let mut held: Vec<Vec<usize>> = vec![Vec::new(); pieces];
    for i in order {
        let at = least(&load);
        load[at] += seconds[i];
        held[at].push(i);
    }
    held.into_iter()
        .zip(load)
        .filter(|(m, _)| !m.is_empty())
        .map(|(mut members, load)| {
            members.sort_unstable();
            Unit {
                members,
                seconds: load + boot_s,
            }
        })
        .collect()
}

/// LPT-first packing of one pool of units into shards. `seconds` holds the
/// estimate per plan index; `boot_s` is added once per boot group a shard
/// holds (zero for the pool of self-booting commands).
fn pack(
    mut units: Vec<Unit>,
    commands: &[PlannedCommand],
    seconds: &[f64],
    target_s: f64,
    boot_s: f64,
    self_boots: bool,
    out: &mut Vec<Shard>,
) {
    if units.is_empty() {
        return;
    }
    units.sort_by_key(|u| u.members[0]);
    let total: f64 = units.iter().map(|u| u.seconds).sum();
    let bins = ((total / target_s).ceil() as usize).clamp(1, units.len());
    let mut order: Vec<&Unit> = units.iter().collect();
    order.sort_by(|a, b| {
        b.seconds
            .total_cmp(&a.seconds)
            .then(a.members[0].cmp(&b.members[0]))
    });
    let mut load = vec![0.0f64; bins];
    let mut held: Vec<Vec<usize>> = vec![Vec::new(); bins];
    for u in order {
        let at = least(&load);
        load[at] += u.seconds;
        held[at].extend(&u.members);
    }
    for mut members in held {
        if members.is_empty() {
            continue;
        }
        // Plan order, each boot group contiguous: a group sits where its
        // first command of this shard is. Two pieces of one group that land
        // in the same shard become one boot again.
        members.sort_unstable();
        let mut first: BTreeMap<&str, usize> = BTreeMap::new();
        if !self_boots {
            for &i in &members {
                first.entry(commands[i].boot_group.as_str()).or_insert(i);
            }
            members.sort_by_key(|&i| (first[commands[i].boot_group.as_str()], i));
        }
        let estimate_s =
            members.iter().map(|&i| seconds[i]).sum::<f64>() + boot_s * first.len() as f64;
        out.push(Shard {
            commands: members.iter().map(|&i| commands[i].clone()).collect(),
            estimate_s,
            self_boots,
        });
    }
}

/// Cuts `commands` into shards for one host class.
///
/// Commands the class may not run (skip list, or cargo where the class has
/// none) come back in `excluded`.
///
/// Boots: commands of one boot group share a boot cmdline, and a boot never
/// mixes the commands of two groups. A shard boots once per boot group it
/// holds, at `boot_overhead_s` each, which is part of `estimate_s`. A group
/// that fits the target shard length (`shard_target_s`) with its boot stays
/// in one shard. A longer group is cut into pieces of about the target
/// length; each piece boots the group's cmdline again, so a large suite
/// spreads over shards and hosts. Commands that boot their own VM
/// (`self_boots`) are packed apart and carry no boot overhead.
pub fn plan_shards(
    commands: &[PlannedCommand],
    class: &ShardClass,
    skips: &SkipLists,
    est: &Estimator<'_>,
) -> Result<ShardPlan, ShardError> {
    check(commands)?;
    let mut plan = ShardPlan::default();
    let speed = match class.accel {
        Some(a) => SpeedClass::Guest(class.arch, a),
        None => SpeedClass::Host,
    };
    let target_s = match est.config.shard_target_s {
        t if t.is_finite() && t > 0.0 => t,
        _ => f64::INFINITY,
    };
    let boot_s = match est.config.boot_overhead_s {
        b if b.is_finite() && b > 0.0 => b,
        _ => 0.0,
    };
    let mut seconds = vec![0.0f64; commands.len()];
    // Boot groups in plan order of their first command.
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut by_group: BTreeMap<&str, usize> = BTreeMap::new();
    let mut own: Vec<Unit> = Vec::new();
    for (i, c) in commands.iter().enumerate() {
        if let Some(reason) = exclusion(c, class, skips) {
            plan.excluded.push(Excluded {
                command: c.clone(),
                reason,
            });
            continue;
        }
        seconds[i] = est
            .command(&c.name, &class.machine, &class.class, class.accel, speed)
            .seconds
            * f64::from(c.repeat.max(1));
        if c.self_boots {
            own.push(Unit {
                members: vec![i],
                seconds: seconds[i],
            });
        } else {
            let at = *by_group.entry(c.boot_group.as_str()).or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
            groups[at].push(i);
        }
    }
    let mut shared: Vec<Unit> = Vec::new();
    for members in groups {
        let total: f64 = members.iter().map(|&i| seconds[i]).sum();
        if total + boot_s <= target_s || members.len() == 1 {
            shared.push(Unit {
                members,
                seconds: total + boot_s,
            });
        } else {
            shared.extend(split_group(&members, &seconds, target_s, boot_s));
        }
    }
    pack(
        shared,
        commands,
        &seconds,
        target_s,
        boot_s,
        false,
        &mut plan.shards,
    );
    pack(
        own,
        commands,
        &seconds,
        target_s,
        0.0,
        true,
        &mut plan.shards,
    );
    Ok(plan)
}

/// Cuts `commands` into shards for several host classes of one arch, in
/// order of preference: each command goes to the first class that may run
/// it. Every command ends up in exactly one shard, or the call fails with
/// [`ShardError::NoClassCanRun`].
pub fn plan_shards_for_classes(
    commands: &[PlannedCommand],
    classes: &[ShardClass],
    skips: &SkipLists,
    est: &Estimator<'_>,
) -> Result<Vec<ClassShards>, ShardError> {
    check(commands)?;
    let mut per_class: Vec<Vec<PlannedCommand>> = vec![Vec::new(); classes.len()];
    let mut homeless = Vec::new();
    for c in commands {
        match classes
            .iter()
            .position(|class| exclusion(c, class, skips).is_none())
        {
            Some(i) => per_class[i].push(c.clone()),
            None => homeless.push(c.name.clone()),
        }
    }
    if !homeless.is_empty() {
        return Err(ShardError::NoClassCanRun { commands: homeless });
    }
    let mut out = Vec::new();
    for (class, cmds) in classes.iter().zip(per_class) {
        if cmds.is_empty() {
            continue;
        }
        let plan = plan_shards(&cmds, class, skips, est)?;
        debug_assert!(plan.excluded.is_empty());
        out.push(ClassShards {
            class: class.class.clone(),
            shards: plan.shards,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SchedConfig;
    use crate::estimate::{DurationHistory, SpeedFactors};
    use crate::skip::SkipScope;

    fn class(name: &str, machine: &str, accel: Accel, has_cargo: bool) -> ShardClass {
        ShardClass {
            class: HostClass::new(name),
            machine: MachineId::new(machine),
            arch: Arch::Aarch64,
            accel: Some(accel),
            has_cargo,
        }
    }
    fn mac() -> ShardClass {
        class("mac", "mac", Accel::Hvf, true)
    }
    fn pi() -> ShardClass {
        class("pi", "pi1", Accel::Kvm, false)
    }

    fn cmd(name: &str, group: &str) -> PlannedCommand {
        PlannedCommand {
            name: name.to_string(),
            suite: "s".to_string(),
            boot_group: group.to_string(),
            self_boots: false,
            needs_cargo: false,
            not_applicable: None,
            repeat: 1,
            no_retry: false,
            limit_s: None,
        }
    }
    fn host_test(name: &str) -> PlannedCommand {
        PlannedCommand {
            self_boots: true,
            boot_group: String::new(),
            ..cmd(name, "")
        }
    }

    /// History with `(name, seconds)` on every class used in the tests.
    fn history(durations: &[(&str, f64)]) -> DurationHistory {
        let mut h = DurationHistory::default();
        for (name, s) in durations {
            h.record(name, &HostClass::new("mac"), Some(Accel::Hvf), *s);
            h.record(name, &HostClass::new("pi"), Some(Accel::Kvm), *s);
        }
        h
    }

    /// The design's defaults, but boots cost nothing: estimates are the
    /// command seconds alone.
    fn free_boots() -> SchedConfig {
        SchedConfig {
            boot_overhead_s: 0.0,
            ..Default::default()
        }
    }

    fn run_cfg(
        commands: &[PlannedCommand],
        class: &ShardClass,
        skips: &SkipLists,
        h: &DurationHistory,
        cfg: &SchedConfig,
    ) -> ShardPlan {
        let sp = SpeedFactors::default();
        plan_shards(commands, class, skips, &Estimator::new(h, &sp, cfg)).unwrap()
    }

    /// Shards without boot overhead.
    fn run(
        commands: &[PlannedCommand],
        class: &ShardClass,
        skips: &SkipLists,
        h: &DurationHistory,
    ) -> ShardPlan {
        run_cfg(commands, class, skips, h, &free_boots())
    }

    /// Every boot group of a shard is contiguous and in plan order.
    fn assert_boots_contiguous(plan: &ShardPlan) {
        for s in &plan.shards {
            let mut seen: Vec<&str> = Vec::new();
            for c in &s.commands {
                if seen.last() != Some(&c.boot_group.as_str()) {
                    assert!(
                        !seen.contains(&c.boot_group.as_str()),
                        "group {} is booted twice in one shard: {:?}",
                        c.boot_group,
                        names(s)
                    );
                    seen.push(&c.boot_group);
                }
            }
        }
    }

    fn names(s: &Shard) -> Vec<&str> {
        s.commands.iter().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn empty_and_duplicate_plans_are_errors() {
        let (h, sp, cfg) = (
            DurationHistory::default(),
            SpeedFactors::default(),
            SchedConfig::default(),
        );
        let est = Estimator::new(&h, &sp, &cfg);
        let none = SkipLists::default();
        assert_eq!(
            plan_shards(&[], &mac(), &none, &est),
            Err(ShardError::EmptyPlan)
        );
        assert_eq!(
            plan_shards_for_classes(&[], &[mac()], &none, &est),
            Err(ShardError::EmptyPlan)
        );
        let dup = [cmd("a", "g"), cmd("a", "g")];
        assert_eq!(
            plan_shards(&dup, &mac(), &none, &est),
            Err(ShardError::DuplicateCommand { name: "a".into() })
        );
    }

    #[test]
    fn lpt_packs_to_the_target_length() {
        // Seven one-command boot groups, 1800 s in total: three shards of 12 min.
        let durs = [
            ("a", 600.0),
            ("b", 300.0),
            ("c", 300.0),
            ("d", 200.0),
            ("e", 200.0),
            ("f", 100.0),
            ("g", 100.0),
        ];
        let cmds: Vec<_> = durs.iter().map(|(n, _)| cmd(n, n)).collect();
        let plan = run(&cmds, &mac(), &SkipLists::default(), &history(&durs));
        let got: Vec<(Vec<&str>, f64)> = plan
            .shards
            .iter()
            .map(|s| (names(s), s.estimate_s))
            .collect();
        // LPT: a | b | c ; d->b ; e->c ; f->b (500 is the least, lowest index) ; g->c.
        assert_eq!(
            got,
            vec![
                (vec!["a"], 600.0),
                (vec!["b", "d", "f"], 600.0),
                (vec!["c", "e", "g"], 600.0)
            ]
        );
        assert!(plan.excluded.is_empty());
    }

    #[test]
    fn shard_count_follows_total_and_target() {
        // (number of 60 s commands, target, expected shards)
        let cases = [
            (1, 720.0, 1),
            (12, 720.0, 1),
            (13, 720.0, 2),
            (36, 720.0, 3),
            (36, 600.0, 4),
            (3, 10.0, 3),
        ];
        for (n, target, want) in cases {
            let cmds: Vec<_> = (0..n)
                .map(|i| cmd(&format!("c{i:02}"), &format!("g{i:02}")))
                .collect();
            let (h, sp) = (DurationHistory::default(), SpeedFactors::default());
            let cfg = SchedConfig {
                shard_target_s: target,
                ..free_boots()
            };
            let plan = plan_shards(
                &cmds,
                &mac(),
                &SkipLists::default(),
                &Estimator::new(&h, &sp, &cfg),
            )
            .unwrap();
            assert_eq!(plan.shards.len(), want, "n={n} target={target}");
            let total: usize = plan.shards.iter().map(|s| s.commands.len()).sum();
            assert_eq!(total, n);
        }
    }

    #[test]
    fn boot_groups_that_fit_stay_together_and_long_ones_split() {
        // Group "a" (1000 s) is longer than the 720 s target: two shards
        // boot it, 500 s each. Groups "b" and "c" (250 s) stay whole.
        let mut cmds = Vec::new();
        let mut durs = Vec::new();
        let big: Vec<String> = (0..10).map(|i| format!("big{i}")).collect();
        let small: Vec<String> = (0..10).map(|i| format!("small{i}")).collect();
        for i in 0..10 {
            // Interleaved in the plan on purpose.
            cmds.push(cmd(&big[i], "cmdline=a"));
            cmds.push(cmd(
                &small[i],
                if i % 2 == 0 { "cmdline=b" } else { "cmdline=c" },
            ));
            durs.push((big[i].as_str(), 100.0));
            durs.push((small[i].as_str(), 50.0));
        }
        let plan = run(&cmds, &mac(), &SkipLists::default(), &history(&durs));
        let holders = |group: &str| -> Vec<usize> {
            plan.shards
                .iter()
                .enumerate()
                .filter(|(_, s)| s.commands.iter().any(|c| c.boot_group == group))
                .map(|(i, _)| i)
                .collect()
        };
        assert_eq!(holders("cmdline=a").len(), 2);
        assert_eq!(holders("cmdline=b").len(), 1);
        assert_eq!(holders("cmdline=c").len(), 1);
        let got: Vec<(Vec<&str>, f64)> = plan
            .shards
            .iter()
            .map(|s| (names(s), s.estimate_s))
            .collect();
        // 1500 s in all: three shards. LPT: a1 | a2 | b ; c joins b.
        assert_eq!(
            got,
            vec![
                (vec!["big0", "big2", "big4", "big6", "big8"], 500.0),
                (vec!["big1", "big3", "big5", "big7", "big9"], 500.0),
                (
                    vec![
                        "small0", "small2", "small4", "small6", "small8", "small1", "small3",
                        "small5", "small7", "small9"
                    ],
                    500.0
                ),
            ]
        );
        assert_boots_contiguous(&plan);
    }

    #[test]
    fn a_large_suite_is_booted_once_per_shard() {
        // One boot group of `n` commands of `secs` s each, target 720 s:
        // (n, secs, boot overhead, expected shard estimates).
        let cases: Vec<(usize, f64, f64, Vec<f64>)> = vec![
            // Fits with its boot: one shard, one boot.
            (10, 60.0, 60.0, vec![660.0]),
            (11, 60.0, 60.0, vec![720.0]),
            // 720 s of commands + the boot is over the target: two boots.
            (12, 60.0, 60.0, vec![420.0, 420.0]),
            (12, 60.0, 0.0, vec![720.0]),
            // 4000 s: seven pieces of at most 660 s of commands, each with its boot.
            (
                40,
                100.0,
                60.0,
                vec![660.0, 660.0, 660.0, 660.0, 660.0, 560.0, 560.0],
            ),
            (
                40,
                100.0,
                0.0,
                vec![700.0, 700.0, 700.0, 700.0, 600.0, 600.0],
            ),
            // A slower boot leaves less room per piece.
            (12, 100.0, 320.0, vec![720.0, 720.0, 720.0]),
            // One command longer than the target cannot be cut.
            (1, 5000.0, 60.0, vec![5060.0]),
            (2, 5000.0, 60.0, vec![5060.0, 5060.0]),
            // The boot alone is longer than the target: one command per boot.
            (3, 10.0, 800.0, vec![810.0, 810.0, 810.0]),
        ];
        for (n, secs, boot, want) in cases {
            let cmds: Vec<_> = (0..n).map(|i| cmd(&format!("c{i:02}"), "suite")).collect();
            let durs: Vec<(&str, f64)> = cmds.iter().map(|c| (c.name.as_str(), secs)).collect();
            let cfg = SchedConfig {
                boot_overhead_s: boot,
                ..Default::default()
            };
            let what = format!("{n} x {secs} s, boot {boot} s");
            let h = history(&durs);
            let plan = run_cfg(&cmds, &mac(), &SkipLists::default(), &h, &cfg);
            let got: Vec<f64> = plan.shards.iter().map(|s| s.estimate_s).collect();
            assert_eq!(got, want, "{what}");
            // Every command is in exactly one shard, in plan order within it.
            let mut all: Vec<&str> = plan.shards.iter().flat_map(names).collect();
            for s in &plan.shards {
                assert!(names(s).windows(2).all(|w| w[0] < w[1]), "{what}");
                assert!(!s.self_boots);
            }
            all.sort();
            let planned: Vec<&str> = cmds.iter().map(|c| c.name.as_str()).collect();
            assert_eq!(all, planned, "{what}");
            // Deterministic.
            assert_eq!(
                run_cfg(&cmds, &mac(), &SkipLists::default(), &h, &cfg),
                plan
            );
        }
    }

    #[test]
    fn split_suites_never_mix_boots() {
        // Two long suites with different cmdlines, a short one, and host
        // tests that boot their own VM, interleaved in the plan.
        let mut cmds = Vec::new();
        let mut durs: Vec<(String, f64)> = Vec::new();
        for i in 0..30 {
            let (name, group, secs) = match i % 3 {
                0 => (format!("net{i:02}"), "cmdline=net", 90.0),
                1 => (format!("fs{i:02}"), "cmdline=fs", 70.0),
                _ => (format!("misc{i:02}"), "cmdline=misc", 20.0),
            };
            cmds.push(cmd(&name, group));
            durs.push((name, secs));
            if i % 10 == 0 {
                let name = format!("host:t{i:02}.py");
                cmds.push(host_test(&name));
                durs.push((name, 300.0));
            }
        }
        let refs: Vec<(&str, f64)> = durs.iter().map(|(n, s)| (n.as_str(), *s)).collect();
        let secs = |name: &str| refs.iter().find(|(n, _)| *n == name).unwrap().1;
        let h = history(&refs);
        let cfg = SchedConfig::default(); // 720 s target, 60 s per boot
        let plan = run_cfg(&cmds, &mac(), &SkipLists::default(), &h, &cfg);
        assert_boots_contiguous(&plan);
        let mut count = 0;
        let mut boots: BTreeMap<&str, usize> = BTreeMap::new();
        for s in &plan.shards {
            count += s.commands.len();
            // Self-booting commands are apart from every shared boot.
            assert!(s.commands.iter().all(|c| c.self_boots == s.self_boots));
            let groups: BTreeSet<&str> = s.commands.iter().map(|c| c.boot_group.as_str()).collect();
            let boot_s = if s.self_boots {
                0.0
            } else {
                60.0 * groups.len() as f64
            };
            let sum: f64 = s.commands.iter().map(|c| secs(&c.name)).sum();
            assert_eq!(s.estimate_s, sum + boot_s, "{:?}", names(s));
            if !s.self_boots {
                for g in groups {
                    *boots.entry(g).or_default() += 1;
                }
            }
        }
        assert_eq!(count, cmds.len());
        // net: 900 s -> 2 boots; misc: 200 s -> 1. fs (700 s + 60 > 720) is
        // cut in two, but both pieces land in the same shard and are one
        // boot again.
        assert_eq!(
            boots.into_iter().collect::<Vec<_>>(),
            [("cmdline=fs", 1), ("cmdline=misc", 1), ("cmdline=net", 2)]
        );
        // Shards stay near the target: none is longer than target + one boot.
        assert!(
            plan.shards.iter().all(|s| s.estimate_s <= 780.0),
            "{:?}",
            plan.shards.iter().map(|s| s.estimate_s).collect::<Vec<_>>()
        );
        assert_eq!(
            run_cfg(&cmds, &mac(), &SkipLists::default(), &h, &cfg),
            plan
        );
    }

    #[test]
    fn self_boots_never_share_a_shard_with_a_shared_vm() {
        let cmds = vec![
            cmd("boot", "g1"),
            host_test("host:kexectest.py"),
            cmd("net", "g1"),
            host_test("host:droptest.py"),
            cmd("fs", "g2"),
        ];
        // Short commands: everything would fit one shard by duration alone.
        let plan = run(
            &cmds,
            &mac(),
            &SkipLists::default(),
            &DurationHistory::default(),
        );
        assert_eq!(plan.shards.len(), 2);
        for s in &plan.shards {
            let own = s.commands.iter().filter(|c| c.self_boots).count();
            assert!(
                own == 0 || own == s.commands.len(),
                "mixed shard: {:?}",
                names(s)
            );
            assert_eq!(s.self_boots, own > 0);
        }
        assert_eq!(names(&plan.shards[0]), ["boot", "net", "fs"]);
        assert_eq!(
            names(&plan.shards[1]),
            ["host:kexectest.py", "host:droptest.py"]
        );
        // A self-booting command does not join a boot group, even with the same group name.
        let odd = vec![
            cmd("a", "g"),
            PlannedCommand {
                self_boots: true,
                ..cmd("b", "g")
            },
        ];
        let plan = run(
            &odd,
            &mac(),
            &SkipLists::default(),
            &DurationHistory::default(),
        );
        assert_eq!(plan.shards.len(), 2);
    }

    #[test]
    fn skip_lists_apply_at_shard_time_per_class() {
        let mut skips = SkipLists::default();
        let text = "# compiles Rust on the host\nhost:kmodbuildtest.py\nhost:fsabitest.py\n";
        skips.add_text(SkipScope::Class(HostClass::new("pi")), text, "unspecified");
        let mut cargo = host_test("host:cargotest.py");
        cargo.needs_cargo = true;
        let cmds = vec![
            cmd("boot", "g"),
            host_test("host:kmodbuildtest.py"),
            host_test("host:fsabitest.py"),
            cargo,
        ];

        let on_pi = run(&cmds, &pi(), &skips, &DurationHistory::default());
        let in_shards: Vec<&str> = on_pi.shards.iter().flat_map(names).collect();
        assert_eq!(in_shards, ["boot"]);
        let excluded: Vec<(&str, &str)> = on_pi
            .excluded
            .iter()
            .map(|e| (e.command.name.as_str(), e.reason.as_str()))
            .collect();
        assert_eq!(
            excluded,
            [
                ("host:kmodbuildtest.py", "compiles Rust on the host"),
                ("host:fsabitest.py", "compiles Rust on the host"),
                ("host:cargotest.py", "needs cargo"),
            ]
        );
        // The mac runs all of them.
        let on_mac = run(&cmds, &mac(), &skips, &DurationHistory::default());
        assert!(on_mac.excluded.is_empty());
        assert_eq!(
            on_mac
                .shards
                .iter()
                .map(|s| s.commands.len())
                .sum::<usize>(),
            4
        );
    }

    #[test]
    fn multi_class_plan_loses_no_command() {
        let mut skips = SkipLists::default();
        skips.add(
            "host:fsabitest.py",
            SkipScope::Class(HostClass::new("pi")),
            "compiles Rust",
        );
        let mut cmds: Vec<_> = (0..30)
            .map(|i| cmd(&format!("c{i:02}"), &format!("g{}", i % 7)))
            .collect();
        cmds.push(host_test("host:fsabitest.py"));
        let (h, sp, cfg) = (
            DurationHistory::default(),
            SpeedFactors::default(),
            SchedConfig::default(),
        );
        let est = Estimator::new(&h, &sp, &cfg);
        // Pis first: they take all they may run; the rest goes to the mac.
        let plan = plan_shards_for_classes(&cmds, &[pi(), mac()], &skips, &est).unwrap();
        let mut all: Vec<&str> = plan
            .iter()
            .flat_map(|c| c.shards.iter().flat_map(names))
            .collect();
        all.sort();
        let mut want: Vec<&str> = cmds.iter().map(|c| c.name.as_str()).collect();
        want.sort();
        assert_eq!(all, want, "planned set and sharded set differ");
        let mac_part = plan.iter().find(|c| c.class.as_str() == "mac").unwrap();
        assert_eq!(
            mac_part.shards.iter().flat_map(names).collect::<Vec<_>>(),
            ["host:fsabitest.py"]
        );
        // With only the Pis the command has no home: an error, not a silent drop.
        assert_eq!(
            plan_shards_for_classes(&cmds, &[pi()], &skips, &est),
            Err(ShardError::NoClassCanRun {
                commands: vec!["host:fsabitest.py".into()]
            })
        );
    }

    #[test]
    fn shards_are_deterministic() {
        let durs: Vec<(String, f64)> = (0..40)
            .map(|i| (format!("c{i:02}"), f64::from((i * 37) % 11 * 30 + 30)))
            .collect();
        let refs: Vec<(&str, f64)> = durs.iter().map(|(n, s)| (n.as_str(), *s)).collect();
        let cmds: Vec<_> = durs
            .iter()
            .enumerate()
            .map(|(i, (n, _))| cmd(n, &format!("g{}", i % 13)))
            .collect();
        let h = history(&refs);
        let first = run(&cmds, &mac(), &SkipLists::default(), &h);
        for _ in 0..5 {
            assert_eq!(run(&cmds, &mac(), &SkipLists::default(), &h), first);
        }
        assert!(first.shards.len() > 1);
        // LPT keeps the shards close: no shard exceeds the mean by more than the largest unit.
        let loads: Vec<f64> = first.shards.iter().map(|s| s.estimate_s).collect();
        let mean = loads.iter().sum::<f64>() / loads.len() as f64;
        let largest_unit = 4.0 * 330.0;
        assert!(loads.iter().all(|l| *l <= mean + largest_unit), "{loads:?}");
    }

    #[test]
    fn slower_class_gets_more_shards() {
        // No history on the class: the all-host median is scaled by the speed factor.
        let mut h = DurationHistory::default();
        let cmds: Vec<_> = (0..12)
            .map(|i| cmd(&format!("c{i:02}"), &format!("g{i:02}")))
            .collect();
        for c in &cmds {
            h.record(&c.name, &HostClass::new("mac"), Some(Accel::Hvf), 60.0);
        }
        let cfg = free_boots();
        let sp = SpeedFactors::seeded();
        let est = Estimator::new(&h, &sp, &cfg);
        let on_mac = plan_shards(&cmds, &mac(), &SkipLists::default(), &est).unwrap();
        assert_eq!(on_mac.shards.len(), 1);
        let tcg = class("desktop", "desktop", Accel::Tcg, true);
        let on_tcg = plan_shards(&cmds, &tcg, &SkipLists::default(), &est).unwrap();
        // 12 x 60 s / 0.16 = 4500 s: seven shards of 12 min.
        assert_eq!(on_tcg.shards.len(), 7);
    }
}
