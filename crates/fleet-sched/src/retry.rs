//! Infra retry policy (design 8.5) and flaky re-run host choice (8.6).

use crate::config::SchedConfig;
use crate::skip::HostClass;
use fleet_proto::{Arch, InfraCause, MachineId, TaskOutcome, TaskResult};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// How one attempt of a task ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AttemptOutcome {
    /// The infrastructure failed: says nothing about the commit.
    Infra(InfraCause),
    Completed,
    Cancelled,
}

/// One attempt of a task (or of the same shard under a new task id).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attempt {
    pub machine: MachineId,
    pub outcome: AttemptOutcome,
}

impl From<&TaskResult> for Attempt {
    fn from(r: &TaskResult) -> Self {
        let outcome = match &r.outcome {
            TaskOutcome::Completed => AttemptOutcome::Completed,
            TaskOutcome::Infra { cause, .. } => AttemptOutcome::Infra(*cause),
            TaskOutcome::Cancelled => AttemptOutcome::Cancelled,
        };
        Attempt {
            machine: r.machine.clone(),
            outcome,
        }
    }
}

/// What to do after the latest attempt of a task.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "retry", rename_all = "kebab-case")]
pub enum RetryDecision {
    /// The latest attempt was not an infra failure: nothing to retry here.
    NotInfra,
    /// Queue the task again.
    Replace {
        /// Hosts that failed it twice: never again for this task.
        exclude: Vec<MachineId>,
        /// The host of the latest failure: only if no other host can take it.
        avoid: Vec<MachineId>,
    },
    /// Give up: the job ends as `infra-error`. Never a strike against a lane.
    InfraError {
        infra_attempts: u32,
        no_host_left: bool,
    },
}

/// The retry policy of 8.5: an infra failure re-places the task elsewhere,
/// at most 2 attempts per host and 3 in total, then the job is an infra
/// error.
///
/// `attempts` is the task's history, oldest first. `eligible_hosts` are the
/// machines that could run the task at all; when every one of them is
/// excluded there is nowhere left to go.
pub fn infra_retry(
    attempts: &[Attempt],
    eligible_hosts: &[MachineId],
    config: &SchedConfig,
) -> RetryDecision {
    let Some(last) = attempts.last() else {
        return RetryDecision::NotInfra;
    };
    if !matches!(last.outcome, AttemptOutcome::Infra(_)) {
        return RetryDecision::NotInfra;
    }
    let mut per_host: BTreeMap<&MachineId, u32> = BTreeMap::new();
    let mut total = 0u32;
    for a in attempts
        .iter()
        .filter(|a| matches!(a.outcome, AttemptOutcome::Infra(_)))
    {
        *per_host.entry(&a.machine).or_default() += 1;
        total += 1;
    }
    if total >= config.infra_max_total {
        return RetryDecision::InfraError {
            infra_attempts: total,
            no_host_left: false,
        };
    }
    let exclude: Vec<MachineId> = per_host
        .iter()
        .filter(|(_, n)| **n >= config.infra_max_per_host)
        .map(|(m, _)| (*m).clone())
        .collect();
    if !eligible_hosts.iter().any(|h| !exclude.contains(h)) {
        return RetryDecision::InfraError {
            infra_attempts: total,
            no_host_left: true,
        };
    }
    let avoid = if exclude.contains(&last.machine) {
        vec![]
    } else {
        vec![last.machine.clone()]
    };
    RetryDecision::Replace { exclude, avoid }
}

/// True while a failed command may be run again (8.6: up to 2 re-runs), given
/// how often it has failed so far.
pub fn flaky_rerun_allowed(failures: u32, config: &SchedConfig) -> bool {
    failures >= 1 && failures <= config.flaky_max_reruns
}

/// A host that could run a re-run of the failed command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakyHost {
    pub id: MachineId,
    pub class: HostClass,
    /// It can start the re-run now.
    pub free: bool,
}

/// Where a flaky re-run goes (8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "choice", content = "machine", rename_all = "kebab-case")]
pub enum FlakyHostChoice {
    /// The host of the failed run, which is free.
    SameHost(MachineId),
    /// A host that has not tried the command yet.
    OtherHost(MachineId),
    /// The host of the failed run, once it is free.
    WaitForSameHost(MachineId),
}

impl FlakyHostChoice {
    pub fn machine(&self) -> &MachineId {
        match self {
            FlakyHostChoice::SameHost(m)
            | FlakyHostChoice::OtherHost(m)
            | FlakyHostChoice::WaitForSameHost(m) => m,
        }
    }
}

/// Picks the host for a re-run of a command that failed on `failed_on`.
///
/// The second try stays on that host: the same thing twice tells a flake
/// from a failure. Every later one goes to a host that has not `tried` the
/// command, if there is one: what fails on one machine only is no fault of
/// the commit. Hosts of the same class and of the arch's fallback class (the
/// Mac for aarch64, the desktop for x86) come before others, which may be
/// much slower; then free ones; then the fallback class.
///
/// A host that `stalled` while the command ran is left at once: the same
/// again on a disk that hangs tells nothing.
///
/// `hosts` are the machines online and eligible for the command.
pub fn flaky_rerun_host(
    arch: Arch,
    failures: u32,
    failed_on: &MachineId,
    stalled: bool,
    tried: &[MachineId],
    hosts: &[FlakyHost],
    config: &SchedConfig,
) -> FlakyHostChoice {
    let origin = hosts.iter().find(|h| &h.id == failed_on);
    let same = || match origin {
        Some(h) if h.free => FlakyHostChoice::SameHost(failed_on.clone()),
        _ => FlakyHostChoice::WaitForSameHost(failed_on.clone()),
    };
    if failures < 2 && !stalled && origin.is_some() {
        return same();
    }
    let fallback = match arch {
        Arch::Aarch64 => &config.flaky_fallback_class_aarch64,
        Arch::X86_64 => &config.flaky_fallback_class_x86_64,
    };
    hosts
        .iter()
        .filter(|h| &h.id != failed_on && !tried.contains(&h.id))
        .min_by_key(|h| {
            let is_fallback = h.class.as_str() == fallback;
            let near = is_fallback || origin.is_some_and(|o| o.class == h.class);
            (!near, !h.free, !is_fallback, &h.id)
        })
        .map(|h| FlakyHostChoice::OtherHost(h.id.clone()))
        .unwrap_or_else(same)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn infra(m: &str) -> Attempt {
        Attempt {
            machine: m.into(),
            outcome: AttemptOutcome::Infra(InfraCause::LostSsh),
        }
    }
    fn done(m: &str) -> Attempt {
        Attempt {
            machine: m.into(),
            outcome: AttemptOutcome::Completed,
        }
    }
    fn ids(v: &[&str]) -> Vec<MachineId> {
        v.iter().map(|s| MachineId::new(*s)).collect()
    }
    fn replace(exclude: &[&str], avoid: &[&str]) -> RetryDecision {
        RetryDecision::Replace {
            exclude: ids(exclude),
            avoid: ids(avoid),
        }
    }

    #[test]
    fn infra_retry_table() {
        let all = ["mac", "pi1", "pi2"];
        let gave_up = |n| RetryDecision::InfraError {
            infra_attempts: n,
            no_host_left: false,
        };
        let cases: Vec<(Vec<Attempt>, &[&str], RetryDecision)> = vec![
            (vec![], &all, RetryDecision::NotInfra),
            (vec![done("mac")], &all, RetryDecision::NotInfra),
            // First failure: go elsewhere if possible, the same host only as a last resort.
            (vec![infra("mac")], &all, replace(&[], &["mac"])),
            // Twice on one host: that host is out.
            (
                vec![infra("mac"), infra("mac")],
                &all,
                replace(&["mac"], &[]),
            ),
            (
                vec![infra("mac"), infra("pi1")],
                &all,
                replace(&[], &["pi1"]),
            ),
            // Three in total: infra error, wherever they were.
            (
                vec![infra("mac"), infra("pi1"), infra("pi2")],
                &all,
                gave_up(3),
            ),
            (
                vec![infra("mac"), infra("mac"), infra("pi1")],
                &all,
                gave_up(3),
            ),
            // Only infra failures count; a completed attempt in between does not.
            (
                vec![infra("mac"), done("pi1"), infra("pi1")],
                &all,
                replace(&[], &["pi1"]),
            ),
            // An earlier infra failure followed by a completed run needs nothing.
            (
                vec![infra("mac"), done("pi1")],
                &all,
                RetryDecision::NotInfra,
            ),
            // The only eligible host failed twice: nowhere left.
            (
                vec![infra("mac"), infra("mac")],
                &["mac"],
                RetryDecision::InfraError {
                    infra_attempts: 2,
                    no_host_left: true,
                },
            ),
            // The only eligible host failed once: it gets its second attempt.
            (vec![infra("mac")], &["mac"], replace(&[], &["mac"])),
        ];
        let cfg = SchedConfig::default();
        for (attempts, eligible, want) in cases {
            assert_eq!(
                infra_retry(&attempts, &ids(eligible), &cfg),
                want,
                "{attempts:?}"
            );
        }
    }

    #[test]
    fn attempt_from_task_result() {
        let mut r = TaskResult {
            task: "t".into(),
            machine: "pi1".into(),
            outcome: TaskOutcome::Infra {
                cause: InfraCause::Enospc,
                detail: "disk full".into(),
            },
            rc: None,
            started: 0,
            finished: 1,
            commands: vec![],
            final_lines_seen: false,
            boots_seen: None,
            planned: Vec::new(),
            key: None,
            key_inputs: Vec::new(),
            artifact: None,
            how: None,
            copy_failed: None,
            failed_checks: vec![],
            perf: None,
        };
        assert_eq!(
            Attempt::from(&r).outcome,
            AttemptOutcome::Infra(InfraCause::Enospc)
        );
        r.outcome = TaskOutcome::Completed;
        assert_eq!(Attempt::from(&r), done("pi1"));
    }

    #[test]
    fn rerun_budget() {
        let cfg = SchedConfig::default();
        let cases = [(0, false), (1, true), (2, true), (3, false), (4, false)];
        for (failures, want) in cases {
            assert_eq!(
                flaky_rerun_allowed(failures, &cfg),
                want,
                "{failures} failures"
            );
        }
    }

    #[test]
    fn flaky_host_table() {
        use FlakyHostChoice::*;
        let h = |id: &str, class: &str, free: bool| FlakyHost {
            id: id.into(),
            class: HostClass::new(class),
            free,
        };
        let m = |s: &str| MachineId::new(s);
        let cfg = SchedConfig::default();
        let arm = |pi1, pi2, mac| {
            vec![
                h("desktop", "desktop", true),
                h("mac", "mac", mac),
                h("pi1", "pi", pi1),
                h("pi2", "pi", pi2),
            ]
        };
        type Case<'a> = (
            Arch,
            u32,
            &'a str,
            &'a [&'a str],
            Vec<FlakyHost>,
            FlakyHostChoice,
        );
        let cases: Vec<Case> = vec![
            // The second try stays, also when it has to wait.
            (
                Arch::Aarch64,
                1,
                "pi1",
                &["pi1"],
                arm(true, true, true),
                SameHost(m("pi1")),
            ),
            (
                Arch::Aarch64,
                1,
                "pi1",
                &["pi1"],
                arm(false, true, true),
                WaitForSameHost(m("pi1")),
            ),
            // Unless its host is gone.
            (
                Arch::Aarch64,
                1,
                "pi1",
                &["pi1"],
                vec![h("mac", "mac", true)],
                OtherHost(m("mac")),
            ),
            // The third goes elsewhere although the first host is free.
            (
                Arch::Aarch64,
                2,
                "pi2",
                &["pi2"],
                arm(true, true, true),
                OtherHost(m("mac")),
            ),
            (
                Arch::Aarch64,
                2,
                "pi2",
                &["pi2"],
                arm(true, true, false),
                OtherHost(m("pi1")),
            ),
            // Not to the slow emulation because the others are busy.
            (
                Arch::Aarch64,
                2,
                "pi2",
                &["pi2"],
                arm(false, true, false),
                OtherHost(m("mac")),
            ),
            // A host that tried it (and skipped it, say) is no other host.
            (
                Arch::Aarch64,
                2,
                "pi2",
                &["mac", "pi2"],
                arm(true, true, true),
                OtherHost(m("pi1")),
            ),
            (
                Arch::Aarch64,
                2,
                "pi2",
                &["mac", "pi1", "pi2", "desktop"],
                arm(true, true, true),
                SameHost(m("pi2")),
            ),
            (
                Arch::X86_64,
                2,
                "desktop",
                &["desktop"],
                vec![h("laptop", "laptop", false), h("desktop", "desktop", true)],
                OtherHost(m("laptop")),
            ),
            // There is no other.
            (
                Arch::X86_64,
                2,
                "desktop",
                &["desktop"],
                vec![h("desktop", "desktop", false)],
                WaitForSameHost(m("desktop")),
            ),
        ];
        for (arch, failures, failed_on, tried, hosts, want) in cases {
            let got = flaky_rerun_host(
                arch,
                failures,
                &m(failed_on),
                false,
                &ids(tried),
                &hosts,
                &cfg,
            );
            assert_eq!(got, want, "{arch:?} failed {failures} times on {failed_on}");
        }
    }

    #[test]
    fn a_host_that_stood_still_is_left_at_once() {
        let m = |s: &str| MachineId::new(s);
        let host = |id: &str| FlakyHost {
            id: m(id),
            class: HostClass("pi".into()),
            free: true,
        };
        let cfg = SchedConfig::default();
        let pick = |hosts: &[FlakyHost], stalled| {
            let (on, tried) = (m("pi1"), ids(&["pi1"]));
            flaky_rerun_host(Arch::Aarch64, 1, &on, stalled, &tried, hosts, &cfg)
        };
        let both = [host("pi1"), host("pi2")];
        assert_eq!(pick(&both, false), FlakyHostChoice::SameHost(m("pi1")));
        assert_eq!(pick(&both, true), FlakyHostChoice::OtherHost(m("pi2")));
        // There is no other one: it is still repeated.
        assert_eq!(pick(&both[..1], true), FlakyHostChoice::SameHost(m("pi1")));
    }
}
