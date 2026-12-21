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
    /// The host of the failed run is free.
    SameHost(MachineId),
    /// Another free host of the same class.
    SameClass(MachineId),
    /// The class has no free host: the fallback class of the arch (the Mac
    /// for aarch64, the desktop for x86).
    Fallback(MachineId),
    /// Nothing else is listed: wait for the host of the failed run.
    WaitForSameHost(MachineId),
}

impl FlakyHostChoice {
    pub fn machine(&self) -> &MachineId {
        match self {
            FlakyHostChoice::SameHost(m)
            | FlakyHostChoice::SameClass(m)
            | FlakyHostChoice::Fallback(m)
            | FlakyHostChoice::WaitForSameHost(m) => m,
        }
    }
}

/// Picks the host for a re-run of a command that failed on `failed_on`: the
/// same host if it is free, otherwise a free host of the same class,
/// otherwise a host of the arch's fallback class (a free one first).
/// `hosts` are the machines eligible for the command.
pub fn flaky_rerun_host(
    arch: Arch,
    failed_on: &MachineId,
    hosts: &[FlakyHost],
    config: &SchedConfig,
) -> FlakyHostChoice {
    let origin = hosts.iter().find(|h| &h.id == failed_on);
    if origin.is_some_and(|h| h.free) {
        return FlakyHostChoice::SameHost(failed_on.clone());
    }
    if let Some(origin) = origin {
        let same_class = hosts
            .iter()
            .filter(|h| h.free && h.class == origin.class)
            .map(|h| &h.id)
            .min();
        if let Some(m) = same_class {
            return FlakyHostChoice::SameClass(m.clone());
        }
    }
    let fallback = match arch {
        Arch::Aarch64 => &config.flaky_fallback_class_aarch64,
        Arch::X86_64 => &config.flaky_fallback_class_x86_64,
    };
    let in_fallback = hosts
        .iter()
        .filter(|h| h.class.as_str() == fallback && &h.id != failed_on);
    // A free one first, then the lower id.
    match in_fallback.min_by_key(|h| (!h.free, &h.id)) {
        Some(h) => FlakyHostChoice::Fallback(h.id.clone()),
        None => FlakyHostChoice::WaitForSameHost(failed_on.clone()),
    }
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
        let cases: Vec<(Arch, &str, Vec<FlakyHost>, FlakyHostChoice)> = vec![
            // The same host is free.
            (
                Arch::Aarch64,
                "pi1",
                vec![h("pi1", "pi", true), h("pi2", "pi", true)],
                SameHost(m("pi1")),
            ),
            // It is busy: the other Pi.
            (
                Arch::Aarch64,
                "pi1",
                vec![h("pi1", "pi", false), h("pi2", "pi", true)],
                SameClass(m("pi2")),
            ),
            // Both Pis busy: the Mac for aarch64, even if it is busy too.
            (
                Arch::Aarch64,
                "pi1",
                vec![
                    h("pi1", "pi", false),
                    h("pi2", "pi", false),
                    h("mac", "mac", true),
                    h("desktop", "desktop", true),
                ],
                Fallback(m("mac")),
            ),
            (
                Arch::Aarch64,
                "pi1",
                vec![
                    h("pi1", "pi", false),
                    h("pi2", "pi", false),
                    h("mac", "mac", false),
                ],
                Fallback(m("mac")),
            ),
            // x86: the laptop is busy, the desktop is the fallback.
            (
                Arch::X86_64,
                "laptop",
                vec![h("laptop", "laptop", false), h("desktop", "desktop", true)],
                Fallback(m("desktop")),
            ),
            // The failed host is gone from the list (offline): straight to the fallback.
            (
                Arch::Aarch64,
                "pi1",
                vec![h("mac", "mac", true)],
                Fallback(m("mac")),
            ),
            // It failed on the fallback host itself and that is busy: wait for it.
            (
                Arch::Aarch64,
                "mac",
                vec![h("mac", "mac", false), h("pi1", "pi", true)],
                WaitForSameHost(m("mac")),
            ),
            (
                Arch::X86_64,
                "desktop",
                vec![h("desktop", "desktop", false)],
                WaitForSameHost(m("desktop")),
            ),
        ];
        for (arch, failed_on, hosts, want) in cases {
            let got = flaky_rerun_host(arch, &m(failed_on), &hosts, &cfg);
            assert_eq!(got, want, "{arch:?} failed on {failed_on}");
            assert_eq!(got.machine(), want.machine());
        }
    }
}
