//! Tests that never pass on a kind of machine.
//!
//! A test that fails on one machine and passes on another at the same commit
//! is flaky, and the leg passes. If it is always the same kind of machine it
//! is not flaky: the machine lacks something, or the fault shows only there.

use super::WEEK_S;
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{Arch, HostTries, JobId, MachineId};
use fleet_sched::HostClass;
use fleet_web::{Alert, AlertLevel};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// Tries on such a machine without a pass...
const TRIES: u32 = 3;
/// ... in so many jobs that passed it elsewhere.
const JOBS: usize = 2;
const KV: &str = "never_passes";

/// Of the machines, by class, those on which nothing passed.
fn never(
    tries: &[(HostTries, Vec<String>)],
    class: impl Fn(&MachineId) -> String,
) -> Vec<HostTries> {
    let mut by_class: BTreeMap<String, Vec<&(HostTries, Vec<String>)>> = BTreeMap::new();
    for t in tries {
        by_class.entry(class(&t.0.machine)).or_default().push(t);
    }
    let all_fail = |l: &[&(HostTries, Vec<String>)]| l.iter().all(|(h, _)| h.failures == h.tries);
    if by_class.values().all(|l| all_fail(l)) {
        return Vec::new();
    }
    by_class
        .into_values()
        .filter(|l| {
            let n: u32 = l.iter().map(|(h, _)| h.tries).sum();
            let jobs: BTreeSet<&String> = l.iter().flat_map(|(_, j)| j).collect();
            all_fail(l) && n >= TRIES && jobs.len() >= JOBS
        })
        .flatten()
        .map(|(h, _)| h.clone())
        .collect()
}

impl Core {
    /// The machines on which a command never passed in the last 7 days,
    /// though it does on others.
    pub(crate) async fn never_on(&self, command: &str, arch: Arch) -> Result<Vec<HostTries>> {
        let since = self.clock.now() - WEEK_S;
        let tries = self.db.tries_of_command(command, arch, since).await?;
        let class = |m: &MachineId| match self.cfg.machine(m) {
            Some(c) => c.host_class().to_string(),
            None => m.to_string(),
        };
        let mut on = never(&tries, class);
        // Where it is skip-listed by now there is nothing left to say.
        let skips = self.cfg.skip_lists();
        on.retain(|h| {
            let class = HostClass::new(class(&h.machine));
            skips
                .skip_reason(command, &class, Some(&h.machine))
                .is_none()
        });
        Ok(on)
    }

    /// Looks at a command that a job passed only on a second machine. Told
    /// once.
    pub(super) async fn note_never(&self, command: &str, arch: Arch, job: &JobId) -> Result<()> {
        let on = self.never_on(command, arch).await?;
        if on.is_empty() {
            return Ok(());
        }
        let mut known = self.never_known().await?;
        if !known.insert((command.to_string(), arch)) {
            return Ok(());
        }
        self.db.kv_set(KV, &serde_json::to_string(&known)?).await?;
        self.emit_full(
            "alert.never-passes",
            on.first().map(|h| &h.machine),
            Some(job),
            None,
            "scheduler",
            json!({"command": command, "arch": arch, "on": on, "message": text(command, &on)}),
        )
        .await?;
        Ok(())
    }

    async fn never_known(&self) -> Result<BTreeSet<(String, Arch)>> {
        let s = self.db.kv_get(KV).await?;
        Ok(s.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default())
    }

    /// Those that are still so. What has passed since is forgotten.
    pub(super) async fn never_alerts(&self) -> Result<Vec<Alert>> {
        let known = self.never_known().await?;
        let mut left = known.clone();
        let mut out = Vec::new();
        for (command, arch) in &known {
            let on = self.never_on(command, *arch).await?;
            if on.is_empty() {
                left.remove(&(command.clone(), *arch));
                continue;
            }
            out.push(Alert {
                level: AlertLevel::Warn,
                machine: None,
                text: text(command, &on),
            });
        }
        if left != known {
            self.db.kv_set(KV, &serde_json::to_string(&left)?).await?;
        }
        Ok(out)
    }
}

fn text(command: &str, on: &[HostTries]) -> String {
    let list: Vec<String> = on
        .iter()
        .map(|h| format!("{} ({} of {} failed)", h.machine, h.failures, h.tries))
        .collect();
    format!(
        "{command} never passes on {}, it does elsewhere: not flaky; the machine lacks something, or skip it there",
        list.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(m: &str, failures: u32, tries: u32, jobs: &[&str]) -> (HostTries, Vec<String>) {
        let h = HostTries {
            machine: m.into(),
            failures,
            tries,
        };
        (h, jobs.iter().map(|j| j.to_string()).collect())
    }

    fn names(l: &[(HostTries, Vec<String>)]) -> Vec<String> {
        let class = |m: &MachineId| m.as_str().trim_end_matches(char::is_numeric).to_string();
        never(l, class)
            .iter()
            .map(|h| h.machine.to_string())
            .collect()
    }

    #[test]
    fn a_class_that_never_passes_is_named() {
        let mac = t("mac", 1, 9, &[]);
        let on = names(&[mac.clone(), t("pi1", 1, 1, &["a"]), t("pi2", 3, 3, &["b"])]);
        assert_eq!(on, ["pi1", "pi2"]);
        // One of the class has passed it: flaky.
        assert!(names(&[
            mac.clone(),
            t("pi1", 0, 1, &[]),
            t("pi2", 3, 3, &["a", "b"])
        ])
        .is_empty());
        // One broken commit, tried often.
        assert!(names(&[mac.clone(), t("pi1", 6, 6, &["a"])]).is_empty());
        assert!(names(&[mac, t("pi1", 2, 2, &["a", "b"])]).is_empty());
        // It passes nowhere.
        assert!(names(&[t("mac", 4, 4, &["a", "b"]), t("pi1", 4, 4, &["a", "b"])]).is_empty());
    }
}
