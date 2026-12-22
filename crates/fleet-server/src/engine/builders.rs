//! Whose fault is a build that failed: the commit's or the machine's?
//!
//! A commit that builds on one machine is not at fault when it fails on
//! another. So a failed build is made once more on another builder before
//! any leg fails for it, unless the worker saw the compiler refuse the code.
//! If it is good there (or has been before), the first machine is to blame:
//! an alert, no strike, and it gets no builds of that architecture for
//! [`BLOCKED_S`]. Then one build is its trial. A good build clears it.

use super::types::wire_name;
use super::{builder_tag, Engine};
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{Arch, BuildKey, JobId, MachineId, MachineState, MachineTag, TaskId, Ts};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

/// How long a machine that could not build something another one could gets
/// no builds.
pub const BLOCKED_S: i64 = 3600;
/// In a build's `how`: the compiler refused the code.
pub const COMPILE_ERROR: &str = "compile error";
const KV: &str = "bad_builders";

/// One failed build of a key.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Failed {
    pub key: BuildKey,
    pub arch: Arch,
    pub machine: MachineId,
    pub job: JobId,
    pub task: TaskId,
    pub note: String,
}

/// A machine that is to blame, by `<machine> <arch>`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Bad {
    pub until: Ts,
    pub task: TaskId,
    pub why: String,
}

pub(crate) type BadBuilders = BTreeMap<String, Bad>;

fn name(m: &MachineId, arch: Arch) -> String {
    format!("{m} {}", arch.as_str())
}

impl Engine {
    /// Machines on which the build of a key failed.
    pub(crate) fn failed_on<'a>(
        &'a self,
        key: Option<&'a BuildKey>,
        arch: Arch,
    ) -> impl Iterator<Item = &'a MachineId> + 'a {
        self.failed_builds
            .iter()
            .filter(move |f| Some(&f.key) == key && f.arch == arch)
            .map(|f| &f.machine)
    }

    /// The roles a machine has right now: none as a builder while it is
    /// blocked.
    pub(crate) fn roles(&self, m: &MachineId, tags: &mut Vec<MachineTag>, now: Ts) {
        for arch in Arch::ALL {
            let bad = self.bad_builders.get(&name(m, arch));
            if bad.is_some_and(|b| now < b.until) {
                tags.retain(|t| *t != builder_tag(arch));
            }
        }
    }
}

impl Core {
    pub(super) async fn load_bad_builders(&self) -> Result<BadBuilders> {
        let s = self.db.kv_get(KV).await?;
        Ok(s.and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default())
    }

    async fn save_bad_builders(&self, eng: &Engine) -> Result<()> {
        let text = serde_json::to_string(&eng.bad_builders)?;
        self.db.kv_set(KV, &text).await
    }

    /// Notes a failed build. True when another machine is asked, or has
    /// shown already that the commit builds; false when the commit is at
    /// fault as far as anybody can tell.
    pub(super) async fn doubt_builder(
        &self,
        eng: &mut Engine,
        f: Failed,
        compile_error: bool,
        now: Ts,
    ) -> Result<bool> {
        let (key, arch) = (f.key.clone(), f.arch);
        let good_elsewhere = eng
            .host_arts
            .iter()
            .any(|(m, a)| m != &f.machine && a.key == key && a.arch == arch && a.board.is_none());
        eng.failed_builds
            .retain(|o| !(o.key == key && o.arch == arch && o.machine == f.machine));
        eng.failed_builds.push(f);
        // Memory, not a record.
        if eng.failed_builds.len() > 200 {
            eng.failed_builds.remove(0);
        }
        if good_elsewhere {
            self.blame_builders(eng, &key, arch, now).await?;
            return Ok(true);
        }
        if compile_error {
            return Ok(false);
        }
        let failed: Vec<MachineId> = eng.failed_on(Some(&key), arch).cloned().collect();
        if failed.len() > 1 {
            return Ok(false);
        }
        let states = self.machine_states().await;
        Ok(states.into_iter().any(|(mut v, connected)| {
            eng.roles(&v.id, &mut v.tags, now);
            connected
                && v.state == MachineState::Online
                && v.tags.contains(&builder_tag(arch))
                && !failed.contains(&v.id)
        }))
    }

    /// `key` builds: whoever failed at it is to blame.
    pub(super) async fn blame_builders(
        &self,
        eng: &mut Engine,
        key: &BuildKey,
        arch: Arch,
        now: Ts,
    ) -> Result<()> {
        let is = |f: &Failed| &f.key == key && f.arch == arch;
        let guilty: Vec<Failed> = eng
            .failed_builds
            .iter()
            .filter(|f| is(f))
            .cloned()
            .collect();
        for f in &guilty {
            let what = name(&f.machine, arch);
            if eng
                .bad_builders
                .get(&what)
                .is_some_and(|b| b.task == f.task)
            {
                continue;
            }
            let bad = Bad {
                until: now + BLOCKED_S,
                task: f.task.clone(),
                why: f.note.clone(),
            };
            eng.bad_builders.insert(what, bad);
            self.save_bad_builders(eng).await?;
            self.emit_full(
                "alert.builder",
                Some(&f.machine),
                Some(&f.job),
                Some(&f.task),
                "scheduler",
                json!({"arch": wire_name(&arch), "why": f.note, "blocked_s": BLOCKED_S,
                       "message": format!("{} builds elsewhere: the fault is the machine's", f.note)}),
            )
            .await?;
        }
        Ok(())
    }

    /// `machine` built something: it is as good as any other.
    pub(super) async fn clear_builder(
        &self,
        eng: &mut Engine,
        machine: &MachineId,
        arch: Arch,
    ) -> Result<()> {
        if eng.bad_builders.remove(&name(machine, arch)).is_some() {
            self.save_bad_builders(eng).await?;
        }
        Ok(())
    }

    /// For the alerts: machines that could not build what others could.
    pub(crate) async fn builder_alerts(&self) -> Vec<String> {
        let eng = self.engine.lock().await;
        let text = |(what, b): (&String, &Bad)| {
            format!(
                "{what}: cannot build what other machines can: {} (task {}); no builds there until {} UTC, then one on trial",
                b.why,
                b.task,
                fleet_web::fmt_ts(b.until)
            )
        };
        eng.bad_builders.iter().map(text).collect()
    }
}
