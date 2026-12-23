//! New tests run alone first.
//!
//! In a lane run many commands share one boot of the guest. A test that needs
//! what an earlier one left behind passes there, and fails in the merge
//! queue, where its neighbours are others. So a command that main does not
//! have, or whose program the commit changes, gets a boot of its own in a
//! lane run: a boot group with nothing else in it.
//!
//! A command is known on main when its text is in main's test files
//! (`tasks.guest_test_paths`), or when it passed in a batch that passed (a
//! harness may put a command together from pieces).

use super::Engine;
use crate::hub::Core;
use anyhow::Result;
use fleet_proto::{JobId, JobKind, PlannedCommand, Sha};
use serde_json::json;
use std::collections::BTreeSet;

const GROUP: &str = "alone-";

/// The command has a guest for itself, by [`Core::new_ones_alone`].
pub(super) fn runs_alone(c: &PlannedCommand) -> bool {
    c.boot_group.starts_with(GROUP)
}

fn group_of(name: &str) -> String {
    use sha2::Digest;
    format!("{GROUP}{}", &hex::encode(sha2::Sha256::digest(name))[..10])
}

/// `name` as it stands in a source file, perhaps with escaped quotes.
fn written_in(text: &str, name: &str) -> bool {
    text.contains(name)
        || text.contains(&name.replace('\\', "\\\\").replace('"', "\\\""))
        || text.contains(&name.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The programs a command names by their path.
fn programs(name: &str) -> BTreeSet<&str> {
    name.split(|c: char| c.is_whitespace() || "'\"`;|&(){}<>=$".contains(c))
        .filter(|w| w.starts_with('/'))
        .filter_map(|w| w.rsplit('/').next())
        .filter(|w| !w.is_empty())
        .collect()
}

/// One of the changed files is of a program the command names: it is that
/// file, or lies in a directory of that name.
fn changed(name: &str, files: &[String]) -> bool {
    let programs = programs(name);
    let of = |part: &str| {
        let stem = part.split_once('.').map_or(part, |(stem, _)| stem);
        programs.contains(part) || programs.contains(stem)
    };
    files.iter().any(|f| f.split('/').any(of))
}

impl Core {
    /// Gives the commands of a lane run that are new or changed against main
    /// a boot of their own, up to `tasks.new_commands_alone` of them.
    pub(super) async fn new_ones_alone(
        &self,
        eng: &Engine,
        job: &JobId,
        leg: &str,
        planned: &mut [PlannedCommand],
    ) -> Result<()> {
        let most = self.cfg.tasks.new_commands_alone as usize;
        let paths = self.cfg.tasks.guest_test_paths.clone();
        let Some(rec) = eng.jobs.get(job) else {
            return Ok(());
        };
        let lane = rec.job.spec.kind == JobKind::LaneRun
            && rec.meta.base_of.is_none()
            && rec.meta.compare_of.is_none();
        if most == 0 || !lane || paths.is_empty() {
            return Ok(());
        }
        let (Ok(git), Ok(main)) = (self.git(), self.main_sha().await) else {
            return Ok(());
        };
        let sha: Sha = rec.job.spec.sha.clone();
        let read = move || -> Result<(String, Vec<String>)> {
            Ok((
                git.all_text(&main, &paths)?,
                git.diff_names(&main, &sha, true)?,
            ))
        };
        let (text, files) = match tokio::task::spawn_blocking(read).await? {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("what {job} changes against main: {e:#}");
                return Ok(());
            }
        };
        let passed = self.db.passed_in_the_queue().await?;
        let (mut alone, mut more) = (Vec::new(), 0);
        for c in planned.iter_mut() {
            let guest = !c.self_boots && !c.needs_cargo && !c.name.starts_with("host:");
            if !guest || c.not_applicable.is_some() {
                continue;
            }
            let known = passed.contains(&c.name) || written_in(&text, &c.name);
            if known && !changed(&c.name, &files) {
                continue;
            }
            if alone.len() == most {
                more += 1;
                continue;
            }
            c.boot_group = group_of(&c.name);
            alone.push(c.name.clone());
        }
        if !alone.is_empty() {
            self.emit_full(
                "job.new-alone",
                None,
                Some(job),
                None,
                "scheduler",
                json!({"leg": leg, "commands": alone, "not_alone": more}),
            )
            .await?;
        }
        Ok(())
    }
}

/// Said when a leg fails because of such commands.
pub(super) fn note(planned: &[PlannedCommand], failed: &[String]) -> Option<String> {
    let names: Vec<&str> = planned
        .iter()
        .filter(|c| runs_alone(c) && failed.contains(&c.name))
        .map(|c| c.name.as_str())
        .collect();
    (!names.is_empty()).then(|| {
        format!(
            "ran alone in a fresh guest, as new or changed against main (does it need what \
             another command leaves behind?): {}",
            names.join(", ")
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_command_is_changed_with_its_program() {
        let files = |f: &[&str]| f.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let c = "mkdir -p /tmp/x && /bin/postest -l /tmp/x";
        assert!(changed(c, &files(&["userland/postest/src/main.rs"])));
        assert!(changed(c, &files(&["tools/postest.sh"])));
        assert!(!changed(c, &files(&["userland/postest2/src/main.rs"])));
        assert!(!changed(c, &files(&["kernel/src/main.rs", "README.md"])));
        assert!(!changed("true", &files(&["userland/true/main.rs"])));
    }

    #[test]
    fn a_command_is_found_as_it_is_written_in_a_script() {
        let text = r#"X = ["/bin/a \"b c\"", '/bin/d \'e\'']"#;
        assert!(written_in(text, r#"/bin/a "b c""#));
        assert!(written_in(text, "/bin/d 'e'"));
        assert!(!written_in(text, "/bin/a 'b c'"));
    }
}
