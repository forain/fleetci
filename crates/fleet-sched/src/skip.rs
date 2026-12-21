//! Host classes and skip lists (design 7.1).
//!
//! A skip list names exact commands that must not run on a host class or on
//! one machine, each with a reason. They are applied when shards are cut
//! (7.3) and again when a task is placed (7.2.1).

use fleet_proto::MachineId;
use serde::{Deserialize, Serialize};

/// A group of interchangeable hosts for skip lists, duration history and
/// flaky re-runs, from the server config (for example one class per kind of
/// hardware).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HostClass(pub String);

impl HostClass {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for HostClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where a skip rule applies.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SkipScope {
    Class(HostClass),
    Machine(MachineId),
}

/// One skip-list line: an exact command name, where it must not run, and why.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkipRule {
    pub command: String,
    pub scope: SkipScope,
    pub reason: String,
}

/// All skip rules of the fleet.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkipLists {
    pub rules: Vec<SkipRule>,
}

impl SkipLists {
    pub fn new(rules: Vec<SkipRule>) -> Self {
        Self { rules }
    }

    /// Adds one rule.
    pub fn add(&mut self, command: impl Into<String>, scope: SkipScope, reason: impl Into<String>) {
        self.rules.push(SkipRule {
            command: command.into(),
            scope,
            reason: reason.into(),
        });
    }

    /// Adds the rules of a list in the plain text form: one exact command per
    /// line, blank lines ignored, `#` starts a comment. The last comment line
    /// before a command is its reason; `fallback_reason` is used when there
    /// is none.
    pub fn add_text(&mut self, scope: SkipScope, text: &str, fallback_reason: &str) {
        let mut reason: Option<&str> = None;
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if let Some(c) = line.strip_prefix('#') {
                reason = Some(c.trim());
                continue;
            }
            self.add(line, scope.clone(), reason.unwrap_or(fallback_reason));
        }
    }

    /// The reason `command` must not run on a host of `class` (and, when
    /// given, on `machine`), or `None` when it may run there.
    pub fn skip_reason(
        &self,
        command: &str,
        class: &HostClass,
        machine: Option<&MachineId>,
    ) -> Option<&str> {
        self.rules
            .iter()
            .find(|r| {
                r.command == command
                    && match &r.scope {
                        SkipScope::Class(c) => c == class,
                        SkipScope::Machine(m) => Some(m) == machine,
                    }
            })
            .map(|r| r.reason.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn class_and_machine_scopes() {
        let mut s = SkipLists::default();
        s.add(
            "host:kmodbuildtest.py",
            SkipScope::Class(HostClass::new("pi")),
            "needs cargo",
        );
        s.add(
            "virtio-snd",
            SkipScope::Machine(MachineId::new("pi2")),
            "older qemu",
        );
        let pi = HostClass::new("pi");
        let mac = HostClass::new("mac");
        let (pi1, pi2) = (MachineId::new("pi1"), MachineId::new("pi2"));
        let cases: &[(&str, &HostClass, Option<&MachineId>, Option<&str>)] = &[
            (
                "host:kmodbuildtest.py",
                &pi,
                Some(&pi1),
                Some("needs cargo"),
            ),
            ("host:kmodbuildtest.py", &pi, None, Some("needs cargo")),
            ("host:kmodbuildtest.py", &mac, None, None),
            ("virtio-snd", &pi, Some(&pi2), Some("older qemu")),
            ("virtio-snd", &pi, Some(&pi1), None),
            ("virtio-snd", &pi, None, None),
            ("host:kmodbuildtest", &pi, Some(&pi1), None), // exact names only
        ];
        for (cmd, class, machine, want) in cases {
            assert_eq!(
                s.skip_reason(cmd, class, *machine),
                *want,
                "{cmd} on {class}/{machine:?}"
            );
        }
    }

    #[test]
    fn text_form_keeps_reasons() {
        let mut s = SkipLists::default();
        let text = "# Cause A: compiles Rust on the host\nhost:fsabitest.py\nhost:wdttest.py\n\n# tmp too small\nbigtmp\n";
        s.add_text(
            SkipScope::Class(HostClass::new("laptop")),
            text,
            "unspecified",
        );
        let lap = HostClass::new("laptop");
        assert_eq!(s.rules.len(), 3);
        assert_eq!(
            s.skip_reason("host:wdttest.py", &lap, None),
            Some("Cause A: compiles Rust on the host")
        );
        assert_eq!(s.skip_reason("bigtmp", &lap, None), Some("tmp too small"));
        let mut t = SkipLists::default();
        t.add_text(SkipScope::Class(lap.clone()), "x\n", "unspecified");
        assert_eq!(t.skip_reason("x", &lap, None), Some("unspecified"));
    }
}
