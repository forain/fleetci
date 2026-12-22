//! fleet-proto: the wire and data types shared by every FleetCI crate.
//!
//! This crate is the contract between server, workers, CLI and the pure
//! scheduler/queue crates. It has no I/O. Change it with care: every change
//! to a wire type must bump [`PROTO_VERSION`] unless it is purely additive
//! (a new optional field with `#[serde(default)]`).

pub mod api;
pub mod job;
pub mod machine;
pub mod perf;
pub mod queue;
pub mod quiet;
pub mod wire;

pub use api::*;
pub use job::*;
pub use machine::*;
pub use perf::*;
pub use queue::*;
pub use wire::*;

/// Version of the worker <-> server protocol. The server refuses workers with
/// a different major version and shows them as `needs-upgrade` (design 10.2).
pub const PROTO_VERSION: u32 = 1;

/// Seconds since the Unix epoch, UTC. All timestamps on the wire use this.
pub type Ts = i64;

macro_rules! string_id {
    ($(#[$m:meta])* $name:ident) => {
        $(#[$m])*
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub String);
        impl $name {
            pub fn new(s: impl Into<String>) -> Self { Self(s.into()) }
            pub fn as_str(&self) -> &str { &self.0 }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(&self.0) }
        }
        impl From<&str> for $name { fn from(s: &str) -> Self { Self(s.to_string()) } }
        impl From<String> for $name { fn from(s: String) -> Self { Self(s) } }
    };
}

string_id!(
    /// A machine's config name: `desktop`, `mac`, `laptop`, `pi1`, `pi2`.
    /// Never a hostname or address (those live only in private config).
    MachineId
);
string_id!(
    /// Server-assigned job id, e.g. `j-000123`.
    JobId
);
string_id!(
    /// Server-assigned task id, e.g. `j-000123.t7`.
    TaskId
);
string_id!(
    /// A build key: lowercase hex sha256 over the pinned inputs (design 8.1).
    BuildKey
);
string_id!(
    /// A full 40-hex git commit sha. Short shas are display only (design 12.1).
    Sha
);

impl Sha {
    /// True only for a full lowercase 40-hex sha.
    pub fn is_full(&self) -> bool {
        self.0.len() == 40
            && self
                .0
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
    /// Display form (first 10 characters). Never use it as an identifier.
    pub fn short(&self) -> &str {
        &self.0[..self.0.len().min(10)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha_full_only() {
        assert!(Sha::new("0123456789abcdef0123456789abcdef01234567").is_full());
        assert!(!Sha::new("0123456789").is_full());
        assert!(!Sha::new("0123456789ABCDEF0123456789abcdef01234567").is_full());
    }

    #[test]
    fn ids_are_transparent() {
        let j = serde_json::to_string(&MachineId::new("pi1")).unwrap();
        assert_eq!(j, "\"pi1\"");
    }
}
