//! Worker <-> server messages (design 10.2) and the audit event type.
//!
//! One WebSocket per worker carries these as JSON text frames. The worker
//! always dials out. Every message that must not be lost carries a `seq`
//! (worker-assigned, strictly increasing per worker, persisted across worker
//! restarts); the server answers with [`ServerMsg::Ack`], and the worker
//! resends everything unacknowledged after a reconnect. The server must treat
//! a repeated `seq` as a no-op.

use crate::{
    Arch, BuildKey, CommandResult, JobId, MachineId, MachineInfo, MachinePolicy, Snapshot, TaskId,
    TaskResult, TaskSpec, Ts,
};
use serde::{Deserialize, Serialize};

/// Heartbeat period (design 10.2), seconds.
pub const HEARTBEAT_S: u64 = 10;
/// No heartbeat for this long marks the machine offline (design 9).
pub const OFFLINE_AFTER_S: u64 = 90;
/// Leases of an offline machine expire after this long (design 9).
pub const LEASE_GRACE_S: u64 = 300;

/// One complete image set in a worker's cache.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldImages {
    pub key: BuildKey,
    pub arch: Arch,
    #[serde(default)]
    pub board: Option<String>,
    /// What it takes on the worker's disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mb: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum WorkerMsg {
    /// First message on every connection.
    Hello {
        proto: u32,
        info: MachineInfo,
        /// Tasks the worker is still running (it survived a server outage).
        running: Vec<TaskId>,
        /// The highest `seq` the worker has ever sent.
        last_seq: u64,
    },
    Heartbeat {
        snapshot: Snapshot,
        /// The image sets in the worker's cache right now. `None` from a
        /// worker that does not say. The server believes what builds and
        /// transfers reported; this tells it what was dropped since.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        held: Option<Vec<HeldImages>>,
    },
    /// The worker accepted an offer and holds the lease.
    TaskAccepted {
        seq: u64,
        task: TaskId,
    },
    /// The worker refuses an offer (path guard, protocol, not enough room).
    TaskRefused {
        seq: u64,
        task: TaskId,
        reason: String,
    },
    TaskStarted {
        seq: u64,
        task: TaskId,
        ts: Ts,
    },
    /// A scrubbed chunk of a task's log. `offset` is the byte offset of the
    /// chunk in the scrubbed log, so resends are idempotent.
    Log {
        seq: u64,
        task: TaskId,
        offset: u64,
        data: String,
    },
    /// One command of a test shard reached its final status.
    Command {
        seq: u64,
        result: CommandResult,
    },
    TaskDone {
        seq: u64,
        result: TaskResult,
    },
    /// The worker is about to go away on purpose (device boot, upgrade).
    Bye {
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
pub enum ServerMsg {
    /// Answer to `Hello`. Carries the filesystem policy and the scrubber
    /// patterns, which are shared config (design 10.4, 10.6).
    Welcome {
        proto: u32,
        policy: MachinePolicy,
        scrub: ScrubConfig,
        /// Everything up to this `seq` is stored; the worker may drop it.
        acked_seq: u64,
        /// Tasks the worker reported as running that the server no longer
        /// wants (cancelled or re-placed while it was away): stop them.
        stop: Vec<TaskId>,
    },
    /// Incompatible protocol or unknown machine. The worker backs off.
    Refused {
        reason: String,
    },
    Ack {
        seq: u64,
    },
    /// Offer a task under a lease. The worker never starts work without a
    /// valid lease (design 10.3).
    Offer {
        task: Box<TaskSpec>,
        lease_expires: Ts,
        /// Images a planned speed test needs: the worker keeps them,
        /// however full its cache is, until an offer says otherwise.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        keep_images: Vec<BuildKey>,
    },
    /// Extend the leases of running tasks.
    Renew {
        tasks: Vec<TaskId>,
        lease_expires: Ts,
    },
    Cancel {
        task: TaskId,
        reason: String,
    },
    /// Take no new tasks; running ones finish.
    Drain {
        on: bool,
        reason: String,
    },
    /// A policy or scrubber change without a reconnect.
    Config {
        policy: MachinePolicy,
        scrub: ScrubConfig,
    },
}

/// Log scrubber configuration (design 10.6). Patterns are regexes in the
/// syntax of the `regex` crate.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ScrubConfig {
    /// A line matching any of these is dropped entirely (kernel cmdline).
    #[serde(default)]
    pub drop_line: Vec<String>,
    /// Each match is replaced by `[scrubbed:<name>]`.
    #[serde(default)]
    pub mask: Vec<ScrubPattern>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScrubPattern {
    pub name: String,
    pub regex: String,
}

/// One row of the append-only audit log (design 6). Never rewritten.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub id: u64,
    pub ts: Ts,
    /// Dotted type, e.g. `machine.online`, `task.placed`, `queue.merged`.
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub machine: Option<MachineId>,
    #[serde(default)]
    pub job: Option<JobId>,
    #[serde(default)]
    pub task: Option<TaskId>,
    /// Who caused it: a CLI user, `scheduler`, `worker:<name>`.
    pub actor: String,
    pub detail: serde_json::Value,
}

/// Error body of every non-2xx API answer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApiError {
    /// Stable code: `not-found`, `refused-by-policy`, `usage`, `conflict`, `internal`.
    pub code: String,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_round_trip() {
        let m = ServerMsg::Cancel {
            task: TaskId::new("j-1.t1"),
            reason: "user".into(),
        };
        let s = serde_json::to_string(&m).unwrap();
        assert!(s.contains("\"type\":\"cancel\""), "{s}");
        assert_eq!(serde_json::from_str::<ServerMsg>(&s).unwrap(), m);
        let w = WorkerMsg::Bye {
            reason: "device boot".into(),
        };
        let s = serde_json::to_string(&w).unwrap();
        assert_eq!(serde_json::from_str::<WorkerMsg>(&s).unwrap(), w);
    }
}
