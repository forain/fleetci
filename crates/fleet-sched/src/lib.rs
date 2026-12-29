//! fleet-sched: the pure scheduler of FleetCI (design sections 7, 8.4-8.6, 9).
//!
//! Nothing in this crate does I/O, reads a clock or draws a random number.
//! Time comes in as [`fleet_proto::Ts`]; the same input always gives the same
//! output, so the simulator can replay recorded history against it.
//!
//! Modules:
//! - [`config`]: thresholds and defaults ([`SchedConfig`]).
//! - [`skip`]: host classes and skip lists.
//! - [`estimate`]: duration history, speed factors, estimates, timeouts (7.4).
//! - [`state`]: the snapshot the scheduler works on.
//! - [`eligibility`]: which hosts may run a task at all (7.2.1).
//! - [`admission`]: whether a host can take one more task right now (7.2.2).
//! - [`placement`]: the tick, [`placement::plan`] (7.2.3-7.2.6).
//! - [`shard`]: cutting a command list into shards (7.3).
//! - [`retry`]: infra retry policy and flaky re-run host choice (8.5, 8.6).
//! - [`ledger`]: the job verdict from the command ledger (8.4).

pub mod admission;
pub mod config;
pub mod eligibility;
pub mod estimate;
pub mod ledger;
pub mod placement;
pub mod retry;
pub mod shard;
pub mod skip;
pub mod state;

#[cfg(test)]
mod liveness;
#[cfg(test)]
pub(crate) mod testkit;

pub use admission::{admit, Adjust, Inadmissible};
pub use config::{BuildKind, BuildSeed, SchedConfig};
pub use eligibility::{check_image_transfer, eligible, Eligible, ImageSource, Ineligible};
pub use estimate::{
    asked_seconds, command_timeout_s, declared_limit_s, median, DurationHistory, Estimate,
    EstimateSource, Estimator, SpeedClass, SpeedFactors,
};
pub use ledger::{
    verdict, verdict_with_skips, CommandVerdict, LedgerError, LedgerOutcome, LedgerVerdict,
    SettledSkip, ShardReport,
};
pub use placement::{plan, Decision, PlaceReason, Plan, ReclaimReason, Stalled, Waiting, WhyNot};
pub use retry::{
    flaky_rerun_allowed, flaky_rerun_host, infra_retry, Attempt, AttemptOutcome, FlakyHost,
    FlakyHostChoice, RetryDecision,
};
pub use shard::{
    plan_shards, plan_shards_for_classes, ClassShards, Shard, ShardClass, ShardError, ShardPlan,
};
pub use skip::{HostClass, SkipLists, SkipRule, SkipScope};
pub use state::{
    ActiveTask, HeldLease, HostState, LocalArtifact, QueuedTask, SchedState, WaitingBuild,
};

/// A scheduler error: a request that must be refused, never worked around.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error, serde::Serialize, serde::Deserialize)]
#[serde(tag = "error", rename_all = "kebab-case")]
pub enum SchedError {
    /// Policy 4.3: only hosts with `receives_images` (the Pis) may be sent an
    /// image. Asking for a transfer to any other host is an error, not a
    /// reason to fall back to something else.
    #[error("image transfer to {machine} refused: the host does not receive images (policy 4.3)")]
    ImageTransferToNonReceiver {
        task: fleet_proto::TaskId,
        machine: fleet_proto::MachineId,
    },
    /// The task is pinned to a machine the snapshot does not know.
    #[error("task {task} is pinned to unknown machine {machine}")]
    PinnedToUnknownMachine {
        task: fleet_proto::TaskId,
        machine: fleet_proto::MachineId,
    },
}
