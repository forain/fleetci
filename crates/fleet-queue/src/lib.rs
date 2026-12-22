//! fleet-queue: the merge-queue state machine (design section 12).
//!
//! A pure crate: no I/O, no git, no clock. The server feeds [`Event`]s into
//! [`Queue::step`], performs the returned [`Action`]s in order, and feeds the
//! results back as further events. The whole [`Queue`] is serde-serialisable,
//! so the server can persist it after every step and restore it on restart.
//!
//! Contract with the server:
//! - every action returned by one `step` is performed before the next event
//!   is sent (in particular `FastForward` before the next `Tick`);
//! - results for a stage the queue no longer knows (discarded meanwhile) are
//!   ignored, so late answers are harmless;
//! - after a restart, [`Queue::pending_actions`] lists the requests whose
//!   answers are still owed.

pub mod glob;
mod queue;

pub use glob::glob_match;
pub use queue::{
    Action, BaseReport, Event, Growth, LaneMerge, LaneRef, LegRule, MergeOutcome, NewEntry, OnBase,
    Queue, QueueConfig, QueueError, StageId,
};

#[cfg(test)]
mod tests;
