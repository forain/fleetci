//! Merge-queue data types shared with the API (design section 12).
//! The state machine itself lives in `fleet-queue`.

use crate::{JobId, Sha, Ts};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EntryState {
    Waiting,
    /// Part of a batch under test.
    Testing,
    Merged,
    /// Taken out with a reason (conflict, hygiene, 2 strikes, removed by user).
    Removed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueEntry {
    pub lane: String,
    /// Always the full sha; it must be the tip of the lane's branch.
    pub sha: Sha,
    pub desc: String,
    /// Higher is tested first; ties keep insertion order.
    #[serde(default)]
    pub priority: i32,
    #[serde(default)]
    pub strikes: u32,
    pub state: EntryState,
    pub added_by: String,
    pub added: Ts,
    #[serde(default)]
    pub card_key: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StageState {
    Planned,
    Testing,
    /// Testing, in the search for the culprit of a failed batch: a pass merges
    /// nothing. Only in the stored queue, and a state of its own so that a
    /// server that knows no search refuses it instead of merging. A view says
    /// `Testing`.
    Searching,
    Passed,
    Failed,
    /// An earlier stage failed, so this speculative result is void.
    Discarded,
}

/// One stage of a speculative train: a batch tested on the previous stage's tip.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TrainStage {
    pub lanes: Vec<String>,
    /// The test-merge commit this stage tests.
    pub tip: Option<Sha>,
    pub job: Option<JobId>,
    pub state: StageState,
    /// What the stage's job does while it is tested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_state: Option<crate::JobState>,
    /// The checks the batch needs besides both architectures.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_legs: Vec<String>,
    /// Why these lanes and not others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
}

/// Lanes of a failed batch that are still to be tested together.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueGroup {
    pub lanes: Vec<String>,
    /// The highest of its lanes: a waiting lane above it goes first.
    pub priority: i32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TrainView {
    pub id: u64,
    pub base: Sha,
    pub stages: Vec<TrainStage>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueueView {
    pub paused: bool,
    pub batch_size: u32,
    pub entries: Vec<QueueEntry>,
    pub train: Option<TrainView>,
    /// In the order in which they are tested.
    #[serde(default)]
    pub groups: Vec<QueueGroup>,
}
