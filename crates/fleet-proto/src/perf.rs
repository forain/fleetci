//! Speed tests: two commits measured against each other on one machine.

use crate::{BuildKey, MachineId, Sha};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// What a client asks for; the commit is the job's own.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfSpec {
    /// The commit it is compared with.
    pub base: Sha,
    /// Run in the guest, once per boot. It prints its numbers; lower is
    /// better.
    pub command: String,
    #[serde(default = "d_pairs")]
    pub pairs: u32,
    /// Pairs of the base with itself, before.
    #[serde(default = "d_control")]
    pub control_pairs: u32,
    /// Seconds the command may take.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<u64>,
    /// Which lines of its output count, as a regular expression.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lines: Option<String>,
    /// Extra kernel command line of the base's boots. With a different one
    /// for the commit, both may be the same sha: an option is measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_cmdline: Option<String>,
    /// Extra kernel command line of the commit's boots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_cmdline: Option<String>,
}

impl PerfSpec {
    /// Whether the two sides boot differently, whatever their images.
    pub fn cmdlines_differ(&self) -> bool {
        self.base_cmdline != self.commit_cmdline
    }

    /// What a worker must have to measure it.
    pub fn capability(&self) -> &'static str {
        match self.base_cmdline.is_some() || self.commit_cmdline.is_some() {
            true => crate::PERF_CMDLINE_CAPABILITY,
            false => crate::PERF_CAPABILITY,
        }
    }
}

fn d_pairs() -> u32 {
    15
}
fn d_control() -> u32 {
    5
}

/// One of the two in a measuring task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfSide {
    pub sha: Sha,
    pub key: BuildKey,
}

/// What a measuring task is to do.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfTask {
    pub a: PerfSide,
    pub b: PerfSide,
    pub spec: PerfSpec,
    /// A metric whose control is off by more than this is not judged; when
    /// that is so for all of them the task ends there.
    pub limit: f64,
}

/// The machine right before and after a boot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PerfReading {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temp_c: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mhz: Option<u32>,
    #[serde(default)]
    pub load1: f32,
    /// Times the processor throttled itself since the machine started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throttles: Option<u64>,
    /// The Pi's throttled word.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pi_throttled: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_ac: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governor: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PerfPhase {
    /// The base against itself.
    Control,
    Compare,
}

/// One boot. `second` is the commit, or the base once more in the control.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfBoot {
    pub phase: PerfPhase,
    pub pair: u32,
    pub second: bool,
    pub seconds: f64,
    pub before: PerfReading,
    pub after: PerfReading,
    /// Why this pair does not count; it was measured again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dropped: Option<String>,
    pub metrics: BTreeMap<String, f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PerfVerdict {
    Pass,
    Fail,
    /// The machine was too noisy for an answer.
    Inconclusive,
}

impl PerfVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            PerfVerdict::Pass => "PASS",
            PerfVerdict::Fail => "FAIL",
            PerfVerdict::Inconclusive => "INCONCLUSIVE",
        }
    }
}

/// One metric. All ratios are commit to base.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfRow {
    pub metric: String,
    /// Medians over the boots.
    pub base: f64,
    pub commit: f64,
    pub ratio: f64,
    /// Where the median of the pairs' ratios lies with 95 %. Absent with too
    /// few pairs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interval: Option<(f64, f64)>,
    /// The base against itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<f64>,
    pub pairs: u32,
    pub verdict: PerfVerdict,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    /// Commit to base when the base's code lies where the commit's does:
    /// what is left of `ratio` without the effect of other addresses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placed: Option<f64>,
}

/// The result of a speed test.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfReport {
    pub base: Sha,
    pub commit: Sha,
    pub command: String,
    /// Extra kernel command line of the base's boots and the commit's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_cmdline: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_cmdline: Option<String>,
    pub machine: MachineId,
    /// Both image sets were built there.
    pub built_on: MachineId,
    pub limit: f64,
    pub verdict: PerfVerdict,
    pub rows: Vec<PerfRow>,
    /// Boots that did not count.
    pub dropped: u32,
    pub boots: Vec<PerfBoot>,
    /// It ended early, and why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
    /// Something was slower: what the placement control said, or why there
    /// is none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<String>,
}

impl PerfReport {
    /// The boot options, when a side had some.
    pub fn options(&self) -> Option<String> {
        let side = |c: &Option<String>| match c {
            Some(c) => format!("\"{c}\""),
            None => "none".to_string(),
        };
        (self.base_cmdline.is_some() || self.commit_cmdline.is_some()).then(|| {
            format!(
                "boot options: base {}, commit {}",
                side(&self.base_cmdline),
                side(&self.commit_cmdline)
            )
        })
    }
}

/// What the measuring task sends.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfSamples {
    pub built_on: MachineId,
    pub boots: Vec<PerfBoot>,
    /// It ended early, and why.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped: Option<String>,
}

/// The last speed test of a lane, where its queue entry is shown.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerfNote {
    pub job: crate::JobId,
    pub commit: Sha,
    pub arch: crate::Arch,
    /// Absent while it runs, or when it ended without an answer.
    pub verdict: Option<PerfVerdict>,
    pub text: String,
}
