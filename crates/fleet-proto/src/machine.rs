//! Machines, their policy, and live snapshots (design sections 3, 6, 9).

use crate::{MachineId, TaskId, Ts};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Guest architecture.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Arch {
    #[serde(rename = "x86_64")]
    X86_64,
    #[serde(rename = "aarch64")]
    Aarch64,
}

impl Arch {
    pub const ALL: [Arch; 2] = [Arch::X86_64, Arch::Aarch64];
    pub fn as_str(self) -> &'static str {
        match self {
            Arch::X86_64 => "x86_64",
            Arch::Aarch64 => "aarch64",
        }
    }
}

impl std::str::FromStr for Arch {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "x86_64" => Ok(Arch::X86_64),
            "aarch64" => Ok(Arch::Aarch64),
            o => Err(format!("unknown arch {o:?} (want x86_64 or aarch64)")),
        }
    }
}

/// How a host runs a guest of a given arch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Accel {
    Kvm,
    Hvf,
    Tcg,
}

/// One (guest arch, acceleration) pair a machine offers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GuestCap {
    pub arch: Arch,
    pub accel: Accel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MachineTag {
    BuilderX86,
    BuilderA64,
    TesterX86,
    TesterA64,
    DeviceLaptop,
    DevicePi,
    PerfHost,
    /// An aarch64 host that is no regular builder but may build when the
    /// regular builders cannot start a build and it would finish sooner.
    /// It still receives images; what it builds goes to image receivers only.
    OverflowBuilderA64,
}

/// Scheduler-visible state of a machine (design 6, 9, 11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MachineState {
    Online,
    Offline,
    Draining,
    Quarantined,
    /// Booted into LeandrOS for a device job: absent on purpose, not a fault.
    Away,
    Rebooting,
    /// Connected with an incompatible protocol version.
    NeedsUpgrade,
}

/// Per-machine policy from the private server config. The server pushes the
/// filesystem part to the worker (design 10.4).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachinePolicy {
    /// The machine gets its images from a builder instead of building them
    /// (policy 4.3). For every other machine a transferred image is a
    /// scheduler error.
    pub receives_images: bool,
    pub max_guests: u32,
    pub max_parallel_builds: u32,
    #[serde(default)]
    pub reserved_cpus: u32,
    /// Free-disk floor on the work root, in GB (design 7.2: Mac 40, pi2 12, others 20).
    pub disk_floor_gb: u32,
    /// Free disk above the floor, in MB, that the largest task of the
    /// machine needs. The worker drops old image sets until it is there.
    /// 0: not set; the server fills it in.
    #[serde(default)]
    pub disk_headroom_mb: u64,
    /// Allowlist: the worker only creates, writes or deletes under these.
    pub farm_roots: Vec<String>,
    /// Denylist, checked after canonicalisation, wins over `farm_roots`.
    #[serde(default)]
    pub protected_paths: Vec<String>,
    /// The farm never reboots this machine (the Mac).
    #[serde(default)]
    pub never_reboot: bool,
    /// The machine is kept for speed tests: an ordinary test shard goes
    /// there only when no other machine can take it.
    #[serde(default)]
    pub speed_first: bool,
}

/// Static facts a worker reports when it registers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineInfo {
    pub id: MachineId,
    /// Host architecture.
    pub arch: Arch,
    pub guest_caps: Vec<GuestCap>,
    pub cpus: u32,
    pub mem_mb: u64,
    pub os: String,
    pub worker_version: String,
    /// Has a Rust toolchain (the Pis do not).
    #[serde(default)]
    pub has_cargo: bool,
    /// What the worker's config lets it do beyond the plain task kinds:
    /// `check:<name>` for a compile check, `board:<name>` for board images.
    /// Workers from before this field report nothing and are not offered
    /// such tasks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    /// How much the worker's image cache may hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_cache_mb: Option<u64>,
}

/// Linux pressure-stall numbers, percent. Zero where unavailable (macOS).
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Psi {
    pub cpu_some_avg10: f32,
    pub mem_some_avg10: f32,
    pub mem_full_avg10: f32,
    pub mem_full_avg60: f32,
    pub io_some_avg10: f32,
    pub io_full_avg10: f32,
    /// False when the host has no PSI; admission then skips the PSI rules.
    pub available: bool,
    /// macOS only: the kernel's own memory pressure verdict. It has no
    /// counterpart for CPU or I/O. Display only; admission does not use it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_level: Option<MemLevel>,
    /// macOS only: memory the system counts as available, percent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_avail_pct: Option<u8>,
}

/// macOS memory pressure (`kern.memorystatus_vm_pressure_level`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MemLevel {
    Normal,
    Warn,
    Critical,
}

impl MemLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            MemLevel::Normal => "normal",
            MemLevel::Warn => "warn",
            MemLevel::Critical => "critical",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DiskFree {
    /// A farm root. Host-local; never shown outside the fleet UI.
    pub root: String,
    pub free_mb: u64,
    pub total_mb: u64,
}

/// Health flags set by worker probes (design section 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HealthFlag {
    /// A stuck D/U-state process, a stuck `sync`, or a hung probe.
    Unhealthy,
    Lowdisk,
    Pressure,
    Thermal,
    /// Laptop on battery: no tests, no perf.
    OnBattery,
}

impl HealthFlag {
    /// True when the flag forbids starting any new task on the host.
    pub fn blocks_new_tasks(self) -> bool {
        !matches!(self, HealthFlag::Thermal)
    }
}

/// A periodic sample of one machine, sent with heartbeats.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub machine: MachineId,
    pub ts: Ts,
    pub cpu_pct: f32,
    pub load1: f32,
    pub load5: f32,
    pub load15: f32,
    pub psi: Psi,
    pub mem_used_mb: u64,
    pub mem_free_mb: u64,
    pub swap_used_mb: u64,
    pub disks: Vec<DiskFree>,
    /// Other file systems the host's tasks depend on: `/` and where
    /// temporary files go. Not listed: read-only ones, and those a farm
    /// root is on.
    #[serde(default)]
    pub system_disks: Vec<DiskFree>,
    /// Pi only.
    #[serde(default)]
    pub temp_c: Option<f32>,
    /// Pi only: the raw `vcgencmd get_throttled` value.
    #[serde(default)]
    pub throttled: Option<u32>,
    /// Laptop only.
    #[serde(default)]
    pub on_ac: Option<bool>,
    pub running_tasks: Vec<TaskId>,
    pub guest_count: u32,
    pub flags: Vec<HealthFlag>,
    /// Short reason per flag, for the UI (already scrubbed).
    #[serde(default)]
    pub flag_notes: BTreeMap<String, String>,
}

/// What the API returns for a machine: config, registration and latest sample.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineView {
    pub id: MachineId,
    pub state: MachineState,
    pub tags: Vec<MachineTag>,
    pub policy: MachinePolicy,
    pub info: Option<MachineInfo>,
    pub snapshot: Option<Snapshot>,
    pub last_seen: Option<Ts>,
    #[serde(default)]
    pub state_reason: Option<String>,
}

impl MachineView {
    /// A drained machine whose last task has ended. The state stays
    /// `Draining` (it takes no new work until it is undrained), but there is
    /// nothing left to wait for, so people are shown "idle".
    pub fn is_idle(&self) -> bool {
        self.state == MachineState::Draining
            && self
                .snapshot
                .as_ref()
                .is_some_and(|s| s.running_tasks.is_empty())
    }
}
