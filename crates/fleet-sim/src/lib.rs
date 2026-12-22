//! fleet-sim: a discrete-event simulator for FleetCI (design section 16).
//!
//! It replays recorded history (or a built-in scenario) against the pure
//! crates `fleet-sched` and `fleet-queue`, with the machines of design
//! section 3 as the fleet, and checks what the design promises:
//!
//! - no false PASS when shards drop commands, lose their final lines,
//!   miscount boots, die with their worker or fail for infrastructure
//!   reasons ([`Sim::verdict_report`]);
//! - no idle host while eligible work waits ([`Sim::idle_report`]);
//! - queue throughput at least what the recorded history achieved
//!   ([`Sim::queue_report`]);
//! - utilisation per host and makespans ([`Sim::usage_report`]).
//!
//! Modules:
//! - [`history`]: the neutral [`History`] and the three log parsers;
//! - [`fleet`]: the fleet model and its TOML override;
//! - [`workload`]: what a run simulates, the ground truth, and faults;
//! - [`engine`]: the event loop;
//! - [`report`]: the reports;
//! - [`scenario`]: built-in synthetic scenarios;
//! - [`prng`]: the seeded random source.
//!
//! The same seed always gives the same report.

pub mod engine;
pub mod fleet;
pub mod history;
pub mod night;
pub mod prng;
pub mod report;
pub mod scenario;
pub mod workload;

pub use engine::{EntryView, JobView, Sim, SimConfig};
pub use fleet::{FleetModel, MachineModel};
pub use history::{
    lane_arch_from_name, month_start, parse_batchq, parse_lanes, parse_runtests, AvailEvent,
    AvailKind, History,
};
pub use report::{IdleReport, ParseReport, QueueReport, Report, UsageReport, VerdictReport};
pub use scenario::Scenario;
pub use workload::{EntryInput, Fault, FaultKind, JobInput, Truth, Workload};
