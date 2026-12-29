//! fleet-sim: a discrete-event simulator for FleetCI (design section 16).
//!
//! It runs a built-in scenario, or a recorded stretch of a real fleet (see
//! [`night`]), against the pure crates `fleet-sched` and `fleet-queue`, with the machines of design
//! section 3 as the fleet, and checks what the design promises:
//!
//! - no false PASS when shards drop commands, lose their final lines,
//!   miscount boots, die with their worker or fail for infrastructure
//!   reasons ([`Sim::verdict_report`]);
//! - no idle host while eligible work waits ([`Sim::idle_report`]);
//! - queue throughput ([`Sim::queue_report`]);
//! - utilisation per host and makespans ([`Sim::usage_report`]).
//!
//! Modules:
//! - [`fleet`]: the fleet model and its TOML override;
//! - [`workload`]: what a run simulates, the ground truth, and faults;
//! - [`night`]: a recorded stretch of a real fleet;
//! - [`engine`]: the event loop;
//! - [`report`]: the reports;
//! - [`scenario`]: built-in synthetic scenarios;
//! - [`prng`]: the seeded random source.
//!
//! The same seed always gives the same report.

pub mod engine;
pub mod fleet;
pub mod night;
pub mod prng;
pub mod report;
pub mod scenario;
pub mod workload;

pub use engine::{EntryView, JobView, Sim, SimConfig};
pub use fleet::{FleetModel, MachineModel};
pub use report::{IdleReport, QueueReport, Report, UsageReport, VerdictReport};
pub use scenario::Scenario;
pub use workload::{
    AvailEvent, AvailKind, DurationSample, EntryInput, Fault, FaultKind, JobInput, Truth, Workload,
};
