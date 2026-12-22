//! fleet-worker: the FleetCI worker daemon (design section 10).
//!
//! A worker dials out to the server, registers its host, reports health and
//! load with every heartbeat, and runs the tasks it is offered under a
//! lease. It is built so that the server can go away at any time: tasks
//! keep running, their logs and results wait in a durable outbox, and
//! nothing new starts without a valid lease.
//!
//! The crate is a library plus a thin binary, so that tests can run a
//! worker in-process:
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! use fleet_worker::{memory_transport, shutdown_pair, Worker, WorkerOptions};
//! let (connector, mut server) = memory_transport();
//! let (trigger, shutdown) = shutdown_pair();
//! let opts = WorkerOptions::new("test-host", "/path/to/state".into(), vec!["/path/to/farm".into()]);
//! let worker = Worker::new(opts).await?;
//! let run = tokio::spawn(worker.run(connector, shutdown));
//! let mut peer = server.accept().await.expect("worker connects");
//! // peer.rx yields WorkerMsg (Hello first); peer.tx takes ServerMsg.
//! # let _ = (&mut peer, trigger, run);
//! # Ok(()) }
//! ```
//!
//! Modules, bottom up: [`scrub`] (log scrubber), [`guard`] (filesystem
//! guard), [`outbox`] (durable message journal), [`backoff`], [`procs`] and
//! [`metrics`] (read-only host facts), [`health`] (probes and the monitor),
//! [`workspace`], [`exec`] (supervisor), [`transport`], [`worker`] (the
//! core loop), [`config`] and [`shim`].
//!
//! The real task kinds sit on top: [`tasks`] (the task runner and its
//! hooks), with [`buildkey`], [`cache`] (per-host artifact cache),
//! [`store`] (artifact transfer), [`ledger`] (harness output) and
//! [`lock3`] (coexistence with the farm scripts).

pub mod backoff;
pub mod buildkey;
pub mod cache;
pub mod config;
pub mod controls;
pub mod delta;
pub mod evidence;
pub mod exec;
pub mod guard;
pub mod health;
pub mod ledger;
pub mod lock3;
pub mod metrics;
pub mod outbox;
pub mod procs;
pub mod reap;
pub mod scrub;
pub mod shim;
pub mod skips;
pub mod sparse;
pub mod store;
pub mod tasks;
pub mod tmpfiles;
pub mod transport;
pub mod trim;
pub mod warm;
pub mod worker;
pub mod workspace;

pub use config::{ScopeMode, WorkerConfig};
pub use scrub::default_scrub_config;
pub use tasks::{RunnerConfig, RunnerHooks};
pub use transport::{
    memory_transport, Connection, Connector, MemoryConnector, MemoryListener, MemoryPeer,
    WsConnector,
};
pub use worker::{shutdown_pair, Shutdown, ShutdownTrigger, Worker, WorkerOptions};
pub use workspace::{LineObserver, NoHooks, PrepareError, TaskHooks};

/// Seconds since the Unix epoch.
pub fn now_ts() -> fleet_proto::Ts {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
