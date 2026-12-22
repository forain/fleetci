//! fleet-server: the FleetCI server (design section 5).
//!
//! P0: the worker hub (registration, heartbeats, machine state machine), the
//! SQLite state, the P0 part of the client API, and the web UI routes.
//!
//! The pieces, bottom up:
//! - [`config`]: the private `server.toml`.
//! - [`ca`]: the private CA behind the `fleet-server ca` subcommands.
//! - [`db`]: SQLite (WAL) with embedded migrations.
//! - [`clock`]: the injectable clock.
//! - [`hub`]: [`hub::Core`], the machine registry and state machine.
//! - [`transport`]: [`transport::serve_worker`], the connection handler,
//!   generic over the message transport, and
//!   [`transport::attach_in_process`] for workers without sockets.
//! - [`net`]: the mTLS WebSocket listener for real workers.
//! - [`api`], [`ui`]: the HTTP routers.
//! - [`server`]: binds the listeners and runs the tick.

pub mod api;
pub mod api_engine;
pub mod artifacts;
pub mod ca;
pub mod clock;
pub mod config;
pub mod db;
pub mod delta;
pub mod disk;
pub mod engine;
pub mod evidence;
pub mod git;
pub mod hub;
pub mod legacy;
pub mod logs;
pub mod mq;
pub mod net;
pub mod server;
pub mod source;
pub mod transport;
pub mod ui;

pub use clock::{Clock, ManualClock, SystemClock};
pub use config::ServerConfig;
pub use hub::{Core, Peer};
pub use transport::{attach_in_process, serve_worker, InProcessWorker};
