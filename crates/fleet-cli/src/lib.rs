//! fleet-cli: the `fleet` command (design section 19.1).
//!
//! A thin client over the REST API and nothing else. Every command has a
//! compact human form and `--json`. Exit codes: 0 ok, 1 verdict FAIL,
//! 2 usage error, 3 infra-error, 4 not found, 5 refused by policy.

pub mod client;
pub mod cmd;
pub mod jobs;
pub mod render;
pub mod settings;

pub use client::{CliError, Client};
pub use cmd::{run, Cli};
pub use settings::Settings;

/// The exit codes of design 19.1.
pub mod exit {
    pub const OK: i32 = 0;
    /// A verdict was FAIL (`result`, `wait`, `manifest-compare`).
    pub const FAIL: i32 = 1;
    pub const USAGE: i32 = 2;
    /// The server is unreachable or answered with a server error.
    pub const INFRA: i32 = 3;
    pub const NOT_FOUND: i32 = 4;
    pub const REFUSED: i32 = 5;
}
