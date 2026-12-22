//! The commands: the fleet ones here, jobs, queue, artifacts and flakes in
//! [`crate::jobs`].

use crate::client::{CliError, Client};
use crate::render;
use clap::{Parser, Subcommand};
use fleet_proto::{Event, MachineState, MachineView, Snapshot, Ts};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "fleet",
    version,
    about = "FleetCI command line: a thin client over the server's REST API"
)]
pub struct Cli {
    /// Print the API's JSON instead of a table.
    #[arg(long, global = true)]
    pub json: bool,
    /// Server URL [env: FLEET_URL] [default: http://127.0.0.1:7080]
    #[arg(long, global = true)]
    pub url: Option<String>,
    /// Config file [default: ~/.config/leandros-fleet/cli.toml]
    #[arg(long, global = true)]
    pub config: Option<PathBuf>,
    #[command(subcommand)]
    pub cmd: Cmd,
}

#[derive(Debug, Subcommand)]
pub enum Cmd {
    /// Fleet overview on one screen: machines, running tasks, alerts.
    Status,
    /// List the machines with their latest snapshot.
    Machines,
    /// Show one machine, optionally with its snapshot history.
    Machine {
        name: String,
        /// Also list the snapshots of this window, e.g. 15m, 1h, 2d.
        #[arg(long, value_name = "DURATION")]
        history: Option<String>,
    },
    /// Stop placing new tasks on a machine; running ones finish.
    Drain {
        machine: String,
        /// Why, for the audit log and the UI.
        #[arg(long)]
        reason: Option<String>,
    },
    /// Put a drained machine back to work.
    Undrain { machine: String },
    /// Show the audit log.
    Events {
        /// Window, e.g. 15m, 1h, 2d.
        #[arg(long, default_value = "1h", value_name = "DURATION")]
        since: String,
        /// Only types containing this text, e.g. machine.offline, alert, flag.
        #[arg(long = "type", value_name = "T")]
        kind: Option<String>,
        /// Only events of this machine.
        #[arg(long)]
        machine: Option<String>,
        /// At most this many (the newest).
        #[arg(long, default_value_t = 200)]
        limit: u32,
    },
    #[command(flatten)]
    Work(crate::jobs::WorkCmd),
}

/// The fields of `GET /health` the CLI reads.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Health {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub now: Ts,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub proto: u32,
    #[serde(default)]
    pub machines_total: usize,
    #[serde(default)]
    pub machines_online: usize,
    #[serde(default)]
    pub jobs_running: usize,
    #[serde(default)]
    pub jobs_queued: usize,
    #[serde(default)]
    pub alerts: Vec<HealthAlert>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HealthAlert {
    #[serde(default)]
    pub level: String,
    #[serde(default)]
    pub machine: Option<String>,
    pub text: String,
}

/// `GET /machines/{id}`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MachineDetail {
    pub machine: MachineView,
    #[serde(default)]
    pub history: Vec<Snapshot>,
}

fn local_now() -> Ts {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as Ts)
        .unwrap_or(0)
}

/// Ages are computed against the server's clock, so a skewed laptop clock
/// does not make every machine look stale.
pub(crate) async fn server_now(client: &Client) -> Ts {
    match client.get::<Health>("/health", &[]).await {
        Ok(h) if h.now > 0 => h.now,
        _ => local_now(),
    }
}

pub(crate) fn duration_arg(flag: &str, value: &str) -> Result<String, CliError> {
    render::parse_duration(value)
        .map(|_| value.trim().to_string())
        .ok_or_else(|| {
            CliError::usage(format!(
                "{flag} {value:?}: want a duration like 90s, 15m, 1h or 2d"
            ))
        })
}

pub(crate) fn put_json<T: Serialize>(out: &mut dyn Write, v: &T) -> Result<(), CliError> {
    let text = serde_json::to_string_pretty(v).map_err(|e| CliError::infra(e.to_string()))?;
    writeln!(out, "{text}").map_err(io_err)
}

pub(crate) fn io_err(e: std::io::Error) -> CliError {
    CliError::infra(format!("writing the output failed: {e}"))
}

/// Runs one command against `client` and writes its output to `out`.
/// Returns the exit code: 0, or for `result`, `wait` and
/// `manifest-compare` what the verdict says (design 19.1).
pub async fn run(cli: &Cli, client: &Client, out: &mut dyn Write) -> Result<i32, CliError> {
    match &cli.cmd {
        Cmd::Work(w) => return crate::jobs::run(cli.json, w, client, out).await,
        _ => {}
    }
    run_fleet(cli, client, out).await.map(|()| crate::exit::OK)
}

async fn run_fleet(cli: &Cli, client: &Client, out: &mut dyn Write) -> Result<(), CliError> {
    match &cli.cmd {
        Cmd::Work(_) => Ok(()),
        Cmd::Status => {
            let health: Health = client.get("/health", &[]).await?;
            let machines: Vec<MachineView> = client.get("/machines", &[]).await?;
            if cli.json {
                return put_json(
                    out,
                    &serde_json::json!({"health": health, "machines": machines}),
                );
            }
            let live = |m: &&MachineView| {
                matches!(
                    m.state,
                    MachineState::Online | MachineState::Draining | MachineState::Quarantined
                )
            };
            let tasks: usize = machines
                .iter()
                .filter(live)
                .filter_map(|m| m.snapshot.as_ref())
                .map(|s| s.running_tasks.len())
                .sum();
            writeln!(
                out,
                "fleet: {}/{} machines online, {} task{} running, jobs: {} running, {} queued, server {} (proto {})",
                health.machines_online,
                health.machines_total,
                tasks,
                if tasks == 1 { "" } else { "s" },
                health.jobs_running,
                health.jobs_queued,
                health.version,
                health.proto
            )
            .map_err(io_err)?;
            if health.alerts.is_empty() {
                writeln!(out, "alerts: none").map_err(io_err)?;
            } else {
                writeln!(out, "alerts:").map_err(io_err)?;
                for a in &health.alerts {
                    writeln!(out, "  ! {}", a.text).map_err(io_err)?;
                }
            }
            let now = if health.now > 0 {
                health.now
            } else {
                local_now()
            };
            write!(out, "{}", render::machines_table(&machines, now)).map_err(io_err)
        }
        Cmd::Machines => {
            let machines: Vec<MachineView> = client.get("/machines", &[]).await?;
            if cli.json {
                return put_json(out, &machines);
            }
            let now = server_now(client).await;
            write!(out, "{}", render::machines_table(&machines, now)).map_err(io_err)
        }
        Cmd::Machine { name, history } => {
            let since = match history {
                Some(h) => duration_arg("--history", h)?,
                // No history asked for: the smallest window.
                None => "0s".to_string(),
            };
            let detail: MachineDetail = client
                .get(
                    &format!("/machines/{}", path_seg(name)?),
                    &[("since", since)],
                )
                .await?;
            if cli.json {
                return put_json(out, &detail);
            }
            let now = server_now(client).await;
            write!(out, "{}", render::machine_detail(&detail.machine, now)).map_err(io_err)?;
            if let Some(h) = history {
                writeln!(
                    out,
                    "\nhistory ({}, {} snapshots):",
                    h.trim(),
                    detail.history.len()
                )
                .map_err(io_err)?;
                write!(out, "{}", render::history_table(&detail.history)).map_err(io_err)?;
            }
            Ok(())
        }
        Cmd::Drain { machine, reason } => {
            let body = serde_json::json!({"reason": reason.clone().unwrap_or_default()});
            let view: MachineView = client
                .post(&format!("/machines/{}/drain", path_seg(machine)?), &body)
                .await?;
            hold_result(cli, out, &view)
        }
        Cmd::Undrain { machine } => {
            let body = serde_json::json!({});
            let view: MachineView = client
                .post(&format!("/machines/{}/undrain", path_seg(machine)?), &body)
                .await?;
            hold_result(cli, out, &view)
        }
        Cmd::Events {
            since,
            kind,
            machine,
            limit,
        } => {
            let mut query = vec![
                ("since", duration_arg("--since", since)?),
                ("limit", limit.to_string()),
            ];
            if let Some(k) = kind.as_ref().filter(|k| !k.is_empty()) {
                query.push(("type", k.clone()));
            }
            if let Some(m) = machine.as_ref().filter(|m| !m.is_empty()) {
                query.push(("machine", m.clone()));
            }
            let events: Vec<Event> = client.get("/events", &query).await?;
            if cli.json {
                return put_json(out, &events);
            }
            write!(out, "{}", render::events_table(&events)).map_err(io_err)
        }
    }
}

fn hold_result(cli: &Cli, out: &mut dyn Write, view: &MachineView) -> Result<(), CliError> {
    if cli.json {
        return put_json(out, view);
    }
    let state = serde_json::to_value(view.state)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    match &view.state_reason {
        Some(r) => writeln!(out, "{}: {state} ({r})", view.id),
        None => writeln!(out, "{}: {state}", view.id),
    }
    .map_err(io_err)
}

/// Machine names go into the URL path: accept only what a name can be.
fn path_seg(name: &str) -> Result<&str, CliError> {
    if !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        Ok(name)
    } else {
        Err(CliError::usage(format!(
            "machine name {name:?}: use letters, digits, '-' and '_' only"
        )))
    }
}
