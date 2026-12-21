//! `fleet-server`: the FleetCI server binary.

use anyhow::{bail, Context, Result};
use clap::{Args, Parser, Subcommand};
use fleet_server::net::{mtls_server_config, WorkerSecurity};
use fleet_server::{ca, config, server, Core, ServerConfig, SystemClock};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "fleet-server",
    version,
    about = "FleetCI server: worker hub, API and web UI"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the server.
    Run {
        /// Config file [default: ~/.config/leandros-fleet/server.toml]
        #[arg(long)]
        config: Option<PathBuf>,
        /// Serve workers over plain WebSocket without client certificates.
        /// Development only: refused unless worker_bind is a loopback address.
        #[arg(long)]
        insecure_workers: bool,
    },
    /// Parse and validate the config, then exit.
    CheckConfig {
        #[arg(long)]
        config: Option<PathBuf>,
    },
    /// Manage the private CA that authenticates workers.
    Ca {
        #[command(subcommand)]
        cmd: CaCmd,
    },
}

#[derive(Args)]
struct CaDir {
    /// Directory holding ca.pem and ca.key [default: ~/.config/leandros-fleet/ca]
    #[arg(long)]
    ca_dir: Option<PathBuf>,
}

#[derive(Args)]
struct IssueOpts {
    /// Where to write the certificate and key [default: <ca-dir>/issued]
    #[arg(long)]
    out: Option<PathBuf>,
    /// Validity in days.
    #[arg(long, default_value_t = ca::LEAF_DAYS)]
    days: u64,
    /// Replace an existing certificate and key.
    #[arg(long)]
    force: bool,
}

#[derive(Subcommand)]
enum CaCmd {
    /// Create the CA (ca.pem, ca.key with mode 0600).
    Init {
        #[command(flatten)]
        dir: CaDir,
    },
    /// Issue a worker client certificate. The CN is the machine name.
    Issue {
        /// The machine's config name, e.g. pi1.
        machine: String,
        #[command(flatten)]
        dir: CaDir,
        #[command(flatten)]
        opts: IssueOpts,
    },
    /// Issue the server certificate for the names workers dial.
    IssueServer {
        /// DNS names and IP addresses of the server.
        #[arg(required = true)]
        names: Vec<String>,
        #[command(flatten)]
        dir: CaDir,
        #[command(flatten)]
        opts: IssueOpts,
    },
}

fn ca_dir(dir: &CaDir) -> Result<PathBuf> {
    match &dir.ca_dir {
        Some(d) => Ok(d.clone()),
        None => Ok(config::config_dir()?.join("ca")),
    }
}

fn load_config(path: Option<PathBuf>) -> Result<ServerConfig> {
    let path = match path {
        Some(p) => p,
        None => ServerConfig::default_path()?,
    };
    ServerConfig::load(&path)
}

fn run_ca(cmd: CaCmd) -> Result<()> {
    let issued = match cmd {
        CaCmd::Init { dir } => ca::init(&ca_dir(&dir)?)?,
        CaCmd::Issue { machine, dir, opts } => {
            let ca = ca_dir(&dir)?;
            let out = opts.out.unwrap_or_else(|| ca.join("issued"));
            ca::issue_client(&ca, &out, &machine, opts.days, opts.force)?
        }
        CaCmd::IssueServer { names, dir, opts } => {
            let ca = ca_dir(&dir)?;
            let out = opts.out.unwrap_or_else(|| ca.join("issued"));
            ca::issue_server(&ca, &out, &names, opts.days, opts.force)?
        }
    };
    println!("certificate: {}", issued.cert.display());
    println!(
        "private key: {} (mode 0600; keep it out of every repository)",
        issued.key.display()
    );
    Ok(())
}

async fn run(cfg: ServerConfig, insecure_workers: bool) -> Result<()> {
    let security = if insecure_workers {
        if !cfg.worker_bind.ip().is_loopback() {
            bail!(
                "--insecure-workers needs a loopback worker_bind, not {}",
                cfg.worker_bind
            );
        }
        tracing::warn!(
            "workers are served WITHOUT TLS on {} (--insecure-workers)",
            cfg.worker_bind
        );
        WorkerSecurity::InsecureLoopback
    } else {
        let tls = cfg
            .tls
            .as_ref()
            .context("the config has no [tls] section (or pass --insecure-workers on loopback)")?;
        WorkerSecurity::Mtls(mtls_server_config(tls)?)
    };
    if cfg.tokens.is_empty() {
        tracing::warn!("no [[tokens]] configured: every mutating API call will be refused");
    }
    let core = Core::open(cfg, Arc::new(SystemClock)).await?;
    let running = server::start(core, security).await?;
    tracing::info!(api = %running.api_addr, workers = %running.worker_addr, "fleet-server is up");

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    tracing::info!("shutting down");
    running.stop().await;
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    match cli.cmd {
        Cmd::Ca { cmd } => run_ca(cmd),
        Cmd::CheckConfig { config } => {
            let cfg = load_config(config)?;
            println!(
                "ok: {} machines, {} tokens, api {}, workers {}",
                cfg.machines.len(),
                cfg.tokens.len(),
                cfg.api_bind,
                cfg.worker_bind
            );
            Ok(())
        }
        Cmd::Run {
            config,
            insecure_workers,
        } => {
            let cfg = load_config(config)?;
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(run(cfg, insecure_workers))
        }
    }
}
