//! The `fleet-worker` daemon.

use clap::{Parser, Subcommand};
use fleet_worker::{shutdown_pair, Worker, WorkerConfig, WsConnector};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "fleet-worker", version, about = "FleetCI worker daemon")]
struct Cli {
    /// Config file (default: ~/.config/leandros-fleet/worker.toml).
    #[arg(long)]
    config: Option<PathBuf>,
    /// Development only: allow a plain ws:// URL to a loopback address.
    #[arg(long)]
    insecure: bool,
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Internal: run a task and record its exit status.
    #[command(hide = true)]
    ExecShim {
        rc_file: PathBuf,
        #[arg(last = true, required = true)]
        argv: Vec<String>,
    },
    /// Internal: run the harness and see how its QEMUs end (see `reap`).
    #[command(hide = true)]
    Reap {
        #[arg(last = true, required = true)]
        argv: Vec<String>,
    },
    /// Internal: run a plan, build, fetch or test task (see `tasks`).
    #[command(hide = true)]
    RunTask { task_file: PathBuf },
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    if let Some(Cmd::ExecShim { rc_file, argv }) = &cli.cmd {
        std::process::exit(fleet_worker::shim::run(rc_file, argv));
    }
    if let Some(Cmd::Reap { argv }) = &cli.cmd {
        std::process::exit(fleet_worker::reap::run(argv));
    }
    if let Some(Cmd::RunTask { task_file }) = &cli.cmd {
        std::process::exit(fleet_worker::tasks::run(task_file));
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    let path = cli.config.unwrap_or_else(WorkerConfig::default_path);
    let cfg = WorkerConfig::load(&path)?;
    let connector = WsConnector::new(&cfg.server_url, cfg.tls_files()?, cli.insecure)?;
    let mut opts = cfg.options();
    opts.tmp_dir = Some(fleet_worker::tmpfiles::DIR.into());
    // The binary doubles as exec shim, so tasks survive a worker restart.
    opts.shim = std::env::current_exe().ok();
    if let Some(exe) = &opts.shim {
        if let Some(hooks) = cfg.runner_hooks(exe)? {
            opts.hooks = std::sync::Arc::new(hooks);
        }
    }
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async move {
        let worker = Worker::new(opts).await?;
        cfg.vm.apply_and_log();
        tracing::info!(name = %cfg.name, scopes = worker.uses_scopes(), "fleet-worker starting");
        let (trigger, shutdown) = shutdown_pair();
        tokio::spawn(async move {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
            let mut int = signal(SignalKind::interrupt()).expect("SIGINT handler");
            tokio::select! {
                _ = term.recv() => {}
                _ = int.recv() => {}
            }
            trigger.shutdown();
            // Keep the trigger alive until the worker has stopped.
            std::future::pending::<()>().await;
        });
        worker.run(connector, shutdown).await
    })
}
