//! Wiring: the two listeners and the periodic tick.

use crate::hub::Core;
use crate::net::{serve_workers, WorkerSecurity};
use anyhow::{Context, Result};
use axum::Router;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// How often the hub checks for silent machines.
pub const TICK_EVERY: Duration = Duration::from_secs(5);

/// The HTTP application of the client listener: `/api/v1` and the web UI.
pub fn app(core: Arc<Core>) -> Router {
    Router::new()
        .nest("/api/v1", crate::api::router(core.clone()))
        .merge(crate::ui::router(core))
}

/// A started server. Dropping it does not stop the tasks; call
/// [`Running::stop`].
pub struct Running {
    pub core: Arc<Core>,
    /// The bound client API address (HTTP).
    pub api_addr: SocketAddr,
    /// The bound worker address (WebSocket, mTLS unless insecure).
    pub worker_addr: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}

impl Running {
    /// Stops the listeners and the tick, then closes the database.
    pub async fn stop(self) {
        for t in &self.tasks {
            t.abort();
        }
        for t in self.tasks {
            let _ = t.await;
        }
        self.core.shutdown().await;
    }
}

/// Binds both listeners on the addresses of the config and starts serving.
pub async fn start(core: Arc<Core>, security: WorkerSecurity) -> Result<Running> {
    let api_bind = core.config().api_bind;
    let worker_bind = core.config().worker_bind;
    let (worker_addr, worker_task) = serve_workers(core.clone(), worker_bind, security).await?;

    let listener = TcpListener::bind(api_bind)
        .await
        .with_context(|| format!("binding the API listener on {api_bind}"))?;
    let api_addr = listener.local_addr()?;
    let router = app(core.clone());
    let api_task = tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router).await {
            tracing::error!("the API listener stopped: {e}");
        }
    });

    let tick_core = core.clone();
    let tick_task = tokio::spawn(async move {
        let mut every = tokio::time::interval(TICK_EVERY);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            if let Err(e) = tick_core.tick().await {
                tracing::error!("tick failed: {e:#}");
            }
        }
    });

    Ok(Running {
        core,
        api_addr,
        worker_addr,
        tasks: vec![worker_task, api_task, tick_task],
    })
}
