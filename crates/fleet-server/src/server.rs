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
    let api =
        crate::api::router(core.clone()).layer(axum::middleware::from_fn(finish_what_was_begun));
    Router::new()
        .nest("/api/v1", api)
        .merge(crate::ui::router(core))
}

/// A client that hangs up would stop the handler at its next await, also in
/// the middle of a change: likely when a write waits for disk space. So a
/// call that can change something runs to its end on its own.
async fn finish_what_was_begun(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if req.method().is_safe() {
        return next.run(req).await;
    }
    match tokio::spawn(next.run(req)).await {
        Ok(resp) => resp,
        Err(e) => {
            tracing::error!("an API call failed: {e}");
            axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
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
    let (worker_addr, worker_task) =
        serve_workers(core.clone(), worker_bind, security.clone()).await?;
    let mut extra_tasks = Vec::new();
    for bind in core.config().worker_bind_extra.clone() {
        if bind.ip().is_unspecified() {
            anyhow::bail!("worker_bind_extra must name an interface address, not {bind}");
        }
        let (core, security) = (core.clone(), security.clone());
        extra_tasks.push(tokio::spawn(async move {
            // The interface may come up after the server: keep trying.
            loop {
                match serve_workers(core.clone(), bind, security.clone()).await {
                    Ok((addr, task)) => {
                        tracing::info!(%addr, "extra worker listener is up");
                        let _ = task.await;
                    }
                    Err(e) => tracing::warn!("extra worker listener on {bind}: {e:#}"),
                }
                tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            }
        }));
    }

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
        tasks: {
            let mut t = vec![worker_task, api_task, tick_task];
            t.extend(extra_tasks);
            t
        },
    })
}
