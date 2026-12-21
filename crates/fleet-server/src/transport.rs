//! The worker connection handler, generic over the message transport.
//!
//! [`serve_worker`] speaks the protocol of `fleet_proto::wire` over any
//! `Stream` of [`WorkerMsg`] and `Sink` of [`ServerMsg`]. The WebSocket
//! listener (`crate::net`) is one such transport; [`attach_in_process`] is
//! another, made of two channels, for tests and simulations without sockets.

use crate::hub::{Core, Handled, Peer};
use fleet_proto::{ServerMsg, WorkerMsg};
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::UnboundedReceiverStream;

/// A connection that sends no `Hello` within this time is closed.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(15);

/// Runs one worker connection to its end.
///
/// The first message must be `Hello`; it is answered with `Welcome` or
/// `Refused`. After that every seq-carrying message is persisted and answered
/// with `Ack`, heartbeats update the machine, and whatever the hub pushes
/// (`Drain`, ...) is relayed. Returns when either side closes.
pub async fn serve_worker<S, K, E>(core: Arc<Core>, peer: Peer, mut incoming: S, mut outgoing: K)
where
    S: Stream<Item = Result<WorkerMsg, E>> + Unpin,
    K: Sink<ServerMsg> + Unpin,
    E: Display,
{
    let first = match tokio::time::timeout(HELLO_TIMEOUT, incoming.next()).await {
        Ok(Some(Ok(m))) => m,
        Ok(Some(Err(e))) => {
            tracing::warn!(?peer, "bad first message: {e}");
            let _ = outgoing
                .send(ServerMsg::Refused {
                    reason: format!("bad first message: {e}"),
                })
                .await;
            let _ = outgoing.close().await;
            return;
        }
        Ok(None) => return,
        Err(_) => {
            let _ = outgoing
                .send(ServerMsg::Refused {
                    reason: "no Hello received".into(),
                })
                .await;
            let _ = outgoing.close().await;
            return;
        }
    };
    let WorkerMsg::Hello {
        proto,
        info,
        running,
        last_seq: _,
    } = first
    else {
        let _ = outgoing
            .send(ServerMsg::Refused {
                reason: "the first message must be Hello".into(),
            })
            .await;
        let _ = outgoing.close().await;
        return;
    };
    let reg = match core.register(&peer, proto, info, running).await {
        Ok(Ok(reg)) => reg,
        Ok(Err(refusal)) => {
            tracing::warn!(?peer, "worker refused: {}", refusal.0);
            let _ = outgoing
                .send(ServerMsg::Refused { reason: refusal.0 })
                .await;
            let _ = outgoing.close().await;
            return;
        }
        Err(e) => {
            tracing::error!(?peer, "registration failed: {e:#}");
            let _ = outgoing
                .send(ServerMsg::Refused {
                    reason: "server error; retry later".into(),
                })
                .await;
            let _ = outgoing.close().await;
            return;
        }
    };
    let machine = reg.machine;
    let generation = reg.generation;
    let mut outbox = reg.outbox;
    tracing::info!(%machine, "worker registered");

    if outgoing.send(reg.welcome).await.is_ok() {
        loop {
            tokio::select! {
                pushed = outbox.recv() => match pushed {
                    Some(msg) => {
                        if outgoing.send(msg).await.is_err() {
                            break;
                        }
                    }
                    // Superseded by a newer connection, or dropped by the hub.
                    None => break,
                },
                got = incoming.next() => match got {
                    Some(Ok(msg)) => match core.handle(&machine, generation, msg).await {
                        Ok(Handled::Continue) => {}
                        Ok(Handled::Reply(reply)) => {
                            if outgoing.send(reply).await.is_err() {
                                break;
                            }
                        }
                        Ok(Handled::Close) => break,
                        Err(e) => {
                            // Not acknowledged: the worker resends after it reconnects.
                            tracing::error!(%machine, "handling a worker message failed: {e:#}");
                            break;
                        }
                    },
                    Some(Err(e)) => {
                        tracing::warn!(%machine, "transport error: {e}");
                        break;
                    }
                    None => break,
                },
            }
        }
    }
    let _ = outgoing.close().await;
    if let Err(e) = core.disconnected(&machine, generation).await {
        tracing::error!(%machine, "recording the disconnect failed: {e:#}");
    }
    tracing::info!(%machine, "worker connection closed");
}

/// The worker's end of an in-process connection.
pub struct InProcessWorker {
    /// Messages to the server. Dropping it closes the connection.
    pub tx: mpsc::UnboundedSender<WorkerMsg>,
    /// Messages from the server. `None` once the server closed.
    pub rx: mpsc::UnboundedReceiver<ServerMsg>,
    /// The server-side handler task; it ends when the connection ends.
    pub task: JoinHandle<()>,
}

impl InProcessWorker {
    pub fn send(&self, msg: WorkerMsg) -> bool {
        self.tx.send(msg).is_ok()
    }

    /// The next server message, or `None` when the server closed the
    /// connection or nothing came within `wait`.
    pub async fn recv_timeout(&mut self, wait: Duration) -> Option<ServerMsg> {
        tokio::time::timeout(wait, self.rx.recv())
            .await
            .ok()
            .flatten()
    }

    /// Closes the worker side and waits until the server has noticed.
    pub async fn close(self) {
        drop(self.tx);
        let _ = self.task.await;
    }
}

/// Attaches a worker to `core` over a pair of in-memory channels and spawns
/// the same handler the WebSocket listener uses. `peer` plays the part of the
/// verified client certificate.
pub fn attach_in_process(core: Arc<Core>, peer: Peer) -> InProcessWorker {
    let (worker_tx, server_rx) = mpsc::unbounded_channel::<WorkerMsg>();
    let (server_tx, worker_rx) = mpsc::unbounded_channel::<ServerMsg>();
    let incoming =
        UnboundedReceiverStream::new(server_rx).map(Ok::<WorkerMsg, std::convert::Infallible>);
    let outgoing = ChannelSink(server_tx);
    let task = tokio::spawn(serve_worker(core, peer, incoming, outgoing));
    InProcessWorker {
        tx: worker_tx,
        rx: worker_rx,
        task,
    }
}

/// A `Sink` over an unbounded sender.
struct ChannelSink(mpsc::UnboundedSender<ServerMsg>);

impl Sink<ServerMsg> for ChannelSink {
    type Error = mpsc::error::SendError<ServerMsg>;
    fn poll_ready(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn start_send(self: std::pin::Pin<&mut Self>, item: ServerMsg) -> Result<(), Self::Error> {
        self.0.send(item)
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn poll_close(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
}
