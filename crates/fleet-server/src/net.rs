//! The worker listener: `wss://<server>:7443/worker/v1/connect`, and on the
//! same port the artifact store's HTTP endpoints ([`crate::artifacts`]).
//!
//! TLS with REQUIRED client certificates signed by the private CA. The CN of
//! the verified certificate is the machine name; `crate::hub` checks it
//! against the `Hello`. With `--insecure-workers` the listener speaks plain
//! WebSocket, and only on a loopback address.

use crate::api::ApiFail;
use crate::config::TlsConfig;
use crate::hub::{Core, Peer};
use crate::transport::serve_worker;
use anyhow::{anyhow, bail, Context, Result};
use axum::http::header::{CONNECTION, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, UPGRADE};
use axum::http::HeaderValue;
use axum::response::IntoResponse;
use fleet_proto::{ServerMsg, WorkerMsg};
use futures_util::{SinkExt, StreamExt};
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::RootCertStore;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tower::ServiceExt;

/// The only path of the worker endpoint.
pub const WORKER_PATH: &str = "/worker/v1/connect";

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// How the worker listener authenticates its peers.
#[derive(Clone)]
pub enum WorkerSecurity {
    /// Mutual TLS: the normal mode.
    Mtls(Arc<rustls::ServerConfig>),
    /// Plain WebSocket for development and tests. Loopback only.
    InsecureLoopback,
}

/// The crypto provider is named explicitly so the listener does not depend
/// on which rustls features another crate of the workspace switches on.
/// (rustls marks `ring` deprecated for lacking post-quantum key exchange;
/// the alternative provider needs a C toolchain, and this is a LAN service.)
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub fn read_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let pem = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    let certs: Vec<_> = rustls_pemfile::certs(&mut pem.as_slice())
        .collect::<std::io::Result<_>>()
        .with_context(|| format!("parsing {}", path.display()))?;
    if certs.is_empty() {
        bail!("{} holds no certificate", path.display());
    }
    Ok(certs)
}

pub fn read_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let pem = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    rustls_pemfile::private_key(&mut pem.as_slice())
        .with_context(|| format!("parsing {}", path.display()))?
        .ok_or_else(|| anyhow!("{} holds no private key", path.display()))
}

/// Builds the rustls server config: our certificate, and client certificates
/// REQUIRED and verified against the private CA only.
pub fn mtls_server_config(tls: &TlsConfig) -> Result<Arc<rustls::ServerConfig>> {
    let mut roots = RootCertStore::empty();
    for c in read_certs(&tls.ca_cert)? {
        roots.add(c).context("adding the CA certificate")?;
    }
    let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider())
        .build()
        .context("building the client certificate verifier")?;
    let cfg = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(read_certs(&tls.server_cert)?, read_key(&tls.server_key)?)
        .context("loading the server certificate")?;
    Ok(Arc::new(cfg))
}

/// The CN of a DER certificate's subject.
pub fn common_name(der: &[u8]) -> Option<String> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).ok()?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()?
        .as_str()
        .ok()?
        .to_string();
    Some(cn)
}

/// Binds the worker listener and serves it until the returned task is
/// aborted. Returns the bound address (useful with port 0).
pub async fn serve_workers(
    core: Arc<Core>,
    bind: SocketAddr,
    security: WorkerSecurity,
) -> Result<(SocketAddr, JoinHandle<()>)> {
    if matches!(security, WorkerSecurity::InsecureLoopback) && !bind.ip().is_loopback() {
        bail!("refusing to serve workers without TLS on {bind}: --insecure-workers is for loopback only");
    }
    let listener = TcpListener::bind(bind)
        .await
        .with_context(|| format!("binding the worker listener on {bind}"))?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        loop {
            let (tcp, remote) = match listener.accept().await {
                Ok(x) => x,
                Err(e) => {
                    tracing::warn!("worker accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
            };
            let _ = tcp.set_nodelay(true);
            let core = core.clone();
            let security = security.clone();
            tokio::spawn(async move {
                match security {
                    WorkerSecurity::InsecureLoopback => {
                        if !remote.ip().is_loopback() {
                            return;
                        }
                        connection(core, Peer::Insecure, tcp).await;
                    }
                    WorkerSecurity::Mtls(cfg) => {
                        let accepted = tokio::time::timeout(
                            HANDSHAKE_TIMEOUT,
                            TlsAcceptor::from(cfg).accept(tcp),
                        )
                        .await;
                        let tls = match accepted {
                            Ok(Ok(t)) => t,
                            Ok(Err(e)) => {
                                tracing::warn!(%remote, "TLS handshake refused: {e}");
                                return;
                            }
                            Err(_) => return,
                        };
                        let cn = tls
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|c| c.first())
                            .and_then(|c| common_name(c));
                        let Some(cn) = cn else {
                            tracing::warn!(%remote, "client certificate without a CN");
                            return;
                        };
                        connection(core, Peer::Cert { cn }, tls).await;
                    }
                }
            });
        }
    });
    Ok((addr, task))
}

/// Serves one worker connection: HTTP/1.1 where `/worker/v1/connect`
/// upgrades to the WebSocket and everything else goes to the artifact
/// routes, with the connection's [`Peer`] attached to each request.
async fn connection<IO>(core: Arc<Core>, peer: Peer, io: IO)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let router = crate::artifacts::worker_router(core.clone());
    let who = peer.clone();
    let service =
        hyper::service::service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
            let core = core.clone();
            let peer = who.clone();
            let router = router.clone();
            async move {
                if req.uri().path() != WORKER_PATH {
                    req.extensions_mut().insert(peer);
                    let resp = match router.oneshot(req).await {
                        Ok(r) => r,
                        Err(never) => match never {},
                    };
                    return Ok::<_, std::convert::Infallible>(resp);
                }
                let wants_ws = req
                    .headers()
                    .get(UPGRADE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
                let key = req.headers().get(SEC_WEBSOCKET_KEY).cloned();
                let (Some(key), true) = (key, wants_ws) else {
                    return Ok(
                        ApiFail::usage("this endpoint speaks WebSocket only").into_response()
                    );
                };
                let accept = derive_accept_key(key.as_bytes());
                tokio::spawn(async move {
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, hyper::upgrade::on(&mut req))
                        .await
                    {
                        Ok(Ok(upgraded)) => {
                            let ws = WebSocketStream::from_raw_socket(
                                TokioIo::new(upgraded),
                                Role::Server,
                                None,
                            )
                            .await;
                            websocket(core, peer, ws).await;
                        }
                        Ok(Err(e)) => tracing::warn!(?peer, "WebSocket upgrade failed: {e}"),
                        Err(_) => {}
                    }
                });
                let mut resp = axum::response::Response::new(axum::body::Body::empty());
                *resp.status_mut() = axum::http::StatusCode::SWITCHING_PROTOCOLS;
                let h = resp.headers_mut();
                h.insert(CONNECTION, HeaderValue::from_static("Upgrade"));
                h.insert(UPGRADE, HeaderValue::from_static("websocket"));
                if let Ok(v) = HeaderValue::from_str(&accept) {
                    h.insert(SEC_WEBSOCKET_ACCEPT, v);
                }
                Ok(resp)
            }
        });
    let conn = hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(io), service)
        .with_upgrades();
    if let Err(e) = conn.await {
        tracing::debug!(?peer, "worker connection ended: {e}");
    }
}

async fn websocket<IO>(core: Arc<Core>, peer: Peer, ws: WebSocketStream<IO>)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sink, stream) = ws.split();
    // One JSON text frame per message. Control frames are not messages.
    let incoming = Box::pin(stream.filter_map(|frame| async move {
        match frame {
            Ok(Message::Text(t)) => {
                Some(serde_json::from_str::<WorkerMsg>(t.as_str()).map_err(|e| e.to_string()))
            }
            Ok(Message::Close(_)) => Some(Err("closed by the worker".to_string())),
            Ok(Message::Binary(_)) => {
                Some(Err("binary frames are not part of the protocol".to_string()))
            }
            Ok(_) => None,
            Err(e) => Some(Err(e.to_string())),
        }
    }));
    let outgoing = Box::pin(sink.with(|msg: ServerMsg| async move {
        // Serialising a ServerMsg cannot fail: it holds only strings, numbers and maps with string keys.
        let text = serde_json::to_string(&msg).unwrap_or_default();
        Ok::<Message, tokio_tungstenite::tungstenite::Error>(Message::Text(text.into()))
    }));
    serve_worker(core, peer, incoming, outgoing).await;
}
