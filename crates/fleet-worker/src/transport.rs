//! The worker's connection to the server (design 10.2).
//!
//! The core loop only sees a [`Connection`]: a pair of channels carrying
//! [`WorkerMsg`] out and [`ServerMsg`] in. A [`Connector`] makes one. Two
//! are provided: [`WsConnector`] (WebSocket, mTLS) for the daemon and
//! [`MemoryConnector`] for tests that run a worker in-process.

use fleet_proto::{ServerMsg, WorkerMsg};
use std::future::Future;
use std::path::PathBuf;
use tokio::sync::mpsc;

/// Messages queued towards the transport before the core waits.
pub const CHANNEL_DEPTH: usize = 64;

/// One established connection. Dropping it closes the connection; a closed
/// `rx` means the other side went away.
pub struct Connection {
    pub tx: mpsc::Sender<WorkerMsg>,
    pub rx: mpsc::Receiver<ServerMsg>,
}

/// Dials the server. Called again after every disconnect, with backoff.
pub trait Connector: Send + 'static {
    fn connect(&mut self) -> impl Future<Output = anyhow::Result<Connection>> + Send;
}

/// The server's end of an in-memory connection.
pub struct MemoryPeer {
    /// What the worker sent.
    pub rx: mpsc::Receiver<WorkerMsg>,
    /// What the server sends. Dropping the peer disconnects the worker.
    pub tx: mpsc::Sender<ServerMsg>,
}

/// The worker side of the in-memory transport.
pub struct MemoryConnector {
    listener: mpsc::Sender<MemoryPeer>,
}

/// The server side of the in-memory transport: every connection attempt of
/// the worker shows up here.
pub struct MemoryListener {
    incoming: mpsc::Receiver<MemoryPeer>,
}

/// An in-memory transport: give the connector to [`crate::Worker::run`] and
/// play the server on the listener.
pub fn memory_transport() -> (MemoryConnector, MemoryListener) {
    let (tx, rx) = mpsc::channel(16);
    (
        MemoryConnector { listener: tx },
        MemoryListener { incoming: rx },
    )
}

impl MemoryListener {
    /// The next connection of the worker. `None` when the worker is gone.
    pub async fn accept(&mut self) -> Option<MemoryPeer> {
        self.incoming.recv().await
    }
}

impl Connector for MemoryConnector {
    async fn connect(&mut self) -> anyhow::Result<Connection> {
        let (wtx, wrx) = mpsc::channel(CHANNEL_DEPTH);
        let (stx, srx) = mpsc::channel(CHANNEL_DEPTH);
        self.listener
            .send(MemoryPeer { rx: wrx, tx: stx })
            .await
            .map_err(|_| anyhow::anyhow!("in-memory server is gone"))?;
        Ok(Connection { tx: wtx, rx: srx })
    }
}

/// Client certificate and CA for mTLS (design 15).
#[derive(Clone, Debug)]
pub struct TlsFiles {
    /// The private CA that signed the server certificate.
    pub ca: PathBuf,
    /// The worker's certificate; its CN is the machine name.
    pub cert: PathBuf,
    pub key: PathBuf,
}

/// WebSocket transport: `wss://` with mTLS, or plain `ws://` to a loopback
/// address in insecure (development) mode.
#[derive(Clone, Debug)]
pub struct WsConnector {
    url: String,
    host: String,
    port: u16,
    tls: Option<TlsFiles>,
}

/// True for `localhost` and literal loopback addresses.
pub fn is_loopback_host(host: &str) -> bool {
    let h = host.trim_start_matches('[').trim_end_matches(']');
    h.eq_ignore_ascii_case("localhost")
        || h.parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false)
}

impl WsConnector {
    /// Validates the URL against the mode:
    /// * `wss://` needs the TLS files;
    /// * `ws://` is only accepted with `insecure` and only for loopback.
    pub fn new(url: &str, tls: Option<TlsFiles>, insecure: bool) -> anyhow::Result<Self> {
        use tokio_tungstenite::tungstenite::http::Uri;
        let uri: Uri = url
            .parse()
            .map_err(|e| anyhow::anyhow!("bad server_url: {e}"))?;
        let host = uri
            .host()
            .ok_or_else(|| anyhow::anyhow!("server_url has no host"))?
            .to_string();
        match uri.scheme_str() {
            Some("wss") => {
                let tls = tls.ok_or_else(|| {
                    anyhow::anyhow!("wss:// needs ca, cert and key in the config")
                })?;
                if !cfg!(feature = "tls") {
                    anyhow::bail!("this build has no TLS support");
                }
                Ok(Self {
                    url: url.to_string(),
                    host,
                    port: uri.port_u16().unwrap_or(7443),
                    tls: Some(tls),
                })
            }
            Some("ws") => {
                if !insecure {
                    anyhow::bail!("plain ws:// needs --insecure (development only)");
                }
                if !is_loopback_host(&host) {
                    anyhow::bail!("--insecure is only allowed for a loopback address");
                }
                Ok(Self {
                    url: url.to_string(),
                    host,
                    port: uri.port_u16().unwrap_or(80),
                    tls: None,
                })
            }
            other => {
                anyhow::bail!("server_url must be wss:// (or ws:// with --insecure), got {other:?}")
            }
        }
    }

    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }
}

#[cfg(feature = "tls")]
pub(crate) mod tls {
    use super::TlsFiles;
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use std::sync::Arc;

    pub type Stream = tokio_rustls::client::TlsStream<tokio::net::TcpStream>;

    pub fn client_config(files: &TlsFiles) -> anyhow::Result<Arc<rustls::ClientConfig>> {
        let mut roots = rustls::RootCertStore::empty();
        for cert in
            CertificateDer::pem_file_iter(&files.ca).map_err(|e| anyhow::anyhow!("ca file: {e}"))?
        {
            roots.add(cert.map_err(|e| anyhow::anyhow!("ca file: {e}"))?)?;
        }
        if roots.is_empty() {
            anyhow::bail!("ca file holds no certificate");
        }
        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&files.cert)
            .map_err(|e| anyhow::anyhow!("cert file: {e}"))?
            .collect::<Result<_, _>>()
            .map_err(|e| anyhow::anyhow!("cert file: {e}"))?;
        let key = PrivateKeyDer::from_pem_file(&files.key)
            .map_err(|e| anyhow::anyhow!("key file: {e}"))?;
        // ring keeps the build free of a C toolchain requirement beyond cc.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        // Only the private CA is trusted: no system roots.
        let cfg = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)?;
        Ok(Arc::new(cfg))
    }

    pub async fn connect(
        files: &TlsFiles,
        host: &str,
        tcp: tokio::net::TcpStream,
    ) -> anyhow::Result<Stream> {
        let cfg = client_config(files)?;
        let name = ServerName::try_from(host.to_string())?;
        Ok(tokio_rustls::TlsConnector::from(cfg)
            .connect(name, tcp)
            .await?)
    }
}

/// Moves messages between a WebSocket and the two channels until either
/// side ends.
fn pump<S>(ws: tokio_tungstenite::WebSocketStream<S>) -> Connection
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let (mut sink, mut stream) = ws.split();
    let (wtx, mut wrx) = mpsc::channel::<WorkerMsg>(CHANNEL_DEPTH);
    let (stx, srx) = mpsc::channel::<ServerMsg>(CHANNEL_DEPTH);
    let reader = tokio::spawn(async move {
        while let Some(Ok(frame)) = stream.next().await {
            match frame {
                Message::Text(text) => match serde_json::from_str::<ServerMsg>(text.as_str()) {
                    Ok(msg) => {
                        if stx.send(msg).await.is_err() {
                            break;
                        }
                    }
                    // A newer server may know messages this worker does not.
                    Err(e) => tracing::warn!("ignoring a server frame that does not parse: {e}"),
                },
                Message::Close(_) => break,
                _ => {}
            }
        }
        // Dropping `stx` tells the core that the connection is gone.
    });
    tokio::spawn(async move {
        while let Some(msg) = wrx.recv().await {
            let text = match serde_json::to_string(&msg) {
                Ok(t) => t,
                Err(_) => continue,
            };
            if sink.send(Message::Text(text.into())).await.is_err() {
                break;
            }
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), sink.close()).await;
        reader.abort();
    });
    Connection { tx: wtx, rx: srx }
}

impl Connector for WsConnector {
    async fn connect(&mut self) -> anyhow::Result<Connection> {
        let dial = async {
            let tcp = tokio::net::TcpStream::connect((
                self.host.trim_matches(&['[', ']'][..]),
                self.port,
            ))
            .await?;
            tcp.set_nodelay(true)?;
            match &self.tls {
                None => {
                    let (ws, _) = tokio_tungstenite::client_async(self.url.as_str(), tcp).await?;
                    Ok::<_, anyhow::Error>(pump(ws))
                }
                #[cfg(feature = "tls")]
                Some(files) => {
                    let stream = tls::connect(files, &self.host, tcp).await?;
                    let (ws, _) =
                        tokio_tungstenite::client_async(self.url.as_str(), stream).await?;
                    Ok(pump(ws))
                }
                #[cfg(not(feature = "tls"))]
                Some(_) => anyhow::bail!("this build has no TLS support"),
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), dial)
            .await
            .map_err(|_| anyhow::anyhow!("connect timed out"))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tls() -> Option<TlsFiles> {
        Some(TlsFiles {
            ca: "ca.pem".into(),
            cert: "cert.pem".into(),
            key: "key.pem".into(),
        })
    }

    #[test]
    fn insecure_mode_is_loopback_only() {
        assert!(WsConnector::new("ws://127.0.0.1:7443/worker/v1/connect", None, true).is_ok());
        assert!(WsConnector::new("ws://localhost:7443/worker/v1/connect", None, true).is_ok());
        assert!(WsConnector::new("ws://[::1]:7443/worker/v1/connect", None, true).is_ok());
        // Not loopback: refused even with --insecure.
        assert!(
            WsConnector::new("ws://server.example:7443/worker/v1/connect", None, true).is_err()
        );
        assert!(WsConnector::new("ws://192.0.2.10:7443/worker/v1/connect", None, true).is_err());
        assert!(WsConnector::new("ws://0.0.0.0:7443/x", None, true).is_err());
        // Plain ws without the flag: refused even for loopback.
        assert!(WsConnector::new("ws://127.0.0.1:7443/worker/v1/connect", None, false).is_err());
        assert!(WsConnector::new("ws://127.0.0.1:7443/worker/v1/connect", tls(), false).is_err());
    }

    #[test]
    fn wss_needs_tls_files_and_other_schemes_are_refused() {
        assert!(
            WsConnector::new("wss://server.example:7443/worker/v1/connect", None, false).is_err()
        );
        assert!(
            WsConnector::new("wss://server.example:7443/worker/v1/connect", None, true).is_err()
        );
        assert!(WsConnector::new("https://server.example/x", tls(), false).is_err());
        assert!(WsConnector::new("not a url", tls(), true).is_err());
        #[cfg(feature = "tls")]
        {
            let c =
                WsConnector::new("wss://server.example/worker/v1/connect", tls(), false).unwrap();
            assert!(c.is_tls());
            assert_eq!(c.port, 7443);
        }
    }

    #[test]
    fn loopback_hosts() {
        for h in [
            "localhost",
            "127.0.0.1",
            "127.8.9.1",
            "::1",
            "[::1]",
            "LOCALHOST",
        ] {
            assert!(is_loopback_host(h), "{h}");
        }
        for h in [
            "example.org",
            "128.0.0.1",
            "localhost.example.org",
            "::2",
            "",
        ] {
            assert!(!is_loopback_host(h), "{h}");
        }
    }

    #[tokio::test]
    async fn memory_transport_carries_messages_both_ways() {
        let (mut conn, mut listener) = memory_transport();
        let mut c = conn.connect().await.unwrap();
        let mut peer = listener.accept().await.unwrap();
        c.tx.send(WorkerMsg::Bye { reason: "x".into() })
            .await
            .unwrap();
        assert_eq!(
            peer.rx.recv().await.unwrap(),
            WorkerMsg::Bye { reason: "x".into() }
        );
        peer.tx.send(ServerMsg::Ack { seq: 3 }).await.unwrap();
        assert_eq!(c.rx.recv().await.unwrap(), ServerMsg::Ack { seq: 3 });
        drop(peer);
        assert!(c.rx.recv().await.is_none(), "dropping the peer disconnects");
        drop(listener);
        assert!(conn.connect().await.is_err());
    }

    #[tokio::test]
    async fn websocket_round_trip_over_loopback() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let first = ws.next().await.unwrap().unwrap();
            let got: WorkerMsg = serde_json::from_str(first.to_text().unwrap()).unwrap();
            ws.send(Message::Text("{\"type\":\"from-the-future\"}".into()))
                .await
                .unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&ServerMsg::Ack { seq: 9 })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            // The worker hangs up: the stream ends.
            while let Some(Ok(m)) = ws.next().await {
                if m.is_close() {
                    break;
                }
            }
            got
        });
        let mut c = WsConnector::new(
            &format!("ws://127.0.0.1:{port}/worker/v1/connect"),
            None,
            true,
        )
        .unwrap();
        let mut conn = c.connect().await.unwrap();
        conn.tx
            .send(WorkerMsg::Bye {
                reason: "test".into(),
            })
            .await
            .unwrap();
        // The unknown frame is skipped, the Ack arrives.
        assert_eq!(conn.rx.recv().await.unwrap(), ServerMsg::Ack { seq: 9 });
        drop(conn);
        let got = tokio::time::timeout(std::time::Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            got,
            WorkerMsg::Bye {
                reason: "test".into()
            }
        );
    }
}
