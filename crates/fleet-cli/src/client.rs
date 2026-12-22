//! The HTTP side: one small client and the mapping from API errors to exit
//! codes.

use crate::exit;
use crate::settings::Settings;
use fleet_proto::ApiError;
use serde::de::DeserializeOwned;
use std::time::Duration;

/// A failed command: what to print and how to exit.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct CliError {
    pub exit: i32,
    /// The API's stable code when the server answered, else a local one.
    pub code: String,
    pub message: String,
}

impl CliError {
    pub fn usage(message: impl Into<String>) -> Self {
        Self {
            exit: exit::USAGE,
            code: "usage".into(),
            message: message.into(),
        }
    }
    pub fn infra(message: impl Into<String>) -> Self {
        Self {
            exit: exit::INFRA,
            code: "infra-error".into(),
            message: message.into(),
        }
    }

    /// Maps a non-2xx answer. The API's `code` decides; the status is the
    /// fallback for answers without a parsable body (a proxy, a crash).
    pub fn from_api(status: u16, body: &str) -> Self {
        match serde_json::from_str::<ApiError>(body) {
            Ok(e) => {
                let exit = match e.code.as_str() {
                    "not-found" => exit::NOT_FOUND,
                    "refused-by-policy" => exit::REFUSED,
                    "usage" | "unauthorized" | "conflict" => exit::USAGE,
                    "internal" => exit::INFRA,
                    _ => exit_for_status(status),
                };
                Self {
                    exit,
                    code: e.code,
                    message: e.message,
                }
            }
            Err(_) => {
                let snippet: String = body.trim().chars().take(200).collect();
                let message = if snippet.is_empty() {
                    format!("the server answered HTTP {status}")
                } else {
                    format!("the server answered HTTP {status}: {snippet}")
                };
                Self {
                    exit: exit_for_status(status),
                    code: format!("http-{status}"),
                    message,
                }
            }
        }
    }
}

fn exit_for_status(status: u16) -> i32 {
    match status {
        404 => exit::NOT_FOUND,
        400..=499 => exit::USAGE,
        _ => exit::INFRA,
    }
}

/// Code of the error of a stream that ended before its last message.
pub const STREAM_BROKE: &str = "stream-broke";

pub struct Client {
    http: reqwest::Client,
    settings: Settings,
}

/// How long a command keeps trying while nothing answers at the server's
/// address: a restart takes seconds. `FLEET_RETRY_S=0` turns it off.
fn restart_wait() -> Duration {
    let s = std::env::var("FLEET_RETRY_S")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(30);
    Duration::from_secs(s)
}

/// The connection was refused, or it broke off because the server went away.
/// A timeout is not a restart: the server had its chance to answer.
fn server_went_away(e: &reqwest::Error) -> bool {
    !e.is_timeout() && (e.is_connect() || e.is_request() || e.is_body())
}

impl Client {
    /// Sends `req`, and again while the server is restarting. Safe for every
    /// request: a change carries an `Idempotency-Key`, which the server keeps
    /// in its database, so a change that had been made is not made twice.
    async fn send(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::Response, reqwest::Error> {
        // Counted from the first failure: a long poll may have waited for
        // minutes before the server went away.
        let mut gone: Option<std::time::Instant> = None;
        loop {
            let Some(again) = req.try_clone() else {
                return req.send().await;
            };
            match again.send().await {
                Err(e)
                    if server_went_away(&e)
                        && gone.is_none_or(|g| g.elapsed() < restart_wait())
                        && !restart_wait().is_zero() =>
                {
                    if gone.is_none() {
                        eprintln!("fleet: the server is not answering; trying again");
                        gone = Some(std::time::Instant::now());
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                r => return r,
            }
        }
    }

    pub fn new(settings: Settings) -> Result<Self, CliError> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .user_agent(concat!("fleet-cli/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| CliError::infra(format!("cannot set up the HTTP client: {e}")))?;
        Ok(Self { http, settings })
    }

    fn url(&self, path: &str) -> String {
        format!("{}/api/v1{path}", self.settings.url)
    }

    async fn finish<T: DeserializeOwned>(
        &self,
        sent: Result<reqwest::Response, reqwest::Error>,
    ) -> Result<T, CliError> {
        let resp = sent.map_err(|e| {
            let what = if e.is_timeout() {
                "timed out"
            } else {
                "is unreachable"
            };
            CliError::infra(format!(
                "the server at {} {what}: {}",
                self.settings.url,
                root_cause(&e)
            ))
        })?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| CliError::infra(format!("reading the answer failed: {e}")))?;
        if !status.is_success() {
            return Err(CliError::from_api(status.as_u16(), &body));
        }
        serde_json::from_str(&body)
            .map_err(|e| CliError::infra(format!("unexpected answer from the server: {e}")))
    }

    /// GET `/api/v1<path>` with query pairs.
    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<T, CliError> {
        self.finish(self.send(self.http.get(self.url(path)).query(query)).await)
            .await
    }

    /// POST `/api/v1<path>` with a JSON body, the bearer token and a fresh
    /// `Idempotency-Key`.
    pub async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<T, CliError> {
        let token = self.settings.token.as_deref().ok_or_else(|| {
            CliError::usage("this command changes state and needs a token: set FLEET_TOKEN or `token` in cli.toml")
        })?;
        let req = self
            .http
            .post(self.url(path))
            .bearer_auth(token)
            .header("Idempotency-Key", idempotency_key())
            .json(body);
        let sent = self.send(req).await;
        self.finish(sent).await
    }
}

impl Client {
    fn token(&self) -> Result<&str, CliError> {
        self.settings.token.as_deref().ok_or_else(|| {
            CliError::usage("this command changes state and needs a token: set FLEET_TOKEN or `token` in cli.toml")
        })
    }

    fn unreachable(&self, e: &reqwest::Error) -> CliError {
        let what = if e.is_timeout() {
            "timed out"
        } else {
            "is unreachable"
        };
        CliError::infra(format!(
            "the server at {} {what}: {}",
            self.settings.url,
            root_cause(e)
        ))
    }

    /// DELETE `/api/v1<path>` with the bearer token.
    pub async fn delete<T: DeserializeOwned>(&self, path: &str) -> Result<T, CliError> {
        let req = self
            .http
            .delete(self.url(path))
            .bearer_auth(self.token()?)
            .header("Idempotency-Key", idempotency_key());
        let sent = self.send(req).await;
        self.finish(sent).await
    }

    /// GET with a longer timeout than the default (long polls).
    pub async fn get_slow<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, String)],
        timeout: Duration,
    ) -> Result<T, CliError> {
        self.finish(
            self.send(self.http.get(self.url(path)).query(query).timeout(timeout))
                .await,
        )
        .await
    }

    /// GET a file.
    pub async fn get_bytes(&self, path: &str) -> Result<Vec<u8>, CliError> {
        let req = self.http.get(self.url(path));
        let resp = self
            .send(req.timeout(Duration::from_secs(120)))
            .await
            .map_err(|e| self.unreachable(&e))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| CliError::infra(format!("reading the answer failed: {e}")))?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&body);
            return Err(CliError::from_api(status.as_u16(), &text));
        }
        Ok(body.to_vec())
    }

    /// GET a plain-text body.
    pub async fn get_text(&self, path: &str, query: &[(&str, String)]) -> Result<String, CliError> {
        let resp = self
            .send(self.http.get(self.url(path)).query(query))
            .await
            .map_err(|e| self.unreachable(&e))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .map_err(|e| CliError::infra(format!("reading the answer failed: {e}")))?;
        if !status.is_success() {
            return Err(CliError::from_api(status.as_u16(), &body));
        }
        Ok(body)
    }

    /// GET a server-sent event stream; `on_data` gets the `data:` payload
    /// of every message and returns `false` to stop.
    pub async fn get_events(
        &self,
        path: &str,
        query: &[(&str, String)],
        on_data: &mut dyn FnMut(&str) -> Result<bool, CliError>,
    ) -> Result<(), CliError> {
        let req = self
            .http
            .get(self.url(path))
            .query(query)
            // A followed log has no deadline of its own.
            .timeout(Duration::from_secs(7 * 24 * 3600));
        let mut resp = self.send(req).await.map_err(|e| self.unreachable(&e))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CliError::from_api(status.as_u16(), &body));
        }
        let mut buf: Vec<u8> = Vec::new();
        loop {
            let chunk = resp.chunk().await.map_err(|e| CliError {
                exit: exit::INFRA,
                code: STREAM_BROKE.to_string(),
                message: format!("the stream broke off: {}", root_cause(&e)),
            })?;
            let Some(chunk) = chunk else {
                return Ok(());
            };
            buf.extend_from_slice(&chunk);
            // Messages end with an empty line.
            while let Some(end) = find(&buf, b"\n\n") {
                let msg: Vec<u8> = buf.drain(..end + 2).collect();
                let text = String::from_utf8_lossy(&msg);
                let data: Vec<&str> = text
                    .lines()
                    .filter_map(|l| l.strip_prefix("data:"))
                    .map(|d| d.strip_prefix(' ').unwrap_or(d))
                    .collect();
                if data.is_empty() {
                    continue; // a comment (keep-alive)
                }
                if !on_data(&data.join("\n"))? {
                    return Ok(());
                }
            }
        }
    }
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

fn root_cause(e: &dyn std::error::Error) -> String {
    let mut cur = e;
    while let Some(next) = cur.source() {
        cur = next;
    }
    cur.to_string()
}

/// Unique per invocation: a retry inside one command would reuse it, a new
/// command never does.
fn idempotency_key() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "cli-{}-{nanos:x}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_follow_the_api_code() {
        let body = |code: &str| format!(r#"{{"code":"{code}","message":"m"}}"#);
        for (status, code, want) in [
            (404, "not-found", exit::NOT_FOUND),
            (403, "refused-by-policy", exit::REFUSED),
            (400, "usage", exit::USAGE),
            (401, "unauthorized", exit::USAGE),
            (409, "conflict", exit::USAGE),
            (500, "internal", exit::INFRA),
            (503, "something-new", exit::INFRA),
            (404, "something-new", exit::NOT_FOUND),
            (422, "something-new", exit::USAGE),
        ] {
            let e = CliError::from_api(status, &body(code));
            assert_eq!(e.exit, want, "{status} {code}");
            assert_eq!(e.code, code);
            assert_eq!(e.message, "m");
        }
    }

    #[test]
    fn answers_without_an_api_body_fall_back_to_the_status() {
        assert_eq!(
            CliError::from_api(502, "<html>Bad Gateway</html>").exit,
            exit::INFRA
        );
        assert_eq!(CliError::from_api(404, "").exit, exit::NOT_FOUND);
        assert_eq!(CliError::from_api(400, "nope").exit, exit::USAGE);
        assert_eq!(
            CliError::from_api(404, "").message,
            "the server answered HTTP 404"
        );
        assert_eq!(CliError::usage("x").exit, 2);
        assert_eq!(CliError::infra("x").exit, 3);
        assert_eq!((exit::OK, exit::FAIL, exit::REFUSED), (0, 1, 5));
    }

    #[test]
    fn idempotency_keys_differ() {
        assert_ne!(idempotency_key(), idempotency_key());
    }
}
