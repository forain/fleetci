//! The client API, `/api/v1` (design section 18): machines, events and
//! health here; jobs, queue, flakes and artifacts in [`crate::api_engine`].
//!
//! GET is open on the LAN. Every mutating call needs
//! `Authorization: Bearer <token>` and honours `Idempotency-Key`: the first
//! answer for a key is stored and replayed for every repeat.
//!
//! Routes of later phases (`/perf`, `/device`) do not exist yet and answer 404.

use crate::clock::resolve_since;
use crate::db::{EventFilter, StoredResponse};
use crate::hub::{Core, CoreError};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use fleet_proto::{ApiError, Event, MachineId, MachineView, Snapshot};
use futures_util::{stream, Stream, StreamExt};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::sync::Arc;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::BroadcastStream;

/// Default window of `GET /machines/{id}` and `GET /events`.
pub const DEFAULT_SINCE: &str = "1h";
/// Upper bound of rows per answer.
pub const MAX_ROWS: u32 = 5000;

/// `GET /machines/{id}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MachineDetail {
    pub machine: MachineView,
    /// Snapshots since `?since=` (default 1 h), oldest first.
    pub history: Vec<Snapshot>,
}

/// A non-2xx answer: a status and the `ApiError` body.
#[derive(Debug)]
pub struct ApiFail(pub StatusCode, pub ApiError);

impl ApiFail {
    pub fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self(
            status,
            ApiError {
                code: code.to_string(),
                message: message.into(),
            },
        )
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not-found", message)
    }
    pub fn usage(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "usage", message)
    }
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "unauthorized", message)
    }
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(StatusCode::CONFLICT, "conflict", message)
    }
    pub fn internal(err: impl std::fmt::Display) -> Self {
        tracing::error!("internal error: {err}");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal server error; see the server log",
        )
    }
}

impl IntoResponse for ApiFail {
    fn into_response(self) -> Response {
        let mut resp = (self.0, Json(self.1)).into_response();
        if self.0 == StatusCode::UNAUTHORIZED {
            resp.headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        resp
    }
}

impl From<CoreError> for ApiFail {
    fn from(e: CoreError) -> Self {
        match e {
            CoreError::UnknownMachine(m) => ApiFail::not_found(format!("no machine named {m:?}")),
            CoreError::Internal(e) => ApiFail::internal(format!("{e:#}")),
        }
    }
}

pub(crate) type ApiResult<T> = Result<T, ApiFail>;

/// `axum::extract::Query` whose rejection is an [`ApiFail`] (`usage`, 400)
/// instead of a plain-text answer.
pub struct Q<T>(pub T);

impl<S, T> axum::extract::FromRequestParts<S> for Q<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned + Send,
{
    type Rejection = ApiFail;
    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &S,
    ) -> Result<Self, ApiFail> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(v)) => Ok(Q(v)),
            Err(e) => Err(ApiFail::usage(format!(
                "bad query string: {}",
                e.body_text()
            ))),
        }
    }
}

/// The `/api/v1` router. Mount it with `Router::nest("/api/v1", ...)`.
pub fn router(core: Arc<Core>) -> Router {
    Router::new()
        .route("/machines", get(list_machines))
        .route("/machines/{id}", get(machine_detail))
        .route("/machines/{id}/{action}", post(machine_action))
        .route("/events", get(list_events))
        .route("/events/stream", get(stream_events))
        .route("/health", get(health))
        .merge(crate::api_engine::routes())
        .fallback(no_route)
        .method_not_allowed_fallback(no_method)
        .with_state(core)
}

async fn no_route(uri: Uri) -> ApiFail {
    ApiFail::not_found(format!("no such API route: {}", uri.path()))
}

async fn no_method(method: Method, uri: Uri) -> ApiFail {
    ApiFail::new(
        StatusCode::METHOD_NOT_ALLOWED,
        "usage",
        format!("{method} is not supported on {}", uri.path()),
    )
}

async fn list_machines(State(core): State<Arc<Core>>) -> Json<Vec<MachineView>> {
    Json(core.machines().await)
}

#[derive(Debug, Default, Deserialize)]
struct SinceQuery {
    since: Option<String>,
}

fn since_param(raw: Option<&str>, core: &Core) -> ApiResult<i64> {
    let raw = raw
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(DEFAULT_SINCE);
    resolve_since(raw, core.now()).ok_or_else(|| {
        ApiFail::usage(format!(
            "since={raw:?}: want a duration like 90s, 15m, 1h, 2d or a Unix timestamp"
        ))
    })
}

async fn machine_detail(
    State(core): State<Arc<Core>>,
    Path(id): Path<String>,
    Q(q): Q<SinceQuery>,
) -> ApiResult<Json<MachineDetail>> {
    let id = MachineId::new(id);
    let since = since_param(q.since.as_deref(), &core)?;
    let machine = core
        .machine(&id)
        .await
        .ok_or_else(|| ApiFail::not_found(format!("no machine named {:?}", id.as_str())))?;
    let history = core
        .history(&id, since, MAX_ROWS)
        .await
        .map_err(|e| ApiFail::internal(format!("{e:#}")))?;
    Ok(Json(MachineDetail { machine, history }))
}

/// Body of the machine actions. All fields are optional, and so is the body.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActionBody {
    #[serde(default)]
    reason: Option<String>,
}

/// Checks the bearer token and returns the audit actor.
pub fn authenticate(core: &Core, headers: &HeaderMap) -> ApiResult<String> {
    let value = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            ApiFail::unauthorized("this call changes state: send Authorization: Bearer <token>")
        })?;
    let token = value
        .strip_prefix("Bearer ")
        .or_else(|| value.strip_prefix("bearer "))
        .map(str::trim)
        .ok_or_else(|| ApiFail::unauthorized("the Authorization header must be: Bearer <token>"))?;
    core.config()
        .user_for_token(token)
        .map(str::to_string)
        .ok_or_else(|| ApiFail::unauthorized("unknown token"))
}

pub(crate) fn idempotency_key(headers: &HeaderMap) -> ApiResult<Option<String>> {
    let Some(v) = headers.get("idempotency-key") else {
        return Ok(None);
    };
    let key = v
        .to_str()
        .map_err(|_| ApiFail::usage("Idempotency-Key must be ASCII"))?
        .trim();
    if key.is_empty() || key.len() > 200 {
        return Err(ApiFail::usage(
            "Idempotency-Key must be 1 to 200 characters",
        ));
    }
    Ok(Some(key.to_string()))
}

pub(crate) fn json_response(status: u16, body: String, replayed: bool) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut resp = (status, body).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if replayed {
        resp.headers_mut()
            .insert("idempotency-replayed", HeaderValue::from_static("true"));
    }
    resp
}

async fn machine_action(
    State(core): State<Arc<Core>>,
    Path((id, action)): Path<(String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let (quarantine, on) = match action.as_str() {
        "drain" => (false, true),
        "undrain" => (false, false),
        "quarantine" => (true, true),
        "unquarantine" => (true, false),
        _ => {
            return Err(ApiFail::not_found(format!(
                "no such API route: {}",
                uri.path()
            )))
        }
    };
    let actor = authenticate(&core, &headers)?;
    let key = idempotency_key(&headers)?;
    let path = uri.path().to_string();
    if let Some(key) = &key {
        let stored = core
            .db()
            .idempotency_get(key)
            .await
            .map_err(|e| ApiFail::internal(format!("{e:#}")))?;
        if let Some(s) = stored {
            if s.method != method.as_str() || s.path != path || s.actor != actor {
                return Err(ApiFail::conflict(format!(
                    "Idempotency-Key {key:?} was already used for {} {}",
                    s.method, s.path
                )));
            }
            return Ok(json_response(s.status, s.body, true));
        }
    }
    let req: ActionBody = if body.iter().all(|b| b.is_ascii_whitespace()) {
        ActionBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| ApiFail::usage(format!("bad JSON body: {e}")))?
    };
    let reason = req.reason.unwrap_or_default();
    let id = MachineId::new(id);
    let outcome = if quarantine {
        core.set_quarantine(&id, on, &reason, &actor).await
    } else {
        core.set_drain(&id, on, &reason, &actor).await
    };
    let (status, text) = match outcome {
        Ok(view) => (
            200u16,
            serde_json::to_string(&view).map_err(ApiFail::internal)?,
        ),
        Err(e) => {
            let fail = ApiFail::from(e);
            if fail.0.is_server_error() {
                // Not stored: a retry with the same key should run again.
                return Err(fail);
            }
            (
                fail.0.as_u16(),
                serde_json::to_string(&fail.1).map_err(ApiFail::internal)?,
            )
        }
    };
    if let Some(key) = &key {
        let stored = StoredResponse {
            method: method.to_string(),
            path,
            actor,
            status,
            body: text.clone(),
        };
        core.db()
            .idempotency_put(key, core.now(), &stored)
            .await
            .map_err(|e| ApiFail::internal(format!("{e:#}")))?;
    }
    Ok(json_response(status, text, false))
}

#[derive(Debug, Default, Deserialize)]
struct EventsQuery {
    since: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    machine: Option<String>,
    /// Cursor: only events with a larger id.
    after: Option<u64>,
    limit: Option<u32>,
}

async fn list_events(
    State(core): State<Arc<Core>>,
    Q(q): Q<EventsQuery>,
) -> ApiResult<Json<Vec<Event>>> {
    // With a cursor the window is "everything after it" unless since is given too.
    let since = match (&q.since, q.after) {
        (None, Some(_)) => None,
        (s, _) => Some(since_param(s.as_deref(), &core)?),
    };
    let filter = EventFilter {
        since,
        after: q.after,
        kind: q.kind.filter(|k| !k.is_empty()),
        machine: q.machine.filter(|m| !m.is_empty()).map(MachineId::new),
        limit: q.limit.unwrap_or(1000).clamp(1, MAX_ROWS),
    };
    let events = core
        .events(&filter)
        .await
        .map_err(|e| ApiFail::internal(format!("{e:#}")))?;
    Ok(Json(events))
}

/// The live events of `core` as a stream: first everything after the cursor
/// `after` (if given), then new events as they are appended. `kind` is a
/// substring filter on the type. Shared with the web UI.
pub async fn event_feed(
    core: Arc<Core>,
    after: Option<u64>,
    kind: Option<String>,
) -> anyhow::Result<impl Stream<Item = Event> + Send + 'static> {
    // Subscribe before reading the backlog so nothing falls in between.
    let live = BroadcastStream::new(core.subscribe_events());
    let backlog = match after {
        Some(after) => {
            core.events(&EventFilter {
                after: Some(after),
                kind: kind.clone(),
                limit: MAX_ROWS,
                ..Default::default()
            })
            .await?
        }
        None => Vec::new(),
    };
    let mut last = backlog.last().map(|e| e.id).or(after).unwrap_or(0);
    let live = live.filter_map(move |item| {
        let keep = match item {
            Ok(ev) if ev.id > last && kind.as_deref().is_none_or(|k| ev.kind.contains(k)) => {
                last = ev.id;
                Some(ev)
            }
            Ok(_) => None,
            Err(BroadcastStreamRecvError::Lagged(n)) => {
                tracing::warn!(
                    "an event stream client lagged; {n} events skipped (they are in GET /events)"
                );
                None
            }
        };
        async move { keep }
    });
    Ok(stream::iter(backlog).chain(live))
}

#[derive(Debug, Default, Deserialize)]
struct StreamQuery {
    #[serde(rename = "type")]
    kind: Option<String>,
    after: Option<u64>,
}

/// `GET /events/stream`: SSE, one audit event per message, `id:` is the
/// event id. A reconnecting client resumes with `Last-Event-ID` or `?after=`.
async fn stream_events(
    State(core): State<Arc<Core>>,
    Q(q): Q<StreamQuery>,
    headers: HeaderMap,
) -> ApiResult<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>> {
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    let after = resume.or(q.after);
    let feed = event_feed(core, after, q.kind.filter(|k| !k.is_empty()))
        .await
        .map_err(|e| ApiFail::internal(format!("{e:#}")))?;
    let sse = feed.map(|ev| {
        let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
        Ok(SseEvent::default().id(ev.id.to_string()).data(data))
    });
    Ok(Sse::new(sse).keep_alive(KeepAlive::default()))
}

async fn health(State(core): State<Arc<Core>>) -> Response {
    let h = core.health().await;
    let status = if h.ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(h)).into_response()
}
