//! The web UI routes: pages rendered by `fleet-web`, plus the two SSE
//! streams their inline scripts listen to. Read-only in P0.

use crate::api::{event_feed, ApiFail, Q};
use crate::clock::resolve_since;
use crate::db::EventFilter;
use crate::hub::Core;
use axum::extract::State;
use axum::http::header::{CACHE_CONTROL, CONTENT_SECURITY_POLICY, X_CONTENT_TYPE_OPTIONS};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use fleet_proto::MachineId;
use fleet_web::{EventsInput, FleetInput, MachineInput};
use futures_util::{stream, Stream, StreamExt};
use serde::Deserialize;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

/// The fragment stream sends at most one update per this interval.
const FLEET_STREAM_MIN_INTERVAL: Duration = Duration::from_millis(1000);

pub fn router(core: Arc<Core>) -> Router {
    Router::new()
        .route("/", get(fleet_page))
        .route("/events", get(events_page))
        .route(fleet_web::FLEET_STREAM_PATH, get(fleet_stream))
        .route(fleet_web::EVENTS_STREAM_PATH, get(events_stream))
        .with_state(core)
}

fn page(html: Result<String, fleet_web::Error>) -> Response {
    match html {
        Ok(html) => {
            let mut resp = Html(html).into_response();
            let h = resp.headers_mut();
            h.insert(
                CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(fleet_web::CONTENT_SECURITY_POLICY),
            );
            h.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
            h.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            resp
        }
        Err(e) => {
            tracing::error!("rendering a page failed: {e}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "rendering failed; see the server log",
            )
                .into_response()
        }
    }
}

async fn fleet_input(core: &Core) -> FleetInput {
    let machines = core
        .machines()
        .await
        .into_iter()
        .map(|view| {
            let config_arch = core
                .config_arch(&view.id)
                .unwrap_or(fleet_proto::Arch::X86_64);
            MachineInput { view, config_arch }
        })
        .collect();
    FleetInput {
        machines,
        alerts: core.alerts().await,
        now: core.now(),
    }
}

async fn fleet_page(State(core): State<Arc<Core>>) -> Response {
    page(fleet_web::fleet_page(&fleet_input(&core).await))
}

async fn fleet_stream(
    State(core): State<Arc<Core>>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let changes = core.changes();
    let updates = stream::unfold(
        (core, changes, true),
        |(core, mut changes, first)| async move {
            if !first {
                if changes.changed().await.is_err() {
                    return None;
                }
                // Heartbeats of several machines arrive close together: send one update for all.
                tokio::time::sleep(FLEET_STREAM_MIN_INTERVAL).await;
                changes.borrow_and_update();
            }
            let html = fleet_web::fleet_fragment(&fleet_input(&core).await).unwrap_or_else(|e| {
                tracing::error!("rendering the fleet fragment failed: {e}");
                String::new()
            });
            Some((Ok(SseEvent::default().data(html)), (core, changes, false)))
        },
    );
    Sse::new(updates).keep_alive(KeepAlive::default())
}

#[derive(Debug, Default, Deserialize)]
struct EventsQuery {
    #[serde(rename = "type")]
    kind: Option<String>,
    machine: Option<String>,
    since: Option<String>,
    after: Option<u64>,
}

async fn events_page(State(core): State<Arc<Core>>, Q(q): Q<EventsQuery>) -> Response {
    let since_raw = q
        .since
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "1h".to_string());
    let Some(since) = resolve_since(&since_raw, core.now()) else {
        return ApiFail::usage(format!(
            "since={since_raw:?}: want a duration like 1h or 7d"
        ))
        .into_response();
    };
    let kind = q.kind.unwrap_or_default().trim().to_string();
    let machine = q.machine.unwrap_or_default().trim().to_string();
    let filter = EventFilter {
        since: Some(since),
        after: None,
        kind: (!kind.is_empty()).then(|| kind.clone()),
        machine: (!machine.is_empty()).then(|| MachineId::new(machine.clone())),
        limit: 500,
    };
    let mut events = match core.events(&filter).await {
        Ok(e) => e,
        Err(e) => return ApiFail::internal(format!("{e:#}")).into_response(),
    };
    events.reverse();
    page(fleet_web::events_page(&EventsInput {
        events,
        kind,
        machine,
        since: since_raw,
        now: core.now(),
    }))
}

/// One rendered table row per new event. Resumes from `Last-Event-ID` so a
/// reconnecting page gets no row twice.
async fn events_stream(
    State(core): State<Arc<Core>>,
    Q(q): Q<EventsQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, ApiFail> {
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    let after = resume.or(q.after);
    let machine = q.machine.filter(|m| !m.trim().is_empty());
    let feed = event_feed(core.clone(), after, q.kind.filter(|k| !k.trim().is_empty()))
        .await
        .map_err(|e| ApiFail::internal(format!("{e:#}")))?;
    let rows = feed.filter_map(move |ev| {
        let wanted = machine
            .as_deref()
            .is_none_or(|m| ev.machine.as_ref().is_some_and(|x| x.as_str() == m));
        let row = wanted
            .then(|| fleet_web::event_rows(std::slice::from_ref(&ev), core.now()).ok())
            .flatten()
            .map(|html| {
                Ok(SseEvent::default()
                    .id(ev.id.to_string())
                    .data(html.trim().to_string()))
            });
        async move { row }
    });
    Ok(Sse::new(rows).keep_alive(KeepAlive::default()))
}
