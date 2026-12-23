//! The web UI routes: pages rendered by `fleet-web`, plus the two SSE
//! streams their inline scripts listen to. Read-only in P0.

use crate::api::{event_feed, ApiFail, Q};
use crate::clock::resolve_since;
use crate::db::EventFilter;
use crate::engine::store::JobFilter;
use crate::hub::Core;
use axum::extract::{Path, State};
use axum::http::header::{
    CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS,
};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use fleet_proto::{JobId, JobState, MachineId};
use fleet_web::{EventsInput, FleetInput, JobInput, JobPageInput, JobsInput, MachineInput};
use futures_util::{stream, Stream, StreamExt};
use serde::Deserialize;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

/// The fragment stream sends at most one update per this interval.
const FLEET_STREAM_MIN_INTERVAL: Duration = Duration::from_millis(1000);
/// The same for the job pages, which cost more to render.
const JOBS_STREAM_MIN_INTERVAL: Duration = Duration::from_millis(2000);

pub fn router(core: Arc<Core>) -> Router {
    app_files()
        .route("/", get(fleet_page))
        .route("/events", get(events_page))
        .route("/flow", get(flow_page))
        .route("/tests", get(tests_page))
        .route("/jobs", get(jobs_page))
        .route("/jobs/{id}", get(job_page))
        .route("/jobs/{id}/logs/{task}", get(log_page))
        .route("/ui/jobs/stream", get(jobs_stream))
        .route("/ui/jobs/{id}/stream", get(job_stream))
        .route(fleet_web::FLEET_STREAM_PATH, get(fleet_stream))
        .route(fleet_web::EVENTS_STREAM_PATH, get(events_stream))
        .with_state(core)
}

/// The manifest, icons and service worker of the installable app. `no-cache`:
/// the browser asks again each time, so an update of the server is seen.
fn app_files() -> Router<Arc<Core>> {
    fleet_web::APP_FILES
        .iter()
        .fold(Router::new(), |r, &(path, kind, bytes)| {
            let headers = [
                (CONTENT_TYPE, kind),
                (CACHE_CONTROL, "no-cache"),
                (X_CONTENT_TYPE_OPTIONS, "nosniff"),
                (CONTENT_SECURITY_POLICY, fleet_web::CONTENT_SECURITY_POLICY),
            ];
            r.route(path, get(move || async move { (headers, bytes) }))
        })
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
        jobs: core.open_jobs().await,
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

/// Jobs shown in the list, newest first.
const JOBS_SHOWN: u32 = 50;

#[derive(Clone, Debug, Default, Deserialize)]
struct JobsQuery {
    #[serde(default)]
    state: String,
    #[serde(default)]
    sha: String,
}

async fn jobs_input(core: &Core, q: &JobsQuery) -> Result<JobsInput, ApiFail> {
    let text = |s: &str| {
        let s = s.trim().to_ascii_lowercase();
        (!s.is_empty()).then_some(s)
    };
    let (state, sha) = (text(&q.state), text(&q.sha));
    if sha
        .as_ref()
        .is_some_and(|s| !s.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(ApiFail::usage("a commit is written in hex digits"));
    }
    let filter = JobFilter {
        state: state.clone(),
        kind: None,
        sha: sha.clone(),
        lane: None,
        card: None,
        limit: JOBS_SHOWN,
    };
    let found = core.list_jobs(&filter).await?;
    let mut jobs = Vec::with_capacity(found.len());
    for job in found {
        // Only open jobs have times worth the extra load. The counts are
        // shown for ended ones too: a pass says what was not run.
        let detail = match job.state {
            JobState::Running | JobState::Queued => core.job_detail(&job.id).await.ok(),
            _ => None,
        };
        let ledger = match &detail {
            Some(d) => Some(d.ledger),
            None => core.db().ledger_summary(&job.id).await.ok(),
        };
        jobs.push(JobInput {
            // Read later than the list: its state goes with its times.
            job: detail.as_ref().map_or(job, |d| d.job.clone()),
            ledger,
            remaining_s: detail.as_ref().and_then(|d| d.remaining_s),
            late: detail.is_some_and(|d| d.late),
        });
    }
    Ok(JobsInput {
        jobs,
        state: state.unwrap_or_default(),
        sha: sha.unwrap_or_default(),
        now: core.now(),
    })
}

async fn job_input(core: &Core, id: &JobId) -> Result<JobPageInput, ApiFail> {
    Ok(JobPageInput {
        detail: core.job_detail(id).await?,
        commands: core.job_ledger(id).await?,
        now: core.now(),
    })
}

async fn flow_page(State(core): State<Arc<Core>>) -> Response {
    match core.flow_report(24).await {
        Ok(r) => page(fleet_web::flow_page(&r)),
        Err(e) => ApiFail::internal(format!("{e:#}")).into_response(),
    }
}

async fn tests_page(State(core): State<Arc<Core>>) -> Response {
    match core.main_tests_view().await {
        Ok(list) => page(fleet_web::tests_page(&list, core.now())),
        Err(e) => ApiFail::internal(format!("{e:#}")).into_response(),
    }
}

async fn jobs_page(State(core): State<Arc<Core>>, Q(q): Q<JobsQuery>) -> Response {
    match jobs_input(&core, &q).await {
        Ok(input) => page(fleet_web::jobs_page(&input)),
        Err(e) => e.into_response(),
    }
}

async fn job_page(State(core): State<Arc<Core>>, Path(id): Path<String>) -> Response {
    match job_input(&core, &JobId::new(id)).await {
        Ok(input) => page(fleet_web::job_page(&input)),
        Err(e) => e.into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
struct LogPageQuery {
    all: Option<String>,
}

async fn log_page(
    State(core): State<Arc<Core>>,
    Path((id, task)): Path<(String, String)>,
    Q(q): Q<LogPageQuery>,
) -> Response {
    let id = JobId::new(id);
    let found = async {
        let detail = core.job_detail(&id).await?;
        let view = detail
            .tasks
            .into_iter()
            .find(|t| t.spec.id.as_str() == task)
            .ok_or_else(|| ApiFail::not_found(format!("job {id} has no task {task}")))?;
        let bytes = core
            .job_logs(&id)
            .await?
            .iter()
            .find(|l| l.task == view.spec.id)
            .map_or(0, |l| l.bytes);
        let mut evidence = core.evidence(&id).await.map_err(ApiFail::internal)?;
        evidence.retain(|e| e.task == view.spec.id);
        Ok::<_, ApiFail>((view, bytes, evidence))
    };
    match found.await {
        Ok((view, bytes, evidence)) => page(fleet_web::log_page(
            &view,
            bytes,
            q.all.is_some(),
            &evidence,
        )),
        Err(e) => e.into_response(),
    }
}

/// Renders a fragment now and after every change, at most once per
/// [`JOBS_STREAM_MIN_INTERVAL`]; an unchanged fragment is not sent again.
fn fragments<F, Fut>(core: Arc<Core>, render: F) -> Response
where
    F: Fn(Arc<Core>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Option<String>> + Send,
{
    let changes = core.changes();
    let render = Arc::new(render);
    let updates = stream::unfold(
        (core, changes, None::<String>, render),
        |(core, mut changes, mut last, render)| async move {
            loop {
                if last.is_some() {
                    changes.changed().await.ok()?;
                    tokio::time::sleep(JOBS_STREAM_MIN_INTERVAL).await;
                    changes.borrow_and_update();
                }
                let html = render(core.clone()).await?;
                if last.as_ref() == Some(&html) {
                    continue;
                }
                last = Some(html.clone());
                let ev = SseEvent::default().data(html);
                return Some((Ok::<_, Infallible>(ev), (core, changes, last, render)));
            }
        },
    );
    Sse::new(updates)
        .keep_alive(KeepAlive::default())
        .into_response()
}

async fn jobs_stream(State(core): State<Arc<Core>>, Q(q): Q<JobsQuery>) -> Response {
    fragments(core, move |core| {
        let q = q.clone();
        async move { fleet_web::jobs_fragment(&jobs_input(&core, &q).await.ok()?).ok() }
    })
}

async fn job_stream(State(core): State<Arc<Core>>, Path(id): Path<String>) -> Response {
    let id = JobId::new(id);
    if let Err(e) = core.job_detail(&id).await {
        return ApiFail::from(e).into_response();
    }
    fragments(core, move |core| {
        let id = id.clone();
        async move { fleet_web::job_fragment(&job_input(&core, &id).await.ok()?).ok() }
    })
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
