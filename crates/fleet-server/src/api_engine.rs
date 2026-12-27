//! The client API for jobs, the merge queue, flakes and artifacts
//! (design section 18). Merged into the `/api/v1` router of [`crate::api`].
//!
//! `/perf` and `/device` belong to a later phase and do not exist.

use crate::api::{authenticate, idempotency_key, json_response, ApiFail, ApiResult, MAX_ROWS, Q};
use crate::db::{EventFilter, StoredResponse};
use crate::engine::store::JobFilter;
use crate::engine::types::JobMeta;
use crate::engine::{EngineError, CHRONIC_AT, WEEK_S};
use crate::hub::Core;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use fleet_proto::{
    ArtifactManifest, ArtifactView, BatchSizeRequest, BuildKey, CancelRequest, CompareRequest,
    Event, FlakeDay, FlakeView, Job, JobDetail, JobId, JobKind, JobResult, JobSpec, KeepRequest,
    LedgerRow, LogChunk, LogInfo, MachineFlakes, PauseRequest, PushRequest, QueueAddRequest,
    QueueStatus, RetryRequest, Sha, TaskId, WaitResult,
};
use futures_util::stream;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Longest server-side wait of one `GET /jobs/{id}/wait` call. Clients loop.
pub const MAX_WAIT_S: u64 = 55;

impl From<EngineError> for ApiFail {
    fn from(e: EngineError) -> Self {
        match e {
            EngineError::NotFound(m) => ApiFail::not_found(m),
            EngineError::Usage(m) => ApiFail::usage(m),
            EngineError::Refused(m) => ApiFail::new(StatusCode::FORBIDDEN, "refused-by-policy", m),
            EngineError::Conflict(m) => ApiFail::conflict(m),
            EngineError::Internal(e) => ApiFail::internal(format!("{e:#}")),
        }
    }
}

fn internal(e: anyhow::Error) -> ApiFail {
    ApiFail::internal(format!("{e:#}"))
}

pub fn routes() -> Router<Arc<Core>> {
    Router::new()
        .route("/jobs", get(list_jobs).post(create_job))
        .route("/jobs/{id}", get(job_detail))
        .route("/jobs/{id}/ledger", get(job_ledger))
        .route("/jobs/{id}/result", get(job_result))
        .route("/jobs/{id}/wait", get(job_wait))
        .route("/jobs/{id}/logs", get(job_logs))
        .route("/jobs/{id}/logs/{task}", get(job_log))
        .route("/jobs/{id}/evidence", get(crate::evidence::of_job))
        .route(
            "/jobs/{id}/evidence/{task}/{name}",
            get(crate::evidence::get),
        )
        .route("/jobs/{id}/{action}", post(job_action))
        .route("/queue", get(queue_get).post(queue_add))
        .route("/queue/history", get(queue_history))
        .route("/queue/{name}", delete(queue_remove).post(queue_action))
        .route("/artifacts", get(list_artifacts))
        .route("/artifacts/{key}/manifest", get(artifact_manifest))
        .route("/artifacts/{key}/{action}", post(artifact_action))
        .route("/flow", get(flow))
        .route("/main-tests", get(main_tests))
        .route("/flakes", get(list_flakes))
        .route("/flakes/machines", get(list_machine_flakes))
        .route("/flakes/days", get(list_flake_days))
}

/// A JSON body where an empty body means the default.
fn body_or_default<T: DeserializeOwned + Default>(body: &Bytes) -> ApiResult<T> {
    if body.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|e| ApiFail::usage(format!("bad JSON body: {e}")))
}

fn body_json<T: DeserializeOwned>(body: &Bytes) -> ApiResult<T> {
    serde_json::from_slice(body).map_err(|e| ApiFail::usage(format!("bad JSON body: {e}")))
}

/// A mutating call: authenticates, replays a stored answer for a repeated
/// `Idempotency-Key`, otherwise runs `f` and stores its answer. Server
/// errors are not stored, so a retry with the same key runs again.
async fn mutate<T, F, Fut>(
    core: &Arc<Core>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    f: F,
) -> ApiResult<Response>
where
    T: Serialize,
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<T, ApiFail>>,
{
    let actor = authenticate(core, headers)?;
    let key = idempotency_key(headers)?;
    let path = uri.path().to_string();
    if let Some(key) = &key {
        if let Some(s) = core.db().idempotency_get(key).await.map_err(internal)? {
            if s.method != method.as_str() || s.path != path || s.actor != actor {
                return Err(ApiFail::conflict(format!(
                    "Idempotency-Key {key:?} was already used for {} {}",
                    s.method, s.path
                )));
            }
            return Ok(json_response(s.status, s.body, true));
        }
    }
    let (status, text) = match f(actor.clone()).await {
        Ok(v) => (
            200u16,
            serde_json::to_string(&v).map_err(ApiFail::internal)?,
        ),
        Err(fail) if fail.0.is_server_error() => return Err(fail),
        Err(fail) => (
            fail.0.as_u16(),
            serde_json::to_string(&fail.1).map_err(ApiFail::internal)?,
        ),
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
            .map_err(internal)?;
    }
    Ok(json_response(status, text, false))
}

// ------------------------------------------------------------------- jobs

#[derive(Debug, Default, Deserialize)]
struct JobsQuery {
    state: Option<String>,
    kind: Option<String>,
    sha: Option<String>,
    lane: Option<String>,
    card: Option<String>,
    limit: Option<u32>,
}

fn nonempty(s: Option<String>) -> Option<String> {
    s.filter(|v| !v.trim().is_empty())
}

async fn list_jobs(State(core): State<Arc<Core>>, Q(q): Q<JobsQuery>) -> ApiResult<Json<Vec<Job>>> {
    let sha = nonempty(q.sha);
    if let Some(s) = &sha {
        if !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ApiFail::usage("sha must be hex"));
        }
    }
    let filter = JobFilter {
        state: nonempty(q.state),
        kind: nonempty(q.kind),
        sha,
        lane: nonempty(q.lane),
        card: nonempty(q.card),
        limit: q.limit.unwrap_or(100).clamp(1, MAX_ROWS),
    };
    Ok(Json(core.list_jobs(&filter).await?))
}

async fn create_job(
    State(core): State<Arc<Core>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let c = core.clone();
    mutate(&core, &method, &uri, &headers, |actor| async move {
        let spec: JobSpec = body_json(&body)?;
        let every_suite = spec.kind == JobKind::LaneRun && spec.suites.is_empty() && !spec.full;
        if every_suite && c.config().lanes.refuse_full_runs {
            return Err(ApiFail::usage(
                "a lane run needs its suites (--suite, repeat for several): the merge queue does the full test of every lane; to run everything here all the same, say --full",
            ));
        }
        c.known_suites(&spec).await?;
        Ok(c.create_job(spec, &actor, JobMeta::default()).await?)
    })
    .await
}

async fn job_detail(
    State(core): State<Arc<Core>>,
    Path(id): Path<String>,
) -> ApiResult<Json<JobDetail>> {
    Ok(Json(core.job_detail(&JobId::new(id)).await?))
}

async fn job_ledger(
    State(core): State<Arc<Core>>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<LedgerRow>>> {
    Ok(Json(core.job_ledger(&JobId::new(id)).await?))
}

async fn job_result(
    State(core): State<Arc<Core>>,
    Path(id): Path<String>,
) -> ApiResult<Json<JobResult>> {
    Ok(Json(core.job_result(&JobId::new(id)).await?))
}

#[derive(Debug, Default, Deserialize)]
struct WaitQuery {
    /// Seconds; capped at [`MAX_WAIT_S`].
    timeout: Option<u64>,
}

async fn job_wait(
    State(core): State<Arc<Core>>,
    Path(id): Path<String>,
    Q(q): Q<WaitQuery>,
) -> ApiResult<Json<WaitResult>> {
    let secs = q.timeout.unwrap_or(MAX_WAIT_S).min(MAX_WAIT_S);
    let (job, timed_out) = core
        .wait_job(&JobId::new(id), Duration::from_secs(secs))
        .await?;
    let ledger = core.db().ledger_summary(&job.id).await.ok();
    Ok(Json(WaitResult {
        job,
        timed_out,
        ledger: ledger.filter(|l| l.planned > 0),
    }))
}

async fn job_logs(
    State(core): State<Arc<Core>>,
    Path(id): Path<String>,
) -> ApiResult<Json<Vec<LogInfo>>> {
    Ok(Json(core.job_logs(&JobId::new(id)).await?))
}

#[derive(Debug, Default, Deserialize)]
struct LogQuery {
    follow: Option<String>,
    offset: Option<u64>,
}

/// `GET /jobs/{id}/logs/{task}`: the scrubbed log as `text/plain`, or with
/// `?follow=1` as SSE of [`LogChunk`] until the log is closed.
async fn job_log(
    State(core): State<Arc<Core>>,
    Path((id, task)): Path<(String, String)>,
    Q(q): Q<LogQuery>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let job = JobId::new(id);
    let task = TaskId::new(task);
    let rec = core.job_rec(&job).await?;
    if !rec.tasks.contains_key(&task) {
        return Err(ApiFail::not_found(format!("job {job} has no task {task}")));
    }
    let follow = matches!(q.follow.as_deref(), Some("1" | "true" | "yes"));
    if !follow {
        let text = core
            .log_text(&task)
            .await
            .map_err(internal)?
            .unwrap_or_default();
        let mut resp = text.into_response();
        resp.headers_mut().insert(
            CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        return Ok(resp);
    }
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    let start = resume.or(q.offset).unwrap_or(0);
    // State: (offset, carry of an incomplete UTF-8 tail, finished).
    let feed = stream::unfold(
        (core, task, job, start, false),
        |(core, task, job, mut offset, done)| async move {
            if done {
                return None;
            }
            loop {
                let (data, closed) = match core.log_read(&task, offset).await {
                    Ok(Some((data, row))) => (data, row.closed),
                    Ok(None) => (Vec::new(), false),
                    Err(_) => return None,
                };
                // A task that ended without a log row will never get one.
                let task_over = closed
                    || match core.job_rec(&job).await {
                        Ok(rec) => rec.tasks.get(&task).is_none_or(|t| !t.is_open()),
                        Err(_) => true,
                    };
                if !data.is_empty() {
                    // Cut at a character border so each chunk is valid text.
                    let mut cut = data.len();
                    if let Err(e) = std::str::from_utf8(&data) {
                        if e.error_len().is_none() && e.valid_up_to() > 0 {
                            cut = e.valid_up_to();
                        }
                    }
                    let chunk = LogChunk {
                        offset,
                        data: String::from_utf8_lossy(&data[..cut]).into_owned(),
                        end: false,
                    };
                    offset += cut as u64;
                    let ev = SseEvent::default()
                        .id(offset.to_string())
                        .data(serde_json::to_string(&chunk).unwrap_or_default());
                    return Some((Ok::<_, Infallible>(ev), (core, task, job, offset, false)));
                }
                if task_over {
                    let chunk = LogChunk {
                        offset,
                        data: String::new(),
                        end: true,
                    };
                    let ev = SseEvent::default()
                        .id(offset.to_string())
                        .event("end")
                        .data(serde_json::to_string(&chunk).unwrap_or_default());
                    return Some((Ok(ev), (core, task, job, offset, true)));
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        },
    );
    Ok(Sse::new(feed)
        .keep_alive(KeepAlive::default())
        .into_response())
}

async fn job_action(
    State(core): State<Arc<Core>>,
    Path((id, action)): Path<(String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    if !matches!(action.as_str(), "cancel" | "retry" | "keep" | "compare") {
        return Err(ApiFail::not_found(format!(
            "no such API route: {}",
            uri.path()
        )));
    }
    let id = JobId::new(id);
    let c = core.clone();
    mutate(&core, &method, &uri, &headers, |actor| async move {
        let job = match action.as_str() {
            "cancel" => {
                let req: CancelRequest = body_or_default(&body)?;
                c.cancel_job(&id, &actor, req.force, req.reason.as_deref().unwrap_or(""))
                    .await?
            }
            "retry" => {
                let req: RetryRequest = body_or_default(&body)?;
                c.retry_job(&id, &actor, req.only_bad).await?
            }
            "keep" => {
                let keep = if body.iter().all(|b| b.is_ascii_whitespace()) {
                    true
                } else {
                    body_json::<KeepRequest>(&body)?.keep
                };
                c.set_keep(&id, keep, &actor).await?
            }
            _ => {
                let req: CompareRequest = body_json(&body)?;
                let against = if req.against == "main" {
                    c.main_sha().await?
                } else {
                    Sha::new(req.against)
                };
                c.compare_job(&id, &actor, against).await?
            }
        };
        Ok(job)
    })
    .await
}

// ------------------------------------------------------------------ queue

async fn queue_get(State(core): State<Arc<Core>>) -> ApiResult<Json<QueueStatus>> {
    Ok(Json(core.queue_status().await.map_err(internal)?))
}

async fn queue_add(
    State(core): State<Arc<Core>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let c = core.clone();
    mutate(&core, &method, &uri, &headers, |actor| async move {
        let req: QueueAddRequest = body_json(&body)?;
        Ok(c.queue_add(req, &actor).await?)
    })
    .await
}

async fn queue_remove(
    State(core): State<Arc<Core>>,
    Path(lane): Path<String>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let c = core.clone();
    mutate(&core, &method, &uri, &headers, |actor| async move {
        Ok(c.queue_remove(&lane, &actor).await?)
    })
    .await
}

async fn queue_action(
    State(core): State<Arc<Core>>,
    Path(name): Path<String>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    if !matches!(
        name.as_str(),
        "pause" | "resume" | "batch-size" | "push-check" | "push-done"
    ) {
        return Err(ApiFail::not_found(format!(
            "no such API route: {}",
            uri.path()
        )));
    }
    let c = core.clone();
    mutate(&core, &method, &uri, &headers, |actor| async move {
        let v = match name.as_str() {
            "pause" => {
                let req: PauseRequest = body_or_default(&body)?;
                let s = c
                    .queue_pause(true, req.reason.as_deref().unwrap_or(""), &actor)
                    .await?;
                serde_json::to_value(s)
            }
            "resume" => serde_json::to_value(c.queue_pause(false, "", &actor).await?),
            "batch-size" => {
                let req: BatchSizeRequest = body_or_default(&body)?;
                serde_json::to_value(c.queue_batch_size(req.k, &actor).await?)
            }
            "push-check" => {
                let req: PushRequest = body_json(&body)?;
                serde_json::to_value(c.push_check(&req.sha, &actor).await?)
            }
            _ => {
                let req: PushRequest = body_json(&body)?;
                serde_json::to_value(c.push_done(&req.sha, &actor).await?)
            }
        };
        v.map_err(ApiFail::internal)
    })
    .await
}

#[derive(Debug, Default, Deserialize)]
struct HistoryQuery {
    limit: Option<u32>,
}

/// `GET /queue/history`: the queue's audit events, newest last.
async fn queue_history(
    State(core): State<Arc<Core>>,
    Q(q): Q<HistoryQuery>,
) -> ApiResult<Json<Vec<Event>>> {
    let events = core
        .db()
        .recent_events(&EventFilter {
            kind: Some("queue.".to_string()),
            limit: q.limit.unwrap_or(200).clamp(1, MAX_ROWS),
            ..Default::default()
        })
        .await
        .map_err(internal)?;
    Ok(Json(events))
}

// -------------------------------------------------------------- artifacts

#[derive(Debug, Default, Deserialize)]
struct ArtifactsQuery {
    key: Option<String>,
    arch: Option<String>,
}

async fn list_artifacts(
    State(core): State<Arc<Core>>,
    Q(q): Q<ArtifactsQuery>,
) -> ApiResult<Json<Vec<ArtifactView>>> {
    let key = nonempty(q.key);
    let arch = nonempty(q.arch);
    if let Some(a) = &arch {
        a.parse::<fleet_proto::Arch>().map_err(ApiFail::usage)?;
    }
    let list = core
        .db()
        .artifacts(key.as_deref(), arch.as_deref())
        .await
        .map_err(internal)?;
    Ok(Json(list.into_iter().map(|a| a.view).collect()))
}

async fn artifact_manifest(
    State(core): State<Arc<Core>>,
    Path(key): Path<String>,
) -> ApiResult<Json<ArtifactManifest>> {
    if !crate::artifacts::valid_key(&key) {
        return Err(ApiFail::usage(
            "the key must be 8 to 64 lowercase hex characters",
        ));
    }
    let k = BuildKey::new(key.clone());
    let inputs = core.db().build_key_inputs(&k).await.map_err(internal)?;
    let store: Vec<_> = core
        .db()
        .artifacts(Some(&key), None)
        .await
        .map_err(internal)?
        .into_iter()
        .filter(|a| a.view.key == k)
        .filter_map(|a| a.record)
        .collect();
    let hosts = core.db().host_artifact_views(&k).await.map_err(internal)?;
    if inputs.is_none() && store.is_empty() && hosts.is_empty() {
        return Err(ApiFail::not_found(format!(
            "nothing is known about key {key}"
        )));
    }
    Ok(Json(ArtifactManifest {
        key: k,
        inputs: inputs.unwrap_or_default(),
        store,
        hosts,
    }))
}

async fn artifact_action(
    State(core): State<Arc<Core>>,
    Path((key, action)): Path<(String, String)>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let pin = match action.as_str() {
        "pin" => true,
        "unpin" => false,
        _ => {
            return Err(ApiFail::not_found(format!(
                "no such API route: {}",
                uri.path()
            )))
        }
    };
    if !crate::artifacts::valid_key(&key) {
        return Err(ApiFail::usage(
            "the key must be 8 to 64 lowercase hex characters",
        ));
    }
    let c = core.clone();
    mutate(&core, &method, &uri, &headers, |actor| async move {
        let k = BuildKey::new(key.clone());
        let n = c.pin_artifact(&k, pin, &actor).await.map_err(internal)?;
        if n == 0 {
            return Err(ApiFail::not_found(format!(
                "the store has no artifact with key {key}"
            )));
        }
        let list = c.db().artifacts(Some(&key), None).await.map_err(internal)?;
        Ok(list
            .into_iter()
            .map(|a| a.view)
            .collect::<Vec<ArtifactView>>())
    })
    .await
}

// ----------------------------------------------------------------- flakes

#[derive(Debug, Default, Deserialize)]
struct FlakesQuery {
    chronic: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct FlowQuery {
    hours: Option<u32>,
}

async fn flow(
    State(core): State<Arc<Core>>,
    Q(q): Q<FlowQuery>,
) -> ApiResult<Json<fleet_proto::FlowReport>> {
    let r = core.flow_report(q.hours.unwrap_or(24)).await;
    Ok(Json(r.map_err(internal)?))
}

/// Every test of main with its age.
async fn main_tests(
    State(core): State<Arc<Core>>,
) -> ApiResult<Json<Vec<fleet_proto::MainTestView>>> {
    Ok(Json(core.main_tests_view().await.map_err(internal)?))
}

/// The last 7 days, per command and machine.
async fn list_machine_flakes(State(core): State<Arc<Core>>) -> ApiResult<Json<Vec<MachineFlakes>>> {
    let list = core.db().machine_flakes(core.now() - WEEK_S).await;
    let mut list = list.map_err(internal)?;
    for f in &mut list {
        if f.hosts.iter().any(|h| h.failures == h.tries) {
            let on = core.never_on(&f.command, f.arch).await.map_err(internal)?;
            f.never = on.into_iter().map(|h| h.machine).collect();
        }
    }
    Ok(Json(list))
}

#[derive(Debug, Default, Deserialize)]
struct DaysQuery {
    days: Option<u32>,
}

/// Whole days (UTC), today as the last one.
async fn list_flake_days(
    State(core): State<Arc<Core>>,
    Q(q): Q<DaysQuery>,
) -> ApiResult<Json<Vec<FlakeDay>>> {
    const DAY_S: i64 = 86400;
    let days = i64::from(q.days.unwrap_or(7).clamp(1, 90));
    let today = core.now() - core.now().rem_euclid(DAY_S);
    let list = core.db().flake_days(today - (days - 1) * DAY_S).await;
    Ok(Json(list.map_err(internal)?))
}

async fn list_flakes(
    State(core): State<Arc<Core>>,
    Q(q): Q<FlakesQuery>,
) -> ApiResult<Json<Vec<FlakeView>>> {
    let only_chronic = matches!(q.chronic.as_deref(), Some("1" | "true" | "yes"));
    let mut list = core
        .db()
        .flakes(core.now() - WEEK_S, CHRONIC_AT)
        .await
        .map_err(internal)?;
    if only_chronic {
        list.retain(|f| f.chronic);
    }
    Ok(Json(list))
}
