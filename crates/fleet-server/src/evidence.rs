//! The evidence of failed commands, as workers pack it before they remove a
//! task's workspace.
//!
//! ```text
//! <state>/evidence/<job>/<task>/a<attempt>-<item>.tar.zst
//!                                            .json     [`Stored`]
//! ```
//!
//! It can hold private data (addresses, names of networks), so it is served
//! as the logs are and nowhere else. `[disk] evidence_gb` limits all of it,
//! the oldest goes first; while the disk is nearly full nothing is taken.

use crate::api::ApiFail;
use crate::hub::{Core, Peer};
use crate::logs::safe_task_id;
use anyhow::Result;
use axum::body::Bytes;
use axum::extract::{Path as AxPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use fleet_proto::{EvidenceInfo, EvidenceMeta, JobId, MachineId, TaskId};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

const PACK: &str = ".tar.zst";
/// Workers keep to 8 MiB.
pub const MAX_BYTES: usize = 9 << 20;

/// Beside each archive.
#[derive(Serialize, Deserialize)]
struct Stored {
    machine: Option<MachineId>,
    attempt: u32,
    #[serde(flatten)]
    meta: EvidenceMeta,
}

fn job_of(task: &str) -> &str {
    task.split(".t").next().unwrap_or("misc")
}

fn list(dir: &Path) -> Vec<PathBuf> {
    let rd = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let mut v: Vec<PathBuf> = rd.map(|e| e.path()).collect();
    v.sort();
    v
}

fn name(p: &Path) -> String {
    let n = p.file_name().unwrap_or_default();
    n.to_string_lossy().into_owned()
}

fn is_pack(p: &PathBuf) -> bool {
    name(p).ends_with(PACK)
}

fn meta_file(pack: &Path) -> PathBuf {
    pack.with_file_name(name(pack).replace(PACK, ".json"))
}

/// Removes the oldest archives until all of them fit into `max` bytes.
fn prune(root: &Path, max: u64) -> usize {
    let mut all: Vec<(Option<SystemTime>, u64, PathBuf)> = list(root)
        .iter()
        .flat_map(|j| list(j))
        .flat_map(|t| list(&t))
        .filter(is_pack)
        .filter_map(|p| {
            let m = std::fs::metadata(&p).ok()?;
            Some((m.modified().ok(), m.len(), p))
        })
        .collect();
    all.sort();
    let mut sum: u64 = all.iter().map(|a| a.1).sum();
    let mut n = 0;
    for (_, len, p) in all {
        if sum <= max {
            break;
        }
        sum -= len;
        n += 1;
        let _ = std::fs::remove_file(meta_file(&p));
        let _ = std::fs::remove_file(&p);
        // Empty ones only.
        for d in p.ancestors().skip(1).take(2) {
            let _ = std::fs::remove_dir(d);
        }
    }
    n
}

impl Core {
    fn evidence_dir(&self) -> PathBuf {
        self.cfg.state_dir().join("evidence")
    }

    /// What there is for a job, by task.
    pub async fn evidence(&self, job: &JobId) -> Result<Vec<EvidenceInfo>> {
        if !safe_task_id(job.as_str()) {
            return Ok(Vec::new());
        }
        let dir = self.evidence_dir().join(job.as_str());
        let read = move || {
            let mut out = Vec::new();
            for t in list(&dir) {
                for p in list(&t).into_iter().filter(is_pack) {
                    let stored = std::fs::read(meta_file(&p)).ok();
                    let stored = stored.and_then(|s| serde_json::from_slice::<Stored>(&s).ok());
                    let (Some(s), Ok(m)) = (stored, std::fs::metadata(&p)) else {
                        continue;
                    };
                    out.push(EvidenceInfo {
                        task: TaskId::new(name(&t)),
                        name: name(&p).replace(PACK, ""),
                        machine: s.machine,
                        attempt: s.attempt,
                        bytes: m.len(),
                        meta: s.meta,
                    });
                }
            }
            out
        };
        Ok(tokio::task::spawn_blocking(read).await?)
    }

    async fn store_evidence(
        &self,
        task: &TaskId,
        item: &str,
        stored: Stored,
        data: Bytes,
    ) -> Result<()> {
        let root = self.evidence_dir();
        let dir = root.join(job_of(task.as_str())).join(task.as_str());
        let to = dir.join(format!("a{}-{item}{PACK}", stored.attempt));
        let max = (self.cfg.disk.evidence_gb * (1u64 << 30) as f64) as u64;
        let _one = self.evidence_lock.lock().await;
        let gone = tokio::task::spawn_blocking(move || -> Result<usize> {
            use std::os::unix::fs::DirBuilderExt;
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&dir)?;
            // First the one that makes the other count.
            std::fs::write(meta_file(&to), serde_json::to_vec(&stored)?)?;
            let part = to.with_extension("part");
            std::fs::write(&part, &data).inspect_err(|_| {
                let _ = std::fs::remove_file(&part);
            })?;
            std::fs::rename(&part, &to)?;
            Ok(prune(&root, max))
        })
        .await??;
        if gone > 0 {
            tracing::info!("removed the {gone} oldest evidence archives");
        }
        self.bump();
        Ok(())
    }
}

#[derive(Deserialize)]
pub struct MetaQuery {
    meta: String,
}

/// `PUT /worker/v1/evidence/{task}/{attempt}/{item}?meta=<json>`
pub async fn put(
    State(core): State<Arc<Core>>,
    Extension(peer): Extension<Peer>,
    AxPath((task, attempt, item)): AxPath<(String, u32, String)>,
    Query(q): Query<MetaQuery>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Result<Response, ApiFail> {
    let machine = core.artifact_peer(&peer)?;
    let too_long = || {
        ApiFail::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "usage",
            "too long".to_string(),
        )
    };
    let len = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<usize>().ok());
    if len.is_some_and(|l| l > MAX_BYTES) {
        return Err(too_long());
    }
    if !safe_task_id(&task) || !safe_task_id(&item) {
        return Err(ApiFail::usage("bad task or item name"));
    }
    let meta: EvidenceMeta =
        serde_json::from_str(&q.meta).map_err(|e| ApiFail::usage(format!("bad meta: {e}")))?;
    let task = TaskId::new(task);
    let known = core.db.task_exists(&task).await;
    if core.cfg.disk.evidence_gb <= 0.0 || !known.map_err(ApiFail::internal)? {
        return Err(ApiFail::new(
            StatusCode::GONE,
            "refused",
            "this evidence is not wanted".to_string(),
        ));
    }
    crate::artifacts::room_for_upload(&core)?;
    let data = axum::body::to_bytes(body, MAX_BYTES).await;
    let data = data.map_err(|_| too_long())?;
    let stored = Stored {
        machine,
        attempt,
        meta,
    };
    core.store_evidence(&task, &item, stored, data)
        .await
        .map_err(ApiFail::internal)?;
    Ok(Json(json!({"stored": true})).into_response())
}

/// `GET /jobs/{id}/evidence`
pub async fn of_job(
    State(core): State<Arc<Core>>,
    AxPath(id): AxPath<String>,
) -> Result<Json<Vec<EvidenceInfo>>, ApiFail> {
    let id = JobId::new(id);
    core.job_rec(&id).await?;
    let all = core.evidence(&id).await.map_err(ApiFail::internal)?;
    Ok(Json(all))
}

/// `GET /jobs/{id}/evidence/{task}/{name}`: the archive.
pub async fn get(
    State(core): State<Arc<Core>>,
    AxPath((id, task, item)): AxPath<(String, String, String)>,
) -> Result<Response, ApiFail> {
    if [&id, &task, &item].iter().any(|s| !safe_task_id(s)) {
        return Err(ApiFail::usage("bad job, task or item name"));
    }
    let file = format!("{item}{PACK}");
    let path = core.evidence_dir().join(id).join(&task).join(&file);
    let data = match tokio::fs::read(&path).await {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Err(ApiFail::not_found(format!(
                "no evidence {item} of {task}; the oldest is removed first"
            )))
        }
        Err(e) => return Err(ApiFail::internal(e)),
    };
    let mut resp = data.into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zstd"),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let name = format!("attachment; filename=\"{task}-{file}\"");
    if let Ok(v) = HeaderValue::from_str(&name) {
        h.insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(resp)
}
