//! Database access of the job engine: jobs, legs, tasks, the command
//! ledger, duration history, flakes, artifacts and leases.

use super::types::{from_wire, wire_name, JobMeta, JobRec, Leg, TaskMeta, TaskRow};
use crate::db::Db;
use anyhow::{Context, Result};
use fleet_proto::{
    Accel, Arch, ArtifactKind, ArtifactRecord, ArtifactView, BuildKey, CommandResult,
    CommandStatus, Exclusive, FlakeDay, FlakeView, HostArtifact, HostTries, Job, JobId, JobState,
    KeyInput, LedgerSummary, MachineFlakes, MachineId, TaskId, TaskSpec, TaskState, Ts, Verdict,
    HOST_STALL, QEMU_DIED,
};
use sqlx::Row;
use std::collections::BTreeMap;

/// Filter of [`Db::list_jobs`].
#[derive(Clone, Debug, Default)]
pub struct JobFilter {
    /// A stored state, or `open`. For what an open job does right now see
    /// [`Core::list_jobs`](crate::hub::Core::list_jobs).
    pub state: Option<String>,
    pub kind: Option<String>,
    pub sha: Option<String>,
    pub lane: Option<String>,
    pub card: Option<String>,
    pub limit: u32,
}

/// One row of the command ledger as stored.
#[derive(Clone, Debug, PartialEq)]
pub struct CommandRow {
    pub task: TaskId,
    pub suite: Option<String>,
    pub result: CommandResult,
}

/// A held exclusive lease.
#[derive(Clone, Debug, PartialEq)]
pub struct LeaseRow {
    pub resource: String,
    pub kind: Exclusive,
    pub holder: TaskId,
    pub machine: MachineId,
    pub expires: Ts,
}

/// One duration sample.
#[derive(Clone, Debug, PartialEq)]
pub struct DurationRow {
    pub name: String,
    pub class: String,
    pub accel: Option<Accel>,
    pub seconds: f64,
}

/// A stored artifact with its record.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredArtifact {
    pub view: ArtifactView,
    pub record: Option<ArtifactRecord>,
}

/// The index row of a task log.
#[derive(Clone, Debug, PartialEq)]
pub struct LogRow {
    pub task: TaskId,
    pub path: String,
    pub bytes: u64,
    pub lines: u64,
    pub closed: bool,
}

fn job_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<(Job, JobMeta)> {
    let id: String = r.get("id");
    let spec: String = r.get("spec");
    let state: String = r.get("state");
    let verdict: Option<String> = r.get("verdict");
    let meta: String = r.get("meta");
    Ok((
        Job {
            id: JobId::new(id.clone()),
            spec: serde_json::from_str(&spec).with_context(|| format!("job {id}: spec"))?,
            state: from_wire::<JobState>(&state).with_context(|| format!("job {id}: state"))?,
            verdict: verdict.as_deref().and_then(from_wire::<Verdict>),
            requested_by: r.get("requested_by"),
            created: r.get("created"),
            started: r.get("started"),
            finished: r.get("finished"),
            note: r.get("note"),
        },
        serde_json::from_str(&meta).unwrap_or_default(),
    ))
}

fn task_from_row(r: &sqlx::sqlite::SqliteRow) -> Result<TaskRow> {
    let id: String = r.get("id");
    let spec: String = r.get("spec");
    let state: String = r.get("state");
    let result: Option<String> = r.get("result");
    let meta: String = r.get("meta");
    let spec: TaskSpec = serde_json::from_str(&spec).with_context(|| format!("task {id}: spec"))?;
    Ok(TaskRow {
        spec,
        state: from_wire::<TaskState>(&state).with_context(|| format!("task {id}: state"))?,
        machine: r.get::<Option<String>, _>("machine").map(MachineId::from),
        lease_expires: r.get("lease_expires"),
        result: result.and_then(|s| serde_json::from_str(&s).ok()),
        created: r.get("created"),
        started: r.get("started"),
        finished: r.get("finished"),
        meta: serde_json::from_str::<TaskMeta>(&meta).unwrap_or_default(),
    })
}

const JOB_COLS: &str =
    "id, spec, state, verdict, requested_by, created, started, finished, note, meta";
const TASK_COLS: &str =
    "id, spec, state, machine, lease_expires, result, created, started, finished, meta";

impl Db {
    // ------------------------------------------------------------------ kv

    pub async fn kv_get(&self, key: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar("SELECT value FROM kv WHERE key = ?1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await?)
    }

    pub async fn kv_set(&self, key: &str, value: &str) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT INTO kv (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = ?2",
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool))?;
        Ok(())
    }

    pub async fn kv_del(&self, key: &str) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("DELETE FROM kv WHERE key = ?1")
                .bind(key)
                .execute(&self.pool)
        )?;
        Ok(())
    }

    /// Several keys in one transaction.
    pub async fn kv_set_many(&self, pairs: &[(&str, String)]) -> Result<()> {
        let all = || async {
            let mut tx = self.pool.begin().await?;
            for (k, v) in pairs {
                sqlx::query(
                    "INSERT INTO kv (key, value) VALUES (?1, ?2) ON CONFLICT (key) DO UPDATE SET value = ?2",
                )
                .bind(k)
                .bind(v)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await
        };
        crate::durable!(self, all())?;
        Ok(())
    }

    /// The next job id, `j-000001` onwards.
    pub async fn next_job_id(&self) -> Result<JobId> {
        // One statement: a read followed by a write in one deferred
        // transaction can lose its snapshot to another writer.
        // All rows are read, not one: the statement commits after its last
        // row, and an error of that (a full disk) would go unseen, with the
        // same id given out twice.
        let next: Vec<String> = crate::durable!(
            self,
            sqlx::query_scalar(
                "INSERT INTO kv (key, value) VALUES ('next_job', '2')
             ON CONFLICT (key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)
             RETURNING value",
            )
            .fetch_all(&self.pool)
        )?;
        let next = next.first().context("no job id")?;
        let n: u64 = next.parse::<u64>().unwrap_or(2).saturating_sub(1);
        Ok(JobId::new(format!("j-{n:06}")))
    }

    // ---------------------------------------------------------------- jobs

    pub async fn save_job(&self, job: &Job, meta: &JobMeta) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT INTO jobs (id, kind, sha, spec, state, verdict, requested_by, card_key, lane,
                               priority, keep, created, started, finished, note, meta)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
             ON CONFLICT (id) DO UPDATE SET spec = ?4, state = ?5, verdict = ?6, lane = ?9,
                 keep = ?11, started = ?13, finished = ?14, note = ?15, meta = ?16",
        )
        .bind(job.id.as_str())
        .bind(wire_name(&job.spec.kind))
        .bind(job.spec.sha.as_str())
        .bind(serde_json::to_string(&job.spec)?)
        .bind(wire_name(&job.state))
        .bind(job.verdict.map(|v| wire_name(&v)))
        .bind(&job.requested_by)
        .bind(job.spec.card_key.as_deref())
        .bind((!meta.lanes.is_empty()).then(|| format!(" {} ", meta.lanes.join(" "))))
        .bind(job.spec.priority)
        .bind(job.spec.keep)
        .bind(job.created)
        .bind(job.started)
        .bind(job.finished)
        .bind(job.note.as_deref())
        .bind(serde_json::to_string(meta)?)
        .execute(&self.pool))?;
        Ok(())
    }

    pub async fn save_leg(&self, job: &JobId, leg: &Leg) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query(
                "INSERT INTO job_legs (job_id, leg, data) VALUES (?1, ?2, ?3)
             ON CONFLICT (job_id, leg) DO UPDATE SET data = ?3",
            )
            .bind(job.as_str())
            .bind(&leg.leg)
            .bind(serde_json::to_string(leg)?)
            .execute(&self.pool)
        )?;
        Ok(())
    }

    pub async fn save_task(&self, t: &TaskRow) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT INTO tasks (id, job_id, kind, arch, spec, depends_on, state, machine, attempt,
                                lease_expires, result, created, started, finished, meta, leg)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
             ON CONFLICT (id) DO UPDATE SET job_id = ?2, spec = ?5, depends_on = ?6, state = ?7,
                 machine = ?8, attempt = ?9, lease_expires = ?10, result = ?11, started = ?13,
                 finished = ?14, meta = ?15, leg = ?16",
        )
        .bind(t.spec.id.as_str())
        .bind(t.spec.job.as_str())
        .bind(wire_name(&t.spec.kind))
        .bind(t.spec.requirements.arch.as_str())
        .bind(serde_json::to_string(&t.spec)?)
        .bind(serde_json::to_string(&t.spec.depends_on)?)
        .bind(wire_name(&t.state))
        .bind(t.machine.as_ref().map(|m| m.as_str()))
        .bind(t.spec.attempt as i64)
        .bind(t.lease_expires)
        .bind(match &t.result {
            Some(r) => Some(serde_json::to_string(r)?),
            None => None,
        })
        .bind(t.created)
        .bind(t.started)
        .bind(t.finished)
        .bind(serde_json::to_string(&t.meta)?)
        .bind(&t.meta.leg)
        .execute(&self.pool))?;
        Ok(())
    }

    async fn fill_job(&self, job: Job, meta: JobMeta) -> Result<JobRec> {
        let legs = sqlx::query("SELECT data FROM job_legs WHERE job_id = ?1")
            .bind(job.id.as_str())
            .fetch_all(&self.pool)
            .await?;
        let mut leg_map = BTreeMap::new();
        for r in &legs {
            let leg: Leg = serde_json::from_str(&r.get::<String, _>(0))
                .with_context(|| format!("job {}: leg", job.id))?;
            leg_map.insert(leg.leg.clone(), leg);
        }
        let rows = sqlx::query(&format!("SELECT {TASK_COLS} FROM tasks WHERE job_id = ?1"))
            .bind(job.id.as_str())
            .fetch_all(&self.pool)
            .await?;
        let mut tasks = BTreeMap::new();
        for r in &rows {
            let t = task_from_row(r)?;
            tasks.insert(t.spec.id.clone(), t);
        }
        Ok(JobRec {
            job,
            meta,
            legs: leg_map,
            tasks,
        })
    }

    /// The ledger counts of a job, over its legs as last stored.
    pub async fn ledger_summary(&self, job: &JobId) -> Result<LedgerSummary> {
        let rows: Vec<Option<String>> = sqlx::query_scalar(
            "SELECT json_extract(data, '$.summary') FROM job_legs WHERE job_id = ?1",
        )
        .bind(job.as_str())
        .fetch_all(&self.pool)
        .await?;
        let mut sum = LedgerSummary::default();
        for r in rows.into_iter().flatten() {
            sum.add(&serde_json::from_str(&r).unwrap_or_default());
        }
        Ok(sum)
    }

    /// One job with its legs and tasks, in any state.
    pub async fn load_job(&self, id: &JobId) -> Result<Option<JobRec>> {
        let row = sqlx::query(&format!("SELECT {JOB_COLS} FROM jobs WHERE id = ?1"))
            .bind(id.as_str())
            .fetch_optional(&self.pool)
            .await?;
        let Some(row) = row else { return Ok(None) };
        let (job, meta) = job_from_row(&row)?;
        Ok(Some(self.fill_job(job, meta).await?))
    }

    /// Every job that has not finished, oldest first.
    pub async fn load_open_jobs(&self) -> Result<Vec<JobRec>> {
        let rows = sqlx::query(&format!(
            "SELECT {JOB_COLS} FROM jobs WHERE state IN ('queued', 'running') ORDER BY id"
        ))
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for r in &rows {
            let (job, meta) = job_from_row(r)?;
            out.push(self.fill_job(job, meta).await?);
        }
        Ok(out)
    }

    /// Jobs, newest first.
    pub async fn list_jobs(&self, f: &JobFilter) -> Result<Vec<(Job, JobMeta)>> {
        let rows = sqlx::query(&format!(
            "SELECT {JOB_COLS} FROM jobs
             WHERE (?1 IS NULL OR state = ?1 OR (?1 = 'open' AND state IN ('queued', 'running')))
               AND (?2 IS NULL OR kind = ?2)
               AND (?3 IS NULL OR sha LIKE ?3 || '%')
               AND (?4 IS NULL OR instr(lane, ' ' || ?4 || ' ') > 0)
               AND (?5 IS NULL OR card_key = ?5)
             ORDER BY id DESC LIMIT ?6"
        ))
        .bind(f.state.as_deref())
        .bind(f.kind.as_deref())
        .bind(f.sha.as_deref())
        .bind(f.lane.as_deref())
        .bind(f.card.as_deref())
        .bind(if f.limit == 0 { 100 } else { f.limit as i64 })
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(job_from_row).collect()
    }

    /// Lanes queued and merged since `since`, oldest first.
    pub async fn queue_events(&self, since: Ts) -> Result<Vec<(Ts, String, String)>> {
        let rows = sqlx::query(
            "SELECT ts, type, detail FROM events
             WHERE type IN ('queue.add', 'queue.merged', 'queue.shadow-verdict') AND ts >= ?1 ORDER BY id",
        )
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect())
    }

    /// When the first event of this type happened.
    pub async fn first_event(&self, kind: &str) -> Result<Option<Ts>> {
        Ok(
            sqlx::query_scalar("SELECT MIN(ts) FROM events WHERE type = ?1")
                .bind(kind)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    /// When one of these events happened last.
    pub async fn last_event(&self, kinds: &[&str]) -> Result<Option<Ts>> {
        let mut last = None;
        for k in kinds {
            let ts: Option<Ts> = sqlx::query_scalar("SELECT MAX(ts) FROM events WHERE type = ?1")
                .bind(k)
                .fetch_one(&self.pool)
                .await?;
            last = last.max(ts);
        }
        Ok(last)
    }

    /// Seconds of machine time each job used between `from` and `to`.
    pub async fn machine_time(&self, from: Ts, to: Ts) -> Result<Vec<(Job, JobMeta, i64)>> {
        let rows = sqlx::query(
            "SELECT job_id, SUM(MIN(COALESCE(finished, ?2), ?2) - MAX(started, ?1)) FROM tasks
             WHERE started IS NOT NULL AND started < ?2 AND COALESCE(finished, ?2) > ?1
             GROUP BY job_id",
        )
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in &rows {
            let row = sqlx::query(&format!("SELECT {JOB_COLS} FROM jobs WHERE id = ?1"))
                .bind(r.get::<String, _>(0))
                .fetch_one(&self.pool)
                .await?;
            let (job, meta) = job_from_row(&row)?;
            out.push((job, meta, r.get(1)));
        }
        Ok(out)
    }

    /// The last speed tests, newest first.
    pub async fn perf_jobs(&self) -> Result<Vec<(Job, JobMeta)>> {
        let rows = sqlx::query(&format!(
            "SELECT {JOB_COLS} FROM jobs WHERE kind = 'perf' ORDER BY created DESC, id DESC LIMIT 200"
        ))
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(job_from_row).collect()
    }

    /// Jobs that ran tests of a build key since `since`, newest first.
    pub async fn jobs_with_key(&self, key: &BuildKey, since: Ts) -> Result<Vec<JobId>> {
        let rows = sqlx::query(
            "SELECT DISTINCT job_id FROM tasks
             WHERE kind = 'test-shard' AND created >= ?2 AND json_extract(spec, '$.key') = ?1
             ORDER BY job_id DESC LIMIT 30",
        )
        .bind(key.as_str())
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|r| JobId::new(r.get::<String, _>(0)))
            .collect())
    }

    /// Commands that passed in a batch of the merge queue that passed.
    pub async fn passed_in_the_queue(&self) -> Result<std::collections::HashSet<String>> {
        let rows = sqlx::query(
            "SELECT DISTINCT c.name FROM jobs j
             JOIN tasks t ON t.job_id = j.id
             JOIN commands c ON c.task_id = t.id
             WHERE j.kind = 'queue-batch' AND j.verdict = 'pass' AND c.status = 'ok'",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// Finished queue-batch jobs whose verdict the merge queue has not been told.
    pub async fn unreported_queue_jobs(&self) -> Result<Vec<JobId>> {
        let rows = sqlx::query(
            "SELECT id, meta FROM jobs WHERE kind = 'queue-batch' AND state IN ('finished', 'cancelled') ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .filter(|r| {
                serde_json::from_str::<JobMeta>(&r.get::<String, _>(1))
                    .map(|m| !m.queue_reported)
                    .unwrap_or(false)
            })
            .map(|r| JobId::new(r.get::<String, _>(0)))
            .collect())
    }

    // ------------------------------------------------------------ commands

    /// Stores one ledger row. A resend replaces the same row.
    pub async fn save_command(
        &self,
        idx: u32,
        suite: Option<&str>,
        planned_host: Option<&MachineId>,
        r: &CommandResult,
    ) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT OR REPLACE INTO commands
                 (task_id, idx, attempt, name, suite, planned_host, ran_host, accel, rc, status, seconds,
                  prior_failures, detail, runs)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        )
        .bind(r.task.as_str())
        .bind(idx as i64)
        .bind(r.attempt as i64)
        .bind(&r.name)
        .bind(suite)
        .bind(planned_host.map(|m| m.as_str()))
        .bind(r.ran_host.as_str())
        .bind(r.accel.map(|a| wire_name(&a)))
        .bind(r.rc)
        .bind(wire_name(&r.status))
        .bind(r.seconds)
        .bind(r.prior_failures as i64)
        .bind(r.detail.as_deref())
        .bind(r.runs as i64)
        .execute(&self.pool))?;
        Ok(())
    }

    /// Every ledger row of a job, in task and command order.
    pub async fn commands_of_job(&self, job: &JobId) -> Result<Vec<CommandRow>> {
        let rows = sqlx::query(
            "SELECT c.task_id, c.name, c.suite, c.ran_host, c.accel, c.rc, c.status, c.seconds, c.attempt,
                    c.prior_failures, c.detail, c.runs
             FROM commands c JOIN tasks t ON t.id = c.task_id
             WHERE t.job_id = ?1 ORDER BY t.created, c.task_id, c.idx, c.attempt",
        )
        .bind(job.as_str())
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|r| CommandRow {
                task: TaskId::new(r.get::<String, _>(0)),
                suite: r.get(2),
                result: CommandResult {
                    task: TaskId::new(r.get::<String, _>(0)),
                    name: r.get(1),
                    status: from_wire::<CommandStatus>(&r.get::<String, _>(6))
                        .unwrap_or(CommandStatus::NotRun),
                    rc: r.get(5),
                    seconds: r.get::<Option<f64>, _>(7).unwrap_or(0.0),
                    ran_host: MachineId::new(r.get::<Option<String>, _>(3).unwrap_or_default()),
                    accel: r
                        .get::<Option<String>, _>(4)
                        .as_deref()
                        .and_then(from_wire::<Accel>),
                    attempt: r.get::<i64, _>(8) as u32,
                    prior_failures: r.get::<i64, _>(9) as u32,
                    detail: r.get(10),
                    runs: r.get::<i64, _>(11) as u32,
                },
            })
            .collect())
    }

    // ----------------------------------------------------------- durations

    pub async fn add_duration(&self, d: &DurationRow, ts: Ts) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT INTO durations (name, class, accel, seconds, ts) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(&d.name)
        .bind(&d.class)
        .bind(d.accel.map(|a| wire_name(&a)))
        .bind(d.seconds)
        .bind(ts)
        .execute(&self.pool))?;
        Ok(())
    }

    /// The whole duration history, oldest first.
    pub async fn durations(&self) -> Result<Vec<DurationRow>> {
        let rows = sqlx::query("SELECT name, class, accel, seconds FROM durations ORDER BY id")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .iter()
            .map(|r| DurationRow {
                name: r.get(0),
                class: r.get(1),
                accel: r
                    .get::<Option<String>, _>(2)
                    .as_deref()
                    .and_then(from_wire::<Accel>),
                seconds: r.get(3),
            })
            .collect())
    }

    /// Keeps the newest `keep` samples per (name, class, accel).
    pub async fn prune_durations(&self, keep: u32) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query(
                "DELETE FROM durations WHERE id IN (
                 SELECT id FROM (
                     SELECT id, ROW_NUMBER() OVER (
                         PARTITION BY name, class, IFNULL(accel, '') ORDER BY id DESC) AS n
                     FROM durations)
                 WHERE n > ?1)",
            )
            .bind(keep as i64)
            .execute(&self.pool)
        )?;
        Ok(())
    }

    // -------------------------------------------------------------- flakes

    pub async fn add_flake(
        &self,
        ts: Ts,
        job: &JobId,
        command: &str,
        arch: Arch,
        machine: Option<&MachineId>,
        (failures, tries): (u32, u32),
    ) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query(
                "INSERT INTO flakes (ts, job_id, command, arch, machine, failures, tries)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )
            .bind(ts)
            .bind(job.as_str())
            .bind(command)
            .bind(arch.as_str())
            .bind(machine.map(|m| m.as_str()))
            .bind(failures as i64)
            .bind(tries as i64)
            .execute(&self.pool)
        )?;
        Ok(())
    }

    /// The flake ledger per command and arch. `chronic_at` flaky-ok results
    /// since `week_ago` make a command chronic (design 8.6).
    pub async fn flakes(&self, week_ago: Ts, chronic_at: u32) -> Result<Vec<FlakeView>> {
        let rows = sqlx::query(
            "SELECT ts, job_id, command, arch, machine, failures, tries FROM flakes ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut map: BTreeMap<(String, String), FlakeView> = BTreeMap::new();
        for r in &rows {
            let ts: Ts = r.get(0);
            let command: String = r.get(2);
            let arch_s: String = r.get(3);
            let Ok(arch) = arch_s.parse::<Arch>() else {
                continue;
            };
            let e = map
                .entry((command.clone(), arch_s))
                .or_insert_with(|| FlakeView {
                    command,
                    arch,
                    count_7d: 0,
                    total: 0,
                    last: ts,
                    chronic: false,
                    hosts: Vec::new(),
                    last_job: None,
                    last_tries: 0,
                    last_failures: 0,
                });
            e.last_failures = r.get::<i64, _>(5) as u32;
            e.last_tries = r.get::<i64, _>(6) as u32;
            e.total += 1;
            if ts >= week_ago {
                e.count_7d += 1;
            }
            e.last = e.last.max(ts);
            e.last_job = Some(JobId::new(r.get::<String, _>(1)));
            if let Some(m) = r.get::<Option<String>, _>(4) {
                let m = MachineId::new(m);
                if !e.hosts.contains(&m) {
                    e.hosts.push(m);
                }
            }
        }
        let mut out: Vec<FlakeView> = map
            .into_values()
            .map(|mut f| {
                f.chronic = f.count_7d >= chronic_at;
                f
            })
            .collect();
        out.sort_by(|a, b| b.count_7d.cmp(&a.count_7d).then(a.command.cmp(&b.command)));
        Ok(out)
    }

    /// Tries and failures per machine, since `since`, of every command that
    /// failed at least once. The most one-sided first.
    pub async fn machine_flakes(&self, since: Ts) -> Result<Vec<MachineFlakes>> {
        let rows = sqlx::query(
            "SELECT c.name, t.arch, c.ran_host,
                    SUM(c.prior_failures + (c.status IN ('fail', 'timeout'))),
                    SUM(c.prior_failures + 1)
             FROM tasks t JOIN commands c ON c.task_id = t.id
             WHERE t.created >= ?1 AND t.kind = 'test-shard'
               AND c.status IN ('ok', 'fail', 'timeout') AND c.ran_host <> ''
               AND json_extract(t.meta, '$.taken_from') IS NULL
             GROUP BY 1, 2, 3 ORDER BY 1, 2, 3",
        )
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        let mut map: BTreeMap<(String, String), MachineFlakes> = BTreeMap::new();
        for r in &rows {
            let (command, arch): (String, String) = (r.get(0), r.get(1));
            let Ok(a) = arch.parse::<Arch>() else {
                continue;
            };
            map.entry((command.clone(), arch))
                .or_insert_with(|| MachineFlakes {
                    command,
                    arch: a,
                    hosts: Vec::new(),
                    never: Vec::new(),
                })
                .hosts
                .push(HostTries {
                    machine: MachineId::new(r.get::<String, _>(2)),
                    failures: r.get::<i64, _>(3) as u32,
                    tries: r.get::<i64, _>(4) as u32,
                });
        }
        let mut out: Vec<MachineFlakes> = map
            .into_values()
            .filter(|f| f.hosts.iter().any(|h| h.failures > 0))
            .collect();
        out.sort_by_key(|f| {
            let bad = f.hosts.iter().filter(|h| h.failures > 0).count();
            let failures: u32 = f.hosts.iter().map(|h| h.failures).sum();
            (
                bad != 1 || f.hosts.len() == 1,
                std::cmp::Reverse(failures),
                f.command.clone(),
            )
        });
        Ok(out)
    }

    /// Per day and machine since `since`: tries, and the failed ones of
    /// commands that passed on another try of their job, by cause.
    pub async fn flake_days(&self, since: Ts) -> Result<Vec<FlakeDay>> {
        let rows = sqlx::query(
            "SELECT day, host, SUM(prior + 1), SUM(passed * (prior + bad)),
                    SUM(passed * bad * stall), SUM(passed * bad * (NOT stall) * died),
                    SUM(passed * bad * (NOT stall) * (NOT died) * late)
             FROM (
               SELECT t.created - t.created % 86400 AS day, c.ran_host AS host,
                      c.prior_failures AS prior, c.status <> 'ok' AS bad,
                      c.status = 'timeout' AS late,
                      instr(coalesce(c.detail, ''), ?2) > 0 AS stall,
                      instr(coalesce(c.detail, ''), ?3) > 0 AS died,
                      MAX(c.status = 'ok') OVER (PARTITION BY t.job_id, t.leg, c.name) AS passed
               FROM tasks t JOIN commands c ON c.task_id = t.id
               WHERE t.created >= ?1 AND t.kind = 'test-shard'
                 AND c.status IN ('ok', 'fail', 'timeout') AND c.ran_host <> ''
                 AND json_extract(t.meta, '$.taken_from') IS NULL)
             GROUP BY 1, 2 ORDER BY 1, 2",
        )
        .bind(since)
        .bind(HOST_STALL)
        .bind(QEMU_DIED)
        .fetch_all(&self.pool)
        .await?;
        let n = |r: &sqlx::sqlite::SqliteRow, i: usize| r.get::<i64, _>(i) as u32;
        Ok(rows
            .iter()
            .map(|r| FlakeDay {
                day: r.get(0),
                machine: MachineId::new(r.get::<String, _>(1)),
                tries: n(r, 2),
                flaky: n(r, 3),
                host_stall: n(r, 4),
                qemu_died: n(r, 5),
                time_limit: n(r, 6),
            })
            .collect())
    }

    /// Tries and failures of one command per machine since `since`, and the
    /// jobs in which it failed there and passed on another machine.
    pub async fn tries_of_command(
        &self,
        command: &str,
        arch: Arch,
        since: Ts,
    ) -> Result<Vec<(HostTries, Vec<String>)>> {
        let rows = sqlx::query(
            "SELECT c.ran_host,
                    SUM(c.prior_failures + (c.status IN ('fail', 'timeout'))),
                    SUM(c.prior_failures + 1)
             FROM commands c JOIN tasks t ON c.task_id = t.id
             WHERE c.name = ?1 AND t.arch = ?2 AND t.created >= ?3 AND t.kind = 'test-shard'
               AND c.status IN ('ok', 'fail', 'timeout') AND c.ran_host <> ''
               AND json_extract(t.meta, '$.taken_from') IS NULL
             GROUP BY 1 ORDER BY 1",
        )
        .bind(command)
        .bind(arch.as_str())
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        let jobs = sqlx::query(
            "SELECT DISTINCT machine, job_id FROM flakes
             WHERE command = ?1 AND arch = ?2 AND ts >= ?3 AND machine IS NOT NULL",
        )
        .bind(command)
        .bind(arch.as_str())
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        let jobs: Vec<(String, String)> = jobs.iter().map(|r| (r.get(0), r.get(1))).collect();
        Ok(rows
            .iter()
            .map(|r| {
                let machine: String = r.get(0);
                let mine = jobs.iter().filter(|(m, _)| *m == machine);
                let mine = mine.map(|(_, j)| j.clone()).collect();
                let h = HostTries {
                    machine: MachineId::new(machine),
                    failures: r.get::<i64, _>(1) as u32,
                    tries: r.get::<i64, _>(2) as u32,
                };
                (h, mine)
            })
            .collect())
    }

    // ---------------------------------------------------------- build keys

    /// Records a key with its input list. The first list of a key stays.
    pub async fn save_build_key(&self, key: &BuildKey, inputs: &[KeyInput], ts: Ts) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query(
                "INSERT INTO build_keys (key, inputs, created) VALUES (?1, ?2, ?3)
             ON CONFLICT (key) DO UPDATE SET inputs = ?2 WHERE inputs = '[]' AND ?2 <> '[]'",
            )
            .bind(key.as_str())
            .bind(serde_json::to_string(inputs)?)
            .bind(ts)
            .execute(&self.pool)
        )?;
        Ok(())
    }

    pub async fn build_key_inputs(&self, key: &BuildKey) -> Result<Option<Vec<KeyInput>>> {
        let s: Option<String> = sqlx::query_scalar("SELECT inputs FROM build_keys WHERE key = ?1")
            .bind(key.as_str())
            .fetch_optional(&self.pool)
            .await?;
        Ok(s.map(|s| serde_json::from_str(&s).unwrap_or_default()))
    }

    // ------------------------------------------------------ host artifacts

    pub async fn save_host_artifact(
        &self,
        machine: &MachineId,
        key: &BuildKey,
        arch: Arch,
        board: Option<&str>,
        record: Option<&ArtifactRecord>,
        ts: Ts,
    ) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query(
                "INSERT OR REPLACE INTO host_artifacts (machine, key, arch, board, record, ts)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )
            .bind(machine.as_str())
            .bind(key.as_str())
            .bind(arch.as_str())
            .bind(board.unwrap_or(""))
            .bind(match record {
                Some(r) => Some(serde_json::to_string(r)?),
                None => None,
            })
            .bind(ts)
            .execute(&self.pool)
        )?;
        Ok(())
    }

    pub async fn drop_host_artifact(
        &self,
        machine: &MachineId,
        key: &BuildKey,
        arch: Arch,
        board: Option<&str>,
    ) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "DELETE FROM host_artifacts WHERE machine = ?1 AND key = ?2 AND arch = ?3 AND board = ?4",
        )
        .bind(machine.as_str())
        .bind(key.as_str())
        .bind(arch.as_str())
        .bind(board.unwrap_or(""))
        .execute(&self.pool))?;
        Ok(())
    }

    /// `(machine, key, arch, board, record, ts)` of every host artifact.
    #[allow(clippy::type_complexity)]
    pub async fn host_artifacts(
        &self,
        key: Option<&BuildKey>,
    ) -> Result<
        Vec<(
            MachineId,
            BuildKey,
            Arch,
            Option<String>,
            Option<ArtifactRecord>,
            Ts,
        )>,
    > {
        let rows = sqlx::query(
            "SELECT machine, key, arch, board, record, ts FROM host_artifacts
             WHERE (?1 IS NULL OR key = ?1) ORDER BY machine, key",
        )
        .bind(key.map(|k| k.as_str()))
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for r in &rows {
            let Ok(arch) = r.get::<String, _>(2).parse::<Arch>() else {
                continue;
            };
            let board: String = r.get(3);
            out.push((
                MachineId::new(r.get::<String, _>(0)),
                BuildKey::new(r.get::<String, _>(1)),
                arch,
                (!board.is_empty()).then_some(board),
                r.get::<Option<String>, _>(4)
                    .and_then(|s| serde_json::from_str(&s).ok()),
                r.get(5),
            ));
        }
        Ok(out)
    }

    pub async fn host_artifact_views(&self, key: &BuildKey) -> Result<Vec<HostArtifact>> {
        Ok(self
            .host_artifacts(Some(key))
            .await?
            .into_iter()
            .filter_map(|(machine, _, _, _, record, ts)| {
                record.map(|record| HostArtifact {
                    machine,
                    ts,
                    record,
                })
            })
            .collect())
    }

    // ------------------------------------------------------ store artifacts

    /// Marks an artifact complete in the store's index.
    pub async fn save_artifact(&self, rec: &ArtifactRecord, ts: Ts) -> Result<()> {
        self.save_build_key(&rec.key, &[], ts).await?;
        let size: u64 = rec.files.iter().map(|f| f.size).sum();
        crate::durable!(self, sqlx::query(
            "INSERT INTO artifacts (key, arch, board, kind, size, built_on, files, gc_state, created, last_used)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'live', ?8, ?8)
             ON CONFLICT (key, arch, board, kind) DO UPDATE SET size = ?5, built_on = ?6, files = ?7,
                 gc_state = CASE gc_state WHEN 'pinned' THEN 'pinned' ELSE 'live' END, last_used = ?8",
        )
        .bind(rec.key.as_str())
        .bind(rec.arch.as_str())
        .bind(rec.board.as_deref().unwrap_or(""))
        .bind(wire_name(&rec.kind))
        .bind(size as i64)
        .bind(rec.built_on.as_str())
        .bind(serde_json::to_string(rec)?)
        .bind(ts)
        .execute(&self.pool))?;
        Ok(())
    }

    pub async fn artifacts(
        &self,
        key: Option<&str>,
        arch: Option<&str>,
    ) -> Result<Vec<StoredArtifact>> {
        let rows = sqlx::query(
            "SELECT key, arch, board, kind, size, built_on, files, gc_state, created, last_used
             FROM artifacts
             WHERE (?1 IS NULL OR key LIKE ?1 || '%') AND (?2 IS NULL OR arch = ?2)
             ORDER BY created DESC, key",
        )
        .bind(key)
        .bind(arch)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::new();
        for r in &rows {
            let Ok(arch) = r.get::<String, _>(1).parse::<Arch>() else {
                continue;
            };
            let board: String = r.get(2);
            let record: Option<ArtifactRecord> = serde_json::from_str(&r.get::<String, _>(6)).ok();
            out.push(StoredArtifact {
                view: ArtifactView {
                    key: BuildKey::new(r.get::<String, _>(0)),
                    arch,
                    board: (!board.is_empty()).then_some(board),
                    kind: from_wire::<ArtifactKind>(&r.get::<String, _>(3))
                        .unwrap_or(ArtifactKind::ImageSet),
                    size: r.get::<i64, _>(4) as u64,
                    built_on: r.get::<Option<String>, _>(5).map(MachineId::from),
                    files: record.as_ref().map_or(0, |x| x.files.len() as u32),
                    gc_state: r.get(7),
                    created: r.get(8),
                    last_used: r.get(9),
                },
                record,
            });
        }
        Ok(out)
    }

    pub async fn set_artifact_gc(
        &self,
        key: &BuildKey,
        arch: Option<Arch>,
        board: Option<&str>,
        gc_state: &str,
    ) -> Result<u64> {
        let res = crate::durable!(
            self,
            sqlx::query(
                "UPDATE artifacts SET gc_state = ?4
             WHERE key = ?1 AND (?2 IS NULL OR arch = ?2) AND (?3 IS NULL OR board = ?3)",
            )
            .bind(key.as_str())
            .bind(arch.map(|a| a.as_str()))
            .bind(board)
            .bind(gc_state)
            .execute(&self.pool)
        )?;
        Ok(res.rows_affected())
    }

    pub async fn touch_artifact(
        &self,
        key: &BuildKey,
        arch: Arch,
        board: &str,
        ts: Ts,
    ) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query(
                "UPDATE artifacts SET last_used = ?4 WHERE key = ?1 AND arch = ?2 AND board = ?3",
            )
            .bind(key.as_str())
            .bind(arch.as_str())
            .bind(board)
            .bind(ts)
            .execute(&self.pool)
        )?;
        Ok(())
    }

    pub async fn add_main_key(&self, key: &BuildKey, arch: Arch, sha: &str, ts: Ts) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("INSERT INTO main_keys (key, arch, sha, ts) VALUES (?1, ?2, ?3, ?4)")
                .bind(key.as_str())
                .bind(arch.as_str())
                .bind(sha)
                .bind(ts)
                .execute(&self.pool)
        )?;
        Ok(())
    }

    /// The last `n` distinct keys of main per architecture.
    pub async fn main_keys(&self, n: u32) -> Result<Vec<BuildKey>> {
        let rows = sqlx::query("SELECT key, arch FROM main_keys ORDER BY id DESC")
            .fetch_all(&self.pool)
            .await?;
        let mut per_arch: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for r in &rows {
            let key: String = r.get(0);
            let v = per_arch.entry(r.get::<String, _>(1)).or_default();
            if !v.contains(&key) && v.len() < n as usize {
                v.push(key);
            }
        }
        Ok(per_arch
            .into_values()
            .flatten()
            .map(BuildKey::new)
            .collect())
    }

    // -------------------------------------------------------------- leases

    pub async fn save_lease(&self, l: &LeaseRow) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT INTO leases (resource, holder, machine, expires, renewals) VALUES (?1, ?2, ?3, ?4, 0)
             ON CONFLICT (resource) DO UPDATE SET holder = ?2, expires = ?4, renewals = renewals + 1",
        )
        .bind(&l.resource)
        .bind(l.holder.as_str())
        .bind(l.machine.as_str())
        .bind(l.expires)
        .execute(&self.pool))?;
        Ok(())
    }

    pub async fn drop_lease(&self, resource: &str) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("DELETE FROM leases WHERE resource = ?1")
                .bind(resource)
                .execute(&self.pool)
        )?;
        Ok(())
    }

    pub async fn leases(&self) -> Result<Vec<LeaseRow>> {
        let rows = sqlx::query("SELECT resource, holder, machine, expires FROM leases")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .iter()
            .filter_map(|r| {
                let resource: String = r.get(0);
                let kind = match resource.split(':').next() {
                    Some("quiet") => Exclusive::Quiet,
                    Some("device") => Exclusive::Device,
                    _ => return None,
                };
                Some(LeaseRow {
                    resource,
                    kind,
                    holder: TaskId::new(r.get::<String, _>(1)),
                    machine: MachineId::new(r.get::<Option<String>, _>(2)?),
                    expires: r.get(3),
                })
            })
            .collect())
    }

    pub async fn task_exists(&self, task: &TaskId) -> Result<bool> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks WHERE id = ?1")
            .bind(task.as_str())
            .fetch_one(&self.pool)
            .await?;
        Ok(n > 0)
    }

    /// True when this `(machine, seq)` is already stored.
    pub async fn seq_seen(&self, machine: &MachineId, seq: u64) -> Result<bool> {
        let n: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM worker_seq WHERE machine = ?1 AND seq = ?2")
                .bind(machine.as_str())
                .bind(seq as i64)
                .fetch_one(&self.pool)
                .await?;
        Ok(n > 0)
    }

    // ---------------------------------------------------------------- logs

    pub async fn log_row(&self, task: &TaskId) -> Result<Option<LogRow>> {
        let r = sqlx::query(
            "SELECT path, bytes, lines, closed FROM logs WHERE task_id = ?1 AND attempt = 1",
        )
        .bind(task.as_str())
        .fetch_optional(&self.pool)
        .await?;
        Ok(r.map(|r| LogRow {
            task: task.clone(),
            path: r.get(0),
            bytes: r.get::<i64, _>(1) as u64,
            lines: r.get::<i64, _>(2) as u64,
            closed: r.get(3),
        }))
    }

    pub async fn save_log_row(&self, l: &LogRow, ts: Ts) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT INTO logs (task_id, attempt, path, bytes, lines, updated, closed)
             VALUES (?1, 1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT (task_id, attempt) DO UPDATE SET bytes = ?3, lines = ?4, updated = ?5, closed = ?6",
        )
        .bind(l.task.as_str())
        .bind(&l.path)
        .bind(l.bytes as i64)
        .bind(l.lines as i64)
        .bind(ts)
        .bind(l.closed)
        .execute(&self.pool))?;
        Ok(())
    }

    pub async fn close_log(&self, task: &TaskId, ts: Ts) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("UPDATE logs SET closed = 1, updated = ?2 WHERE task_id = ?1")
                .bind(task.as_str())
                .bind(ts)
                .execute(&self.pool)
        )?;
        Ok(())
    }
}
