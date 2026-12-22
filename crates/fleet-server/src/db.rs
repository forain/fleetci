//! SQLite state (design section 6): WAL mode, embedded migrations.
//!
//! The `events` table is append-only. This module has no code path that
//! updates or deletes an event, and the schema carries triggers that abort
//! any such statement.

use crate::config::MachineConfig;
use anyhow::{Context, Result};
use fleet_proto::{Event, JobId, MachineId, MachineInfo, Snapshot, TaskId, Ts};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Row, SqlitePool};
use std::path::Path;
use std::time::Duration;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// Snapshots stay at full resolution for this long.
pub const SNAPSHOT_FULL_RES_S: i64 = 24 * 3600;
/// Downsampled snapshots (one per minute) are kept for this long.
pub const SNAPSHOT_KEEP_S: i64 = 30 * 24 * 3600;
/// Stored idempotent answers are kept for this long.
pub const IDEMPOTENCY_KEEP_S: i64 = 7 * 24 * 3600;

#[derive(Clone)]
pub struct Db {
    pub(crate) pool: SqlitePool,
    /// What writes do when the disk is full.
    pub room: std::sync::Arc<crate::disk::Room>,
}

/// The runtime columns of a `machines` row: what must survive a restart.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MachineRow {
    pub info: Option<MachineInfo>,
    pub last_seen: Option<Ts>,
    pub online: bool,
    pub offline_since: Option<Ts>,
    pub offline_alerted: bool,
    pub drain_reason: Option<String>,
    pub quarantine_reason: Option<String>,
    pub needs_upgrade: bool,
    pub away_reason: Option<String>,
}

/// An event before the database gave it an id.
#[derive(Clone, Debug)]
pub struct NewEvent {
    pub ts: Ts,
    pub kind: String,
    pub machine: Option<MachineId>,
    pub job: Option<JobId>,
    pub task: Option<TaskId>,
    pub actor: String,
    pub detail: serde_json::Value,
}

/// Filter of [`Db::events`]. All set fields must match.
#[derive(Clone, Debug, Default)]
pub struct EventFilter {
    /// Only events at or after this time.
    pub since: Option<Ts>,
    /// Only events with a larger id (a stream cursor). Results then come
    /// oldest first from the cursor; otherwise the newest `limit` are returned.
    pub after: Option<u64>,
    /// Substring of the dotted type (`machine`, `flag-set`, `alert.`).
    pub kind: Option<String>,
    pub machine: Option<MachineId>,
    pub limit: u32,
}

/// A stored answer of a mutating API call.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredResponse {
    pub method: String,
    pub path: String,
    pub actor: String,
    pub status: u16,
    pub body: String,
}

impl Db {
    /// Opens (and creates) the database file and applies the migrations.
    pub async fn open(path: &Path) -> Result<Self> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(10));
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(opts)
            .await
            .with_context(|| format!("opening database {}", path.display()))?;
        MIGRATOR.run(&pool).await.context("applying migrations")?;
        let room = std::sync::Arc::new(crate::disk::Room::new(path));
        Ok(Self { pool, room })
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Cheap liveness check for `/health`.
    pub async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    /// Names of all user tables (for `/health` and tests).
    pub async fn table_names(&self) -> Result<Vec<String>> {
        let rows = sqlx::query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_sqlx_%' ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(|r| r.get::<String, _>(0)).collect())
    }

    // ------------------------------------------------------------ machines

    /// Writes the config-owned columns of every configured machine, creating
    /// rows as needed. Runtime columns are left alone.
    pub async fn sync_machines(&self, machines: &[MachineConfig]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for m in machines {
            sqlx::query(
                "INSERT INTO machines (name, arch, tags, policy) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (name) DO UPDATE SET arch = ?2, tags = ?3, policy = ?4",
            )
            .bind(m.name.as_str())
            .bind(m.arch.as_str())
            .bind(serde_json::to_string(&m.tags)?)
            .bind(serde_json::to_string(&m.policy)?)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn load_machine(&self, name: &MachineId) -> Result<Option<MachineRow>> {
        let row = sqlx::query(
            "SELECT info, last_seen, online, offline_since, offline_alerted, drained, drain_reason,
                    quarantined, quarantine_reason, needs_upgrade, away_reason
             FROM machines WHERE name = ?1",
        )
        .bind(name.as_str())
        .fetch_optional(&self.pool)
        .await?;
        let Some(r) = row else { return Ok(None) };
        let info: Option<String> = r.get(0);
        let drained: bool = r.get(5);
        let quarantined: bool = r.get(7);
        Ok(Some(MachineRow {
            info: info.and_then(|s| serde_json::from_str(&s).ok()),
            last_seen: r.get(1),
            online: r.get(2),
            offline_since: r.get(3),
            offline_alerted: r.get(4),
            drain_reason: drained.then(|| r.get::<Option<String>, _>(6).unwrap_or_default()),
            quarantine_reason: quarantined
                .then(|| r.get::<Option<String>, _>(8).unwrap_or_default()),
            needs_upgrade: r.get(9),
            away_reason: r.get(10),
        }))
    }

    /// Stores the runtime columns of one machine.
    pub async fn save_machine(&self, name: &MachineId, row: &MachineRow) -> Result<()> {
        let info = match &row.info {
            Some(i) => Some(serde_json::to_string(i)?),
            None => None,
        };
        crate::durable!(
            self,
            sqlx::query(
                "UPDATE machines SET info = ?2, last_seen = ?3, online = ?4, offline_since = ?5,
                    offline_alerted = ?6, drained = ?7, drain_reason = ?8, quarantined = ?9,
                    quarantine_reason = ?10, needs_upgrade = ?11, away_reason = ?12
             WHERE name = ?1",
            )
            .bind(name.as_str())
            .bind(info.as_deref())
            .bind(row.last_seen)
            .bind(row.online)
            .bind(row.offline_since)
            .bind(row.offline_alerted)
            .bind(row.drain_reason.is_some())
            .bind(row.drain_reason.as_deref())
            .bind(row.quarantine_reason.is_some())
            .bind(row.quarantine_reason.as_deref())
            .bind(row.needs_upgrade)
            .bind(row.away_reason.as_deref())
            .execute(&self.pool)
        )?;
        Ok(())
    }

    /// Only the heartbeat time: the hot path of every heartbeat.
    pub async fn touch_machine(&self, name: &MachineId, ts: Ts) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("UPDATE machines SET last_seen = ?2 WHERE name = ?1")
                .bind(name.as_str())
                .bind(ts)
                .execute(&self.pool)
        )?;
        Ok(())
    }

    // ----------------------------------------------------------- snapshots

    /// Stores a heartbeat sample under the server's receive time.
    pub async fn insert_snapshot(&self, received: Ts, snap: &Snapshot) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("INSERT OR REPLACE INTO snapshots (machine, ts, data) VALUES (?1, ?2, ?3)")
                .bind(snap.machine.as_str())
                .bind(received)
                .bind(serde_json::to_string(snap)?)
                .execute(&self.pool)
        )?;
        Ok(())
    }

    pub async fn latest_snapshot(&self, machine: &MachineId) -> Result<Option<Snapshot>> {
        let row =
            sqlx::query("SELECT data FROM snapshots WHERE machine = ?1 ORDER BY ts DESC LIMIT 1")
                .bind(machine.as_str())
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.and_then(|r| serde_json::from_str(&r.get::<String, _>(0)).ok()))
    }

    /// Samples received at or after `since`, oldest first. With more than
    /// `limit` matches the newest `limit` are returned.
    /// Free MB of a machine's work disk over a stretch of time.
    pub async fn free_disk(&self, name: &MachineId, from: Ts, to: Ts) -> Result<Vec<(Ts, u64)>> {
        let rows = sqlx::query(
            "SELECT ts, json_extract(data, '$.disks[0].free_mb') FROM snapshots
             WHERE machine = ?1 AND ts BETWEEN ?2 AND ?3 ORDER BY ts",
        )
        .bind(name.as_str())
        .bind(from)
        .bind(to)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .filter_map(|r| Some((r.get(0), r.get::<Option<i64>, _>(1)? as u64)))
            .collect())
    }

    pub async fn snapshots_since(
        &self,
        machine: &MachineId,
        since: Ts,
        limit: u32,
    ) -> Result<Vec<Snapshot>> {
        let rows = sqlx::query(
            "SELECT data FROM snapshots WHERE machine = ?1 AND ts >= ?2 ORDER BY ts DESC LIMIT ?3",
        )
        .bind(machine.as_str())
        .bind(since)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;
        let mut out: Vec<Snapshot> = rows
            .iter()
            .filter_map(|r| serde_json::from_str(&r.get::<String, _>(0)).ok())
            .collect();
        out.reverse();
        Ok(out)
    }

    pub async fn snapshot_count(&self, machine: &MachineId) -> Result<u64> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM snapshots WHERE machine = ?1")
            .bind(machine.as_str())
            .fetch_one(&self.pool)
            .await?;
        Ok(n as u64)
    }

    /// The retention job: drops samples older than 30 days and thins those
    /// older than 24 h to the first sample of each minute. `thin_from` bounds
    /// the range to thin (pass 0 for everything, or the previous run's
    /// returned cut to skip what is already thin). Returns the new cut.
    pub async fn downsample_snapshots(&self, now: Ts, thin_from: Ts) -> Result<Ts> {
        let cut_keep = now - SNAPSHOT_KEEP_S;
        let cut_full = (now - SNAPSHOT_FULL_RES_S).div_euclid(60) * 60;
        let from = thin_from.max(cut_keep).div_euclid(60) * 60;
        crate::durable!(
            self,
            sqlx::query("DELETE FROM snapshots WHERE ts < ?1")
                .bind(cut_keep)
                .execute(&self.pool)
        )?;
        if from < cut_full {
            crate::durable!(
                self,
                sqlx::query(
                    "DELETE FROM snapshots
                 WHERE ts >= ?1 AND ts < ?2
                   AND (machine, ts) NOT IN (
                       SELECT machine, MIN(ts) FROM snapshots
                       WHERE ts >= ?1 AND ts < ?2
                       GROUP BY machine, ts / 60)",
                )
                .bind(from)
                .bind(cut_full)
                .execute(&self.pool)
            )?;
        }
        Ok(cut_full)
    }

    // -------------------------------------------------------------- events

    /// Appends one audit event and returns it with its id.
    pub async fn append_event(&self, ev: NewEvent) -> Result<Event> {
        let res = crate::durable!(self, sqlx::query(
            "INSERT INTO events (ts, type, machine, job, task, actor, detail) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(ev.ts)
        .bind(&ev.kind)
        .bind(ev.machine.as_ref().map(|m| m.as_str()))
        .bind(ev.job.as_ref().map(|m| m.as_str()))
        .bind(ev.task.as_ref().map(|m| m.as_str()))
        .bind(&ev.actor)
        .bind(serde_json::to_string(&ev.detail)?)
        .execute(&self.pool))?;
        Ok(Event {
            id: res.last_insert_rowid() as u64,
            ts: ev.ts,
            kind: ev.kind,
            machine: ev.machine,
            job: ev.job,
            task: ev.task,
            actor: ev.actor,
            detail: ev.detail,
        })
    }

    /// The newest events matching the filter, oldest first.
    pub async fn recent_events(&self, f: &EventFilter) -> Result<Vec<Event>> {
        let mut f = f.clone();
        f.after = None;
        let mut list = self.events(&f).await?;
        list.sort_by_key(|e| e.id);
        Ok(list)
    }

    /// Reads events, oldest first.
    pub async fn events(&self, f: &EventFilter) -> Result<Vec<Event>> {
        let order = if f.after.is_some() { "ASC" } else { "DESC" };
        let sql = format!(
            "SELECT id, ts, type, machine, job, task, actor, detail FROM events
             WHERE (?1 IS NULL OR ts >= ?1)
               AND (?2 IS NULL OR id > ?2)
               AND (?3 IS NULL OR instr(type, ?3) > 0)
               AND (?4 IS NULL OR machine = ?4)
             ORDER BY id {order} LIMIT ?5"
        );
        let rows = sqlx::query(&sql)
            .bind(f.since)
            .bind(f.after.map(|a| a as i64))
            .bind(f.kind.as_deref().filter(|k| !k.is_empty()))
            .bind(f.machine.as_ref().map(|m| m.as_str()))
            .bind(if f.limit == 0 { 1000 } else { f.limit as i64 })
            .fetch_all(&self.pool)
            .await?;
        let mut out: Vec<Event> = rows
            .iter()
            .map(|r| Event {
                id: r.get::<i64, _>(0) as u64,
                ts: r.get(1),
                kind: r.get(2),
                machine: r.get::<Option<String>, _>(3).map(MachineId::from),
                job: r.get::<Option<String>, _>(4).map(JobId::from),
                task: r.get::<Option<String>, _>(5).map(TaskId::from),
                actor: r.get(6),
                detail: serde_json::from_str(&r.get::<String, _>(7))
                    .unwrap_or(serde_json::Value::Null),
            })
            .collect();
        if f.after.is_none() {
            out.reverse();
        }
        Ok(out)
    }

    // ---------------------------------------------------------- worker seq

    /// Persists a seq-carrying worker message. Returns false when this
    /// `(machine, seq)` was already stored: the caller then only re-acks.
    pub async fn record_seq(
        &self,
        machine: &MachineId,
        seq: u64,
        received: Ts,
        kind: &str,
        msg: &str,
    ) -> Result<bool> {
        let res = crate::durable!(self, sqlx::query(
            "INSERT OR IGNORE INTO worker_seq (machine, seq, received, kind, msg) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(machine.as_str())
        .bind(seq as i64)
        .bind(received)
        .bind(kind)
        .bind(msg)
        .execute(&self.pool))?;
        Ok(res.rows_affected() == 1)
    }

    /// The highest stored seq of a machine (0 when none).
    pub async fn max_seq(&self, machine: &MachineId) -> Result<u64> {
        let n: Option<i64> =
            sqlx::query_scalar("SELECT MAX(seq) FROM worker_seq WHERE machine = ?1")
                .bind(machine.as_str())
                .fetch_one(&self.pool)
                .await?;
        Ok(n.unwrap_or(0) as u64)
    }

    pub async fn seq_count(&self, machine: &MachineId) -> Result<u64> {
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM worker_seq WHERE machine = ?1")
            .bind(machine.as_str())
            .fetch_one(&self.pool)
            .await?;
        Ok(n as u64)
    }

    // --------------------------------------------------------------- tasks

    /// True when the server still wants `task` to run on `machine`: it is
    /// placed there and has not finished. Nothing creates tasks before P1,
    /// so until then every task a worker reports is unwanted.
    pub async fn task_wanted_on(&self, task: &TaskId, machine: &MachineId) -> Result<bool> {
        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tasks WHERE id = ?1 AND machine = ?2 AND finished IS NULL",
        )
        .bind(task.as_str())
        .bind(machine.as_str())
        .fetch_one(&self.pool)
        .await?;
        Ok(n > 0)
    }

    // --------------------------------------------------------- idempotency

    pub async fn idempotency_get(&self, key: &str) -> Result<Option<StoredResponse>> {
        let row =
            sqlx::query("SELECT method, path, actor, status, body FROM idempotency WHERE key = ?1")
                .bind(key)
                .fetch_optional(&self.pool)
                .await?;
        Ok(row.map(|r| StoredResponse {
            method: r.get(0),
            path: r.get(1),
            actor: r.get(2),
            status: r.get::<i64, _>(3) as u16,
            body: r.get(4),
        }))
    }

    /// Stores the answer of a call. The first writer of a key wins.
    pub async fn idempotency_put(
        &self,
        key: &str,
        created: Ts,
        resp: &StoredResponse,
    ) -> Result<()> {
        crate::durable!(self, sqlx::query(
            "INSERT OR IGNORE INTO idempotency (key, method, path, actor, status, body, created)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .bind(key)
        .bind(&resp.method)
        .bind(&resp.path)
        .bind(&resp.actor)
        .bind(resp.status as i64)
        .bind(&resp.body)
        .bind(created)
        .execute(&self.pool))?;
        Ok(())
    }

    pub async fn purge_idempotency(&self, now: Ts) -> Result<()> {
        crate::durable!(
            self,
            sqlx::query("DELETE FROM idempotency WHERE created < ?1")
                .bind(now - IDEMPOTENCY_KEEP_S)
                .execute(&self.pool)
        )?;
        Ok(())
    }
}
