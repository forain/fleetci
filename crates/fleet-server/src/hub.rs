//! The worker hub: the registry of connected workers and the state machine
//! of every configured machine (design sections 9 and 10.2).
//!
//! Every state transition is written to the append-only event log and
//! broadcast to the SSE streams. All mutations run under one async mutex and
//! persist before they return, so a restart resumes from the database.

use crate::clock::Clock;
use crate::config::{MachineConfig, ServerConfig};
use crate::db::{Db, EventFilter, MachineRow, NewEvent};
use crate::engine::Engine;
use crate::mq::MqState;
use anyhow::Result;
use fleet_proto::JobId;
use fleet_proto::{
    Event, HealthFlag, MachineId, MachineInfo, MachineState, MachineView, ServerMsg, Snapshot,
    TaskId, Ts, WorkerMsg, OFFLINE_AFTER_S, PROTO_VERSION,
};
use fleet_web::{Alert, AlertLevel};
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, watch, Mutex};

/// A machine offline (and not away on purpose) for this long raises an alert
/// (design 9).
pub const OFFLINE_ALERT_S: i64 = 30 * 60;
/// How often [`Core::tick`] runs the retention job.
pub const RETENTION_EVERY_S: i64 = 600;

/// Who is on the other end of a worker connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Peer {
    /// The CN of a client certificate verified against the private CA.
    Cert { cn: String },
    /// `--insecure-workers` (loopback only): the machine id of the `Hello`
    /// is taken on trust. It must still be a configured machine.
    Insecure,
}

/// Why a `Hello` was refused. The text goes to the worker in `Refused`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal(pub String);

/// A registered connection: what the transport loop needs.
pub struct Registered {
    pub machine: MachineId,
    /// Identifies this connection; a newer connection of the same machine
    /// supersedes it.
    pub generation: u64,
    pub welcome: ServerMsg,
    /// Messages the hub pushes to this worker. Closed when the connection is
    /// superseded or dropped by the hub.
    pub outbox: mpsc::UnboundedReceiver<ServerMsg>,
}

/// What the transport loop does after one worker message.
#[derive(Debug, PartialEq)]
pub enum Handled {
    Continue,
    Reply(ServerMsg),
    /// Close the connection.
    Close,
}

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("no machine named {0:?}")]
    UnknownMachine(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// `/health` body.
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct Health {
    pub ok: bool,
    pub now: Ts,
    pub started: Ts,
    pub version: String,
    pub proto: u32,
    pub db_ok: bool,
    pub machines_total: usize,
    pub machines_online: usize,
    pub workers_connected: usize,
    pub jobs_running: usize,
    pub jobs_queued: usize,
    pub alerts: Vec<Alert>,
}

pub(crate) struct Conn {
    pub(crate) generation: u64,
    pub(crate) tx: mpsc::UnboundedSender<ServerMsg>,
}

pub(crate) struct Machine {
    pub(crate) cfg: MachineConfig,
    pub(crate) row: MachineRow,
    pub(crate) latest: Option<Snapshot>,
    pub(crate) conn: Option<Conn>,
}

pub(crate) struct Inner {
    pub(crate) machines: BTreeMap<MachineId, Machine>,
    pub(crate) next_generation: u64,
}

/// How long after a write that waited for disk space silence of a worker
/// is not held against it: the time it is offline after.
const STALL_GRACE: std::time::Duration = std::time::Duration::from_secs(OFFLINE_AFTER_S);

/// The server core: config, database, clock and the live machine registry.
pub struct Core {
    pub(crate) cfg: ServerConfig,
    pub(crate) db: Db,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) started: Ts,
    pub(crate) inner: Mutex<Inner>,
    /// The job engine. Lock order: `mq`, then `engine`, then `inner`.
    pub(crate) engine: Mutex<Engine>,
    /// The merge queue runner.
    pub(crate) mq: Mutex<MqState>,
    /// When the queue last tried to bring its checkout along.
    pub(crate) checkout_tried: std::sync::Mutex<Ts>,
    /// What fails on main without any lane, for the alerts: a copy, since
    /// the queue is locked while git works.
    pub(crate) main_broken: std::sync::Mutex<Vec<String>>,
    /// The merge queue stands, with the reason, as of the last tick.
    pub(crate) queue_stands: std::sync::Mutex<Option<String>>,
    /// One step of the scheduled tests of main at a time.
    pub(crate) main_tests: tokio::sync::Mutex<()>,
    /// Jobs on main that have ended, for that step.
    pub(crate) main_results: std::sync::Mutex<Vec<crate::engine::types::JobRec>>,
    /// Main as the merge queue last saw it: a copy, for the same reason.
    pub(crate) main_now: std::sync::Mutex<Option<fleet_proto::Sha>>,
    /// What tests read, per commit ([`crate::engine::same`]).
    pub(crate) test_files: std::sync::Mutex<
        std::collections::BTreeMap<fleet_proto::Sha, crate::engine::same::TestFiles>,
    >,
    /// Free space on the server's own disks.
    pub disks: crate::disk::Watch,
    /// Serialises appends to the log store.
    pub(crate) log_lock: Mutex<()>,
    pub(crate) evidence_lock: Mutex<()>,
    /// Delta transfers of the artifact store.
    pub(crate) delta: crate::delta::DeltaState,
    events_tx: broadcast::Sender<Event>,
    change_tx: watch::Sender<u64>,
    last_retention: AtomicI64,
    thin_cut: AtomicI64,
}

impl Core {
    /// Opens the database at `cfg.db_path`, syncs the configured machines
    /// into it and loads their persisted runtime state.
    pub async fn open(cfg: ServerConfig, clock: Arc<dyn Clock>) -> Result<Arc<Self>> {
        cfg.validate()?;
        let mut cfg = cfg;
        for i in 0..cfg.machines.len() {
            if cfg.machines[i].policy.disk_headroom_mb == 0 {
                cfg.machines[i].policy.disk_headroom_mb = cfg.tasks.headroom_mb(&cfg.machines[i]);
            }
        }
        let db = Db::open(&cfg.db_path).await?;
        db.sync_machines(&cfg.machines).await?;
        let mut machines = BTreeMap::new();
        for m in &cfg.machines {
            let row = db.load_machine(&m.name).await?.unwrap_or_default();
            let latest = db.latest_snapshot(&m.name).await?;
            machines.insert(
                m.name.clone(),
                Machine {
                    cfg: m.clone(),
                    row,
                    latest,
                    conn: None,
                },
            );
        }
        let (events_tx, _) = broadcast::channel(1024);
        let (change_tx, _) = watch::channel(0);
        let started = clock.now();
        let core = Arc::new(Self {
            cfg,
            db,
            clock,
            started,
            inner: Mutex::new(Inner {
                machines,
                next_generation: 1,
            }),
            engine: Mutex::new(Engine::default()),
            mq: Mutex::new(MqState::default()),
            checkout_tried: std::sync::Mutex::new(0),
            main_broken: Default::default(),
            main_now: Default::default(),
            test_files: Default::default(),
            queue_stands: Default::default(),
            main_tests: Default::default(),
            main_results: Default::default(),
            disks: Default::default(),
            log_lock: Mutex::new(()),
            evidence_lock: Mutex::new(()),
            delta: Default::default(),
            events_tx,
            change_tx,
            last_retention: AtomicI64::new(0),
            thin_cut: AtomicI64::new(0),
        });
        core.engine_load().await?;
        core.mq_load().await?;
        Ok(core)
    }

    pub fn config(&self) -> &ServerConfig {
        &self.cfg
    }
    pub fn db(&self) -> &Db {
        &self.db
    }
    pub fn now(&self) -> Ts {
        self.clock.now()
    }

    /// Live audit events, as they are appended.
    pub fn subscribe_events(&self) -> broadcast::Receiver<Event> {
        self.events_tx.subscribe()
    }

    /// A counter that moves whenever anything a page shows may have changed.
    pub fn changes(&self) -> watch::Receiver<u64> {
        self.change_tx.subscribe()
    }

    pub(crate) fn bump(&self) {
        self.change_tx.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub(crate) async fn emit(
        &self,
        kind: &str,
        machine: Option<&MachineId>,
        actor: &str,
        detail: serde_json::Value,
    ) -> Result<Event> {
        self.emit_full(kind, machine, None, None, actor, detail)
            .await
    }

    /// Appends an audit event and broadcasts it.
    pub(crate) async fn emit_full(
        &self,
        kind: &str,
        machine: Option<&MachineId>,
        job: Option<&JobId>,
        task: Option<&TaskId>,
        actor: &str,
        detail: serde_json::Value,
    ) -> Result<Event> {
        let ev = self
            .db
            .append_event(NewEvent {
                ts: self.clock.now(),
                kind: kind.to_string(),
                machine: machine.cloned(),
                job: job.cloned(),
                task: task.cloned(),
                actor: actor.to_string(),
                detail,
            })
            .await?;
        let _ = self.events_tx.send(ev.clone());
        self.bump();
        Ok(ev)
    }

    // ------------------------------------------------------- worker side

    /// Handles a `Hello`. On success the machine is online and the caller
    /// must send `welcome`, then relay `outbox`.
    pub async fn register(
        &self,
        peer: &Peer,
        proto: u32,
        info: MachineInfo,
        running: Vec<TaskId>,
    ) -> Result<std::result::Result<Registered, Refusal>> {
        let now = self.clock.now();
        let id = info.id.clone();
        let mut inner = self.inner.lock().await;

        if let Peer::Cert { cn } = peer {
            if cn != id.as_str() {
                let known = MachineId::new(cn.clone());
                let known = inner.machines.contains_key(&known).then_some(known);
                let reason = format!(
                    "certificate CN {cn:?} does not match machine id {:?}",
                    id.as_str()
                );
                self.emit(
                    "worker.refused",
                    known.as_ref(),
                    "server",
                    json!({"reason": reason, "claimed": id}),
                )
                .await?;
                return Ok(Err(Refusal(reason)));
            }
        }
        if !inner.machines.contains_key(&id) {
            let reason = format!(
                "unknown machine {:?}: not in the server config",
                id.as_str()
            );
            self.emit(
                "worker.refused",
                None,
                "server",
                json!({"reason": reason, "claimed": id}),
            )
            .await?;
            return Ok(Err(Refusal(reason)));
        }
        let actor = format!("worker:{id}");

        if proto != PROTO_VERSION {
            let m = inner.machines.get_mut(&id).expect("checked above");
            let newly = !m.row.needs_upgrade;
            m.row.needs_upgrade = true;
            m.row.info = Some(info.clone());
            self.db.save_machine(&id, &m.row).await?;
            let reason = format!(
                "protocol version {proto} is not supported (the server speaks {PROTO_VERSION}); upgrade the worker"
            );
            if newly {
                self.emit(
                    "machine.needs-upgrade",
                    Some(&id),
                    &actor,
                    json!({"worker_proto": proto, "server_proto": PROTO_VERSION, "worker_version": info.worker_version}),
                )
                .await?;
            }
            self.bump();
            return Ok(Err(Refusal(reason)));
        }

        let mut stop = Vec::new();
        for t in running {
            if !self.db.task_wanted_on(&t, &id).await? {
                stop.push(t);
            }
        }
        let acked_seq = self.db.max_seq(&id).await?;

        let generation = inner.next_generation;
        inner.next_generation += 1;
        let m = inner.machines.get_mut(&id).expect("checked above");
        let (tx, outbox) = mpsc::unbounded_channel();
        let superseded = m.conn.replace(Conn { generation, tx }).is_some();

        let was = if m.row.needs_upgrade {
            Some("needs-upgrade")
        } else if m.row.away_reason.is_some() {
            Some("away")
        } else if !m.row.online {
            Some("offline")
        } else {
            None
        };
        let offline_since = m.row.offline_since;
        let worker_version = info.worker_version.clone();
        m.row.info = Some(info);
        m.row.last_seen = Some(now);
        m.row.online = true;
        m.row.offline_since = None;
        m.row.offline_alerted = false;
        m.row.needs_upgrade = false;
        m.row.away_reason = None;
        self.db.save_machine(&id, &m.row).await?;

        if let Some(reason) = worker_drain_reason(&m.row) {
            let _ = m
                .conn
                .as_ref()
                .expect("just set")
                .tx
                .send(ServerMsg::Drain { on: true, reason });
        }
        let welcome = ServerMsg::Welcome {
            proto: PROTO_VERSION,
            policy: m.cfg.policy.clone(),
            scrub: self.cfg.scrub.clone(),
            acked_seq,
            stop: stop.clone(),
        };
        match was {
            Some(was) => {
                self.emit(
                    "machine.online",
                    Some(&id),
                    &actor,
                    json!({"was": was, "offline_since": offline_since, "worker_version": worker_version, "stop": stop}),
                )
                .await?;
            }
            None => {
                self.emit(
                    "machine.reconnected",
                    Some(&id),
                    &actor,
                    json!({"superseded_connection": superseded, "worker_version": worker_version, "stop": stop}),
                )
                .await?;
            }
        }
        Ok(Ok(Registered {
            machine: id,
            generation,
            welcome,
            outbox,
        }))
    }

    /// Handles one message after `Hello` on a registered connection.
    pub async fn handle(
        &self,
        machine: &MachineId,
        generation: u64,
        msg: WorkerMsg,
    ) -> Result<Handled> {
        let now = self.clock.now();
        let mut inner = self.inner.lock().await;
        let Some(m) = inner.machines.get_mut(machine) else {
            return Ok(Handled::Close);
        };
        if m.conn.as_ref().map(|c| c.generation) != Some(generation) {
            // Superseded by a newer connection, or dropped by the hub.
            return Ok(Handled::Close);
        }
        let actor = format!("worker:{machine}");
        match msg {
            WorkerMsg::Hello { .. } => {
                tracing::warn!(%machine, "second Hello on one connection; closing");
                Ok(Handled::Close)
            }
            WorkerMsg::Heartbeat { snapshot, held } => {
                if &snapshot.machine != machine {
                    tracing::warn!(%machine, claimed = %snapshot.machine, "snapshot for another machine ignored");
                    return Ok(Handled::Continue);
                }
                m.row.last_seen = Some(now);
                let running_now = snapshot.running_tasks.clone();
                self.db.insert_snapshot(now, &snapshot).await?;
                self.db.touch_machine(machine, now).await?;
                let old: Vec<HealthFlag> = m
                    .latest
                    .as_ref()
                    .map(|s| s.flags.clone())
                    .unwrap_or_default();
                let new = snapshot.flags.clone();
                let notes = snapshot.flag_notes.clone();
                m.latest = Some(snapshot);
                for f in new.iter().filter(|f| !old.contains(f)) {
                    let name = flag_name(*f);
                    let note = notes.get(&name).cloned();
                    self.emit(
                        "machine.flag-set",
                        Some(machine),
                        &actor,
                        json!({"flag": name, "note": note}),
                    )
                    .await?;
                    if *f == HealthFlag::Unhealthy {
                        self.emit(
                            "alert.machine-unhealthy",
                            Some(machine),
                            "server",
                            json!({"note": note}),
                        )
                        .await?;
                    }
                }
                for f in old.iter().filter(|f| !new.contains(f)) {
                    self.emit(
                        "machine.flag-cleared",
                        Some(machine),
                        &actor,
                        json!({"flag": flag_name(*f)}),
                    )
                    .await?;
                }
                self.bump();
                drop(inner);
                self.note_running(machine, &running_now).await?;
                if let Some(held) = held {
                    self.note_held(machine, &held).await?;
                }
                // A fresh snapshot can make a waiting task admissible (7.2).
                self.schedule().await?;
                Ok(Handled::Continue)
            }
            WorkerMsg::Bye { reason } => {
                m.conn = None;
                m.row.online = false;
                m.row.offline_since = Some(now);
                m.row.offline_alerted = false;
                // A device boot is an absence on purpose (design 11), not a fault.
                let away = reason
                    .trim_start()
                    .to_ascii_lowercase()
                    .starts_with("device");
                if away {
                    m.row.away_reason = Some(reason.clone());
                }
                self.db.save_machine(machine, &m.row).await?;
                let kind = if away {
                    "machine.away"
                } else {
                    "machine.offline"
                };
                self.emit(
                    kind,
                    Some(machine),
                    &actor,
                    json!({"reason": format!("bye: {reason}")}),
                )
                .await?;
                Ok(Handled::Close)
            }
            other => {
                let Some((seq, kind)) = seq_of(&other) else {
                    return Ok(Handled::Continue);
                };
                drop(inner);
                if self.db.seq_seen(machine, seq).await? {
                    // A resend of a stored seq changes nothing.
                    tracing::debug!(%machine, seq, "duplicate seq ignored");
                    return Ok(Handled::Reply(ServerMsg::Ack { seq }));
                }
                // Log bodies live in the log store, not in the seq journal.
                let text = match &other {
                    WorkerMsg::Log { task, offset, data, .. } => {
                        serde_json::json!({"type": "log", "task": task, "offset": offset, "bytes": data.len()})
                            .to_string()
                    }
                    m => serde_json::to_string(m)?,
                };
                // Everything the message changes is stored before its seq is
                // recorded, and both before the ack: a crash in between makes
                // the worker resend, and handling a message twice is harmless.
                self.on_worker_msg(machine, other).await?;
                self.db.record_seq(machine, seq, now, kind, &text).await?;
                Ok(Handled::Reply(ServerMsg::Ack { seq }))
            }
        }
    }

    /// The transport of a registered connection ended.
    pub async fn disconnected(&self, machine: &MachineId, generation: u64) -> Result<()> {
        let mut inner = self.inner.lock().await;
        let Some(m) = inner.machines.get_mut(machine) else {
            return Ok(());
        };
        if m.conn.as_ref().map(|c| c.generation) != Some(generation) {
            return Ok(());
        }
        m.conn = None;
        // Not offline yet: the worker reconnects with backoff. Only heartbeat
        // silence (see `tick`) makes a machine offline.
        self.emit(
            "machine.disconnected",
            Some(machine),
            &format!("worker:{machine}"),
            json!({}),
        )
        .await?;
        Ok(())
    }

    /// Periodic work: offline detection, the 30-minute alert, retention.
    /// Driven by the server's timer; tests call it after moving the clock.
    pub async fn tick(&self) -> Result<()> {
        if let Err(e) = self.check_disks().await {
            tracing::error!("disk watch: {e:#}");
        }
        let now = self.clock.now();
        // While writes had to wait for space, heartbeats waited behind
        // them: nobody was silent.
        if !self.db.room.stalled_within(STALL_GRACE) {
            let mut inner = self.inner.lock().await;
            let ids: Vec<MachineId> = inner.machines.keys().cloned().collect();
            for id in ids {
                let m = inner.machines.get_mut(&id).expect("key just listed");
                if m.row.online {
                    // After a server restart nobody could have been heard:
                    // silence counts from the start of this process at the earliest.
                    let heard = m.row.last_seen.unwrap_or(0).max(self.started);
                    if now - heard > OFFLINE_AFTER_S as i64 {
                        m.row.online = false;
                        m.row.offline_since = m.row.last_seen.or(Some(now));
                        m.row.offline_alerted = false;
                        let had_connection = m.conn.take().is_some();
                        self.db.save_machine(&id, &m.row).await?;
                        self.emit(
                            "machine.offline",
                            Some(&id),
                            "server",
                            json!({
                                "reason": format!("no heartbeat for {} s", now - heard),
                                "last_seen": m.row.last_seen,
                                "dropped_silent_connection": had_connection,
                            }),
                        )
                        .await?;
                    }
                }
                let m = inner.machines.get_mut(&id).expect("key just listed");
                if !m.row.online && m.row.away_reason.is_none() && !m.row.offline_alerted {
                    if let Some(since) = m.row.offline_since {
                        if now - since >= OFFLINE_ALERT_S {
                            m.row.offline_alerted = true;
                            self.db.save_machine(&id, &m.row).await?;
                            self.emit(
                                "alert.machine-offline",
                                Some(&id),
                                "server",
                                json!({"offline_since": since, "offline_s": now - since}),
                            )
                            .await?;
                        }
                    }
                }
            }
        }
        let retention_due = now - self.last_retention.load(Ordering::Relaxed) >= RETENTION_EVERY_S;
        if retention_due {
            self.last_retention.store(now, Ordering::Relaxed);
            let cut = self
                .db
                .downsample_snapshots(now, self.thin_cut.load(Ordering::Relaxed))
                .await?;
            self.thin_cut.store(cut, Ordering::Relaxed);
            self.db.purge_idempotency(now).await?;
        }
        if retention_due {
            self.db
                .prune_durations(4 * self.cfg.admission.history_window.max(1) as u32)
                .await?;
            if let Err(e) = self.gc_artifacts().await {
                tracing::error!("artifact store gc failed: {e:#}");
            }
        }
        // Leases, re-placement and the queue move with time (7.2: at least
        // every 10 s; the server's timer calls this every 5 s).
        self.schedule().await?;
        if let Err(e) = self.mq_pump().await {
            tracing::error!("merge queue step failed: {e:#}");
        }
        self.tell_stuck_tasks().await?;
        if let Err(e) = self.watch_queue().await {
            tracing::error!("watching the merge queue failed: {e:#}");
        }
        if let Err(e) = self.warm_check_pump().await {
            tracing::error!("comparison of warm and cold builds failed: {e:#}");
        }
        if let Err(e) = self.nightly_pump().await {
            tracing::error!("nightly board build step failed: {e:#}");
        }
        if let Err(e) = self.drop_superseded_perf().await {
            tracing::error!("looking for speed tests nobody needs failed: {e:#}");
        }
        if let Err(e) = self.main_tests_pump().await {
            tracing::error!("scheduled tests of main failed: {e:#}");
        }
        // Ages ("last seen") move even when nothing else does.
        self.bump();
        Ok(())
    }

    /// Every machine's view and whether its worker is connected right now.
    pub(crate) async fn machine_states(&self) -> Vec<(MachineView, bool)> {
        let now = self.clock.now();
        let inner = self.inner.lock().await;
        inner
            .machines
            .values()
            .map(|m| (view_of(m, now), m.conn.is_some()))
            .collect()
    }

    // ------------------------------------------------------- client side

    /// Drains or undrains a machine. Persisted; pushed to the worker when it
    /// is connected, and again on every later `Hello`.
    pub async fn set_drain(
        &self,
        machine: &MachineId,
        on: bool,
        reason: &str,
        actor: &str,
    ) -> std::result::Result<MachineView, CoreError> {
        self.set_hold(machine, Hold::Drain, on, reason, actor).await
    }

    /// Quarantines or releases a machine. Same persistence as a drain.
    pub async fn set_quarantine(
        &self,
        machine: &MachineId,
        on: bool,
        reason: &str,
        actor: &str,
    ) -> std::result::Result<MachineView, CoreError> {
        self.set_hold(machine, Hold::Quarantine, on, reason, actor)
            .await
    }

    async fn set_hold(
        &self,
        machine: &MachineId,
        hold: Hold,
        on: bool,
        reason: &str,
        actor: &str,
    ) -> std::result::Result<MachineView, CoreError> {
        let now = self.clock.now();
        let mut inner = self.inner.lock().await;
        let m = inner
            .machines
            .get_mut(machine)
            .ok_or_else(|| CoreError::UnknownMachine(machine.to_string()))?;
        let slot = match hold {
            Hold::Drain => &mut m.row.drain_reason,
            Hold::Quarantine => &mut m.row.quarantine_reason,
        };
        let want = on.then(|| reason.to_string());
        if *slot != want {
            let was_on = slot.is_some();
            *slot = want;
            self.db.save_machine(machine, &m.row).await?;
            let worker_drain = worker_drain_reason(&m.row);
            if let Some(c) = &m.conn {
                let _ = c.tx.send(ServerMsg::Drain {
                    on: worker_drain.is_some(),
                    reason: worker_drain.unwrap_or_else(|| reason.to_string()),
                });
            }
            let kind = match (hold, on) {
                (Hold::Drain, true) => "machine.drain",
                (Hold::Drain, false) => "machine.undrain",
                (Hold::Quarantine, true) => "machine.quarantine",
                (Hold::Quarantine, false) => "machine.unquarantine",
            };
            self.emit(
                kind,
                Some(machine),
                actor,
                json!({"reason": reason, "was_on": was_on}),
            )
            .await?;
        }
        Ok(view_of(m, now))
    }

    pub async fn machines(&self) -> Vec<MachineView> {
        let now = self.clock.now();
        let inner = self.inner.lock().await;
        inner.machines.values().map(|m| view_of(m, now)).collect()
    }

    pub async fn machine(&self, id: &MachineId) -> Option<MachineView> {
        let now = self.clock.now();
        let inner = self.inner.lock().await;
        inner.machines.get(id).map(|m| view_of(m, now))
    }

    /// True while a worker connection of this machine is registered.
    pub async fn is_connected(&self, id: &MachineId) -> bool {
        self.inner
            .lock()
            .await
            .machines
            .get(id)
            .is_some_and(|m| m.conn.is_some())
    }

    pub async fn history(&self, id: &MachineId, since: Ts, limit: u32) -> Result<Vec<Snapshot>> {
        self.db.snapshots_since(id, since, limit).await
    }

    pub async fn events(&self, filter: &EventFilter) -> Result<Vec<Event>> {
        self.db.events(filter).await
    }

    /// What the UI banner and `/health` show right now.
    pub async fn alerts(&self) -> Vec<Alert> {
        let now = self.clock.now();
        let mut out = self.disk_alerts();
        // The rest needs state that a stalled write may hold.
        if self.db.room.waiting() {
            return out;
        }
        for text in self.main_broken.lock().expect("not poisoned").iter() {
            out.push(Alert {
                level: AlertLevel::Bad,
                machine: None,
                text: format!("main is broken: {text}"),
            });
        }
        let stands = self.queue_stands.lock().expect("not poisoned").clone();
        if let Some(text) = stands {
            out.push(Alert {
                level: AlertLevel::Bad,
                machine: None,
                text,
            });
        }
        for (machine, text) in self.copy_alerts().await {
            out.push(Alert {
                level: AlertLevel::Warn,
                machine: Some(machine.to_string()),
                text,
            });
        }
        for text in self.builder_alerts().await {
            out.push(Alert {
                level: AlertLevel::Bad,
                machine: None,
                text,
            });
        }
        out.extend(self.leg_alerts().await);
        let inner = self.inner.lock().await;
        for (id, m) in &inner.machines {
            let name = id.to_string();
            let mut push = |level, text: String| {
                out.push(Alert {
                    level,
                    machine: Some(name.clone()),
                    text,
                })
            };
            if m.row.needs_upgrade {
                push(
                    AlertLevel::Warn,
                    format!("{id}: worker needs an upgrade (protocol mismatch)"),
                );
            }
            if let Some(r) = &m.row.quarantine_reason {
                push(
                    AlertLevel::Warn,
                    format!("{id}: quarantined{}", reason_suffix(r)),
                );
            }
            if !m.row.online && m.row.away_reason.is_none() {
                if let Some(since) = m.row.offline_since {
                    if now - since >= OFFLINE_ALERT_S {
                        push(
                            AlertLevel::Bad,
                            format!("{id}: offline for {}", fleet_web::fmt_age(now - since)),
                        );
                    }
                }
                continue;
            }
            if let Some(s) = m.latest.as_ref().filter(|_| m.row.online) {
                for f in &s.flags {
                    if matches!(f, HealthFlag::Unhealthy | HealthFlag::Lowdisk) {
                        let fname = flag_name(*f);
                        let note = s
                            .flag_notes
                            .get(&fname)
                            .map(|n| reason_suffix(n))
                            .unwrap_or_default();
                        push(AlertLevel::Bad, format!("{id}: {fname}{note}"));
                    }
                }
            }
        }
        out
    }

    pub async fn health(&self) -> Health {
        let db_ok = self.db.ping().await.is_ok();
        let alerts = self.alerts().await;
        if self.db.room.waiting() {
            // Answer without the state a stalled write may hold.
            return Health {
                ok: false,
                now: self.clock.now(),
                started: self.started,
                version: env!("CARGO_PKG_VERSION").to_string(),
                proto: PROTO_VERSION,
                db_ok,
                machines_total: self.cfg.machines.len(),
                machines_online: 0,
                workers_connected: 0,
                jobs_running: 0,
                jobs_queued: 0,
                alerts,
            };
        }
        let (jobs_running, jobs_queued) = self.open_jobs().await;
        let inner = self.inner.lock().await;
        Health {
            ok: db_ok,
            now: self.clock.now(),
            started: self.started,
            version: env!("CARGO_PKG_VERSION").to_string(),
            proto: PROTO_VERSION,
            db_ok,
            machines_total: inner.machines.len(),
            machines_online: inner
                .machines
                .values()
                .filter(|m| m.row.online && !m.row.needs_upgrade)
                .count(),
            jobs_running,
            jobs_queued,
            workers_connected: inner.machines.values().filter(|m| m.conn.is_some()).count(),
            alerts,
        }
    }

    /// The configured host arch of each machine (the UI shows it before a
    /// worker has ever registered).
    pub fn config_arch(&self, id: &MachineId) -> Option<fleet_proto::Arch> {
        self.cfg.machine(id).map(|m| m.arch)
    }

    /// Flushes and closes the database (tests simulate a restart with it).
    pub async fn shutdown(&self) {
        self.inner
            .lock()
            .await
            .machines
            .values_mut()
            .for_each(|m| m.conn = None);
        self.db.close().await;
    }
}

#[derive(Clone, Copy)]
enum Hold {
    Drain,
    Quarantine,
}

/// The reason to tell the worker to take no new tasks, if any.
fn worker_drain_reason(row: &MachineRow) -> Option<String> {
    match (&row.quarantine_reason, &row.drain_reason) {
        (Some(q), _) => Some(format!("quarantined{}", reason_suffix(q))),
        (None, Some(d)) => Some(if d.is_empty() {
            "drained".to_string()
        } else {
            d.clone()
        }),
        (None, None) => None,
    }
}

fn reason_suffix(r: &str) -> String {
    if r.trim().is_empty() {
        String::new()
    } else {
        format!(": {r}")
    }
}

/// The kebab-case wire name of a flag (`lowdisk`, `on-battery`).
pub fn flag_name(f: HealthFlag) -> String {
    serde_json::to_value(f)
        .ok()
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default()
}

fn seq_of(msg: &WorkerMsg) -> Option<(u64, &'static str)> {
    Some(match msg {
        WorkerMsg::TaskAccepted { seq, .. } => (*seq, "task-accepted"),
        WorkerMsg::TaskRefused { seq, .. } => (*seq, "task-refused"),
        WorkerMsg::TaskStarted { seq, .. } => (*seq, "task-started"),
        WorkerMsg::Log { seq, .. } => (*seq, "log"),
        WorkerMsg::Command { seq, .. } => (*seq, "command"),
        WorkerMsg::TaskDone { seq, .. } => (*seq, "task-done"),
        WorkerMsg::Hello { .. } | WorkerMsg::Heartbeat { .. } | WorkerMsg::Bye { .. } => {
            return None
        }
    })
}

/// Derives the one visible state. Order: a protocol mismatch hides
/// everything else; an absence (away, offline) wins over the operator holds,
/// which are still named in `state_reason`.
fn view_of(m: &Machine, _now: Ts) -> MachineView {
    let row = &m.row;
    let state = if row.needs_upgrade {
        MachineState::NeedsUpgrade
    } else if row.away_reason.is_some() {
        MachineState::Away
    } else if !row.online {
        MachineState::Offline
    } else if row.quarantine_reason.is_some() {
        MachineState::Quarantined
    } else if row.drain_reason.is_some() {
        MachineState::Draining
    } else {
        MachineState::Online
    };
    let mut reasons = Vec::new();
    if row.needs_upgrade {
        let v = row
            .info
            .as_ref()
            .map(|i| i.worker_version.as_str())
            .unwrap_or("?");
        reasons.push(format!("worker {v} speaks an incompatible protocol"));
    }
    if let Some(a) = &row.away_reason {
        reasons.push(format!("away{}", reason_suffix(a)));
    }
    if let Some(q) = &row.quarantine_reason {
        reasons.push(format!("quarantined{}", reason_suffix(q)));
    }
    if let Some(d) = &row.drain_reason {
        reasons.push(format!("drained{}", reason_suffix(d)));
    }
    if row.last_seen.is_none() && row.info.is_none() {
        reasons.push("never connected".to_string());
    }
    MachineView {
        id: m.cfg.name.clone(),
        state,
        tags: m.cfg.tags.clone(),
        policy: m.cfg.policy.clone(),
        info: row.info.clone(),
        snapshot: m.latest.clone(),
        last_seen: row.last_seen,
        state_reason: (!reasons.is_empty()).then(|| reasons.join("; ")),
    }
}
