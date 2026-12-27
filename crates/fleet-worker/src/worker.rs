//! The worker core: one loop that owns the connection state, the outbox,
//! the task table and the policy (design 10).
//!
//! Everything that changes worker state happens on this loop. Supervisors
//! (one per task) and the host monitor run beside it and talk to it through
//! channels, so no lock guards the task table.

use crate::backoff::Backoff;
use crate::config::ScopeMode;
use crate::evidence;
use crate::exec::{self, Event, ExecOpts, ProcRecord, Resume, Stop, SuperviseArgs};
use crate::guard::FsGuard;
use crate::health::{
    self, HostProbe, HostState, MonitorCfg, MonitorTimes, SystemProbe, TaskGroups,
};
use crate::metrics::MetricsCfg;
use crate::outbox::Outbox;
use crate::scrub::Scrubber;
use crate::tmpfiles;
use crate::transport::{Connection, Connector};
use crate::trim::Trimmer;
use crate::workspace::{self, CacheNeed, NoHooks, TaskHooks, Workspace};
use fleet_proto::{
    InfraCause, MachineId, MachineInfo, MachinePolicy, ScrubConfig, ServerMsg, Snapshot, TaskId,
    TaskOutcome, TaskResult, TaskSpec, Ts, WorkerMsg, PROTO_VERSION,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

/// The directory of the task records in the state directory.
pub const TASKS_DIR: &str = "tasks";
const KEPT_DIR: &str = "kept";
const KEPT_EXT: &str = ".manifest.json";
/// Kept workspaces are looked through this often.
const KEPT_EVERY: Duration = Duration::from_secs(600);
const RECORD_FILE: &str = "record.json";
const LOCK_FILE: &str = "worker.lock";

/// Everything a worker needs to run. [`crate::config::WorkerConfig::options`]
/// builds it for the daemon; tests fill it in directly.
pub struct WorkerOptions {
    /// The machine name: `MachineInfo.id`.
    pub name: String,
    /// The worker's private state: outbox, task records, raw task output.
    pub state_dir: PathBuf,
    /// Bootstrap farm roots, used until `Welcome` delivers the policy.
    pub farm_roots: Vec<String>,
    /// Bootstrap free-disk floor, until the policy arrives.
    pub disk_floor_gb: u32,
    pub is_pi: bool,
    pub is_laptop: bool,
    /// Whether tasks get a systemd scope. The library default is `Never`.
    pub scope: ScopeMode,
    /// The `fleet-worker` binary to use as exec shim. With it, tasks survive
    /// a worker restart with their exit status; without it, tasks found
    /// running after a restart are stopped and reported as `worker-lost`.
    pub shim: Option<PathBuf>,
    /// See [`crate::trim`]. Empty: off.
    pub trim_command: Vec<String>,
    pub trim_timeout: Duration,
    /// Tasks may dump core.
    pub core_dumps: bool,
    /// See [`ExecOpts::build_cpu_weight`].
    pub build_cpu_weight: Option<u32>,
    /// Where the harness leaves files by fixed name, to be cleaned up after
    /// each task ([`crate::tmpfiles`]). `None`: nothing is.
    pub tmp_dir: Option<PathBuf>,
    /// How long the workspace of a task that is to be kept stays.
    pub keep_for: Duration,
    /// Between two tries to send evidence. `None`: a minute.
    pub evidence_retry: Option<Duration>,
    /// Time between TERM and KILL.
    pub kill_grace: Duration,
    pub heartbeat: Duration,
    pub probe_every: Duration,
    pub log_poll: Duration,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// How long to wait for `Welcome` after `Hello`.
    pub greeting_timeout: Duration,
    pub hooks: Arc<dyn TaskHooks>,
    /// Replaces the real host readings (tests).
    pub probe: Option<Box<dyn HostProbe>>,
}

impl WorkerOptions {
    pub fn new(name: &str, state_dir: PathBuf, farm_roots: Vec<String>) -> Self {
        Self {
            name: name.to_string(),
            state_dir,
            farm_roots,
            disk_floor_gb: 20,
            is_pi: false,
            is_laptop: false,
            scope: ScopeMode::Never,
            shim: None,
            trim_command: Vec::new(),
            trim_timeout: Duration::from_secs(300),
            core_dumps: false,
            build_cpu_weight: None,
            tmp_dir: None,
            keep_for: Duration::from_secs(3 * 24 * 3600),
            evidence_retry: None,
            kill_grace: Duration::from_secs(10),
            heartbeat: Duration::from_secs(fleet_proto::HEARTBEAT_S),
            probe_every: Duration::from_secs(30),
            log_poll: Duration::from_millis(200),
            backoff_min: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            greeting_timeout: Duration::from_secs(30),
            hooks: Arc::new(NoHooks),
            probe: None,
        }
    }
}

/// Fires the shutdown of a running worker (the daemon wires it to SIGTERM).
pub struct ShutdownTrigger(watch::Sender<bool>);

/// The receiving end, given to [`Worker::run`].
pub struct Shutdown(watch::Receiver<bool>);

pub fn shutdown_pair() -> (ShutdownTrigger, Shutdown) {
    let (tx, rx) = watch::channel(false);
    (ShutdownTrigger(tx), Shutdown(rx))
}

impl ShutdownTrigger {
    /// Asks the worker to stop cleanly: it says `Bye` and returns from `run`.
    pub fn shutdown(&self) {
        let _ = self.0.send(true);
    }
}

impl Shutdown {
    async fn wait(&mut self) {
        loop {
            if *self.0.borrow() {
                return;
            }
            if self.0.changed().await.is_err() {
                // The trigger was dropped without firing: never shut down.
                std::future::pending::<()>().await;
            }
        }
    }
}

/// The durable record of an accepted task.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct TaskRecord {
    spec: TaskSpec,
    lease_expires: Ts,
    workspace: PathBuf,
    #[serde(default)]
    started: Option<Ts>,
    /// How far the raw output has been turned into `Log` messages.
    #[serde(default)]
    raw_offset: u64,
    /// The next byte offset in the scrubbed log.
    #[serde(default)]
    log_offset: u64,
    /// `TaskDone` is in the outbox (or already acknowledged).
    #[serde(default)]
    done: bool,
    /// Commands that failed; known when it is done.
    #[serde(default)]
    bad: Vec<evidence::Bad>,
}

impl TaskRecord {
    fn load(dir: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(dir.join(RECORD_FILE)).ok()?).ok()
    }

    fn save(&self, dir: &Path, sync: bool) -> std::io::Result<()> {
        use std::io::Write;
        let tmp = dir.join("record.tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(self).expect("record serialises"))?;
        if sync {
            f.sync_all()?;
        }
        std::fs::rename(&tmp, dir.join(RECORD_FILE))
    }
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        // Stops the supervisor, not the task: the process keeps running and
        // is found again through its record.
        self.0.abort();
    }
}

struct Active {
    rec: TaskRecord,
    dir: PathBuf,
    lease: Arc<AtomicI64>,
    stop: watch::Sender<Option<Stop>>,
    told_to_stop_for_shutdown: bool,
    _supervisor: AbortOnDrop,
}

struct Finished {
    task: TaskId,
    dir: PathBuf,
    attempt: u32,
    keep: bool,
    workspace: PathBuf,
    bad: Vec<evidence::Bad>,
    /// Commands whose output is kept although they did not fail.
    outputs: Vec<String>,
}

impl Finished {
    fn new(rec: TaskRecord, dir: PathBuf) -> Self {
        Self {
            task: rec.spec.id,
            dir,
            attempt: rec.spec.attempt,
            keep: rec.spec.keep,
            workspace: rec.workspace,
            bad: rec.bad,
            outputs: match rec.spec.keep_output {
                true => rec.spec.commands.into_iter().map(|c| c.name).collect(),
                false => Vec::new(),
            },
        }
    }
}

type ConnectFuture<C> = Pin<Box<dyn Future<Output = (C, anyhow::Result<Connection>)> + Send>>;

enum Link<C> {
    Down {
        connector: C,
        retry_at: Instant,
    },
    Connecting(ConnectFuture<C>),
    /// `Hello` sent, waiting for `Welcome`.
    Greeting {
        connector: C,
        conn: Connection,
        deadline: Instant,
    },
    /// `cursor` is the last `seq` handed to the transport on this connection.
    Up {
        connector: C,
        conn: Connection,
        cursor: u64,
    },
    Swapping,
}

enum LinkEv<C> {
    RetryDue,
    Connected(C, anyhow::Result<Connection>),
    /// `None`: the connection is gone.
    Msg(Option<ServerMsg>),
    Permit(mpsc::OwnedPermit<WorkerMsg>),
}

impl<C: Connector> Link<C> {
    async fn next(&mut self, want_send: bool) -> LinkEv<C> {
        match self {
            Link::Down { retry_at, .. } => {
                tokio::time::sleep_until(*retry_at).await;
                LinkEv::RetryDue
            }
            Link::Connecting(fut) => {
                let (c, r) = fut.as_mut().await;
                LinkEv::Connected(c, r)
            }
            Link::Greeting { conn, deadline, .. } => {
                tokio::select! {
                    m = conn.rx.recv() => LinkEv::Msg(m),
                    _ = tokio::time::sleep_until(*deadline) => LinkEv::Msg(None),
                }
            }
            Link::Up { conn, .. } => {
                tokio::select! {
                    m = conn.rx.recv() => LinkEv::Msg(m),
                    p = conn.tx.clone().reserve_owned(), if want_send => match p {
                        Ok(p) => LinkEv::Permit(p),
                        Err(_) => LinkEv::Msg(None),
                    },
                }
            }
            Link::Swapping => std::future::pending().await,
        }
    }

    /// Drops the connection (if any) and schedules a reconnect.
    fn go_down(&mut self, retry_in: Duration) {
        let retry_at = Instant::now() + retry_in;
        *self = match std::mem::replace(self, Link::Swapping) {
            Link::Down { connector, .. }
            | Link::Greeting { connector, .. }
            | Link::Up { connector, .. } => Link::Down {
                connector,
                retry_at,
            },
            other => other,
        };
    }
}

/// A FleetCI worker. Create it with [`Worker::new`], then drive it with
/// [`Worker::run`] over a [`Connector`].
pub struct Worker {
    opts: WorkerOptions,
    info: MachineInfo,
    outbox: Outbox,
    guard: Arc<FsGuard>,
    disk_floor_gb: u32,
    scrubber: Arc<Scrubber>,
    scrub_tx: watch::Sender<Arc<Scrubber>>,
    monitor_cfg: watch::Sender<MonitorCfg>,
    /// Room above the floor the largest task needs; from the policy.
    disk_headroom_mb: u64,
    host: watch::Receiver<HostState>,
    groups: TaskGroups,
    exec_opts: ExecOpts,
    active: BTreeMap<TaskId, Active>,
    finished: Vec<Finished>,
    draining: bool,
    /// When the artifact cache was last collected for low disk.
    lowdisk_gc_at: Option<Instant>,
    kept_at: Option<Instant>,
    evidence: Arc<evidence::Sender>,
    /// Held while a pass runs: it may wait for a trim, and what that frees
    /// has to be seen before more of the cache goes.
    lowdisk_gc: Arc<std::sync::Mutex<()>>,
    trim: Option<Arc<Trimmer>>,
    stopping: bool,
    events_tx: mpsc::Sender<Event>,
    events_rx: mpsc::Receiver<Event>,
    _lock: nix::fcntl::Flock<std::fs::File>,
}

impl Worker {
    /// Opens the state directory, replays the outbox and takes back the
    /// tasks a previous worker left behind.
    pub async fn new(mut opts: WorkerOptions) -> anyhow::Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(opts.state_dir.join(TASKS_DIR))?;
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(opts.state_dir.join(LOCK_FILE))?;
        let lock = nix::fcntl::Flock::lock(lock_file, nix::fcntl::FlockArg::LockExclusiveNonblock)
            .map_err(|_| anyhow::anyhow!("another worker is using this state directory"))?;
        let outbox = Outbox::open(&opts.state_dir)?;
        let guard = Arc::new(FsGuard::new::<String>(&opts.farm_roots, &[]));
        let scrubber = Arc::new(Scrubber::default());
        let (scrub_tx, _) = watch::channel(scrubber.clone());
        let mcfg = MonitorCfg {
            metrics: MetricsCfg {
                farm_roots: guard.roots().to_vec(),
                is_pi: opts.is_pi,
                is_laptop: opts.is_laptop,
            },
            disk_floor_gb: opts.disk_floor_gb,
        };
        let trim = Trimmer::new(&opts.trim_command, opts.trim_timeout).map(Arc::new);
        let (monitor_cfg, mcfg_rx) = watch::channel(mcfg);
        let groups = TaskGroups::default();
        let probe = opts
            .probe
            .take()
            .unwrap_or_else(|| Box::new(SystemProbe::default()));
        let times = MonitorTimes {
            sample_every: opts.heartbeat,
            probe_every: opts.probe_every,
            ..Default::default()
        };
        // The monitor ends by itself when `host` is dropped with the worker.
        let (host, _monitor) = health::spawn_monitor(probe, mcfg_rx, groups.clone(), times);
        let use_scope = match opts.scope {
            ScopeMode::Never => false,
            ScopeMode::Auto => exec::scope_available().await,
        };
        let exec_opts = ExecOpts {
            machine: MachineId::new(opts.name.clone()),
            use_scope,
            shim: opts.shim.clone(),
            core_dumps: opts.core_dumps,
            build_cpu_weight: opts.build_cpu_weight,
            kill_grace: opts.kill_grace,
            log_poll: opts.log_poll,
        };
        let evidence =
            evidence::Sender::new(&opts.state_dir, opts.hooks.clone(), opts.evidence_retry);
        let (events_tx, events_rx) = mpsc::channel(256);
        let mut w = Self {
            info: MachineInfo {
                capabilities: opts.hooks.capabilities(),
                image_cache_mb: opts.hooks.image_cache_mb(),
                ..crate::metrics::machine_info(&opts.name)
            },
            disk_floor_gb: opts.disk_floor_gb,
            disk_headroom_mb: 0,
            opts,
            outbox,
            guard,
            scrubber,
            scrub_tx,
            monitor_cfg,
            host,
            groups,
            exec_opts,
            active: BTreeMap::new(),
            finished: Vec::new(),
            draining: false,
            lowdisk_gc_at: None,
            kept_at: None,
            evidence,
            lowdisk_gc: Arc::default(),
            trim,
            stopping: false,
            events_tx,
            events_rx,
            _lock: lock,
        };
        w.recover()?;
        Ok(w)
    }

    /// The static facts this worker registers with.
    pub fn info(&self) -> &MachineInfo {
        &self.info
    }

    /// Whether tasks are wrapped in systemd scopes on this host.
    pub fn uses_scopes(&self) -> bool {
        self.exec_opts.use_scope
    }

    fn tasks_dir(&self) -> PathBuf {
        self.opts.state_dir.join(TASKS_DIR)
    }

    /// Takes back what a previous worker process left in the state directory.
    fn recover(&mut self) -> anyhow::Result<()> {
        let mut done_pending: HashSet<TaskId> = HashSet::new();
        for seq in self.outbox.pending_seqs().collect::<Vec<_>>() {
            if let Some(WorkerMsg::TaskDone { result, .. }) = self.outbox.get(seq)? {
                done_pending.insert(result.task);
            }
        }
        let mut dirs: Vec<PathBuf> = std::fs::read_dir(self.tasks_dir())?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for dir in dirs {
            let Some(mut rec) = TaskRecord::load(&dir) else {
                tracing::warn!(
                    "state directory entry {:?} has no readable record; left alone",
                    dir.file_name()
                );
                continue;
            };
            let task = rec.spec.id.clone();
            if rec.done || done_pending.contains(&task) {
                if !rec.done {
                    rec.done = true;
                    rec.save(&dir, false)?;
                }
                self.finished.push(Finished::new(rec, dir));
                continue;
            }
            match ProcRecord::load(&dir) {
                None => {
                    // Accepted but never spawned.
                    tracing::warn!(%task, "task was accepted but not started before the restart");
                    let now = crate::now_ts();
                    let result = TaskResult {
                        task: task.clone(),
                        machine: self.exec_opts.machine.clone(),
                        outcome: TaskOutcome::Infra {
                            cause: InfraCause::WorkerLost,
                            detail: "worker restarted before the task started".to_string(),
                        },
                        rc: None,
                        started: now,
                        finished: now,
                        commands: Vec::new(),
                        final_lines_seen: false,
                        boots_seen: None,
                        planned: Vec::new(),
                        key: None,
                        key_inputs: Vec::new(),
                        artifact: None,
                        how: None,
                        copy_failed: None,
                        failed_checks: vec![],
                        perf: None,
                    };
                    self.outbox
                        .push(|seq| WorkerMsg::TaskDone { seq, result })?;
                    rec.done = true;
                    rec.save(&dir, false)?;
                    self.finished.push(Finished::new(rec, dir));
                }
                Some(proc_) => {
                    tracing::info!(%task, adoptable = proc_.rc_file.is_some(), "found a task from before the restart");
                    let resume = Resume {
                        proc_,
                        started: rec.started,
                        raw_offset: rec.raw_offset,
                        log_offset: rec.log_offset,
                    };
                    self.spawn_supervisor(rec, dir, Some(resume));
                }
            }
        }
        Ok(())
    }

    fn spawn_supervisor(&mut self, rec: TaskRecord, dir: PathBuf, resume: Option<Resume>) {
        let lease = Arc::new(AtomicI64::new(rec.lease_expires));
        let (stop, stop_rx) = watch::channel(None);
        let args = SuperviseArgs {
            spec: rec.spec.clone(),
            state_dir: dir.clone(),
            workspace: rec.workspace.clone(),
            lease: lease.clone(),
            guard: self.guard.clone(),
            scrub: self.scrub_tx.subscribe(),
            hooks: self.opts.hooks.clone(),
            opts: self.exec_opts.clone(),
            events: self.events_tx.clone(),
            stop: stop_rx,
            groups: self.groups.clone(),
            resume,
        };
        let handle = tokio::spawn(exec::supervise(args));
        self.active.insert(
            rec.spec.id.clone(),
            Active {
                rec,
                dir,
                lease,
                stop,
                told_to_stop_for_shutdown: false,
                _supervisor: AbortOnDrop(handle),
            },
        );
    }

    fn hello(&self) -> WorkerMsg {
        WorkerMsg::Hello {
            proto: PROTO_VERSION,
            info: self.info.clone(),
            running: self.active.keys().cloned().collect(),
            last_seq: self.outbox.last_seq(),
        }
    }

    fn snapshot(&self) -> Snapshot {
        let host = self.host.borrow();
        let s = &host.sample;
        Snapshot {
            machine: self.exec_opts.machine.clone(),
            ts: crate::now_ts(),
            cpu_pct: s.cpu_pct,
            load1: s.load[0],
            load5: s.load[1],
            load15: s.load[2],
            psi: s.psi,
            mem_used_mb: s.mem_used_mb,
            mem_free_mb: s.mem_free_mb,
            swap_used_mb: s.swap_used_mb,
            disks: s.disks.clone(),
            system_disks: s.system_disks.clone(),
            temp_c: s.temp_c,
            throttled: s.throttled,
            on_ac: s.on_ac,
            running_tasks: self.active.keys().cloned().collect(),
            guest_count: host.guest_count,
            flags: host.health.flags.clone(),
            flag_notes: host
                .health
                .notes
                .iter()
                .map(|(k, v)| (k.clone(), self.scrubber.scrub_text(v)))
                .collect(),
        }
    }

    /// Takes a new policy and scrubber config (`Welcome`, `Config`).
    fn apply_config(&mut self, policy: &MachinePolicy, scrub: &ScrubConfig) {
        self.guard = Arc::new(FsGuard::new(&policy.farm_roots, &policy.protected_paths));
        if self.guard.roots().is_empty() {
            tracing::warn!("the policy has no usable farm root: every task will be refused");
        }
        self.disk_floor_gb = policy.disk_floor_gb;
        self.disk_headroom_mb = policy.disk_headroom_mb;
        self.opts.hooks.policy(policy);
        self.monitor_cfg.send_modify(|m| {
            m.metrics.farm_roots = self.guard.roots().to_vec();
            m.disk_floor_gb = policy.disk_floor_gb;
        });
        match Scrubber::with_defaults(scrub) {
            Ok(s) => {
                self.scrubber = Arc::new(s);
                self.scrub_tx.send_replace(self.scrubber.clone());
            }
            // Keep scrubbing with what we have rather than with less.
            Err(e) => tracing::error!(
                "scrubber config from the server does not compile, keeping the current one: {e}"
            ),
        }
    }

    fn refuse(&mut self, task: TaskId, reason: String) -> std::io::Result<()> {
        tracing::info!(%task, %reason, "offer refused");
        let reason = self.scrubber.scrub_text(&reason);
        self.outbox
            .push(|seq| WorkerMsg::TaskRefused { seq, task, reason })?;
        Ok(())
    }

    /// Picks the farm root with the most free space; `Err` when none has
    /// room for the task above the floor.
    fn pick_root(&self, disk_mb: u64) -> Result<PathBuf, String> {
        let host = self.host.borrow();
        let need = disk_mb.saturating_add(self.disk_floor_gb as u64 * 1024);
        let mut best: Option<(u64, &PathBuf)> = None;
        for root in self.guard.roots() {
            // A root the monitor has not measured yet is taken on trust; the
            // server's admission and the lowdisk flag are the real gate.
            let free = host
                .sample
                .disks
                .iter()
                .find(|d| Path::new(&d.root) == root)
                .map(|d| d.free_mb)
                .unwrap_or(u64::MAX);
            if best.map(|(f, _)| free > f).unwrap_or(true) {
                best = Some((free, root));
            }
        }
        match best {
            None => Err("path-guard: no farm root configured".to_string()),
            Some((free, _)) if free < need => Err(format!(
                "no-room: {free} MB free, task needs {disk_mb} MB above the {} GB floor",
                self.disk_floor_gb
            )),
            Some((_, root)) => Ok(root.clone()),
        }
    }

    fn on_offer(&mut self, spec: TaskSpec, lease_expires: Ts) -> std::io::Result<()> {
        let task = spec.id.clone();
        if let Some(a) = self.active.get(&task) {
            if a.rec.spec.attempt == spec.attempt {
                // The server repeated an offer we already hold.
                return Ok(());
            }
            return self.refuse(
                task,
                "already-running: another attempt of this task is still active".into(),
            );
        }
        if self.stopping {
            return self.refuse(task, "shutting-down".into());
        }
        if self.draining {
            return self.refuse(task, "draining".into());
        }
        if lease_expires <= crate::now_ts() {
            return self.refuse(task, "lease-expired: the offer's lease is not valid".into());
        }
        let derived = self.opts.hooks.argv(&spec);
        if spec.argv.is_empty() && derived.is_none() {
            return self.refuse(
                task,
                "bad-task: empty argv, and this worker does not run that kind by itself".into(),
            );
        }
        let argv0 = derived
            .as_ref()
            .and_then(|a| a.first())
            .or(spec.argv.first())
            .cloned()
            .unwrap_or_default();
        let name = match workspace::task_dir_name(&task, spec.attempt) {
            Ok(n) => n,
            Err(e) => return self.refuse(task, format!("bad-task: {e}")),
        };
        let dir = self.tasks_dir().join(&name);
        if dir.exists() {
            return self.refuse(
                task,
                "already-ran: this attempt is known and not collected yet".into(),
            );
        }
        let root = match self.pick_root(spec.requirements.disk_mb) {
            Ok(r) => r,
            Err(e) => return self.refuse(task, e),
        };
        // The path guard, before anything is created (design 10.4).
        let ws = match self
            .guard
            .check_write(&workspace::workspace_path(&root, &name))
        {
            Ok(p) => p,
            Err(e) => return self.refuse(task, format!("path-guard: {e}")),
        };
        if let Err(e) = exec::resolve_program(&argv0, &ws, &self.guard) {
            return self.refuse(task, format!("path-guard: {e}"));
        }
        std::fs::create_dir_all(&dir)?;
        let rec = TaskRecord {
            spec,
            lease_expires,
            workspace: ws,
            started: None,
            raw_offset: 0,
            log_offset: 0,
            done: false,
            bad: Vec::new(),
        };
        rec.save(&dir, true)?;
        self.outbox
            .push(|seq| WorkerMsg::TaskAccepted { seq, task })?;
        self.spawn_supervisor(rec, dir, None);
        Ok(())
    }

    fn cancel(&mut self, task: &TaskId, reason: &str) {
        match self.active.get(task) {
            Some(a) => {
                tracing::info!(%task, %reason, "stopping task");
                let _ = a.stop.send(Some(Stop::Cancel(reason.to_string())));
            }
            None => tracing::debug!(%task, "cancel for a task that is not running here"),
        }
    }

    fn on_server_msg(&mut self, msg: ServerMsg) -> std::io::Result<()> {
        match msg {
            ServerMsg::Ack { seq } => {
                self.outbox.ack(seq)?;
                self.collect_garbage();
            }
            ServerMsg::Offer {
                task,
                lease_expires,
                keep_images,
            } => {
                self.opts.hooks.keep_images(&self.guard, &keep_images);
                self.on_offer(*task, lease_expires)?
            }
            ServerMsg::Renew {
                tasks,
                lease_expires,
            } => {
                for t in tasks {
                    if let Some(a) = self.active.get_mut(&t) {
                        a.lease.store(lease_expires, Ordering::SeqCst);
                        a.rec.lease_expires = lease_expires;
                        a.rec.save(&a.dir, false)?;
                    }
                }
            }
            ServerMsg::Cancel { task, reason } => self.cancel(&task, &reason),
            ServerMsg::Drain { on, reason } => {
                tracing::info!(on, %reason, "drain");
                self.draining = on;
            }
            ServerMsg::Config { policy, scrub } => self.apply_config(&policy, &scrub),
            ServerMsg::Welcome {
                policy,
                scrub,
                acked_seq,
                stop,
                ..
            } => {
                self.apply_config(&policy, &scrub);
                // A drain can have ended while the connection was down. If
                // this machine is still drained, the server says so next.
                self.draining = false;
                self.outbox.ack_upto(acked_seq)?;
                for t in stop {
                    self.cancel(&t, "no longer wanted by the server");
                }
                self.collect_garbage();
                self.evidence.send();
            }
            // Handled by the link state machine.
            ServerMsg::Refused { .. } => {}
        }
        Ok(())
    }

    fn on_event(&mut self, ev: Event) -> std::io::Result<()> {
        match ev {
            Event::Started { task, ts } => {
                if let Some(a) = self.active.get_mut(&task) {
                    self.outbox
                        .push(|seq| WorkerMsg::TaskStarted { seq, task, ts })?;
                    a.rec.started = Some(ts);
                    a.rec.save(&a.dir, false)?;
                }
            }
            Event::Log {
                task,
                offset,
                data,
                raw_offset,
            } => {
                if let Some(a) = self.active.get_mut(&task) {
                    a.rec.log_offset = offset + data.len() as u64;
                    a.rec.raw_offset = raw_offset;
                    // The outbox entry is the local copy kept until the
                    // server confirms receipt (design 10.3).
                    self.outbox.push(|seq| WorkerMsg::Log {
                        seq,
                        task,
                        offset,
                        data,
                    })?;
                    a.rec.save(&a.dir, false)?;
                }
            }
            Event::Command { task, result } => {
                if self.active.contains_key(&task) {
                    self.outbox.push(|seq| WorkerMsg::Command { seq, result })?;
                }
            }
            Event::Exited { task, mut result } => {
                if let Some(mut a) = self.active.remove(&task) {
                    if let TaskOutcome::Infra { detail, .. } = &mut result.outcome {
                        *detail = self.scrubber.scrub_text(detail);
                    }
                    tracing::info!(%task, rc = ?result.rc, outcome = ?result.outcome, "task ended");
                    let bad = evidence::bad_of(&result);
                    self.outbox.push(|seq| WorkerMsg::TaskDone {
                        seq,
                        result: *result,
                    })?;
                    a.rec.done = true;
                    a.rec.bad = bad;
                    a.rec.save(&a.dir, true)?;
                    self.finished.push(Finished::new(a.rec, a.dir));
                    self.restore_host();
                }
            }
        }
        Ok(())
    }

    /// Deletes the workspace and the state of finished tasks once the server
    /// has acknowledged everything about them (design 10.5).
    fn collect_garbage(&mut self) {
        let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut self.finished)
            .into_iter()
            .partition(|f| self.outbox.pending_for(&f.task) == 0);
        self.finished = waiting;
        for f in ready {
            let guard = self.guard.clone();
            let kept_dir = self.opts.state_dir.join(KEPT_DIR);
            let tmp_dir = self.opts.tmp_dir.clone();
            let state_dir = self.opts.state_dir.clone();
            let (scrub, sender) = (self.scrubber.clone(), self.evidence.clone());
            let wanted = self.opts.hooks.takes_evidence();
            tokio::task::spawn_blocking(move || {
                let manifest = f.dir.join(exec::MANIFEST_FILE);
                if wanted {
                    // The result is delivered; nothing here can change it.
                    let ended = evidence::Ended {
                        task: &f.task,
                        attempt: f.attempt,
                        workspace: &f.workspace,
                        tmp_dir: tmp_dir.as_deref(),
                        bad: &f.bad,
                        outputs: &f.outputs,
                    };
                    match evidence::pack(&state_dir, &ended, &scrub) {
                        Ok(0) => {}
                        Ok(_) => sender.send(),
                        Err(e) => tracing::warn!(task = %f.task, "evidence not kept: {e}"),
                    }
                }
                if f.keep {
                    // The workspace stays. Keep its manifest too, so that a
                    // later collection can still prove what the worker made.
                    if manifest.exists() {
                        let name = f
                            .dir
                            .file_name()
                            .map(|n| n.to_os_string())
                            .unwrap_or_default();
                        let _ = std::fs::create_dir_all(&kept_dir);
                        let to = kept_dir.join(format!("{}{KEPT_EXT}", name.to_string_lossy()));
                        let _ = std::fs::rename(&manifest, to);
                    }
                } else {
                    if let Err(e) = Workspace::remove(&guard, &manifest) {
                        tracing::warn!(task = %f.task, "workspace not removed: {e}");
                    }
                    // The task has ended and its result is delivered.
                    if let Some(dir) = &tmp_dir {
                        let n = tmpfiles::remove_run(dir, f.task.as_str(), f.attempt);
                        if n > 0 {
                            tracing::info!(task = %f.task, "removed {n} temporary file(s)");
                        }
                    }
                }
                // The worker's own state, in its own state directory.
                if let Err(e) = std::fs::remove_dir_all(&f.dir) {
                    tracing::warn!(task = %f.task, "task state not removed: {e}");
                }
            });
        }
    }

    fn restore_host(&self) {
        let measures = |a: &Active| a.rec.spec.kind == fleet_proto::TaskKind::PerfRun;
        if !self.active.values().any(measures) {
            self.opts.hooks.restore_host();
        }
    }

    /// Removes the workspaces of tasks that were to be kept (`--keep`) once
    /// their time is over; when the disk is low, after a day.
    fn collect_kept(&mut self) {
        if self.kept_at.is_some_and(|t| t.elapsed() < KEPT_EVERY) {
            return;
        }
        self.kept_at = Some(Instant::now());
        let low = self
            .host
            .borrow()
            .health
            .flags
            .contains(&fleet_proto::HealthFlag::Lowdisk);
        let mut after = self.opts.keep_for;
        if low {
            after = after.min(Duration::from_secs(24 * 3600));
        }
        let dir = self.opts.state_dir.join(KEPT_DIR);
        let (guard, tmp_dir) = (self.guard.clone(), self.opts.tmp_dir.clone());
        tokio::task::spawn_blocking(move || {
            for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                // Written when the task began.
                let age = e.metadata().and_then(|m| m.modified());
                let age = age.ok().and_then(|t| t.elapsed().ok());
                if age.is_none_or(|a| a < after) {
                    continue;
                }
                let name = e.file_name().to_string_lossy().into_owned();
                let name = name.trim_end_matches(KEPT_EXT);
                if let Err(e) = Workspace::remove(&guard, &e.path()) {
                    tracing::warn!("the kept workspace of {name} is not removed: {e}");
                    continue;
                }
                let _ = std::fs::remove_file(e.path());
                if let (Some(tmp), Some((task, n))) = (&tmp_dir, name.rsplit_once(".a")) {
                    if let Ok(n) = n.parse() {
                        tmpfiles::remove_run(tmp, task, n);
                    }
                }
                tracing::info!("removed the kept workspace of {name}");
            }
        });
    }

    /// Temporary files of attempts that ended without this worker noticing:
    /// it crashed, or an older one did not clean up.
    fn collect_orphans(&self) {
        let Some(dir) = self.opts.tmp_dir.clone() else {
            return;
        };
        let mut known: std::collections::BTreeSet<String> = self
            .active
            .values()
            .map(|a| tmpfiles::run_id(a.rec.spec.id.as_str(), a.rec.spec.attempt))
            .collect();
        known.extend(
            self.finished
                .iter()
                .map(|f| tmpfiles::run_id(f.task.as_str(), f.attempt)),
        );
        // Tasks somebody asked to keep.
        let kept = std::fs::read_dir(self.opts.state_dir.join(KEPT_DIR));
        for e in kept.into_iter().flatten().flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let stem = name.trim_end_matches(KEPT_EXT);
            if let Some((task, n)) = stem.rsplit_once(".a") {
                if let Ok(n) = n.parse() {
                    known.insert(tmpfiles::run_id(task, n));
                }
            }
        }
        tokio::task::spawn_blocking(move || {
            let n = tmpfiles::remove_orphans(&dir, &known, tmpfiles::ORPHAN_AGE);
            if n > 0 {
                tracing::info!("removed {n} temporary file(s) of earlier tasks");
            }
        });
    }

    /// Cuts the worker's own artifact cache down when the disk is low, or
    /// when the largest task of this machine would not find room (design
    /// 10.5, policy 4.14): the server offers no task the disk has no room
    /// for, so nothing else would ever free it. Keys of the tasks held here
    /// stay. Nothing outside the cache and the workspaces is collected.
    fn collect_cache_if_low(&mut self) {
        let need = {
            let host = self.host.borrow();
            let low = host
                .health
                .flags
                .contains(&fleet_proto::HealthFlag::Lowdisk);
            let want = self.disk_floor_gb as u64 * 1024 + self.disk_headroom_mb;
            let short = self
                .guard
                .roots()
                .first()
                .and_then(|r| host.sample.disks.iter().find(|d| Path::new(&d.root) == r))
                .map_or(0, |d| want.saturating_sub(d.free_mb));
            if low {
                Some(CacheNeed::LowDisk)
            } else if self.disk_headroom_mb > 0 && short > 0 {
                Some(CacheNeed::Room(short << 20))
            } else {
                None
            }
        };
        let due = self
            .lowdisk_gc_at
            .map(|t| t.elapsed() >= Duration::from_secs(60))
            .unwrap_or(true);
        let Some(need) = need.filter(|_| due) else {
            return;
        };
        self.lowdisk_gc_at = Some(Instant::now());
        let pinned: Vec<fleet_proto::BuildKey> = self
            .active
            .values()
            .filter_map(|a| a.rec.spec.key.clone())
            .collect();
        let hooks = self.opts.hooks.clone();
        let guard = self.guard.clone();
        let (floor_mb, headroom_mb) = (self.disk_floor_gb as u64 * 1024, self.disk_headroom_mb);
        let (pass, trim) = (self.lowdisk_gc.clone(), self.trim.clone());
        tokio::task::spawn_blocking(move || {
            let _one = match pass.try_lock() {
                Ok(g) => g,
                Err(std::sync::TryLockError::Poisoned(g)) => g.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => return,
            };
            // Measured now: the last sample can be from before a trim.
            let short = || {
                guard.roots().iter().enumerate().any(|(i, r)| {
                    let want = floor_mb + if i == 0 { headroom_mb } else { 0 };
                    crate::metrics::disk_free(r).is_some_and(|d| d.free_mb < want)
                })
            };
            if !short() {
                return;
            }
            hooks.gc(&guard, &pinned, need);
            if let Some(t) = trim.filter(|_| short()) {
                t.run();
            }
        });
    }

    fn begin_shutdown(&mut self) {
        self.stopping = true;
        let adoptable = self.exec_opts.shim.is_some();
        for (task, a) in self.active.iter_mut() {
            if adoptable && a.rec.started.is_some() {
                // It records its own exit status; the next worker takes it over.
                tracing::info!(%task, "left running across the shutdown");
                continue;
            }
            a.told_to_stop_for_shutdown = true;
            let _ = a.stop.send(Some(Stop::Shutdown));
        }
    }

    /// Runs the worker until `shutdown` fires or the state directory fails.
    ///
    /// The loop reconnects with backoff forever. Tasks keep running while
    /// the server is away; their messages wait in the outbox.
    pub async fn run<C: Connector>(
        mut self,
        connector: C,
        mut shutdown: Shutdown,
    ) -> anyhow::Result<()> {
        self.collect_orphans();
        self.restore_host();
        let mut backoff = Backoff::new(self.opts.backoff_min, self.opts.backoff_max);
        let mut link = Link::Down {
            connector,
            retry_at: Instant::now(),
        };
        let mut hb = tokio::time::interval(self.opts.heartbeat);
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let far = Instant::now() + Duration::from_secs(365 * 24 * 3600);
        let mut stop_deadline: Option<Instant> = None;
        loop {
            let next = match &link {
                Link::Up { cursor, .. } => self.outbox.next_after(*cursor),
                _ => None,
            };
            if let Some(deadline) = stop_deadline {
                let tasks_gone = !self.active.values().any(|a| a.told_to_stop_for_shutdown);
                let flushed = next.is_none() || !matches!(link, Link::Up { .. });
                if (tasks_gone && flushed) || Instant::now() >= deadline {
                    break;
                }
            }
            tokio::select! {
                _ = shutdown.wait(), if stop_deadline.is_none() => {
                    tracing::info!("shutting down");
                    self.begin_shutdown();
                    stop_deadline = Some(Instant::now() + self.opts.kill_grace + Duration::from_secs(5));
                }
                _ = tokio::time::sleep_until(stop_deadline.unwrap_or(far)), if stop_deadline.is_some() => {}
                Some(ev) = self.events_rx.recv() => self.on_event(ev)?,
                _ = hb.tick() => {
                    if let Link::Up { conn, .. } = &link {
                        // Best effort: a heartbeat that does not fit is skipped.
                        let _ = conn.tx.try_send(WorkerMsg::Heartbeat {
                            snapshot: self.snapshot(),
                            held: self.opts.hooks.held(),
                        });
                    }
                    self.collect_garbage();
                    self.restore_host();
                    self.collect_kept();
                    self.evidence.retry();
                    self.collect_cache_if_low();
                }
                ev = link.next(next.is_some()) => match ev {
                    LinkEv::RetryDue => {
                        if let Link::Down { mut connector, .. } = std::mem::replace(&mut link, Link::Swapping) {
                            link = Link::Connecting(Box::pin(async move {
                                let r = connector.connect().await;
                                (connector, r)
                            }));
                        }
                    }
                    LinkEv::Connected(connector, Ok(conn)) => {
                        // First frame on every connection.
                        if conn.tx.try_send(self.hello()).is_ok() {
                            let deadline = Instant::now() + self.opts.greeting_timeout;
                            link = Link::Greeting { connector, conn, deadline };
                        } else {
                            link = Link::Down { connector, retry_at: Instant::now() + backoff.next_delay() };
                        }
                    }
                    LinkEv::Connected(connector, Err(e)) => {
                        let delay = backoff.next_delay();
                        tracing::warn!("cannot reach the server ({e:#}); retry in {delay:.1?}");
                        link = Link::Down { connector, retry_at: Instant::now() + delay };
                    }
                    LinkEv::Msg(None) => {
                        let delay = backoff.next_delay();
                        tracing::warn!("connection to the server lost; retry in {delay:.1?}");
                        link.go_down(delay);
                    }
                    LinkEv::Msg(Some(ServerMsg::Refused { reason })) => {
                        let delay = backoff.next_delay();
                        tracing::error!("the server refused this worker ({reason}); retry in {delay:.1?}");
                        link.go_down(delay);
                    }
                    LinkEv::Msg(Some(msg)) => match std::mem::replace(&mut link, Link::Swapping) {
                        Link::Greeting { connector, conn, deadline } => {
                            if matches!(msg, ServerMsg::Welcome { .. }) {
                                tracing::info!("connected to the server");
                                self.on_server_msg(msg)?;
                                backoff.reset();
                                // Everything still unacknowledged goes out again.
                                link = Link::Up { connector, conn, cursor: 0 };
                            } else {
                                // Nothing is valid before Welcome.
                                tracing::warn!("server spoke before Welcome; message ignored");
                                link = Link::Greeting { connector, conn, deadline };
                            }
                        }
                        other => {
                            link = other;
                            self.on_server_msg(msg)?;
                        }
                    },
                    LinkEv::Permit(permit) => {
                        if let (Link::Up { cursor, .. }, Some(seq)) = (&mut link, next) {
                            if let Some(msg) = self.outbox.get(seq)? {
                                permit.send(msg);
                            }
                            *cursor = seq;
                        }
                    }
                },
            }
        }
        if let Link::Up { conn, .. } = &link {
            let bye = WorkerMsg::Bye {
                reason: "shutdown".to_string(),
            };
            let _ = tokio::time::timeout(Duration::from_secs(1), conn.tx.send(bye)).await;
        }
        Ok(())
    }
}
