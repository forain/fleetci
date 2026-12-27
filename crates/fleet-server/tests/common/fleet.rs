//! A scripted fleet: the real server core with fake workers that speak the
//! worker protocol over the in-process transport and answer every offer the
//! way a hook says.

use super::*;
use fleet_server::clock::Clock;
use fleet_server::config::ServerConfig;
use std::sync::Mutex;
use tokio::sync::mpsc;

/// What a fake worker does with an offer, after the hook edited the result.
pub enum Do {
    /// Accept, start, report the commands and finish with the result.
    Send,
    /// Accept and start, then keep running until released or cancelled.
    Hold,
    Refuse(String),
}

pub type Hook = Arc<dyn Fn(&str, &TaskSpec, &mut TaskResult) -> Do + Send + Sync>;

enum Ctl {
    Beat,
    Release(TaskId),
    Kill(tokio::sync::oneshot::Sender<()>),
}

#[derive(Default)]
pub struct Seen {
    /// Every offer, in arrival order, with the machine it went to.
    pub offers: Vec<(String, TaskSpec)>,
    pub cancels: Vec<(String, TaskId)>,
    pub renews: Vec<(String, Vec<TaskId>)>,
}

/// Free MB per machine; the others have plenty.
pub type Disks = Arc<Mutex<BTreeMap<String, u64>>>;

/// What machines say their cache holds; the others do not say.
pub type Held = Arc<Mutex<BTreeMap<String, Vec<HeldImages>>>>;

/// Disk pressure per machine, percent.
pub type Pressure = Arc<Mutex<BTreeMap<String, f32>>>;

/// How much image caches may hold; the others do not say.
pub type CacheMb = Arc<Mutex<BTreeMap<String, u64>>>;
type Places = Arc<Mutex<std::collections::BTreeSet<String>>>;

/// The images each offer said to keep.
pub type Kept = Arc<Mutex<BTreeMap<TaskId, Vec<BuildKey>>>>;

pub struct Fleet {
    pub cache_mb: CacheMb,
    /// Machines whose builds can be placement controls.
    pub places: Places,
    /// Machines whose workers do not know boot options of speed tests.
    pub older: Places,
    pub kept: Kept,
    pub disks: Disks,
    pub pressure: Pressure,
    pub held: Held,
    pub core: Arc<Core>,
    pub clock: Arc<ManualClock>,
    pub seen: Arc<Mutex<Seen>>,
    hook: Arc<Mutex<Hook>>,
    /// The commands every plan reports.
    pub plan: Arc<Mutex<Vec<String>>>,
    workers: BTreeMap<String, mpsc::UnboundedSender<Ctl>>,
}

pub fn fleet_machines() -> Vec<MachineConfig> {
    let m = |name: &str, arch, tags: &[MachineTag], receives: bool, class: Option<&str>| {
        let mut p = policy(&format!("/farm/{name}"));
        p.receives_images = receives;
        p.max_guests = 8;
        p.max_parallel_builds = if receives { 0 } else { 2 };
        MachineConfig {
            name: name.into(),
            arch,
            tags: tags.to_vec(),
            policy: p,
            class: class.map(str::to_string),
            transfer_s: receives.then_some(20.0),
        }
    };
    use MachineTag::*;
    vec![
        m(
            "desktop",
            Arch::X86_64,
            &[BuilderX86, BuilderA64, TesterX86, TesterA64],
            false,
            None,
        ),
        m("mac", Arch::Aarch64, &[BuilderA64, TesterA64], false, None),
        m("pi1", Arch::Aarch64, &[TesterA64], true, Some("pi")),
    ]
}

pub fn fleet_config(dir: &Path) -> ServerConfig {
    let mut cfg = config(dir, &[]);
    cfg.machines = fleet_machines();
    cfg.tasks.default_suites = vec!["boot".into()];
    // Tests of the sweep want only the rules they set up.
    cfg.artifacts.keep_recent = 0;
    cfg.tokens.push(TokenConfig {
        user: "other".into(),
        token: OTHER_TOKEN.into(),
    });
    cfg
}

pub fn fake_info(id: &str) -> MachineInfo {
    let (arch, caps, cargo) = match id {
        "desktop" => (
            Arch::X86_64,
            vec![(Arch::X86_64, Accel::Kvm), (Arch::Aarch64, Accel::Tcg)],
            true,
        ),
        "mac" => (Arch::Aarch64, vec![(Arch::Aarch64, Accel::Hvf)], true),
        "laptop" => (Arch::X86_64, vec![(Arch::X86_64, Accel::Kvm)], true),
        _ => (Arch::Aarch64, vec![(Arch::Aarch64, Accel::Kvm)], false),
    };
    MachineInfo {
        image_cache_mb: None,
        id: id.into(),
        arch,
        guest_caps: caps
            .into_iter()
            .map(|(arch, accel)| GuestCap { arch, accel })
            .collect(),
        cpus: 16,
        mem_mb: 64_000,
        os: "linux".into(),
        worker_version: "0.1.0-fake".into(),
        has_cargo: cargo,
        // Set up for the Pi 5 checks and images.
        capabilities: if id == "desktop" {
            vec![
                "check:rpi5".into(),
                "board:rpi5".into(),
                "warm-builds".into(),
                "perf".into(),
                "perf-cmdline".into(),
            ]
        } else if id == "pi1" || id == "laptop" {
            vec!["perf".into(), "perf-cmdline".into()]
        } else {
            vec![]
        },
    }
}

fn fake_snapshot(id: &str, now: Ts, disks: &Disks, pressure: &Pressure) -> Snapshot {
    let mut s = snapshot(id, 5.0, vec![]);
    if let Some(p) = pressure.lock().unwrap().get(id) {
        s.psi.available = true;
        s.psi.io_full_avg10 = *p;
    }
    s.ts = now;
    s.mem_used_mb = 4_000;
    s.mem_free_mb = 60_000;
    s.disks[0].free_mb = *disks.lock().unwrap().get(id).unwrap_or(&400_000);
    s.disks[0].total_mb = 500_000;
    s
}

/// The key a fake plan reports for a commit and architecture.
pub fn fake_key(sha: &Sha, arch: Arch) -> BuildKey {
    let tail = if arch == Arch::Aarch64 {
        "a64a"
    } else {
        "8686"
    };
    BuildKey::new(format!("{}{tail}", &sha.as_str()[..12]))
}

pub fn planned(name: &str) -> PlannedCommand {
    PlannedCommand {
        name: name.into(),
        suite: "boot".into(),
        boot_group: String::new(),
        self_boots: true,
        needs_cargo: false,
        not_applicable: None,
        repeat: 1,
        no_retry: false,
        limit_s: None,
    }
}

pub fn command(spec: &TaskSpec, machine: &str, name: &str, status: CommandStatus) -> CommandResult {
    CommandResult {
        task: spec.id.clone(),
        name: name.into(),
        status,
        rc: Some(if status == CommandStatus::Ok { 0 } else { 1 }),
        seconds: 5.0,
        ran_host: machine.into(),
        accel: None,
        attempt: spec.attempt,
        prior_failures: 0,
        detail: None,
        runs: 1,
    }
}

/// What a healthy worker reports for a task.
fn default_result(machine: &str, spec: &TaskSpec, plan: &[String], now: Ts) -> TaskResult {
    let arch = spec.requirements.arch;
    let mut r = TaskResult {
        task: spec.id.clone(),
        machine: machine.into(),
        outcome: TaskOutcome::Completed,
        rc: Some(0),
        started: now,
        finished: now,
        commands: vec![],
        final_lines_seen: false,
        boots_seen: None,
        planned: vec![],
        key: None,
        key_inputs: vec![],
        artifact: None,
        how: None,
        copy_failed: None,
        failed_checks: vec![],
        perf: None,
    };
    match spec.kind {
        TaskKind::Plan => {
            r.planned = plan.iter().map(|n| planned(n)).collect();
            r.key = Some(fake_key(&spec.sha, arch));
            r.key_inputs = vec![KeyInput {
                name: "tree".into(),
                digest: spec.sha.to_string(),
            }];
        }
        TaskKind::Build | TaskKind::FetchArtifact => {
            r.key = spec.key.clone();
            r.key_inputs = vec![KeyInput {
                name: "tree".into(),
                digest: spec.sha.to_string(),
            }];
            r.artifact = spec.key.clone().map(|key| ArtifactRecord {
                key,
                arch,
                board: spec.board.clone(),
                kind: ArtifactKind::ImageSet,
                built_on: machine.into(),
                files: vec![ArtifactFile {
                    path: "disk.img".into(),
                    size: 4,
                    sha256: "00".repeat(32),
                    written: None,
                }],
                kernel_tag: None,
            });
        }
        TaskKind::TestShard => {
            r.final_lines_seen = true;
            r.commands = spec
                .commands
                .iter()
                .map(|c| command(spec, machine, &c.name, CommandStatus::Ok))
                .collect();
        }
        _ => {}
    }
    r
}

struct Worker {
    places: Places,
    older: Places,
    cache_mb: CacheMb,
    kept: Kept,
    disks: Disks,
    pressure: Pressure,
    held: Held,
    id: String,
    core: Arc<Core>,
    clock: Arc<ManualClock>,
    seen: Arc<Mutex<Seen>>,
    hook: Arc<Mutex<Hook>>,
    plan: Arc<Mutex<Vec<String>>>,
    seq: u64,
}

impl Worker {
    fn next(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn finish(&mut self, w: &InProcessWorker, spec: &TaskSpec, mut result: TaskResult) {
        result.finished = self.clock.now();
        if spec.kind == TaskKind::TestShard {
            for c in result.commands.clone() {
                let seq = self.next();
                w.send(WorkerMsg::Command { seq, result: c });
            }
        }
        let seq = self.next();
        w.send(WorkerMsg::TaskDone { seq, result });
    }

    async fn run(
        mut self,
        mut ctl: mpsc::UnboundedReceiver<Ctl>,
        ready: tokio::sync::oneshot::Sender<()>,
    ) {
        // A machine with the overflow role has cargo and a kept build tree.
        let mut info = fake_info(&self.id);
        if self.places.lock().unwrap().contains(&self.id) {
            info.capabilities.push(PLACE_CAPABILITY.into());
        }
        if self.older.lock().unwrap().contains(&self.id) {
            info.capabilities.retain(|c| c != "perf-cmdline");
        }
        info.image_cache_mb = self.cache_mb.lock().unwrap().get(&self.id).copied();
        info.has_cargo |= self.core.config().machines.iter().any(|m| {
            m.name.as_str() == self.id
                && m.tags
                    .contains(&fleet_proto::MachineTag::OverflowBuilderA64)
        });
        let hello = WorkerMsg::Hello {
            proto: PROTO_VERSION,
            info,
            running: vec![],
            last_seq: 0,
        };
        let (mut w, first) = connect_as(
            &self.core,
            Peer::Cert {
                cn: self.id.clone(),
            },
            hello,
        )
        .await;
        // Like a real worker, continue the sequence the server has acked.
        match first {
            ServerMsg::Welcome { acked_seq, .. } => self.seq = acked_seq,
            other => panic!("no welcome: {other:?}"),
        }
        w.send(WorkerMsg::Heartbeat {
            held: None,
            snapshot: fake_snapshot(&self.id, self.clock.now(), &self.disks, &self.pressure),
        });
        let _ = ready.send(());
        let mut held: BTreeMap<TaskId, (TaskSpec, TaskResult)> = BTreeMap::new();
        let mut dead = None;
        loop {
            tokio::select! {
                m = w.rx.recv() => match m {
                    None => break,
                    Some(ServerMsg::Offer { task, keep_images, .. }) => {
                        let spec = *task;
                        self.kept.lock().unwrap().insert(spec.id.clone(), keep_images);
                        self.seen.lock().unwrap().offers.push((self.id.clone(), spec.clone()));
                        let plan = self.plan.lock().unwrap().clone();
                        let mut result = default_result(&self.id, &spec, &plan, self.clock.now());
                        let hook = self.hook.lock().unwrap().clone();
                        match hook(&self.id, &spec, &mut result) {
                            Do::Refuse(reason) => {
                                let seq = self.next();
                                w.send(WorkerMsg::TaskRefused { seq, task: spec.id.clone(), reason });
                            }
                            action => {
                                let seq = self.next();
                                w.send(WorkerMsg::TaskAccepted { seq, task: spec.id.clone() });
                                let seq = self.next();
                                w.send(WorkerMsg::TaskStarted { seq, task: spec.id.clone(), ts: self.clock.now() });
                                let seq = self.next();
                                w.send(WorkerMsg::Log {
                                    seq,
                                    task: spec.id.clone(),
                                    offset: 0,
                                    data: format!("{} runs {} on {}\n", spec.id, spec.kind_name(), self.id),
                                });
                                if matches!(action, Do::Hold) {
                                    held.insert(spec.id.clone(), (spec, result));
                                } else {
                                    self.finish(&w, &spec, result);
                                }
                            }
                        }
                    }
                    Some(ServerMsg::Cancel { task, .. }) => {
                        self.seen.lock().unwrap().cancels.push((self.id.clone(), task.clone()));
                        if let Some((spec, mut result)) = held.remove(&task) {
                            result.outcome = TaskOutcome::Cancelled;
                            result.rc = None;
                            result.commands.clear();
                            result.final_lines_seen = false;
                            self.finish(&w, &spec, result);
                        }
                    }
                    Some(ServerMsg::Renew { tasks, .. }) => {
                        self.seen.lock().unwrap().renews.push((self.id.clone(), tasks));
                    }
                    Some(_) => {}
                },
                c = ctl.recv() => match c {
                    None => break,
                    Some(Ctl::Kill(tx)) => {
                        dead = Some(tx);
                        break;
                    }
                    Some(Ctl::Beat) => {
                        let mut snapshot = fake_snapshot(&self.id, self.clock.now(), &self.disks, &self.pressure);
                        snapshot.running_tasks = held.keys().cloned().collect();
                        w.send(WorkerMsg::Heartbeat { snapshot, held: self.held.lock().unwrap().get(&self.id).cloned() });
                    }
                    Some(Ctl::Release(task)) => {
                        if let Some((spec, result)) = held.remove(&task) {
                            self.finish(&w, &spec, result);
                        }
                    }
                },
            }
        }
        w.close().await;
        if let Some(tx) = dead {
            let _ = tx.send(());
        }
    }
}

pub trait KindName {
    fn kind_name(&self) -> &'static str;
}

impl KindName for TaskSpec {
    fn kind_name(&self) -> &'static str {
        match self.kind {
            TaskKind::Plan => "plan",
            TaskKind::Build => "build",
            TaskKind::FetchArtifact => "fetch",
            TaskKind::TestShard => "shard",
            TaskKind::Check => "check",
            _ => "other",
        }
    }
}

pub const OTHER_TOKEN: &str = "other-token-0123456789";
pub const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

impl Fleet {
    /// Opens a core in `dir` and connects the named fake workers.
    pub async fn start_with(dir: &Path, cfg: ServerConfig, names: &[&str], start: Ts) -> Fleet {
        let clock = Arc::new(ManualClock::new(start));
        let core = Core::open(cfg, clock.clone()).await.unwrap();
        let mut f = Fleet {
            disks: Disks::default(),
            cache_mb: CacheMb::default(),
            places: Places::default(),
            older: Places::default(),
            kept: Kept::default(),
            pressure: Pressure::default(),
            held: Held::default(),
            core,
            clock,
            seen: Arc::default(),
            hook: Arc::new(Mutex::new(Arc::new(
                |_: &str, _: &TaskSpec, _: &mut TaskResult| Do::Send,
            ))),
            plan: Arc::new(Mutex::new(
                ["t1", "t2", "t3", "t4"]
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
            )),
            workers: BTreeMap::new(),
        };
        let _ = dir;
        for n in names {
            f.connect(n).await;
        }
        f
    }

    pub async fn start(dir: &Path) -> Fleet {
        Self::start_with(dir, fleet_config(dir), &["desktop", "mac", "pi1"], T0).await
    }

    pub async fn connect(&mut self, name: &str) {
        let (tx, rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let w = Worker {
            disks: self.disks.clone(),
            cache_mb: self.cache_mb.clone(),
            places: self.places.clone(),
            older: self.older.clone(),
            kept: self.kept.clone(),
            pressure: self.pressure.clone(),
            held: self.held.clone(),
            id: name.to_string(),
            core: self.core.clone(),
            clock: self.clock.clone(),
            seen: self.seen.clone(),
            hook: self.hook.clone(),
            plan: self.plan.clone(),
            seq: 0,
        };
        tokio::spawn(w.run(rx, ready_tx));
        ready_rx.await.unwrap();
        self.workers.insert(name.to_string(), tx);
        self.heard(&[name]).await;
    }

    /// Waits until the server has a snapshot of "now" from these workers.
    async fn heard(&self, names: &[&str]) {
        let now = self.clock.now();
        for n in names {
            let core = self.core.clone();
            let id: MachineId = (*n).into();
            eventually("the heartbeat arrived", || {
                let core = core.clone();
                let id = id.clone();
                async move {
                    core.machine(&id)
                        .await
                        .is_some_and(|m| m.last_seen == Some(now) && m.snapshot.is_some())
                }
            })
            .await;
        }
    }

    pub fn set_hook(
        &self,
        hook: impl Fn(&str, &TaskSpec, &mut TaskResult) -> Do + Send + Sync + 'static,
    ) {
        *self.hook.lock().unwrap() = Arc::new(hook);
    }

    pub fn set_plan(&self, names: &[&str]) {
        *self.plan.lock().unwrap() = names.iter().map(|s| s.to_string()).collect();
    }

    /// Every connected worker sends a heartbeat.
    pub async fn beat(&self) {
        for tx in self.workers.values() {
            let _ = tx.send(Ctl::Beat);
        }
        let names: Vec<&str> = self.workers.keys().map(String::as_str).collect();
        self.heard(&names).await;
    }

    /// Moves the clock, lets every live worker report and runs the tick.
    pub async fn advance(&self, secs: i64) {
        self.clock.advance(secs);
        self.beat().await;
        self.core.tick().await.unwrap();
    }

    /// The worker's connection drops without a word.
    pub async fn kill(&mut self, name: &str) {
        if let Some(tx) = self.workers.remove(name) {
            let (done_tx, done_rx) = tokio::sync::oneshot::channel();
            let _ = tx.send(Ctl::Kill(done_tx));
            let _ = done_rx.await;
        }
    }

    pub fn release(&self, machine: &str, task: &TaskId) {
        let _ = self.workers[machine].send(Ctl::Release(task.clone()));
    }

    pub fn offers(&self) -> Vec<(String, TaskSpec)> {
        self.seen.lock().unwrap().offers.clone()
    }

    pub fn offers_of(&self, job: &JobId, kind: TaskKind) -> Vec<(String, TaskSpec)> {
        self.offers()
            .into_iter()
            .filter(|(_, s)| &s.job == job && s.kind == kind)
            .collect()
    }

    /// `POST /jobs` as the test user.
    pub async fn submit(&self, body: serde_json::Value) -> Job {
        let r = post(&self.core, "/api/v1/jobs", &body.to_string()).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.text);
        r.parse()
    }

    pub async fn lane_run(&self, sha: &str, arches: &[&str]) -> Job {
        self.submit(serde_json::json!({"kind": "lane-run", "ref": sha, "arches": arches}))
            .await
    }

    /// Waits (real time) for the job to end and returns it.
    pub async fn finished(&self, id: &JobId) -> Job {
        let (job, timed_out) = self
            .core
            .wait_job(id, Duration::from_secs(20))
            .await
            .unwrap();
        if timed_out {
            let d = get(&self.core, &format!("/api/v1/jobs/{id}")).await;
            let ev: Vec<String> = events_of(&self.core, "")
                .await
                .iter()
                .map(|e| format!("{} {:?} {:?} {}", e.kind, e.machine, e.task, e.detail))
                .collect();
            panic!(
                "job {id} did not finish: {}\nevents:\n{}",
                &d.text[..d.text.len().min(300)],
                ev.join("\n")
            );
        }
        job
    }

    /// Waits until an offer matching `pred` has been seen and returns it.
    pub async fn offer_where(
        &self,
        what: &str,
        pred: impl Fn(&str, &TaskSpec) -> bool,
    ) -> (String, TaskSpec) {
        for _ in 0..2000 {
            if let Some(o) = self.offers().into_iter().find(|(m, s)| pred(m, s)) {
                return o;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let ev: Vec<String> = events_of(&self.core, "")
            .await
            .iter()
            .map(|e| format!("{} {:?} {:?} {}", e.kind, e.machine, e.task, e.detail))
            .collect();
        panic!(
            "no such offer: {what}; saw {:?}\nevents:\n{}",
            self.offer_log(),
            ev.join("\n")
        );
    }

    pub fn offer_log(&self) -> Vec<String> {
        self.offers()
            .iter()
            .map(|(m, s)| format!("{}:{}@{m}", s.id, s.kind_name()))
            .collect()
    }

    pub async fn result(&self, id: &JobId) -> JobResult {
        get(&self.core, &format!("/api/v1/jobs/{id}/result"))
            .await
            .parse()
    }
}
