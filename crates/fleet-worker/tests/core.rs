//! The worker core over the in-memory transport: a test plays the server.
//!
//! Only `true`, `false` and `sleep` are ever spawned, and every test stops
//! what it started (see `Harness::drop`).

use fleet_proto::*;
use fleet_worker::exec::{signal_group, ProcRecord, SignalOutcome};
use fleet_worker::ledger::LedgerObserver;
use fleet_worker::outbox::seq_of;
use fleet_worker::procs::{self, Identity};
use fleet_worker::workspace::{LineObserver, SendError, TaskHooks};
use fleet_worker::{
    memory_transport, shutdown_pair, MemoryListener, MemoryPeer, ShutdownTrigger, Worker,
    WorkerOptions,
};
use std::path::PathBuf;
use std::time::Duration;
use tokio::task::JoinHandle;

const NAME: &str = "testhost";
const WAIT: Duration = Duration::from_secs(20);

struct Harness {
    _tmp: tempfile::TempDir,
    farm: PathBuf,
    state: PathBuf,
    listener: MemoryListener,
    trigger: Option<ShutdownTrigger>,
    run: Option<JoinHandle<anyhow::Result<()>>>,
    shim: Option<PathBuf>,
    hooks: Option<std::sync::Arc<dyn TaskHooks>>,
    trim: Vec<String>,
    headroom_mb: u64,
    keep_for: Option<Duration>,
    build_cpu_weight: Option<u32>,
}

impl Harness {
    async fn new() -> Self {
        Self::with_shim(None).await
    }

    async fn with_shim(shim: Option<PathBuf>) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let farm = base.join("farm");
        let state = base.join("state");
        std::fs::create_dir_all(&farm).unwrap();
        let (_, listener) = memory_transport();
        let mut h = Self {
            _tmp: tmp,
            farm,
            state,
            listener,
            trigger: None,
            run: None,
            shim,
            hooks: None,
            trim: vec![],
            headroom_mb: 0,
            keep_for: None,
            build_cpu_weight: None,
        };
        h.start().await;
        h
    }

    fn options(&self) -> WorkerOptions {
        let mut o = WorkerOptions::new(
            NAME,
            self.state.clone(),
            vec![self.farm.to_str().unwrap().to_string()],
        );
        o.heartbeat = Duration::from_millis(100);
        o.kill_grace = Duration::from_millis(500);
        o.log_poll = Duration::from_millis(20);
        o.backoff_min = Duration::from_millis(20);
        o.backoff_max = Duration::from_millis(100);
        o.greeting_timeout = Duration::from_secs(10);
        o.disk_floor_gb = 0;
        o.shim = self.shim.clone();
        o.tmp_dir = Some(self.tmp_dir());
        o.trim_command = self.trim.clone();
        o.evidence_retry = Some(Duration::from_millis(50));
        o.keep_for = self.keep_for.unwrap_or(o.keep_for);
        o.build_cpu_weight = self.build_cpu_weight;
        if let Some(h) = &self.hooks {
            o.hooks = h.clone();
        }
        o
    }

    /// Stands for `/tmp`.
    fn tmp_dir(&self) -> PathBuf {
        let d = self.farm.parent().unwrap().join("tmp");
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// Starts a worker process-equivalent on the same state directory.
    async fn start(&mut self) {
        let (connector, listener) = memory_transport();
        self.listener = listener;
        let (trigger, shutdown) = shutdown_pair();
        let worker = Worker::new(self.options()).await.unwrap();
        self.trigger = Some(trigger);
        self.run = Some(tokio::spawn(worker.run(connector, shutdown)));
    }

    /// Simulates a worker crash: the core stops at once, tasks keep running.
    async fn crash(&mut self) {
        let run = self.run.take().unwrap();
        run.abort();
        let _ = run.await;
        self.trigger = None;
    }

    fn policy(&self) -> MachinePolicy {
        MachinePolicy {
            receives_images: false,
            max_guests: 4,
            max_parallel_builds: 2,
            reserved_cpus: 0,
            disk_floor_gb: 0,
            disk_headroom_mb: self.headroom_mb,
            farm_roots: vec![self.farm.to_str().unwrap().to_string()],
            protected_paths: vec![],
            never_reboot: false,
            speed_first: false,
        }
    }

    fn welcome(&self, acked_seq: u64, stop: Vec<TaskId>) -> ServerMsg {
        ServerMsg::Welcome {
            proto: PROTO_VERSION,
            policy: self.policy(),
            scrub: ScrubConfig::default(),
            acked_seq,
            stop,
        }
    }

    /// Accepts the worker's next connection and reads its Hello.
    async fn accept(&mut self) -> (MemoryPeer, Vec<TaskId>, u64) {
        let mut peer = tokio::time::timeout(WAIT, self.listener.accept())
            .await
            .expect("worker connects")
            .unwrap();
        match tokio::time::timeout(WAIT, peer.rx.recv())
            .await
            .expect("hello")
            .unwrap()
        {
            WorkerMsg::Hello {
                proto,
                info,
                running,
                last_seq,
            } => {
                assert_eq!(proto, PROTO_VERSION);
                assert_eq!(info.id.as_str(), NAME);
                (peer, running, last_seq)
            }
            other => panic!("first frame must be Hello, got {other:?}"),
        }
    }

    /// Accept, Hello, Welcome.
    async fn connect(&mut self) -> MemoryPeer {
        let (peer, _, last_seq) = self.accept().await;
        peer.tx.send(self.welcome(last_seq, vec![])).await.unwrap();
        peer
    }

    fn task_state_dir(&self, id: &str) -> PathBuf {
        self.state.join("tasks").join(format!("{id}.a1"))
    }

    fn workspace(&self, id: &str) -> PathBuf {
        self.farm.join("ws").join(format!("{id}.a1"))
    }

    fn proc_record(&self, id: &str) -> ProcRecord {
        ProcRecord::load(&self.task_state_dir(id)).expect("proc record")
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        if let Some(run) = self.run.take() {
            run.abort();
        }
        // Whatever a failed test left running: stop it, by its record only.
        if let Ok(rd) = std::fs::read_dir(self.state.join("tasks")) {
            for e in rd.flatten() {
                if let Some(rec) = ProcRecord::load(&e.path()) {
                    let _ = signal_group(&rec, nix::sys::signal::Signal::SIGKILL);
                }
            }
        }
    }
}

fn spec(id: &str, argv: &[&str]) -> TaskSpec {
    TaskSpec {
        id: TaskId::new(id),
        job: JobId::new("j-1"),
        kind: TaskKind::Build,
        sha: Sha::new("0123456789abcdef0123456789abcdef01234567"),
        requirements: Requirements {
            arch: Arch::X86_64,
            accel: vec![],
            cpus: 1,
            mem_mb: 16,
            disk_mb: 1,
            guests: 0,
            exclusive: Exclusive::None,
            image_policy: ImagePolicy::NoImages,
            needs_cargo: false,
            pin: None,
        },
        depends_on: vec![],
        commands: vec![],
        argv: argv.iter().map(|s| s.to_string()).collect(),
        env: Default::default(),
        key: None,
        board: None,
        timeout_s: 120,
        command_timeouts: Default::default(),
        keep: false,
        keep_output: false,
        attempt: 1,
        upload: false,
        perf: None,
    }
}

fn offer(spec: TaskSpec) -> ServerMsg {
    ServerMsg::Offer {
        keep_images: vec![],
        task: Box::new(spec),
        lease_expires: fleet_worker::now_ts() + 300,
    }
}

/// The next message that is not a heartbeat.
async fn next(peer: &mut MemoryPeer) -> WorkerMsg {
    loop {
        match tokio::time::timeout(WAIT, peer.rx.recv())
            .await
            .expect("worker message in time")
        {
            Some(WorkerMsg::Heartbeat { .. }) => continue,
            Some(m) => return m,
            None => panic!("worker hung up"),
        }
    }
}

async fn ack(peer: &MemoryPeer, msg: &WorkerMsg) {
    if let Some(seq) = seq_of(msg) {
        peer.tx.send(ServerMsg::Ack { seq }).await.unwrap();
    }
}

/// Reads (and optionally acks) until the TaskDone of `task`.
async fn until_done(
    peer: &mut MemoryPeer,
    task: &str,
    do_ack: bool,
) -> (Vec<WorkerMsg>, TaskResult) {
    let mut all = Vec::new();
    // Heartbeats go on for ever: without an end of its own this would too.
    let end = tokio::time::Instant::now() + 3 * WAIT;
    loop {
        assert!(
            tokio::time::Instant::now() < end,
            "{task} never ended: {:?}",
            kinds(&all)
        );
        let m = next(peer).await;
        if do_ack {
            ack(peer, &m).await;
        }
        all.push(m.clone());
        if let WorkerMsg::TaskDone { result, .. } = m {
            if result.task.as_str() == task {
                return (all, result);
            }
        }
    }
}

async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let end = tokio::time::Instant::now() + WAIT;
    while !cond() {
        assert!(
            tokio::time::Instant::now() < end,
            "timed out waiting for: {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn alive(rec: &ProcRecord) -> bool {
    procs::identify(rec.pid.unwrap(), rec.start.unwrap()) == Identity::Same
}

fn kinds(msgs: &[WorkerMsg]) -> Vec<&'static str> {
    msgs.iter()
        .map(|m| match m {
            WorkerMsg::Hello { .. } => "hello",
            WorkerMsg::Heartbeat { .. } => "heartbeat",
            WorkerMsg::TaskAccepted { .. } => "accepted",
            WorkerMsg::TaskRefused { .. } => "refused",
            WorkerMsg::TaskStarted { .. } => "started",
            WorkerMsg::Log { .. } => "log",
            WorkerMsg::Command { .. } => "command",
            WorkerMsg::TaskDone { .. } => "done",
            WorkerMsg::Bye { .. } => "bye",
        })
        .collect()
}

fn assert_seqs_increase(msgs: &[WorkerMsg]) {
    let seqs: Vec<u64> = msgs.iter().filter_map(seq_of).collect();
    assert!(
        seqs.windows(2).all(|w| w[0] < w[1]),
        "seq not strictly increasing: {seqs:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn without_scopes_a_build_is_nice_and_a_test_is_not() {
    let mut h = Harness::new().await;
    h.crash().await;
    h.build_cpu_weight = Some(20);
    h.start().await;
    let mut peer = h.connect().await;
    // The tests themselves may run under `nice`.
    let own = std::process::Command::new("nice").output().unwrap().stdout;
    let own: i32 = String::from_utf8(own).unwrap().trim().parse().unwrap();
    for (id, kind, want) in [
        ("j-n.t1", TaskKind::Build, own.max(7)),
        ("j-n.t2", TaskKind::TestShard, own),
    ] {
        let mut s = spec(id, &["sh", "-c", "exit $(nice)"]);
        s.kind = kind;
        peer.tx.send(offer(s)).await.unwrap();
        let (_, result) = until_done(&mut peer, id, true).await;
        assert_eq!(result.rc, Some(want), "{id}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn true_and_false_run_to_completion_and_are_collected() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;

    peer.tx
        .send(offer(spec("j-1.t1", &["true"])))
        .await
        .unwrap();
    let (msgs, result) = until_done(&mut peer, "j-1.t1", true).await;
    assert_eq!(kinds(&msgs), ["accepted", "started", "done"]);
    assert_seqs_increase(&msgs);
    assert_eq!(result.outcome, TaskOutcome::Completed);
    assert_eq!(result.rc, Some(0));
    assert_eq!(result.machine.as_str(), NAME);
    assert!(result.started <= result.finished);

    peer.tx
        .send(offer(spec("j-1.t2", &["false"])))
        .await
        .unwrap();
    let (msgs2, result) = until_done(&mut peer, "j-1.t2", true).await;
    assert_eq!(kinds(&msgs2), ["accepted", "started", "done"]);
    assert_eq!(result.outcome, TaskOutcome::Completed);
    assert_eq!(result.rc, Some(1));
    assert!(seq_of(&msgs2[0]).unwrap() > seq_of(msgs.last().unwrap()).unwrap());

    // Everything is acknowledged: workspace and task state are collected.
    let (ws1, ws2) = (h.workspace("j-1.t1"), h.workspace("j-1.t2"));
    let (sd1, sd2) = (h.task_state_dir("j-1.t1"), h.task_state_dir("j-1.t2"));
    eventually("garbage collection", || {
        !ws1.exists() && !ws2.exists() && !sd1.exists() && !sd2.exists()
    })
    .await;
    assert!(h.farm.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_waits_for_the_acks_and_keep_keeps_it() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-2.t1", &["true"])))
        .await
        .unwrap();
    let (msgs, _) = until_done(&mut peer, "j-2.t1", false).await;
    // Not acknowledged yet: nothing may be deleted.
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        h.workspace("j-2.t1").is_dir(),
        "workspace deleted before the acks"
    );
    for m in &msgs {
        ack(&peer, m).await;
    }
    let ws = h.workspace("j-2.t1");
    eventually("collection after acks", || !ws.exists()).await;

    let mut kept = spec("j-2.t2", &["true"]);
    kept.keep = true;
    peer.tx.send(offer(kept)).await.unwrap();
    until_done(&mut peer, "j-2.t2", true).await;
    let sd = h.task_state_dir("j-2.t2");
    eventually("state of the kept task collected", || !sd.exists()).await;
    assert!(h.workspace("j-2.t2").is_dir(), "a kept workspace must stay");
    assert!(
        h.state
            .join("kept")
            .join("j-2.t2.a1.manifest.json")
            .exists(),
        "its manifest is kept for later collection"
    );
    // Later: its time is over.
    h.crash().await;
    h.keep_for = Some(Duration::ZERO);
    h.start().await;
    let _peer = h.connect().await;
    let ws = h.workspace("j-2.t2");
    eventually("the kept workspace goes", || !ws.exists()).await;
    let left = || std::fs::read_dir(h.state.join("kept")).unwrap().count();
    eventually("and its manifest", || left() == 0).await;
}

/// A server that takes evidence, when it is not away.
#[derive(Default)]
struct Taker {
    away: std::sync::atomic::AtomicBool,
    got: std::sync::Mutex<Vec<(String, String, EvidenceMeta)>>,
}

impl TaskHooks for Taker {
    fn takes_evidence(&self) -> bool {
        true
    }
    fn send_evidence(
        &self,
        task: &TaskId,
        attempt: u32,
        name: &str,
        meta: &EvidenceMeta,
        file: &std::path::Path,
    ) -> Result<(), SendError> {
        assert!(attempt == 1 && std::fs::metadata(file).unwrap().len() > 0);
        if self.away.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(SendError::Later("away".into()));
        }
        let what = (task.to_string(), name.to_string(), meta.clone());
        self.got.lock().unwrap().push(what);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evidence_outlives_the_workspace_an_absent_server_and_a_restart() {
    let taker = std::sync::Arc::new(Taker::default());
    taker.away.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut h = Harness::new().await;
    h.crash().await;
    h.hooks = Some(taker.clone());
    h.start().await;
    let mut peer = h.connect().await;
    let t = "j-8.t1";
    peer.tx.send(offer(spec(t, &["sleep", "2"]))).await.unwrap();
    let ws = h.workspace(t);
    eventually("it runs", || ws.is_dir()).await;
    let fail = ws.join("logs/tests-x/fail/01-boot");
    std::fs::create_dir_all(&fail).unwrap();
    std::fs::write(fail.join("summary.json"), r#"{"suite":"boot","secs":1.0}"#).unwrap();
    std::fs::write(fail.join("serial-full.log"), "psk=hunter2\npanic\n").unwrap();
    // The result is as ever, and the workspace goes, server or not.
    let (_, r) = until_done(&mut peer, t, true).await;
    assert_eq!(r.rc, Some(0));
    eventually("the workspace goes", || !ws.exists()).await;
    let spool = h.state.join("evidence/j-8.t1.a1");
    assert!(spool.join("01-boot.tar.zst").is_file());
    assert!(taker.got.lock().unwrap().is_empty());
    h.crash().await;
    h.start().await;
    let _peer = h.connect().await;
    taker.away.store(false, std::sync::atomic::Ordering::SeqCst);
    eventually("it is sent", || !spool.exists()).await;
    let got = taker.got.lock().unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!((got[0].0.as_str(), got[0].1.as_str()), (t, "01-boot"));
    assert_eq!((got[0].2.command.as_str(), got[0].2.files), ("boot", 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn output_is_streamed_scrubbed_with_contiguous_offsets() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    // `sleep` rejects the argument and echoes it on stderr: output that
    // carries a secret.
    peer.tx
        .send(offer(spec("j-3.t1", &["sleep", "psk=hunter2"])))
        .await
        .unwrap();
    let (msgs, result) = until_done(&mut peer, "j-3.t1", true).await;
    assert_eq!(result.rc, Some(1));
    let mut log = String::new();
    for m in &msgs {
        if let WorkerMsg::Log {
            offset, data, task, ..
        } = m
        {
            assert_eq!(task.as_str(), "j-3.t1");
            assert_eq!(
                *offset as usize,
                log.len(),
                "log offsets must be contiguous"
            );
            log.push_str(data);
        }
    }
    assert!(log.contains("[scrubbed:psk]"), "{log:?}");
    assert!(!log.contains("hunter2"), "secret leaked: {log:?}");
    assert!(log.ends_with('\n'));
    let k = kinds(&msgs);
    assert_eq!(k[..2], ["accepted", "started"]);
    assert_eq!(k.last(), Some(&"done"));
    assert!(
        k[2..k.len() - 1].iter().all(|x| *x == "log") && k.len() > 3,
        "{k:?}"
    );
    assert_seqs_increase(&msgs);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_kills_the_task_and_only_the_task() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    // A bystander the worker did not start: it must survive everything.
    let mut bystander = std::process::Command::new("sleep")
        .arg("600")
        .spawn()
        .unwrap();

    peer.tx
        .send(offer(spec("j-4.t1", &["sleep", "600"])))
        .await
        .unwrap();
    let a = next(&mut peer).await;
    let s = next(&mut peer).await;
    assert_eq!(kinds(&[a.clone(), s.clone()]), ["accepted", "started"]);
    ack(&peer, &a).await;
    ack(&peer, &s).await;
    let rec = h.proc_record("j-4.t1");
    assert_eq!(rec.pgid, rec.pid, "the task leads its own process group");
    assert_ne!(
        rec.pgid,
        Some(nix::unistd::getpgrp().as_raw()),
        "not the worker's group"
    );
    assert!(alive(&rec));

    // A cancel for something else changes nothing.
    peer.tx
        .send(ServerMsg::Cancel {
            task: TaskId::new("j-9.t9"),
            reason: "x".into(),
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(alive(&rec));

    peer.tx
        .send(ServerMsg::Cancel {
            task: TaskId::new("j-4.t1"),
            reason: "user".into(),
        })
        .await
        .unwrap();
    let (msgs, result) = until_done(&mut peer, "j-4.t1", true).await;
    assert_eq!(kinds(&msgs), ["done"]);
    assert_eq!(result.outcome, TaskOutcome::Cancelled);
    assert_eq!(result.rc, None);
    eventually("sleep is dead", || !alive(&rec)).await;
    assert_eq!(
        signal_group(&rec, nix::sys::signal::Signal::SIGKILL),
        SignalOutcome::NothingToSignal
    );

    assert!(
        bystander.try_wait().unwrap().is_none(),
        "a process the worker did not start was signalled"
    );
    bystander.kill().unwrap();
    bystander.wait().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_that_ended_while_the_connection_was_down_is_forgotten() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    let drain = |on| ServerMsg::Drain {
        on,
        reason: "upgrade".into(),
    };
    peer.tx.send(drain(true)).await.unwrap();
    peer.tx
        .send(offer(spec("j-6.t1", &["true"])))
        .await
        .unwrap();
    let m = next(&mut peer).await;
    assert!(matches!(&m, WorkerMsg::TaskRefused { reason, .. } if reason == "draining"));
    ack(&peer, &m).await;
    drop(peer);

    // Undrained meanwhile: the server has nothing to say about it.
    let (mut peer, _, _) = h.accept().await;
    peer.tx.send(h.welcome(0, vec![])).await.unwrap();
    peer.tx
        .send(offer(spec("j-6.t2", &["true"])))
        .await
        .unwrap();
    until_done(&mut peer, "j-6.t2", true).await;
    drop(peer);

    // Still drained: the server repeats it after the welcome.
    let (mut peer, _, _) = h.accept().await;
    peer.tx.send(h.welcome(0, vec![])).await.unwrap();
    peer.tx.send(drain(true)).await.unwrap();
    peer.tx
        .send(offer(spec("j-6.t3", &["true"])))
        .await
        .unwrap();
    let m = next(&mut peer).await;
    assert!(matches!(&m, WorkerMsg::TaskRefused { reason, .. } if reason == "draining"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unacked_messages_are_resent_after_reconnect() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-5.t1", &["sleep", "psk=x"])))
        .await
        .unwrap();
    // The server stores nothing: no acks at all.
    let (first, _) = until_done(&mut peer, "j-5.t1", false).await;
    assert!(first.len() >= 4);
    let last_seq = seq_of(first.last().unwrap()).unwrap();
    drop(peer);

    // Reconnect. The server only got the first message to disk.
    let (mut peer, running, hello_seq) = h.accept().await;
    assert!(running.is_empty());
    assert_eq!(hello_seq, last_seq);
    let stored = seq_of(&first[0]).unwrap();
    peer.tx.send(h.welcome(stored, vec![])).await.unwrap();
    let mut resent = Vec::new();
    for _ in 1..first.len() {
        resent.push(next(&mut peer).await);
    }
    assert_eq!(
        resent,
        first[1..].to_vec(),
        "the same messages, same seq, same order"
    );

    // Drop again without acking: they come back a third time, then stop
    // once acknowledged.
    drop(peer);
    let (mut peer, _, _) = h.accept().await;
    peer.tx.send(h.welcome(stored, vec![])).await.unwrap();
    for want in &first[1..] {
        let got = next(&mut peer).await;
        assert_eq!(&got, want);
        ack(&peer, &got).await;
    }
    let ws = h.workspace("j-5.t1");
    eventually("collection after the late acks", || !ws.exists()).await;
    drop(peer);
    let (mut peer, _, _) = h.accept().await;
    peer.tx.send(h.welcome(0, vec![])).await.unwrap();
    // Nothing is pending any more: the next thing we see is new work.
    peer.tx
        .send(offer(spec("j-5.t2", &["true"])))
        .await
        .unwrap();
    let m = next(&mut peer).await;
    assert!(
        matches!(&m, WorkerMsg::TaskAccepted { seq, task } if *seq == last_seq + 1 && task.as_str() == "j-5.t2"),
        "{m:?}"
    );
    until_done(&mut peer, "j-5.t2", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tasks_survive_a_server_outage_and_stop_when_told() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-6.t1", &["sleep", "600"])))
        .await
        .unwrap();
    peer.tx
        .send(offer(spec("j-6.t2", &["sleep", "1"])))
        .await
        .unwrap();
    let mut started = 0;
    while started < 2 {
        let m = next(&mut peer).await;
        ack(&peer, &m).await;
        if matches!(m, WorkerMsg::TaskStarted { .. }) {
            started += 1;
        }
    }
    let rec = h.proc_record("j-6.t1");
    // The server goes away for a while; the short task ends meanwhile.
    drop(peer);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(alive(&rec), "a server outage must not stop running tasks");

    // The worker has been dialling all along; that attempt's Hello is from
    // the start of the outage. Let it fail and take the next one.
    let (stale, _, _) = h.accept().await;
    drop(stale);
    let (mut peer, running, last_seq) = h.accept().await;
    assert_eq!(
        running,
        vec![TaskId::new("j-6.t1")],
        "Hello lists what still runs"
    );
    // The server re-placed t1 while the worker was away: stop it.
    peer.tx
        .send(h.welcome(0, vec![TaskId::new("j-6.t1")]))
        .await
        .unwrap();
    let mut done = std::collections::BTreeMap::new();
    while done.len() < 2 {
        let m = next(&mut peer).await;
        ack(&peer, &m).await;
        if let WorkerMsg::TaskDone { seq, result } = m {
            done.insert(result.task.as_str().to_string(), (seq, result));
        }
    }
    // The buffered result of the task that ended during the outage.
    let (seq2, r2) = &done["j-6.t2"];
    assert_eq!(
        (r2.outcome.clone(), r2.rc),
        (TaskOutcome::Completed, Some(0))
    );
    assert!(
        *seq2 <= last_seq,
        "it was produced while the server was away"
    );
    assert_eq!(done["j-6.t1"].1.outcome, TaskOutcome::Cancelled);
    eventually("stopped task is dead", || !alive(&rec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offers_are_refused_without_lease_while_draining_or_by_the_guard() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    async fn refusal(peer: &mut MemoryPeer, id: &str) -> String {
        let m = next(peer).await;
        ack(peer, &m).await;
        match m {
            WorkerMsg::TaskRefused { task, reason, .. } => {
                assert_eq!(task.as_str(), id);
                reason
            }
            other => panic!("expected a refusal for {id}, got {other:?}"),
        }
    }

    // No valid lease, no work.
    let expired = ServerMsg::Offer {
        keep_images: vec![],
        task: Box::new(spec("j-7.t1", &["true"])),
        lease_expires: fleet_worker::now_ts() - 1,
    };
    peer.tx.send(expired).await.unwrap();
    assert!(refusal(&mut peer, "j-7.t1")
        .await
        .starts_with("lease-expired"));

    peer.tx
        .send(ServerMsg::Drain {
            on: true,
            reason: "perf".into(),
        })
        .await
        .unwrap();
    peer.tx
        .send(offer(spec("j-7.t2", &["true"])))
        .await
        .unwrap();
    assert_eq!(refusal(&mut peer, "j-7.t2").await, "draining");
    peer.tx
        .send(ServerMsg::Drain {
            on: false,
            reason: "".into(),
        })
        .await
        .unwrap();

    // Ids and programs that would leave the farm.
    peer.tx
        .send(offer(spec("../../escape", &["true"])))
        .await
        .unwrap();
    assert!(refusal(&mut peer, "../../escape")
        .await
        .starts_with("bad-task"));
    peer.tx
        .send(offer(spec(
            "j-7.t3",
            &["../../../../../../../../usr/bin/true"],
        )))
        .await
        .unwrap();
    assert!(refusal(&mut peer, "j-7.t3").await.starts_with("path-guard"));
    peer.tx.send(offer(spec("j-7.t4", &[]))).await.unwrap();
    assert!(refusal(&mut peer, "j-7.t4").await.starts_with("bad-task"));
    let mut big = spec("j-7.t5", &["true"]);
    big.requirements.disk_mb = u64::MAX / 4;
    // The room check needs a disk reading; wait for the first heartbeat data.
    tokio::time::sleep(Duration::from_millis(400)).await;
    peer.tx.send(offer(big)).await.unwrap();
    assert!(refusal(&mut peer, "j-7.t5").await.starts_with("no-room"));

    // A policy change without reconnect: the workspace area becomes protected.
    let mut policy = h.policy();
    policy.protected_paths = vec![h.farm.join("ws").to_str().unwrap().to_string()];
    peer.tx
        .send(ServerMsg::Config {
            policy,
            scrub: ScrubConfig::default(),
        })
        .await
        .unwrap();
    peer.tx
        .send(offer(spec("j-7.t6", &["true"])))
        .await
        .unwrap();
    let reason = refusal(&mut peer, "j-7.t6").await;
    assert!(reason.starts_with("path-guard"), "{reason}");
    assert!(
        !h.farm.join("ws").exists(),
        "nothing may be created for a refused task"
    );
    assert!(!h.state.join("tasks").join("j-7.t6.a1").exists());

    // Back to normal: work is accepted again.
    peer.tx
        .send(ServerMsg::Config {
            policy: h.policy(),
            scrub: ScrubConfig::default(),
        })
        .await
        .unwrap();
    peer.tx
        .send(offer(spec("j-7.t7", &["true"])))
        .await
        .unwrap();
    let (msgs, r) = until_done(&mut peer, "j-7.t7", true).await;
    assert_eq!(kinds(&msgs), ["accepted", "started", "done"]);
    assert_eq!(r.rc, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_past_its_time_limit_is_stopped() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    let mut s = spec("j-8.t1", &["sleep", "600"]);
    s.timeout_s = 1;
    peer.tx.send(offer(s)).await.unwrap();
    let a = next(&mut peer).await;
    let st = next(&mut peer).await;
    assert_eq!(kinds(&[a, st]), ["accepted", "started"]);
    let rec = h.proc_record("j-8.t1");
    let (msgs, result) = until_done(&mut peer, "j-8.t1", true).await;
    // Not a success and not an infrastructure error: it ran and has no status.
    assert_eq!(result.outcome, TaskOutcome::Completed);
    assert_eq!(result.rc, None);
    let log: String = msgs
        .iter()
        .filter_map(|m| {
            if let WorkerMsg::Log { data, .. } = m {
                Some(data.as_str())
            } else {
                None
            }
        })
        .collect();
    assert!(log.contains("time limit"), "{log:?}");
    eventually("timed-out task is dead", || !alive(&rec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeats_carry_a_snapshot_with_the_running_tasks() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-9.t1", &["sleep", "600"])))
        .await
        .unwrap();
    let snapshot = loop {
        match tokio::time::timeout(WAIT, peer.rx.recv())
            .await
            .unwrap()
            .unwrap()
        {
            WorkerMsg::Heartbeat {
                snapshot,
                held: None,
            } if !snapshot.running_tasks.is_empty() && !snapshot.disks.is_empty() => {
                break snapshot
            }
            m => ack(&peer, &m).await,
        }
    };
    assert_eq!(snapshot.machine.as_str(), NAME);
    assert_eq!(snapshot.running_tasks, vec![TaskId::new("j-9.t1")]);
    assert_eq!(snapshot.disks[0].root, h.farm.to_str().unwrap());
    assert!((fleet_worker::now_ts() - snapshot.ts).abs() < 30);
    assert_eq!(snapshot.guest_count, 0);
    peer.tx
        .send(ServerMsg::Cancel {
            task: TaskId::new("j-9.t1"),
            reason: "done".into(),
        })
        .await
        .unwrap();
    until_done(&mut peer, "j-9.t1", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_worker_backs_off_and_tries_again() {
    let mut h = Harness::new().await;
    let (peer, _, _) = h.accept().await;
    peer.tx
        .send(ServerMsg::Refused {
            reason: "unknown machine".into(),
        })
        .await
        .unwrap();
    // An offer before Welcome must not start anything.
    let (peer2, _, _) = h.accept().await;
    peer2
        .tx
        .send(offer(spec("j-10.t0", &["true"])))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !h.state.join("tasks").join("j-10.t0.a1").exists(),
        "work started before Welcome"
    );
    drop(peer2);
    drop(peer);
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-10.t1", &["true"])))
        .await
        .unwrap();
    let (_, r) = until_done(&mut peer, "j-10.t1", true).await;
    assert_eq!(r.rc, Some(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clean_shutdown_stops_tasks_reports_them_and_says_bye() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-11.t1", &["sleep", "600"])))
        .await
        .unwrap();
    for _ in 0..2 {
        let m = next(&mut peer).await;
        ack(&peer, &m).await;
    }
    let rec = h.proc_record("j-11.t1");
    h.trigger.as_ref().unwrap().shutdown();
    // No ack: the worker may hang up right after Bye. The result stays in
    // its outbox for the next start.
    let (_, result) = until_done(&mut peer, "j-11.t1", false).await;
    assert!(
        matches!(
            &result.outcome,
            TaskOutcome::Infra {
                cause: InfraCause::WorkerLost,
                ..
            }
        ),
        "{:?}",
        result.outcome
    );
    assert!(matches!(next(&mut peer).await, WorkerMsg::Bye { .. }));
    let run = h.run.take().unwrap();
    tokio::time::timeout(WAIT, run)
        .await
        .expect("run returns")
        .unwrap()
        .unwrap();
    assert!(!alive(&rec));
    // After Bye the worker hangs up.
    assert!(tokio::time::timeout(WAIT, peer.rx.recv())
        .await
        .unwrap()
        .is_none());

    // The unacknowledged result is offered again by the next worker.
    h.start().await;
    let (mut peer, running, _) = h.accept().await;
    assert!(running.is_empty());
    peer.tx.send(h.welcome(0, vec![])).await.unwrap();
    let (_, again) = until_done(&mut peer, "j-11.t1", true).await;
    assert_eq!(again, result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn after_a_crash_without_shim_the_task_is_reaped_and_reported() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-12.t1", &["sleep", "600"])))
        .await
        .unwrap();
    let mut seen = Vec::new();
    for _ in 0..2 {
        let m = next(&mut peer).await;
        ack(&peer, &m).await;
        seen.push(m);
    }
    let rec = h.proc_record("j-12.t1");
    let seq_before = seq_of(seen.last().unwrap()).unwrap();
    h.crash().await;
    drop(peer);
    assert!(alive(&rec), "a worker crash does not take the task down");

    // A second worker on the same state directory is refused while one runs.
    h.start().await;
    assert!(
        Worker::new(h.options()).await.is_err(),
        "two workers on one state directory"
    );
    let (mut peer, _running, last_seq) = h.accept().await;
    assert!(last_seq >= seq_before, "seq persists across restarts");
    // The server has acked what it received, not what the restarted worker may
    // have queued since: that can hold the end of the orphaned task already.
    peer.tx.send(h.welcome(seq_before, vec![])).await.unwrap();
    let (msgs, result) = until_done(&mut peer, "j-12.t1", true).await;
    assert!(
        matches!(
            &result.outcome,
            TaskOutcome::Infra {
                cause: InfraCause::WorkerLost,
                ..
            }
        ),
        "{:?}",
        result.outcome
    );
    assert!(
        msgs.iter().filter_map(seq_of).all(|s| s > seq_before),
        "seq continues after the restart"
    );
    eventually("orphaned task reaped", || !alive(&rec)).await;
    let ws = h.workspace("j-12.t1");
    eventually("its workspace is collected", || !ws.exists()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_the_shim_a_task_is_adopted_across_a_restart_with_its_status() {
    let shim = PathBuf::from(env!("CARGO_BIN_EXE_fleet-worker"));
    let mut h = Harness::with_shim(Some(shim)).await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-13.t1", &["sleep", "2"])))
        .await
        .unwrap();
    for _ in 0..2 {
        let m = next(&mut peer).await;
        ack(&peer, &m).await;
    }
    let rec = h.proc_record("j-13.t1");
    assert!(rec.rc_file.is_some());
    h.crash().await;
    drop(peer);
    assert!(alive(&rec));

    h.start().await;
    let (mut peer, running, last_seq) = h.accept().await;
    assert_eq!(
        running,
        vec![TaskId::new("j-13.t1")],
        "the adopted task is reported in Hello"
    );
    peer.tx.send(h.welcome(last_seq, vec![])).await.unwrap();
    let (msgs, result) = until_done(&mut peer, "j-13.t1", true).await;
    assert_eq!(
        kinds(&msgs),
        ["done"],
        "no second TaskStarted for an adopted task"
    );
    assert_eq!(result.outcome, TaskOutcome::Completed);
    assert_eq!(
        result.rc,
        Some(0),
        "the real exit status, recorded by the shim"
    );
    eventually("adopted task gone", || !alive(&rec)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_the_shim_exit_codes_pass_through() {
    let shim = PathBuf::from(env!("CARGO_BIN_EXE_fleet-worker"));
    let mut h = Harness::with_shim(Some(shim)).await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-14.t1", &["false"])))
        .await
        .unwrap();
    let (_, r) = until_done(&mut peer, "j-14.t1", true).await;
    assert_eq!((r.outcome, r.rc), (TaskOutcome::Completed, Some(1)));
    // A program that does not exist ends as a status, not as a hang.
    peer.tx
        .send(offer(spec("j-14.t2", &["fleet-no-such-program-xyz"])))
        .await
        .unwrap();
    let (_, r) = until_done(&mut peer, "j-14.t2", true).await;
    assert_eq!(r.rc, Some(127));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_program_without_shim_is_an_infra_error() {
    let mut h = Harness::new().await;
    let mut peer = h.connect().await;
    peer.tx
        .send(offer(spec("j-15.t1", &["fleet-no-such-program-xyz"])))
        .await
        .unwrap();
    let (msgs, r) = until_done(&mut peer, "j-15.t1", true).await;
    assert_eq!(kinds(&msgs), ["accepted", "done"]);
    assert!(
        matches!(r.outcome, TaskOutcome::Infra { .. }),
        "{:?}",
        r.outcome
    );
}

/// The ledger of a test shard, for a script that plays the task runner.
struct ShardHooks {
    report: PathBuf,
}

impl TaskHooks for ShardHooks {
    fn observer(&self, spec: &TaskSpec) -> Option<Box<dyn LineObserver>> {
        Some(Box::new(LedgerObserver::new(
            spec.id.clone(),
            MachineId::new(NAME),
            spec.attempt,
            true,
            self.report.clone(),
            [("/bin/rep".to_string(), 3)].into(),
        )))
    }
}

/// Two boot groups. The script stops at each `wait N` until the test lets
/// it go on: in the middle of a line, between the runs of a repeated
/// command, between a row and its footer, and between the two groups.
const SHARD_SH: &str = r#"
wait() { while [ ! -e "$GATES/$1" ]; do sleep 0.02; done; }
echo "runtests: arch=x86_64 accel=kvm gpu=none"
echo "=== /bin/a: RC=1 [ok, 1.0s] fails=1 boom"
echo "=== /bin/rep: RC=0 [ok, 1.0s] fails=0"
printf '=== /bin/b: RC=0 [o'; touch "$GATES/at1"; wait 1
echo 'k, 2.0s] fails=0'
echo "=== /bin/rep: RC=0 [ok, 1.0s] fails=0"
touch "$GATES/at2"; wait 2
echo "=== /bin/rep: RC=0 [ok, 1.0s] fails=0"
echo "boots failed: 0/1; overall: FAIL"
touch "$GATES/at3"; wait 3
echo "runtests rc=1 9s"
touch "$GATES/at4"; wait 4
echo "=== /bin/c: RC=0 [ok, 3.0s] fails=0"
echo "boots failed: 0/1; overall: PASS"
echo "runtests rc=0 3s"
exit 1
"#;

/// Runs the script and restarts the worker at the gates named.
async fn shard_with_restarts(restart_at: &[u32]) -> (Vec<WorkerMsg>, TaskResult) {
    let shim = PathBuf::from(env!("CARGO_BIN_EXE_fleet-worker"));
    let mut h = Harness::with_shim(Some(shim)).await;
    h.crash().await;
    let gates = h.farm.parent().unwrap().join("gates");
    std::fs::create_dir_all(&gates).unwrap();
    let report = gates.join("report.json");
    std::fs::write(&report, r#"{"invocations": 2}"#).unwrap();
    h.hooks = Some(std::sync::Arc::new(ShardHooks { report }));
    h.start().await;
    let mut peer = h.connect().await;
    let mut s = spec("j-16.t1", &["sh", "-c", SHARD_SH]);
    s.kind = TaskKind::TestShard;
    s.env
        .insert("GATES".into(), gates.to_str().unwrap().to_string());
    peer.tx.send(offer(s)).await.unwrap();
    let mut all: Vec<WorkerMsg> = Vec::new();
    let mut acked = 0;
    for gate in 1..=4u32 {
        let at = gates.join(format!("at{gate}"));
        // Read what comes while the script runs up to the gate, and a bit
        // longer, so that most of it was seen before the restart.
        let end = tokio::time::Instant::now() + WAIT;
        let mut quiet = 0;
        while quiet < 5 {
            assert!(tokio::time::Instant::now() < end, "gate {gate} not reached");
            match tokio::time::timeout(Duration::from_millis(30), peer.rx.recv()).await {
                Ok(Some(WorkerMsg::Heartbeat { .. })) | Err(_) => {
                    quiet += u32::from(at.exists());
                }
                Ok(Some(m)) => {
                    ack(&peer, &m).await;
                    acked = seq_of(&m).unwrap_or(acked);
                    all.push(m);
                }
                Ok(None) => panic!("worker hung up"),
            }
        }
        if restart_at.contains(&gate) {
            h.crash().await;
            drop(peer);
            h.start().await;
            let (p, running, _) = h.accept().await;
            assert_eq!(running, vec![TaskId::new("j-16.t1")]);
            p.tx.send(h.welcome(acked, vec![])).await.unwrap();
            peer = p;
        }
        std::fs::write(gates.join(gate.to_string()), "").unwrap();
    }
    let (msgs, result) = until_done(&mut peer, "j-16.t1", true).await;
    all.extend(msgs);
    (all, result)
}

/// A worker that was replaced while a shard ran reported only the commands
/// that ended after the restart, and no complete final lines.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shard_keeps_all_its_results_across_restarts() {
    let (_, whole) = shard_with_restarts(&[]).await;
    let rows = |r: &TaskResult| -> Vec<(String, CommandStatus, u32)> {
        r.commands
            .iter()
            .map(|c| (c.name.clone(), c.status, c.runs))
            .collect()
    };
    use CommandStatus::*;
    assert_eq!(
        rows(&whole),
        [
            ("/bin/a".to_string(), Fail, 1),
            ("/bin/b".to_string(), Ok, 1),
            ("/bin/rep".to_string(), Ok, 3),
            ("/bin/c".to_string(), Ok, 1),
        ]
    );
    for at in [&[1][..], &[2], &[3], &[4], &[1, 3], &[1, 2, 3, 4]] {
        let (msgs, r) = shard_with_restarts(at).await;
        assert_eq!(r.commands, whole.commands, "restarts at {at:?}");
        assert_eq!(
            (r.boots_seen, r.final_lines_seen),
            (Some(2), true),
            "{at:?}"
        );
        assert_eq!((r.rc, &r.outcome), (Some(1), &TaskOutcome::Completed));
        // Every row was sent once, and the log has no gap and no double.
        let sent: Vec<CommandResult> = msgs
            .iter()
            .filter_map(|m| match m {
                WorkerMsg::Command { result, .. } => Some(result.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(sent, whole.commands, "restarts at {at:?}");
        let mut log = String::new();
        for m in &msgs {
            if let WorkerMsg::Log { offset, data, .. } = m {
                assert_eq!(*offset, log.len() as u64, "restarts at {at:?}");
                log.push_str(data);
            }
        }
        assert_eq!(log.matches("=== ").count(), 6, "{log}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_leaves_nothing_in_tmp_and_touches_nothing_else_there() {
    let mut h = Harness::new().await;
    h.crash().await;
    let tmp = h.tmp_dir();
    let old = tmp.join("leandros-fleet-j-1-t9-a1-g0-root.img");
    let other = tmp.join("leandros-rf-farm-serial.log");
    for p in [&old, &other] {
        std::fs::write(p, "x").unwrap();
        let f = std::fs::File::options().write(true).open(p).unwrap();
        let hours = Duration::from_secs(3 * 3600);
        f.set_modified(std::time::SystemTime::now() - hours)
            .unwrap();
    }
    h.start().await;
    let mut peer = h.connect().await;
    eventually("what a crash left is gone", || !old.exists()).await;
    let script =
        "d=$1; for n in serial.log ssh; do echo x > $d/leandros-fleet-j-20-t1-a1-g0-$n; done; \
                  ulimit -S -c";
    let mut s = spec(
        "j-20.t1",
        &["sh", "-c", script, "sh", tmp.to_str().unwrap()],
    );
    s.timeout_s = 60;
    peer.tx.send(offer(s)).await.unwrap();
    let running = tmp.join("leandros-fleet-j-21-t1-a1-g0-serial.log");
    std::fs::write(&running, "x").unwrap();
    let (msgs, _) = until_done(&mut peer, "j-20.t1", true).await;
    let log: String = msgs
        .iter()
        .filter_map(|m| match m {
            WorkerMsg::Log { data, .. } => Some(data.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(log, "0\n", "no core dumps");
    eventually("the task's files are gone", || {
        !tmp.join("leandros-fleet-j-20-t1-a1-g0-ssh").exists()
            && !tmp.join("leandros-fleet-j-20-t1-a1-g0-serial.log").exists()
    })
    .await;
    assert!(running.exists() && other.exists());
}

/// A program named like a QEMU, started the way the harness does it: its
/// parent is gone when it ends.
#[cfg(target_os = "linux")]
#[test]
fn how_an_orphaned_qemu_ended_is_reported() {
    let t = tempfile::tempdir().unwrap();
    let qemu = t.path().join("qemu-system-x86_64");
    // A script goes by its own name. (A copy of `sleep` does not everywhere:
    // it can be one program for all tools, which goes by the name it has.)
    std::fs::write(&qemu, "#!/bin/sh\nsleep \"$1\" &\nwait\n").unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&qemu, std::fs::Permissions::from_mode(0o755)).unwrap();
    let run = |script: &str| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_fleet-worker"))
            .args(["reap", "--", "sh", "-c", script])
            .env("Q", &qemu)
            // The group is what belongs to the task.
            .env("LEANDROS_RUN_ID", "no-such-run")
            .output()
            .unwrap();
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
        )
    };
    // No step waits for a time, only for what it needs: a busy machine makes
    // the test slower and nothing else. `up`: the program has its name.
    // `gone`: it was collected, which comes after the report.
    let start = |s: &str| {
        format!(
            r#"p=$( ( "$Q" {s} >/dev/null 2>&1 & echo $! ) );
            gone() {{ while kill -0 "$p" 2>/dev/null; do sleep 0.05; done; }}"#
        )
    };
    let up = r#"until grep -q ^qemu-system "/proc/$p/comm"; do sleep 0.05; done;"#;
    let daemon = format!("{}\n{up}", start("30"));
    let died = "[fleet-runner] QEMU died under its test: qemu-system-x86 (pid ";

    let (rc, out) = run(&format!("{daemon} kill -SEGV $p; gone; echo end; exit 3"));
    assert_eq!(rc, Some(3), "{out}");
    let at = out.find(died);
    assert!(at.is_some() && out.contains("SIGSEGV"), "{out}");
    assert!(at < out.find("end"), "told when it happens: {out}");
    // It ended by itself.
    let (rc, out) = run(&format!("{}\ngone; echo end", start("0.1")));
    assert_eq!((rc, out.as_str()), (Some(0), "end\n"));
    // It still runs when the harness ends: nobody ended it.
    let (rc, out) = run(&format!("{}\n{up} echo end", start("4")));
    assert_eq!((rc, out.as_str()), (Some(0), "end\n"));
    // The harness was stopping it.
    let stop = "sh -c 'kill -SEGV $1; while kill -0 $1 2>/dev/null; do sleep 0.05; done' \
                driver.py $p stop";
    let (rc, out) = run(&format!("{daemon} {stop}; exit 0"));
    assert_eq!(rc, Some(0));
    assert!(
        out.contains("QEMU crashed in its cleanup") && !out.contains("died under"),
        "{out}"
    );
    // It dies together with the harness, while the watcher looks away.
    let both = "kill -STOP $PPID; kill -SEGV $p;
        until grep -q ') Z' /proc/$p/stat; do sleep 0.05; done;
        (sleep 0.3; kill -CONT $PPID) >/dev/null 2>&1 & exit 4";
    let (rc, out) = run(&format!("{daemon} {both}"));
    assert_eq!(rc, Some(4), "{out}");
    assert!(out.contains(died), "{out}");
}

/// Writes down when the cache was to be cut down.
struct GcLog(PathBuf);

impl TaskHooks for GcLog {
    fn gc(
        &self,
        _: &fleet_worker::guard::FsGuard,
        _: &[BuildKey],
        _: fleet_worker::workspace::CacheNeed,
    ) {
        use std::io::Write;
        let mut f = std::fs::File::options()
            .create(true)
            .append(true)
            .open(&self.0)
            .unwrap();
        writeln!(f, "evict").unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_without_room_for_a_task_is_trimmed_after_the_eviction() {
    let mut h = Harness::new().await;
    h.crash().await;
    let log = h.farm.parent().unwrap().join("log");
    h.hooks = Some(std::sync::Arc::new(GcLog(log.clone())));
    let script = "echo trim >> \"$1\"";
    h.trim = ["sh", "-c", script, "sh", log.to_str().unwrap()]
        .map(String::from)
        .to_vec();
    // Room enough: neither.
    h.start().await;
    let _peer = h.connect().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!log.exists());
    h.crash().await;
    // No disk has this much.
    h.headroom_mb = 1 << 40;
    h.start().await;
    let _peer = h.connect().await;
    let read = || std::fs::read_to_string(&log).unwrap_or_default();
    eventually("evicted, then trimmed", || read() == "evict\ntrim\n").await;
}
