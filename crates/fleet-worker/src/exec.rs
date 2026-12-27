//! Task execution and supervision (design 10.3, policy 4.7).
//!
//! Each task runs in its own process tree: a systemd scope where a user
//! manager is available, and always a process group of its own. The
//! program is exec'd directly from `argv`, never through a shell.
//!
//! What was spawned is written to the state directory before anything else
//! happens ([`ProcRecord`]). Signals go only to what is recorded there, and
//! only after checking that the recorded pid still belongs to the process
//! that was spawned (same start time). There is no lookup by name anywhere.
//!
//! The task's output goes to a file in the state directory. The supervisor
//! follows that file, scrubs it line by line and hands the scrubbed chunks
//! to the worker core. Because the output does not flow through a pipe
//! owned by the worker, a task survives a worker restart.

use crate::guard::FsGuard;
use crate::health::TaskGroups;
use crate::procs::{self, Identity};
use crate::scrub::{LineScrubber, Scrubber};
use crate::workspace::{LineObserver, TaskHooks, Workspace};
use fleet_proto::{
    CommandResult, InfraCause, MachineId, TaskId, TaskKind, TaskOutcome, TaskResult, TaskSpec, Ts,
};
use nix::sys::signal::Signal;
use serde::{Deserialize, Serialize};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

pub const PROC_FILE: &str = "proc.json";
pub const RAW_LOG_FILE: &str = "raw.log";
pub const RC_FILE: &str = "rc";
pub const MANIFEST_FILE: &str = "manifest.json";

/// What the worker spawned for a task. Written before the spawn (with the
/// scope name) and again right after it (with the pid).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcRecord {
    /// The transient systemd scope, when one is used. The name is unique to
    /// this task attempt.
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub pid: Option<i32>,
    /// The process group; its leader is `pid`.
    #[serde(default)]
    pub pgid: Option<i32>,
    /// Start-time token of `pid` (see [`procs::ProcSample::start`]).
    #[serde(default)]
    pub start: Option<u64>,
    /// The boot this record belongs to.
    #[serde(default)]
    pub boot_id: String,
    /// Where the exec shim leaves the exit status, when the shim is used.
    #[serde(default)]
    pub rc_file: Option<PathBuf>,
}

impl ProcRecord {
    pub fn load(dir: &Path) -> Option<Self> {
        serde_json::from_slice(&std::fs::read(dir.join(PROC_FILE)).ok()?).ok()
    }

    /// Durable: the record must not be lost when the host goes down right
    /// after the spawn.
    pub fn save(&self, dir: &Path) -> std::io::Result<()> {
        use std::io::Write;
        let tmp = dir.join("proc.tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(self).expect("record serialises"))?;
        f.sync_all()?;
        std::fs::rename(&tmp, dir.join(PROC_FILE))
    }
}

/// Why a signal was or was not sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignalOutcome {
    Sent,
    /// Nothing recorded, or the group is gone already.
    NothingToSignal,
    /// The recorded pid now belongs to another process, the record is from
    /// another boot, or the group has members the worker cannot account for.
    Refused,
}

/// Signals the recorded process group of a task, after verifying that it is
/// still the group the worker created.
pub fn signal_group(rec: &ProcRecord, sig: Signal) -> SignalOutcome {
    let (Some(pid), Some(pgid), Some(start)) = (rec.pid, rec.pgid, rec.start) else {
        return SignalOutcome::NothingToSignal;
    };
    if pid <= 1 || pgid <= 1 || pgid != pid {
        return SignalOutcome::Refused;
    }
    if rec.boot_id != procs::boot_id() {
        return SignalOutcome::Refused;
    }
    match procs::identify(pid, start) {
        Identity::Same => {}
        Identity::Reused => return SignalOutcome::Refused,
        Identity::Gone => {
            // The leader exited. A pid is not handed out again while a group
            // with that id has members, so remaining members are the task's
            // children. Where the process table is readable, double-check
            // that none of them is older than the leader was.
            if !leaderless_group_is_ours(pgid, start) {
                return SignalOutcome::Refused;
            }
        }
    }
    match nix::sys::signal::killpg(nix::unistd::Pid::from_raw(pgid), sig) {
        Ok(()) => SignalOutcome::Sent,
        Err(_) => SignalOutcome::NothingToSignal,
    }
}

#[cfg(target_os = "linux")]
fn leaderless_group_is_ours(pgid: i32, leader_start: u64) -> bool {
    match procs::list_processes() {
        Ok(all) => all
            .iter()
            .filter(|p| p.pgrp == pgid)
            .all(|p| p.start >= leader_start),
        Err(_) => false,
    }
}

#[cfg(not(target_os = "linux"))]
fn leaderless_group_is_ours(_pgid: i32, _leader_start: u64) -> bool {
    true
}

/// Signals every process in the task's scope. The scope name is unique to
/// the task attempt, so this cannot reach anything else.
async fn signal_scope(rec: &ProcRecord, sig: Signal) {
    let Some(scope) = &rec.scope else { return };
    if rec.boot_id != procs::boot_id() {
        return;
    }
    let mut cmd = tokio::process::Command::new("systemctl");
    cmd.args([
        "--user",
        "kill",
        &format!("--signal={}", sig.as_str()),
        scope,
    ])
    .stdin(std::process::Stdio::null())
    .stdout(std::process::Stdio::null())
    .stderr(std::process::Stdio::null())
    .kill_on_drop(true);
    // A unit that is already gone makes systemctl fail; that is fine.
    let _ = tokio::time::timeout(Duration::from_secs(10), cmd.status()).await;
}

async fn signal_task(rec: &ProcRecord, sig: Signal) -> SignalOutcome {
    let out = signal_group(rec, sig);
    signal_scope(rec, sig).await;
    out
}

/// True when `systemd-run --user --scope` really starts a program here.
/// Asking `systemctl` is not enough: in a chroot it does nothing and reports
/// success.
pub async fn scope_available() -> bool {
    if !cfg!(target_os = "linux") || !crate::metrics::in_path("systemd-run") {
        return false;
    }
    let mut cmd = tokio::process::Command::new("systemd-run");
    cmd.args(["--user", "--scope", "--quiet", "--collect", "true"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    matches!(tokio::time::timeout(Duration::from_secs(5), cmd.status()).await, Ok(Ok(st)) if st.success())
}

/// Resolves the program of a task and checks it against the guard.
///
/// * A bare name is looked up in `PATH`.
/// * A relative path is relative to the workspace and must stay inside the
///   farm roots.
/// * An absolute path may be anything outside the protected paths.
pub fn resolve_program(argv0: &str, workspace: &Path, guard: &FsGuard) -> Result<PathBuf, String> {
    if argv0.is_empty() {
        return Err("empty program name".to_string());
    }
    let p = Path::new(argv0);
    if p.is_absolute() {
        return guard.check_exec(p).map_err(|e| e.to_string());
    }
    if argv0.contains('/') {
        return guard
            .check_write(&workspace.join(p))
            .map_err(|e| e.to_string());
    }
    match crate::metrics::find_in_path(argv0) {
        Some(found) => guard
            .check_exec(&found)
            .map(|_| found)
            .map_err(|e| e.to_string()),
        // Not installed: the spawn will fail and report it.
        None => Ok(PathBuf::from(argv0)),
    }
}

/// Why a task is being stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    /// The server cancelled it.
    Cancel(String),
    /// The worker is shutting down and cannot keep the task.
    Shutdown,
}

/// What a supervisor tells the worker core.
#[derive(Debug)]
pub enum Event {
    Started {
        task: TaskId,
        ts: Ts,
    },
    /// A scrubbed chunk. `raw_offset` is how far the raw output has been
    /// consumed once this chunk is stored (the restart position).
    Log {
        task: TaskId,
        offset: u64,
        data: String,
        raw_offset: u64,
    },
    Command {
        task: TaskId,
        result: CommandResult,
    },
    Exited {
        task: TaskId,
        result: Box<TaskResult>,
    },
}

/// Executor settings shared by all tasks.
#[derive(Clone, Debug)]
pub struct ExecOpts {
    pub machine: MachineId,
    /// Wrap tasks in `systemd-run --user --scope`.
    pub use_scope: bool,
    /// The worker binary, used as exec shim (see [`crate::shim`]).
    pub shim: Option<PathBuf>,
    /// Tasks may dump core; else their limit is 0.
    pub core_dumps: bool,
    /// CPU weight of builds and compile checks (tests: 100), so that guests
    /// go first when all CPUs are busy. `None`: the same as tests.
    pub build_cpu_weight: Option<u32>,
    /// Time between TERM and KILL.
    pub kill_grace: Duration,
    /// How often the output file is read.
    pub log_poll: Duration,
}

/// A task that was already running when the worker started.
#[derive(Clone, Debug)]
pub struct Resume {
    pub proc_: ProcRecord,
    pub started: Option<Ts>,
    pub raw_offset: u64,
    pub log_offset: u64,
}

pub struct SuperviseArgs {
    pub spec: TaskSpec,
    /// The task's directory in the worker's state directory.
    pub state_dir: PathBuf,
    pub workspace: PathBuf,
    /// The lease, updated by `Renew`.
    pub lease: Arc<AtomicI64>,
    pub guard: Arc<FsGuard>,
    pub scrub: watch::Receiver<Arc<Scrubber>>,
    pub hooks: Arc<dyn TaskHooks>,
    pub opts: ExecOpts,
    pub events: mpsc::Sender<Event>,
    pub stop: watch::Receiver<Option<Stop>>,
    pub groups: TaskGroups,
    pub resume: Option<Resume>,
}

enum Waiter {
    Child(tokio::process::Child),
    /// Not our child (adopted after a restart): watch the recorded identity.
    Poll {
        pid: i32,
        start: u64,
        same_boot: bool,
    },
    Nothing,
}

impl Waiter {
    /// Resolves when the process is gone. The exit status is only known for
    /// an own child.
    async fn wait(&mut self) -> Option<i32> {
        match self {
            Waiter::Child(c) => match c.wait().await {
                Ok(st) => Some(crate::shim::exit_code(&st)),
                Err(_) => None,
            },
            Waiter::Poll {
                pid,
                start,
                same_boot,
            } => {
                while *same_boot && procs::identify(*pid, *start) == Identity::Same {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                None
            }
            Waiter::Nothing => None,
        }
    }
}

struct LogPump {
    task: TaskId,
    file: Option<std::fs::File>,
    path: PathBuf,
    read_pos: u64,
    raw_offset: u64,
    log_offset: u64,
    lines: LineScrubber,
    observer: Option<Box<dyn LineObserver>>,
    events: mpsc::Sender<Event>,
}

impl LogPump {
    async fn emit(&mut self, data: String) {
        if data.is_empty() {
            return;
        }
        if let Some(obs) = &mut self.observer {
            for line in data.lines() {
                for result in obs.line(line) {
                    let _ = self
                        .events
                        .send(Event::Command {
                            task: self.task.clone(),
                            result,
                        })
                        .await;
                }
            }
        }
        let offset = self.log_offset;
        self.log_offset += data.len() as u64;
        let _ = self
            .events
            .send(Event::Log {
                task: self.task.clone(),
                offset,
                data,
                raw_offset: self.raw_offset,
            })
            .await;
    }

    /// Reads what the task wrote since the last call. With `fin`, also
    /// flushes a last line without newline.
    async fn pump(&mut self, scrub: &watch::Receiver<Arc<Scrubber>>, fin: bool) {
        if self.file.is_none() {
            self.file = std::fs::File::open(&self.path).ok();
        }
        let scrubber = scrub.borrow().clone();
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = match &self.file {
                Some(f) => f.read_at(&mut buf, self.read_pos).unwrap_or(0),
                None => 0,
            };
            if n == 0 {
                break;
            }
            self.read_pos += n as u64;
            let mut out = String::new();
            self.raw_offset += self.lines.push(&buf[..n], &scrubber, &mut out) as u64;
            self.emit(out).await;
        }
        if fin {
            let mut out = String::new();
            self.raw_offset += self.lines.finish(&scrubber, &mut out) as u64;
            self.emit(out).await;
        }
    }

    /// Shows the observer what the task wrote before this worker took it
    /// over: the first `raw_offset` bytes, which end at a line. Nothing of
    /// it is sent again, that was done (and stored) before the offset was.
    /// Without this the result of an adopted task would only hold what came
    /// after the restart.
    fn replay(&mut self, scrub: &watch::Receiver<Arc<Scrubber>>) {
        let Some(obs) = self.observer.as_mut().filter(|_| self.raw_offset > 0) else {
            return;
        };
        let file = match std::fs::File::open(&self.path) {
            Ok(f) => f,
            Err(e) => {
                tracing::error!(task = %self.task, "the output before the restart is gone: {e}");
                return;
            }
        };
        let scrubber = scrub.borrow().clone();
        let mut lines = LineScrubber::new();
        let mut buf = vec![0u8; 64 * 1024];
        let mut at = 0;
        while at < self.raw_offset {
            let want = buf.len().min((self.raw_offset - at) as usize);
            let n = file.read_at(&mut buf[..want], at).unwrap_or(0);
            if n == 0 {
                break;
            }
            at += n as u64;
            let mut out = String::new();
            lines.push(&buf[..n], &scrubber, &mut out);
            for line in out.lines() {
                obs.line(line);
            }
        }
    }

    /// A line from the worker itself, appended to the task's log.
    async fn note(&mut self, text: &str) {
        self.emit(format!("[fleet-worker] {text}\n")).await;
    }
}

enum Why {
    Cancel,
    Shutdown,
    Timeout,
    /// Found running after a restart, but its exit status could never be
    /// collected (no shim): stop it rather than run it for nothing.
    Reap,
}

fn infra(cause: InfraCause, detail: impl Into<String>) -> TaskOutcome {
    TaskOutcome::Infra {
        cause,
        detail: detail.into(),
    }
}

/// The CPU weight of a task, when it is not that of tests.
fn cpu_weight(kind: TaskKind, build: Option<u32>) -> Option<u32> {
    matches!(kind, TaskKind::Build | TaskKind::Check)
        .then_some(build)
        .flatten()
}

/// Starts what follows in a scope. The kernel shares the CPUs between scopes
/// first; a nice value only counts between the processes of one scope.
fn in_scope(scope: &str, weight: Option<u32>) -> Vec<String> {
    let mut argv: Vec<String> = ["systemd-run", "--user", "--scope", "--quiet", "--collect"]
        .map(Into::into)
        .into();
    argv.push(format!("--unit={scope}"));
    argv.extend(weight.map(|w| format!("--property=CPUWeight={w}")));
    argv.push("--".into());
    argv
}

/// The nice value that gives about this weight against programs of nice 0:
/// each step is a quarter.
fn nice_for(weight: u32) -> i32 {
    let steps = (100.0 / f64::from(weight.max(1))).ln() / 1.25f64.ln();
    (steps.round() as i32).clamp(0, 19)
}

fn spawn_task(
    a: &SuperviseArgs,
    program: &Path,
    proc_: &ProcRecord,
) -> std::io::Result<tokio::process::Child> {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(a.state_dir.join(RAW_LOG_FILE))?;
    let weight = cpu_weight(a.spec.kind, a.opts.build_cpu_weight);
    let mut argv: Vec<std::ffi::OsString> = Vec::new();
    if let Some(scope) = &proc_.scope {
        argv.extend(in_scope(scope, weight).into_iter().map(Into::into));
    }
    if let (Some(shim), Some(rc)) = (&a.opts.shim, &proc_.rc_file) {
        argv.push(shim.into());
        argv.push("exec-shim".into());
        argv.push(rc.into());
        argv.push("--".into());
    }
    argv.push(program.into());
    argv.extend(a.spec.argv.iter().skip(1).map(Into::into));
    let mut cmd = tokio::process::Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .current_dir(&a.workspace)
        .envs(&a.spec.env)
        .env("FLEET_TASK_ID", a.spec.id.as_str())
        .env("FLEET_JOB_ID", a.spec.job.as_str())
        .env("FLEET_WORKSPACE", &a.workspace)
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        // A process group of its own: the unit of supervision everywhere.
        .process_group(0)
        .kill_on_drop(false);
    if let (Some(w), None) = (weight, &proc_.scope) {
        let nice = nice_for(w);
        // SAFETY: two system calls, allowed after fork. If they fail, the
        // build runs like before.
        unsafe {
            cmd.pre_exec(move || {
                use nix::libc;
                if libc::getpriority(libc::PRIO_PROCESS, 0) < nice {
                    libc::setpriority(libc::PRIO_PROCESS, 0, nice);
                }
                Ok(())
            });
        }
    }
    if !a.opts.core_dumps {
        // Only the soft limit: a test that wants a dump can raise its own.
        // SAFETY: two system calls on a local variable, allowed after fork.
        unsafe {
            cmd.pre_exec(|| {
                use nix::libc;
                let mut l = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                if libc::getrlimit(libc::RLIMIT_CORE, &mut l) == 0 {
                    l.rlim_cur = 0;
                    libc::setrlimit(libc::RLIMIT_CORE, &l);
                }
                Ok(())
            });
        }
    }
    cmd.spawn()
}

/// Runs one task from workspace creation to its final result. Always ends
/// with exactly one [`Event::Exited`], unless the worker core went away.
pub async fn supervise(mut a: SuperviseArgs) {
    let task = a.spec.id.clone();
    let mut started: Option<Ts> = a.resume.as_ref().and_then(|r| r.started);
    let mut pump = LogPump {
        task: task.clone(),
        file: None,
        path: a.state_dir.join(RAW_LOG_FILE),
        read_pos: a.resume.as_ref().map(|r| r.raw_offset).unwrap_or(0),
        raw_offset: a.resume.as_ref().map(|r| r.raw_offset).unwrap_or(0),
        log_offset: a.resume.as_ref().map(|r| r.log_offset).unwrap_or(0),
        lines: LineScrubber::new(),
        observer: a.hooks.observer(&a.spec),
        events: a.events.clone(),
    };
    pump.replay(&a.scrub);
    let (outcome, rc) = run(&mut a, &mut pump, &mut started).await;
    let finished = crate::now_ts();
    let mut result = TaskResult {
        task: task.clone(),
        machine: a.opts.machine.clone(),
        outcome,
        rc,
        started: started.unwrap_or(finished),
        finished,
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
    if let Some(obs) = &mut pump.observer {
        obs.finish(&mut result);
    }
    let _ = a
        .events
        .send(Event::Exited {
            task,
            result: Box::new(result),
        })
        .await;
}

async fn run(
    a: &mut SuperviseArgs,
    pump: &mut LogPump,
    started: &mut Option<Ts>,
) -> (TaskOutcome, Option<i32>) {
    let adopted = a.resume.is_some();
    let mut why: Option<Why> = None;
    let (proc_, mut waiter) = match a.resume.clone() {
        Some(r) => {
            let same_boot = r.proc_.boot_id == procs::boot_id();
            let w = match (r.proc_.pid, r.proc_.start) {
                (Some(pid), Some(start)) => Waiter::Poll {
                    pid,
                    start,
                    same_boot,
                },
                _ => Waiter::Nothing,
            };
            if r.proc_.rc_file.is_none() {
                why = Some(Why::Reap);
            }
            (r.proc_, w)
        }
        None => match start(a, pump).await {
            Ok((p, child, ts)) => {
                *started = Some(ts);
                (p, Waiter::Child(child))
            }
            Err(outcome) => return (outcome, None),
        },
    };
    if let Some(pgid) = proc_.pgid {
        a.groups.lock().expect("groups lock").insert(pgid);
    }

    let begun = started.unwrap_or_else(crate::now_ts);
    let left =
        (begun + a.spec.timeout_s.min(i64::MAX as u64 / 2) as i64 - crate::now_ts()).max(0) as u64;
    let deadline = Instant::now() + Duration::from_secs(left);
    let mut kill_at: Option<Instant> = None;
    let mut tick = tokio::time::interval(a.opts.log_poll);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    if matches!(why, Some(Why::Reap)) {
        signal_task(&proc_, Signal::SIGTERM).await;
        kill_at = Some(Instant::now() + a.opts.kill_grace);
    }
    let far = Instant::now() + Duration::from_secs(365 * 24 * 3600);
    let rc = loop {
        tokio::select! {
            rc = waiter.wait() => break rc,
            _ = tick.tick() => pump.pump(&a.scrub, false).await,
            changed = a.stop.changed(), if why.is_none() => {
                if changed.is_err() {
                    // The worker core is gone. Leave the task alone: the next
                    // worker finds it through its record.
                    return (infra(InfraCause::WorkerLost, "worker stopped"), None);
                }
                let stop = a.stop.borrow_and_update().clone();
                if let Some(stop) = stop {
                    why = Some(match stop { Stop::Cancel(_) => Why::Cancel, Stop::Shutdown => Why::Shutdown });
                    signal_task(&proc_, Signal::SIGTERM).await;
                    kill_at = Some(Instant::now() + a.opts.kill_grace);
                }
            }
            _ = tokio::time::sleep_until(deadline), if why.is_none() => {
                why = Some(Why::Timeout);
                signal_task(&proc_, Signal::SIGTERM).await;
                kill_at = Some(Instant::now() + a.opts.kill_grace);
            }
            _ = tokio::time::sleep_until(kill_at.unwrap_or(far)), if kill_at.is_some() => {
                kill_at = None;
                signal_task(&proc_, Signal::SIGKILL).await;
            }
        }
    };
    // The leader is gone; nothing of the task's tree may outlive it.
    signal_task(&proc_, Signal::SIGKILL).await;
    if let Some(pgid) = proc_.pgid {
        a.groups.lock().expect("groups lock").remove(&pgid);
    }
    pump.pump(&a.scrub, true).await;

    let recorded_rc = proc_.rc_file.as_deref().and_then(crate::shim::read_rc);
    match why {
        Some(Why::Cancel) => (TaskOutcome::Cancelled, None),
        Some(Why::Shutdown) => (
            infra(
                InfraCause::WorkerLost,
                "worker shut down while the task ran",
            ),
            None,
        ),
        Some(Why::Reap) => (
            infra(
                InfraCause::WorkerLost,
                "worker restarted while the task ran",
            ),
            None,
        ),
        Some(Why::Timeout) => {
            pump.note(&format!(
                "task exceeded its time limit of {} s and was stopped",
                a.spec.timeout_s
            ))
            .await;
            (TaskOutcome::Completed, None)
        }
        None => match recorded_rc.or(rc) {
            Some(rc) => (TaskOutcome::Completed, Some(rc)),
            None if adopted && proc_.boot_id != procs::boot_id() => (
                infra(InfraCause::HostRebooted, "host rebooted while the task ran"),
                None,
            ),
            None => (
                infra(
                    InfraCause::WorkerLost,
                    "worker restarted; the task's exit status was not observed",
                ),
                None,
            ),
        },
    }
}

/// Workspace, prepare step, lease check, record, spawn, record again.
async fn start(
    a: &mut SuperviseArgs,
    pump: &mut LogPump,
) -> Result<(ProcRecord, tokio::process::Child, Ts), TaskOutcome> {
    let scrub = |s: String| a.scrub.borrow().scrub_text(&s);
    let guard = a.guard.clone();
    let hooks = a.hooks.clone();
    let spec = a.spec.clone();
    let dir = a.workspace.clone();
    let manifest_file = a.state_dir.join(MANIFEST_FILE);
    let prepared = tokio::task::spawn_blocking(move || -> Result<PathBuf, TaskOutcome> {
        let mut ws = Workspace::create(&guard, &dir, &manifest_file)
            .map_err(|e| infra(InfraCause::PathRefused, format!("workspace: {e}")))?;
        let r = hooks.prepare(&spec, &mut ws, &guard);
        // Save whatever was recorded, also on failure, so it gets collected.
        ws.save()
            .map_err(|e| infra(InfraCause::Other, format!("workspace manifest: {e}")))?;
        r.map_err(|e| infra(e.cause, e.detail))?;
        Ok(ws.dir)
    })
    .await
    .unwrap_or_else(|e| {
        Err(infra(
            InfraCause::HarnessCrash,
            format!("prepare step panicked: {e}"),
        ))
    });
    let workspace = match prepared {
        Ok(w) => w,
        Err(TaskOutcome::Infra { cause, detail }) => return Err(infra(cause, scrub(detail))),
        Err(o) => return Err(o),
    };
    a.workspace = workspace;

    // Preparation can take long: look again before starting anything.
    match a.stop.borrow().clone() {
        Some(Stop::Cancel(_)) => return Err(TaskOutcome::Cancelled),
        Some(Stop::Shutdown) => {
            return Err(infra(
                InfraCause::WorkerLost,
                "worker shut down before the task started",
            ))
        }
        None => {}
    }
    if a.lease.load(Ordering::SeqCst) <= crate::now_ts() {
        return Err(infra(
            InfraCause::LeaseExpired,
            "lease expired before the task started",
        ));
    }
    if let Some(argv) = a.hooks.argv(&a.spec) {
        // A kind the worker runs by itself: the task runner is the task.
        a.spec.argv = argv;
    }
    let Some(argv0) = a.spec.argv.first().cloned() else {
        return Err(infra(InfraCause::Other, "task has no argv"));
    };
    let argv0 = &argv0;
    let program = resolve_program(argv0, &a.workspace, &a.guard)
        .map_err(|e| infra(InfraCause::PathRefused, scrub(format!("program: {e}"))))?;

    let mut proc_ = ProcRecord {
        boot_id: procs::boot_id(),
        ..Default::default()
    };
    if a.opts.use_scope {
        let name = crate::workspace::task_dir_name(&a.spec.id, a.spec.attempt)
            .unwrap_or_else(|_| "task".to_string());
        proc_.scope = Some(format!(
            "fleet-{}-{:016x}.scope",
            name.replace('.', "-"),
            fastrand::u64(..)
        ));
    }
    if a.opts.shim.is_some() {
        proc_.rc_file = Some(a.state_dir.join(RC_FILE));
    }
    let io_err =
        |what: &str, e: std::io::Error| infra(InfraCause::Other, format!("{what}: {}", e.kind()));
    // Before anything else: what is about to exist.
    proc_
        .save(&a.state_dir)
        .map_err(|e| io_err("cannot record the task", e))?;
    let child = spawn_task(a, &program, &proc_).map_err(|e| {
        let name = Path::new(argv0)
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let cause = if name.starts_with("qemu-system") {
            InfraCause::QemuMissing
        } else {
            InfraCause::Other
        };
        infra(cause, format!("cannot start {name}: {}", e.kind()))
    })?;
    let ts = crate::now_ts();
    if let Some(pid) = child.id().map(|p| p as i32) {
        // The child is not reaped yet, so its pid cannot have been reused.
        proc_.pid = Some(pid);
        proc_.pgid = Some(pid);
        proc_.start = procs::lookup(pid).map(|p| p.start);
    }
    if let Err(e) = proc_.save(&a.state_dir) {
        // Without a record the task could never be signalled after a
        // restart. Stop it now, while it is still a child of this process.
        let mut child = child;
        if proc_.start.is_some() {
            signal_task(&proc_, Signal::SIGKILL).await;
        } else {
            let _ = child.start_kill();
        }
        let _ = child.wait().await;
        return Err(io_err("cannot record the started task", e));
    }
    let _ = pump
        .events
        .send(Event::Started {
            task: a.spec.id.clone(),
            ts,
        })
        .await;
    Ok((proc_, child, ts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_give_way_to_tests_and_nothing_else_does() {
        for kind in [TaskKind::Build, TaskKind::Check] {
            assert_eq!(cpu_weight(kind, Some(20)), Some(20));
            assert_eq!(cpu_weight(kind, None), None);
        }
        for kind in [TaskKind::TestShard, TaskKind::PerfRun, TaskKind::Plan] {
            assert_eq!(cpu_weight(kind, Some(20)), None);
        }
        let argv = in_scope("fleet-x", Some(20));
        assert_eq!(
            argv[5..],
            ["--unit=fleet-x", "--property=CPUWeight=20", "--"]
        );
        assert_eq!(in_scope("fleet-x", None)[5..], ["--unit=fleet-x", "--"]);
        let nice = [100, 80, 20, 10, 1].map(nice_for);
        assert_eq!(nice, [0, 1, 7, 10, 19]);
    }

    #[test]
    fn nothing_recorded_means_nothing_signalled() {
        assert_eq!(
            signal_group(&ProcRecord::default(), Signal::SIGTERM),
            SignalOutcome::NothingToSignal
        );
        let half = ProcRecord {
            pid: Some(12345),
            ..Default::default()
        };
        assert_eq!(
            signal_group(&half, Signal::SIGTERM),
            SignalOutcome::NothingToSignal
        );
    }

    #[test]
    fn refuses_pid_1_foreign_boots_and_mismatched_groups() {
        let boot = procs::boot_id();
        let r = ProcRecord {
            pid: Some(1),
            pgid: Some(1),
            start: Some(1),
            boot_id: boot.clone(),
            ..Default::default()
        };
        assert_eq!(signal_group(&r, Signal::SIGTERM), SignalOutcome::Refused);
        let r = ProcRecord {
            pid: Some(500),
            pgid: Some(400),
            start: Some(1),
            boot_id: boot,
            ..Default::default()
        };
        assert_eq!(signal_group(&r, Signal::SIGTERM), SignalOutcome::Refused);
        let r = ProcRecord {
            pid: Some(500),
            pgid: Some(500),
            start: Some(1),
            boot_id: "other-boot".into(),
            ..Default::default()
        };
        assert_eq!(signal_group(&r, Signal::SIGTERM), SignalOutcome::Refused);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_reused_pid_is_never_signalled() {
        // A child of this test in its own group, recorded with a wrong start
        // time, as if the pid had been reused: it must survive.
        use std::os::unix::process::CommandExt;
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        let real = procs::lookup(pid).unwrap().start;
        let mut rec = ProcRecord {
            pid: Some(pid),
            pgid: Some(pid),
            start: Some(real + 1),
            boot_id: procs::boot_id(),
            ..Default::default()
        };
        assert_eq!(signal_group(&rec, Signal::SIGKILL), SignalOutcome::Refused);
        assert!(
            child.try_wait().unwrap().is_none(),
            "the process was signalled"
        );
        // With the right start time it is the worker's own and goes away.
        rec.start = Some(real);
        assert_eq!(signal_group(&rec, Signal::SIGKILL), SignalOutcome::Sent);
        let st = child.wait().unwrap();
        assert_eq!(crate::shim::exit_code(&st), 128 + 9);
        // Gone now: nothing to signal.
        assert_eq!(
            signal_group(&rec, Signal::SIGKILL),
            SignalOutcome::NothingToSignal
        );
    }

    #[test]
    fn proc_record_round_trips() {
        let t = tempfile::tempdir().unwrap();
        assert!(ProcRecord::load(t.path()).is_none());
        let r = ProcRecord {
            scope: Some("fleet-x.scope".into()),
            pid: Some(7),
            pgid: Some(7),
            start: Some(99),
            boot_id: "b".into(),
            rc_file: Some(t.path().join("rc")),
        };
        r.save(t.path()).unwrap();
        assert_eq!(ProcRecord::load(t.path()).unwrap(), r);
    }

    #[test]
    fn program_resolution_goes_through_the_guard() {
        let t = tempfile::tempdir().unwrap();
        let base = t.path().canonicalize().unwrap();
        let farm = base.join("farm");
        let ws = farm.join("ws/t.a1");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(farm.join("secret")).unwrap();
        let guard = FsGuard::new(
            &[farm.to_str().unwrap()],
            &[farm.join("secret").to_str().unwrap()],
        );
        // Bare name: PATH lookup.
        assert!(resolve_program("true", &ws, &guard).unwrap().is_absolute());
        assert_eq!(
            resolve_program("fleet-no-such-tool", &ws, &guard).unwrap(),
            PathBuf::from("fleet-no-such-tool")
        );
        // Relative: inside the workspace.
        assert_eq!(
            resolve_program("./tools/run.py", &ws, &guard).unwrap(),
            ws.join("tools/run.py")
        );
        // Relative escape out of the farm.
        assert!(resolve_program("../../../outside/tool", &ws, &guard).is_err());
        // Into a protected path, relative or absolute.
        assert!(resolve_program("../../secret/tool", &ws, &guard).is_err());
        assert!(resolve_program(farm.join("secret/tool").to_str().unwrap(), &ws, &guard).is_err());
        assert!(resolve_program("", &ws, &guard).is_err());
    }
}
