//! What is left of a failed command: its evidence.
//!
//! The harness puts the serial log, the state of the guest and more of each
//! failed command into `logs/tests-<run>/fail/<n>-<name>/`, and the output of
//! a failed try whose repetition passed into `flaky/`. All of that goes with
//! the workspace. So before that is removed, [`pack`] makes one
//! `<item>.tar.zst` of each command in the worker's state directory, with an
//! [`EvidenceMeta`] beside it, and [`Sender`] brings them to the server, now
//! or once it is back. Neither can change a result: that is delivered before.
//!
//! A job can ask for the output of every command ([`Ended::outputs`]). The
//! harness writes all of it into `results.txt`, but prints only a summary of
//! what passes.
//!
//! No disk images and no kernels. Text is scrubbed like the task's log; of
//! what is too long the end stays.

use crate::scrub::Scrubber;
use crate::tmpfiles;
use crate::workspace::{SendError, TaskHooks};
use fleet_proto::{EvidenceMeta, TaskId};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

/// In the worker's state directory: `<task>.a<attempt>/<item>.tar.zst`.
pub const SPOOL_DIR: &str = "evidence";
/// The most one command's evidence may weigh, compressed.
pub const ITEM_MAX: usize = 8 << 20;
/// A commit that breaks everything fails hundreds of commands; the first
/// ones tell the story.
const ITEMS_MAX: usize = 40;
/// The same for commands that did not fail, when their output is asked for.
const OUTPUTS_MAX: usize = 400;
/// Files of one command, and what is read of each at first.
const FILES_MAX: usize = 200;
const FILE_MAX: u64 = 16 << 20;
/// What waits for the server: beyond this the oldest go.
const SPOOL_MAX: u64 = 512 << 20;
/// Between two tries while the server does not take them.
const RETRY: Duration = Duration::from_secs(60);

pub(crate) const PACK: &str = ".tar.zst";

/// A command that failed, by name, with how.
pub type Bad = (String, String);

#[derive(Default)]
struct Item {
    command: String,
    status: String,
    /// (name in the archive, file)
    files: Vec<(String, PathBuf)>,
    /// What the harness has of its output.
    output: String,
}

fn entries(dir: &Path) -> Vec<PathBuf> {
    let rd = std::fs::read_dir(dir).into_iter().flatten().flatten();
    let mut v: Vec<PathBuf> = rd.map(|e| e.path()).collect();
    v.sort();
    v
}

fn name_of(p: &Path) -> String {
    p.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Disk images, kernels, and what makes them.
fn left_out(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    let ext = n.rsplit('.').next().unwrap_or_default();
    matches!(
        ext,
        "img" | "qcow2" | "raw" | "iso" | "cpio" | "elf" | "efi" | "fd" | "vhd"
    ) || n.contains(".img.")
        || n.contains(".cpio.")
        || ["kernel", "initrd", "vmlinu"]
            .iter()
            .any(|s| n.starts_with(s))
}

/// The regular files below `dir`; links are not followed.
fn walk(dir: &Path, under: &str, out: &mut Vec<(String, PathBuf)>) {
    for p in entries(dir) {
        let name = name_of(&p);
        let Ok(m) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        let rel = match under {
            "" => name.clone(),
            u => format!("{u}/{name}"),
        };
        if m.is_dir() && rel.matches('/').count() < 6 {
            walk(&p, &rel, out);
        } else if m.is_file() && m.len() > 0 && !left_out(&name) {
            out.push((rel, p));
        }
    }
}

fn modified(p: &Path) -> Option<SystemTime> {
    std::fs::symlink_metadata(p).ok()?.modified().ok()
}

fn slug(s: &str) -> String {
    let plain = |c: char| {
        if c.is_ascii_alphanumeric() || "_-.".contains(c) {
            c
        } else {
            '_'
        }
    };
    let s: String = s.chars().take(60).map(plain).collect();
    let s = s.trim_matches(['_', '.']).replace("..", "_");
    if s.is_empty() {
        "command".into()
    } else {
        s
    }
}

/// What there is of the failed commands of one task attempt.
fn collect(ws: &Path, bad: &[Bad], tmp: Vec<PathBuf>) -> Vec<Item> {
    let logs = ws.join("logs");
    let (runs, others): (Vec<PathBuf>, Vec<PathBuf>) = entries(&logs)
        .into_iter()
        .partition(|p| name_of(p).starts_with("tests-"));
    let mut items: Vec<Item> = Vec::new();
    let how = |c: &str| bad.iter().find(|b| b.0 == c).map(|b| b.1.clone());
    for run in &runs {
        for d in entries(&run.join("fail")) {
            let mut files = Vec::new();
            walk(&d, "", &mut files);
            let sum = std::fs::read(d.join("summary.json")).unwrap_or_default();
            let sum: serde_json::Value = serde_json::from_slice(&sum).unwrap_or_default();
            let command = sum["suite"]
                .as_str()
                .map_or_else(|| name_of(&d), String::from);
            // What the test itself wrote elsewhere under `logs` in its time.
            if let (Some(end), Some(secs)) =
                (modified(&d.join("summary.json")), sum["secs"].as_f64())
            {
                let secs = Duration::from_secs_f64(secs.clamp(0.0, 86_400.0) + 5.0);
                let from = end.checked_sub(secs);
                let own = |p: &Path| {
                    modified(p).is_some_and(|t| {
                        from.is_none_or(|f| t >= f) && t <= end + Duration::from_secs(5)
                    })
                };
                for o in &others {
                    let mut more = Vec::new();
                    if o.is_dir() {
                        walk(o, &format!("logs/{}", name_of(o)), &mut more);
                    }
                    files.extend(more.into_iter().filter(|(_, p)| own(p)));
                }
            }
            items.push(Item {
                status: how(&command).unwrap_or_else(|| "fail".into()),
                command,
                files,
                ..Default::default()
            });
        }
        // A try that failed and was repeated.
        for f in entries(&run.join("flaky")) {
            let head = std::fs::read(&f).unwrap_or_default();
            let head = String::from_utf8_lossy(&head[..head.len().min(4096)]).into_owned();
            let name = head.lines().next().and_then(|l| l.strip_prefix("suite: "));
            let command = name.map_or_else(|| name_of(&f), String::from);
            let file = (format!("flaky/{}", name_of(&f)), f.clone());
            match items.iter_mut().find(|i| i.command == command) {
                Some(i) => i.files.push(file),
                None => items.push(Item {
                    status: how(&command).unwrap_or_else(|| "passed later".into()),
                    command,
                    files: vec![file],
                    ..Default::default()
                }),
            }
        }
    }
    // The harness was stopped, or died, before it could save anything: what
    // the run left in the directory for temporary files.
    let missing = bad
        .iter()
        .filter(|b| !items.iter().any(|i| i.command == b.0));
    let mut more = Vec::new();
    for (command, status) in missing.cloned().collect::<Vec<Bad>>() {
        let mut files: Vec<(String, PathBuf)> = Vec::new();
        let log = slug(command.strip_prefix("host:").unwrap_or(&command));
        for run in &runs {
            let f = run.join("logs").join(format!("{log}.log"));
            files.extend(f.is_file().then(|| ("output.txt".to_string(), f)));
        }
        for t in &tmp {
            files.push((format!("tmp/{}", name_of(t)), t.clone()));
        }
        more.push(Item {
            command,
            status,
            files,
            ..Default::default()
        });
    }
    items.extend(more);
    items.retain(|i| !i.files.is_empty());
    items
}

/// The output of each of `wanted` by the harness's own record of its runs:
/// `=== <command>: RC=<n> [<status>, <s>s]`, then what it printed.
fn outputs(ws: &Path, wanted: &[String]) -> Vec<Item> {
    let mut items: Vec<Item> = Vec::new();
    let logs = entries(&ws.join("logs"));
    for run in logs.iter().filter(|p| name_of(p).starts_with("tests-")) {
        // One file for each repetition of the run, or one for all.
        let mut files: Vec<PathBuf> = entries(run)
            .iter()
            .filter(|d| name_of(d).starts_with("run-"))
            .map(|d| d.join("results.txt"))
            .filter(|f| f.is_file())
            .collect();
        if files.is_empty() {
            files.push(run.join("results.txt"));
        }
        for f in files {
            let text = std::fs::read(f).unwrap_or_default();
            let mut open: Option<usize> = None;
            for line in String::from_utf8_lossy(&text).split_inclusive('\n') {
                let head = line.strip_prefix("=== ").and_then(|l| {
                    let (name, rest) = l.rsplit_once(": RC=")?;
                    let status = rest.split_once('[')?.1.split_once(',')?.0;
                    let name = wanted.iter().find(|w| *w == name)?;
                    Some((name, status))
                });
                if let Some((name, status)) = head {
                    let n = items.iter().position(|i| &i.command == name);
                    open = Some(n.unwrap_or_else(|| {
                        items.push(Item {
                            command: name.clone(),
                            status: status.to_string(),
                            ..Default::default()
                        });
                        items.len() - 1
                    }));
                }
                if let Some(n) = open {
                    items[n].output += line;
                }
            }
        }
    }
    items
}

/// The end of a file of at most `max` bytes, ready to leave the host.
fn read_end(p: &Path, max: u64, scrub: &Scrubber) -> Option<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = std::fs::File::open(p).ok()?;
    let len = f.metadata().ok()?.len();
    let cut = len.saturating_sub(max);
    let mut head = [0u8; 4096];
    let n = f.read(&mut head).ok()?;
    let ext = name_of(p).to_ascii_lowercase();
    let picture = [".ppm", ".png", ".jpg"].iter().any(|e| ext.ends_with(e));
    if picture || head[..n].contains(&0) && !ext.ends_with(".log") && !ext.ends_with(".txt") {
        // The end of one is of no use.
        if cut > 0 {
            return None;
        }
        f.seek(SeekFrom::Start(0)).ok()?;
        let mut all = Vec::new();
        f.read_to_end(&mut all).ok()?;
        return Some(all);
    }
    f.seek(SeekFrom::Start(cut)).ok()?;
    let mut data = Vec::new();
    f.take(max).read_to_end(&mut data).ok()?;
    let mut text = String::from_utf8_lossy(&data).into_owned();
    if cut > 0 {
        let line = text.find('\n').map_or(0, |i| i + 1);
        text = format!(
            "[the first {} bytes are left out]\n{}",
            cut + line as u64,
            &text[line..]
        );
    }
    let mut out = scrub.scrub_text(&text);
    out.push('\n');
    Some(out.into_bytes())
}

/// The end of a text of at most `max` bytes, as it may leave the host.
fn end_of(text: &str, max: u64, scrub: &Scrubber) -> Vec<u8> {
    let mut cut = text.len().saturating_sub(max as usize);
    while !text.is_char_boundary(cut) {
        cut += 1;
    }
    if cut > 0 {
        cut += text[cut..].find('\n').map_or(0, |i| i + 1);
    }
    let mut out = match cut {
        0 => String::new(),
        n => format!("[the first {n} bytes are left out]\n"),
    };
    out += &scrub.scrub_text(&text[cut..]);
    out.push('\n');
    out.into_bytes()
}

fn archive(item: &Item, max: u64, scrub: &Scrubber) -> io::Result<(Vec<u8>, u32)> {
    let mut tar = tar::Builder::new(zstd::Encoder::new(Vec::new(), 9)?);
    let mut n = 0;
    let output = (!item.output.is_empty()).then(|| {
        let data = end_of(&item.output, max, scrub);
        ("full-output.txt".to_string(), data, None)
    });
    let files = item.files.iter().take(FILES_MAX).filter_map(|(name, p)| {
        let data = read_end(p, max, scrub)?;
        Some((name.clone(), data, modified(p)))
    });
    for (name, data, t) in output.into_iter().chain(files) {
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(0o600);
        let t = t.or_else(|| Some(SystemTime::now()));
        let t = t.and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok());
        h.set_mtime(t.map_or(0, |t| t.as_secs()));
        tar.append_data(&mut h, name, data.as_slice())?;
        n += 1;
    }
    Ok((tar.into_inner()?.finish()?, n))
}

/// One command's archive, with less of each file until it fits.
fn archive_to_fit(item: &Item, limit: usize, scrub: &Scrubber) -> io::Result<(Vec<u8>, u32)> {
    let mut max = FILE_MAX;
    loop {
        let (data, n) = archive(item, max, scrub)?;
        if data.len() <= limit {
            return Ok((data, n));
        }
        if max < 4096 {
            return Err(io::Error::other("it does not fit"));
        }
        max /= 2;
    }
}

/// What [`pack`] needs to know of a task attempt.
pub struct Ended<'a> {
    pub task: &'a TaskId,
    pub attempt: u32,
    pub workspace: &'a Path,
    pub tmp_dir: Option<&'a Path>,
    pub bad: &'a [Bad],
    /// Commands whose whole output is wanted, whatever became of them.
    pub outputs: &'a [String],
}

/// Packs what the failed commands of a task left. Returns how many commands.
pub fn pack(state_dir: &Path, t: &Ended, scrub: &Scrubber) -> io::Result<usize> {
    let name = crate::workspace::task_dir_name(t.task, t.attempt).map_err(io::Error::other)?;
    let spool = state_dir.join(SPOOL_DIR);
    let (to, part) = (spool.join(&name), spool.join(format!(".{name}.part")));
    if to.exists() {
        return Ok(0);
    }
    let logs = |d| tmpfiles::logs_of_run(d, t.task.as_str(), t.attempt);
    let mut items = collect(t.workspace, t.bad, t.tmp_dir.map(logs).unwrap_or_default());
    items.truncate(ITEMS_MAX);
    let mut more = Vec::new();
    for o in outputs(t.workspace, t.outputs) {
        match items.iter_mut().find(|i| i.command == o.command) {
            Some(i) => i.output = o.output,
            None => more.push(o),
        }
    }
    more.truncate(OUTPUTS_MAX);
    items.extend(more);
    if items.is_empty() {
        return Ok(0);
    }
    let _ = std::fs::remove_dir_all(&part);
    std::fs::create_dir_all(&part)?;
    let mut done = 0;
    for (n, item) in items.iter().enumerate() {
        let (data, files) = match archive_to_fit(item, ITEM_MAX, scrub) {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!(task = %t.task, "evidence of {}: {e}", item.command);
                continue;
            }
        };
        let meta = EvidenceMeta {
            command: item.command.clone(),
            status: item.status.clone(),
            files,
            ts: crate::now_ts(),
        };
        let file = part.join(format!("{:02}-{}{PACK}", n + 1, slug(&item.command)));
        std::fs::write(&file, data)?;
        std::fs::write(meta_file(&file), serde_json::to_vec(&meta)?)?;
        done += 1;
    }
    std::fs::rename(&part, &to)?;
    trim_spool(&spool, SPOOL_MAX);
    Ok(done)
}

fn meta_file(pack: &Path) -> PathBuf {
    pack.with_file_name(name_of(pack).replace(PACK, ".json"))
}

/// The packs that wait, oldest first.
fn waiting(spool: &Path) -> Vec<PathBuf> {
    let mut all: Vec<(Option<SystemTime>, PathBuf)> = entries(spool)
        .into_iter()
        .filter(|d| !name_of(d).starts_with('.'))
        .flat_map(|d| entries(&d))
        .filter(|p| name_of(p).ends_with(PACK))
        .map(|p| (modified(&p), p))
        .collect();
    all.sort();
    all.into_iter().map(|(_, p)| p).collect()
}

fn forget(pack: &Path) {
    let _ = std::fs::remove_file(pack);
    let _ = std::fs::remove_file(meta_file(pack));
    if let Some(d) = pack.parent() {
        // Only when it was the last one.
        let _ = std::fs::remove_dir(d);
    }
}

fn trim_spool(spool: &Path, max: u64) {
    let size = |p: &PathBuf| std::fs::metadata(p).map_or(0, |m| m.len());
    let all = waiting(spool);
    let mut sum: u64 = all.iter().map(size).sum();
    for p in &all {
        if sum <= max {
            break;
        }
        sum -= size(p);
        tracing::warn!("evidence that waited too long is dropped: {}", name_of(p));
        forget(p);
    }
}

/// Sends what waits, in a thread of its own: a slow or absent server holds
/// up nothing.
pub struct Sender {
    spool: PathBuf,
    hooks: Arc<dyn TaskHooks>,
    busy: AtomicBool,
    last: Mutex<Option<Instant>>,
    retry: Duration,
}

impl Sender {
    pub fn new(state_dir: &Path, hooks: Arc<dyn TaskHooks>, retry: Option<Duration>) -> Arc<Self> {
        Arc::new(Self {
            spool: state_dir.join(SPOOL_DIR),
            hooks,
            busy: AtomicBool::new(false),
            last: Mutex::new(None),
            retry: retry.unwrap_or(RETRY),
        })
    }

    /// Now, if nothing is on its way already.
    pub fn send(self: &Arc<Self>) {
        if !self.hooks.takes_evidence() || self.busy.swap(true, Ordering::SeqCst) {
            return;
        }
        *self.last.lock().expect("not poisoned") = Some(Instant::now());
        let me = self.clone();
        std::thread::spawn(move || {
            me.run();
            me.busy.store(false, Ordering::SeqCst);
        });
    }

    /// Called often: sends when something waits and the last try is a while ago.
    pub fn retry(self: &Arc<Self>) {
        let last = *self.last.lock().expect("not poisoned");
        if last.is_none_or(|t| t.elapsed() >= self.retry) && !waiting(&self.spool).is_empty() {
            self.send();
        }
    }

    fn run(&self) {
        for p in waiting(&self.spool) {
            let dir = p.parent().map(name_of).unwrap_or_default();
            let meta = std::fs::read(meta_file(&p)).ok();
            let meta = meta.and_then(|m| serde_json::from_slice::<EvidenceMeta>(&m).ok());
            let id = dir
                .rsplit_once(".a")
                .and_then(|(t, n)| Some((TaskId::new(t), n.parse::<u32>().ok()?)));
            let (Some(meta), Some((task, attempt))) = (meta, id) else {
                forget(&p);
                continue;
            };
            let name = name_of(&p).replace(PACK, "");
            match self.hooks.send_evidence(&task, attempt, &name, &meta, &p) {
                Ok(()) => forget(&p),
                Err(SendError::Never(why)) => {
                    tracing::warn!(%task, "the server does not take this evidence: {why}");
                    forget(&p);
                }
                Err(SendError::Later(why)) => {
                    tracing::info!(%task, "evidence waits: {why}");
                    return;
                }
            }
        }
    }
}

/// The commands of a result that failed or ran out of time.
pub fn bad_of(r: &fleet_proto::TaskResult) -> Vec<Bad> {
    use fleet_proto::CommandStatus::{Fail, Timeout};
    let mut out: BTreeMap<String, String> = BTreeMap::new();
    for c in &r.commands {
        match c.status {
            Fail => out.entry(c.name.clone()).or_insert_with(|| "fail".into()),
            Timeout => out
                .entry(c.name.clone())
                .or_insert_with(|| "timeout".into()),
            _ => continue,
        };
    }
    out.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(p: PathBuf, data: impl AsRef<[u8]>) {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, data).unwrap();
    }

    fn unpack(p: &Path) -> BTreeMap<String, Vec<u8>> {
        let f = zstd::Decoder::new(std::fs::File::open(p).unwrap()).unwrap();
        let mut a = tar::Archive::new(f);
        let read = |e: io::Result<tar::Entry<_>>| {
            let mut e = e.unwrap();
            let mut v = Vec::new();
            io::Read::read_to_end(&mut e, &mut v).unwrap();
            (e.path().unwrap().to_string_lossy().into_owned(), v)
        };
        a.entries().unwrap().map(read).collect()
    }

    #[test]
    fn every_failed_command_leaves_a_pack() {
        let t = tempfile::tempdir().unwrap();
        let (ws, tmp, state) = (
            t.path().join("ws"),
            t.path().join("tmp"),
            t.path().join("st"),
        );
        let run = ws.join("logs/tests-fleet-j-1-t2-a1-g0");
        let sum = r#"{"suite": "host:x.py --a", "secs": 3.0}"#;
        write(run.join("fail/01-host_x.py/summary.json"), sum);
        write(
            run.join("fail/01-host_x.py/serial-full.log"),
            "boot\npanic\n",
        );
        write(run.join("fail/01-host_x.py/kernel"), "k");
        write(ws.join("logs/shot-x86_64/steps.json"), "{}");
        write(ws.join("logs/shot-x86_64/disk-x86_64.img"), "d");
        write(
            run.join("flaky/01-boot.txt"),
            "suite: boot\nattempt: 1\n---\nFAIL a\n",
        );
        write(
            tmp.join("leandros-fleet-j-1-t2-a1-g1-serial-full.log"),
            "last words\n",
        );
        write(tmp.join("leandros-fleet-j-1-t2-a1-g1-disk.img"), "d");
        write(
            tmp.join("leandros-fleet-j-1-t2-a12-g1-serial.log"),
            "another's\n",
        );
        let task = TaskId::new("j-1.t2");
        let bad = [
            ("host:x.py --a".to_string(), "fail".to_string()),
            ("hang".to_string(), "timeout".to_string()),
        ];
        let ended = Ended {
            task: &task,
            attempt: 1,
            workspace: &ws,
            tmp_dir: Some(&tmp),
            bad: &bad,
            outputs: &[],
        };
        let scrub = Scrubber::with_defaults(&Default::default()).unwrap();
        assert_eq!(pack(&state, &ended, &scrub).unwrap(), 3);
        // Once only, also when the worker is started again in between.
        assert_eq!(pack(&state, &ended, &scrub).unwrap(), 0);
        let dir = state.join("evidence/j-1.t2.a1");
        let x = unpack(&dir.join("01-host_x.py_--a.tar.zst"));
        let names: Vec<&str> = x.keys().map(String::as_str).collect();
        assert_eq!(
            names,
            [
                "logs/shot-x86_64/steps.json",
                "serial-full.log",
                "summary.json"
            ]
        );
        assert_eq!(x["serial-full.log"], b"boot\npanic\n");
        let boot = unpack(&dir.join("02-boot.tar.zst"));
        assert!(boot.contains_key("flaky/01-boot.txt"));
        let hang = unpack(&dir.join("03-hang.tar.zst"));
        assert_eq!(hang.len(), 1, "{hang:?}");
        let meta = |n: &str| -> EvidenceMeta {
            serde_json::from_slice(&std::fs::read(dir.join(n)).unwrap()).unwrap()
        };
        assert_eq!(meta("02-boot.json").status, "passed later");
        assert_eq!(meta("03-hang.json").status, "timeout");
        // What waits too long goes, oldest first.
        trim_spool(&state.join("evidence"), 0);
        assert!(!dir.exists());
    }

    #[test]
    fn the_output_of_every_command_is_kept_when_asked_for() {
        let t = tempfile::tempdir().unwrap();
        let (ws, state) = (t.path().join("ws"), t.path().join("st"));
        let run = ws.join("logs/tests-fleet-j-1-t2-a1-g0");
        let table = "=== measured: RC=0 [ok, 1s]\nfull 12.5 us\npsk=hunter2\n";
        write(
            run.join("run-1/results.txt"),
            format!(
                "=== host:measure.py --rounds 21: RC=0 [ok, 77.8s]\n{table}\n\
                 === sig_kick guard: FAIL after x\n\n\
                 === host:bad.py: RC=1 [ok, 2s]\nFAIL broken\n\n\
                 === quiet: RC=0 [skip, 0s]\n\n"
            ),
        );
        write(
            run.join("run-2/results.txt"),
            "=== host:measure.py --rounds 21: RC=0 [ok, 70s]\nfull 13.5 us\n\n",
        );
        write(
            run.join("fail/01-host_bad.py/summary.json"),
            r#"{"suite": "host:bad.py", "secs": 2.0}"#,
        );
        let bad = [("host:bad.py".to_string(), "fail".to_string())];
        let names = ["host:measure.py --rounds 21", "host:bad.py", "quiet"].map(String::from);
        let task = TaskId::new("j-1.t2");
        let scrub = Scrubber::with_defaults(&Default::default()).unwrap();
        let kept = |outputs: &[String], state: &Path| {
            let ended = Ended {
                task: &task,
                attempt: 1,
                workspace: &ws,
                tmp_dir: None,
                bad: &bad,
                outputs,
            };
            pack(state, &ended, &scrub).unwrap()
        };
        // Not asked for: the failed one only.
        assert_eq!(kept(&[], &t.path().join("other")), 1);
        assert_eq!(kept(&names, &state), 3);
        let dir = state.join("evidence/j-1.t2.a1");
        let text = |n: &str| {
            let mut x = unpack(&dir.join(format!("{n}.tar.zst")));
            String::from_utf8(x.remove("full-output.txt").unwrap()).unwrap()
        };
        let m = text("02-host_measure.py_--rounds_21");
        assert!(m.contains("=== measured: RC=0") && m.contains("full 12.5 us"));
        assert!(m.contains("full 13.5 us"), "both runs: {m}");
        assert!(!m.contains("hunter2") && !m.contains("FAIL broken"), "{m}");
        assert!(text("01-host_bad.py").contains("FAIL broken"));
        let meta = std::fs::read(dir.join("03-quiet.json")).unwrap();
        let meta: EvidenceMeta = serde_json::from_slice(&meta).unwrap();
        assert_eq!((meta.status.as_str(), meta.files), ("skip", 1));
    }

    #[test]
    fn a_long_log_keeps_its_end_and_fits() {
        let t = tempfile::tempdir().unwrap();
        let p = t.path().join("serial-full.log");
        let mut noise = String::new();
        for i in 0..60_000 {
            noise += &format!("{i} {:016x}\n", fastrand::u64(..));
        }
        std::fs::write(&p, format!("{noise}the end\n")).unwrap();
        let big = t.path().join("shot.ppm");
        std::fs::write(&big, vec![0u8; 2 << 20]).unwrap();
        let item = Item {
            files: vec![("serial-full.log".into(), p), ("shot.ppm".into(), big)],
            ..Default::default()
        };
        let scrub = Scrubber::with_defaults(&Default::default()).unwrap();
        let (data, _) = archive_to_fit(&item, 100_000, &scrub).unwrap();
        assert!(data.len() <= 100_000);
        let f = t.path().join("a");
        std::fs::write(&f, data).unwrap();
        let log = unpack(&f).remove("serial-full.log").unwrap();
        let log = String::from_utf8(log).unwrap();
        assert!(log.starts_with("[the first ") && log.ends_with("\nthe end\n"));
    }
}
