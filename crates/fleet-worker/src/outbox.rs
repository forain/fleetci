//! Durable outbox (design 10.2, 10.3).
//!
//! Every message that carries a `seq` is appended to a journal in the state
//! directory before it is sent, and stays there until the server
//! acknowledges it. After a reconnect or a worker restart everything still
//! in the journal is sent again; the server treats a repeated `seq` as a
//! no-op. The highest `seq` ever assigned survives restarts and compaction.
//!
//! Only an index (seq to file position) is kept in memory, so a long server
//! outage with chatty tasks costs disk, not RAM.

use fleet_proto::{TaskId, WorkerMsg};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

const JOURNAL: &str = "outbox.jsonl";
/// Rewrite the journal once this many dead records have piled up.
const COMPACT_DEAD: usize = 512;

/// The `seq` of a message, if it carries one.
pub fn seq_of(msg: &WorkerMsg) -> Option<u64> {
    match msg {
        WorkerMsg::TaskAccepted { seq, .. }
        | WorkerMsg::TaskRefused { seq, .. }
        | WorkerMsg::TaskStarted { seq, .. }
        | WorkerMsg::Log { seq, .. }
        | WorkerMsg::Command { seq, .. }
        | WorkerMsg::TaskDone { seq, .. } => Some(*seq),
        WorkerMsg::Hello { .. } | WorkerMsg::Heartbeat { .. } | WorkerMsg::Bye { .. } => None,
    }
}

/// The task a message belongs to, if any.
pub fn task_of(msg: &WorkerMsg) -> Option<&TaskId> {
    match msg {
        WorkerMsg::TaskAccepted { task, .. }
        | WorkerMsg::TaskRefused { task, .. }
        | WorkerMsg::TaskStarted { task, .. }
        | WorkerMsg::Log { task, .. } => Some(task),
        WorkerMsg::Command { result, .. } => Some(&result.task),
        WorkerMsg::TaskDone { result, .. } => Some(&result.task),
        WorkerMsg::Hello { .. } | WorkerMsg::Heartbeat { .. } | WorkerMsg::Bye { .. } => None,
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Rec {
    /// A message waiting for its ack.
    Msg(WorkerMsg),
    /// One message was acknowledged.
    Ack(u64),
    /// Everything up to and including this `seq` was acknowledged.
    Upto(u64),
    /// The highest `seq` ever assigned (written by compaction).
    Seq(u64),
}

struct Entry {
    offset: u64,
    len: usize,
    task: Option<TaskId>,
}

pub struct Outbox {
    path: PathBuf,
    file: File,
    end: u64,
    live: BTreeMap<u64, Entry>,
    per_task: HashMap<TaskId, usize>,
    last_seq: u64,
    dead: usize,
}

impl Outbox {
    /// Opens (or creates) the journal in `state_dir` and replays it.
    pub fn open(state_dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(state_dir)?;
        let path = state_dir.join(JOURNAL);
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(&path)?;
        let mut ob = Self {
            path,
            file,
            end: 0,
            live: BTreeMap::new(),
            per_task: HashMap::new(),
            last_seq: 0,
            dead: 0,
        };
        ob.replay()?;
        Ok(ob)
    }

    fn replay(&mut self) -> io::Result<()> {
        let mut rd = BufReader::new(File::open(&self.path)?);
        let mut offset = 0u64;
        let mut line = Vec::new();
        loop {
            line.clear();
            let n = rd.read_until(b'\n', &mut line)?;
            if n == 0 {
                break;
            }
            let complete = line.last() == Some(&b'\n');
            let rec = if complete {
                serde_json::from_slice::<Rec>(&line[..n - 1]).ok()
            } else {
                None
            };
            let Some(rec) = rec else {
                if complete {
                    // A damaged record in the middle: skip it, keep the rest.
                    tracing::warn!(offset, "outbox: skipping unreadable record");
                    self.dead += 1;
                    offset += n as u64;
                    continue;
                }
                // A torn final record (crash during append): cut it off. It
                // was never sent, because sending happens after the append.
                tracing::warn!(offset, "outbox: dropping torn final record");
                self.file.set_len(offset)?;
                break;
            };
            match rec {
                Rec::Msg(m) => {
                    if let Some(seq) = seq_of(&m) {
                        self.last_seq = self.last_seq.max(seq);
                        self.insert(
                            seq,
                            Entry {
                                offset,
                                len: n - 1,
                                task: task_of(&m).cloned(),
                            },
                        );
                    }
                }
                Rec::Ack(seq) => {
                    self.remove(seq);
                    self.dead += 1;
                }
                Rec::Upto(seq) => {
                    self.remove_upto(seq);
                    self.dead += 1;
                }
                Rec::Seq(seq) => {
                    self.last_seq = self.last_seq.max(seq);
                    self.dead += 1;
                }
            }
            offset += n as u64;
        }
        self.end = offset;
        Ok(())
    }

    fn insert(&mut self, seq: u64, e: Entry) {
        if let Some(t) = &e.task {
            *self.per_task.entry(t.clone()).or_default() += 1;
        }
        if let Some(old) = self.live.insert(seq, e) {
            self.forget_task(old.task);
            self.dead += 1;
        }
    }

    fn forget_task(&mut self, task: Option<TaskId>) {
        if let Some(t) = task {
            if let Some(n) = self.per_task.get_mut(&t) {
                *n -= 1;
                if *n == 0 {
                    self.per_task.remove(&t);
                }
            }
        }
    }

    fn remove(&mut self, seq: u64) -> bool {
        match self.live.remove(&seq) {
            Some(e) => {
                self.forget_task(e.task);
                self.dead += 1;
                true
            }
            None => false,
        }
    }

    fn remove_upto(&mut self, seq: u64) -> usize {
        let keep = match seq.checked_add(1) {
            Some(next) => self.live.split_off(&next),
            None => BTreeMap::new(),
        };
        let gone = std::mem::replace(&mut self.live, keep);
        let n = gone.len();
        for (_, e) in gone {
            self.forget_task(e.task);
        }
        self.dead += n;
        n
    }

    fn append(&mut self, rec: &Rec, sync: bool) -> io::Result<(u64, usize)> {
        let mut line =
            serde_json::to_vec(rec).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        if sync {
            self.file.sync_data()?;
        }
        let at = self.end;
        self.end += line.len() as u64;
        Ok((at, line.len() - 1))
    }

    /// The highest `seq` ever assigned (0 if none).
    pub fn last_seq(&self) -> u64 {
        self.last_seq
    }

    /// Assigns the next `seq`, builds the message with it, and makes it
    /// durable. Only after this returns may the message be sent.
    pub fn push(&mut self, build: impl FnOnce(u64) -> WorkerMsg) -> io::Result<u64> {
        let seq = self.last_seq + 1;
        let msg = build(seq);
        debug_assert_eq!(
            seq_of(&msg),
            Some(seq),
            "outbox message must carry the assigned seq"
        );
        let task = task_of(&msg).cloned();
        let (offset, len) = self.append(&Rec::Msg(msg), true)?;
        self.last_seq = seq;
        self.insert(seq, Entry { offset, len, task });
        Ok(seq)
    }

    /// The server acknowledged one message. Returns true if it was pending.
    pub fn ack(&mut self, seq: u64) -> io::Result<bool> {
        if !self.remove(seq) {
            return Ok(false);
        }
        // Not synced: a lost ack record only causes a harmless resend.
        self.append(&Rec::Ack(seq), false)?;
        self.maybe_compact()?;
        Ok(true)
    }

    /// The server has stored everything up to `seq` (`Welcome.acked_seq`).
    pub fn ack_upto(&mut self, seq: u64) -> io::Result<usize> {
        let n = self.remove_upto(seq);
        if n > 0 {
            self.append(&Rec::Upto(seq), false)?;
            self.maybe_compact()?;
        }
        Ok(n)
    }

    /// Number of messages waiting for an ack.
    pub fn len(&self) -> usize {
        self.live.len()
    }

    pub fn is_empty(&self) -> bool {
        self.live.is_empty()
    }

    /// Messages of one task still waiting for an ack.
    pub fn pending_for(&self, task: &TaskId) -> usize {
        self.per_task.get(task).copied().unwrap_or(0)
    }

    /// The pending `seq`s in order.
    pub fn pending_seqs(&self) -> impl Iterator<Item = u64> + '_ {
        self.live.keys().copied()
    }

    /// The first pending `seq` strictly greater than `after`.
    pub fn next_after(&self, after: u64) -> Option<u64> {
        let from = after.checked_add(1)?;
        self.live.range(from..).next().map(|(s, _)| *s)
    }

    /// Reads a pending message back from the journal.
    pub fn get(&self, seq: u64) -> io::Result<Option<WorkerMsg>> {
        let Some(e) = self.live.get(&seq) else {
            return Ok(None);
        };
        let mut buf = vec![0u8; e.len];
        self.file.read_exact_at(&mut buf, e.offset)?;
        match serde_json::from_slice::<Rec>(&buf) {
            Ok(Rec::Msg(m)) => Ok(Some(m)),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("outbox record {seq} unreadable"),
            )),
        }
    }

    fn maybe_compact(&mut self) -> io::Result<()> {
        if self.dead >= COMPACT_DEAD && self.dead >= self.live.len() {
            self.compact()?;
        }
        Ok(())
    }

    /// Rewrites the journal with only the pending messages.
    pub fn compact(&mut self) -> io::Result<()> {
        let tmp = self.path.with_extension("jsonl.tmp");
        let mut out = File::create(&tmp)?;
        let mut line = serde_json::to_vec(&Rec::Seq(self.last_seq)).expect("record serialises");
        line.push(b'\n');
        out.write_all(&line)?;
        let mut pos = line.len() as u64;
        let mut moved = Vec::with_capacity(self.live.len());
        for (seq, e) in &self.live {
            let mut buf = vec![0u8; e.len + 1];
            self.file.read_exact_at(&mut buf[..e.len], e.offset)?;
            buf[e.len] = b'\n';
            out.write_all(&buf)?;
            moved.push((*seq, pos));
            pos += buf.len() as u64;
        }
        out.sync_all()?;
        drop(out);
        std::fs::rename(&tmp, &self.path)?;
        if let Some(dir) = self.path.parent() {
            // Make the rename itself durable; failure here is not fatal.
            let _ = File::open(dir).and_then(|d| d.sync_all());
        }
        self.file = OpenOptions::new()
            .read(true)
            .append(true)
            .open(&self.path)?;
        for (seq, at) in moved {
            if let Some(e) = self.live.get_mut(&seq) {
                e.offset = at;
            }
        }
        self.end = pos;
        self.dead = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(seq: u64, task: &str, n: u64) -> WorkerMsg {
        WorkerMsg::Log {
            seq,
            task: TaskId::new(task),
            offset: n,
            data: format!("line {n}\n"),
        }
    }

    #[test]
    fn seq_is_strictly_increasing_and_survives_restart() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        assert_eq!(ob.last_seq(), 0);
        assert_eq!(ob.push(|s| log(s, "t1", 0)).unwrap(), 1);
        assert_eq!(ob.push(|s| log(s, "t1", 1)).unwrap(), 2);
        assert_eq!(
            ob.push(|s| WorkerMsg::TaskAccepted {
                seq: s,
                task: TaskId::new("t2")
            })
            .unwrap(),
            3
        );
        drop(ob);
        let mut ob = Outbox::open(d.path()).unwrap();
        assert_eq!(ob.last_seq(), 3);
        assert_eq!(ob.pending_seqs().collect::<Vec<_>>(), vec![1, 2, 3]);
        assert_eq!(ob.get(2).unwrap().unwrap(), log(2, "t1", 1));
        assert_eq!(ob.push(|s| log(s, "t1", 2)).unwrap(), 4);
    }

    #[test]
    fn acks_remove_and_stay_removed_after_restart() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        for i in 0..6 {
            ob.push(|s| log(s, if i % 2 == 0 { "a" } else { "b" }, i))
                .unwrap();
        }
        assert_eq!(ob.pending_for(&TaskId::new("a")), 3);
        assert!(ob.ack(2).unwrap());
        assert!(!ob.ack(2).unwrap(), "second ack is a no-op");
        assert!(!ob.ack(99).unwrap());
        assert_eq!(ob.ack_upto(4).unwrap(), 3);
        assert_eq!(ob.pending_seqs().collect::<Vec<_>>(), vec![5, 6]);
        assert_eq!(ob.pending_for(&TaskId::new("a")), 1);
        assert_eq!(ob.pending_for(&TaskId::new("b")), 1);
        assert!(ob.get(1).unwrap().is_none());
        drop(ob);
        let mut ob = Outbox::open(d.path()).unwrap();
        assert_eq!(ob.pending_seqs().collect::<Vec<_>>(), vec![5, 6]);
        assert_eq!(ob.last_seq(), 6);
        ob.ack_upto(u64::MAX).unwrap();
        assert!(ob.is_empty());
        assert_eq!(ob.pending_for(&TaskId::new("a")), 0);
    }

    #[test]
    fn seq_survives_when_everything_is_acked_and_compacted() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        for i in 0..10 {
            ob.push(|s| log(s, "t", i)).unwrap();
        }
        ob.ack_upto(10).unwrap();
        ob.compact().unwrap();
        let size = std::fs::metadata(d.path().join(JOURNAL)).unwrap().len();
        assert!(size < 40, "journal not compacted: {size} bytes");
        drop(ob);
        let mut ob = Outbox::open(d.path()).unwrap();
        assert!(ob.is_empty());
        assert_eq!(ob.last_seq(), 10);
        assert_eq!(ob.push(|s| log(s, "t", 10)).unwrap(), 11);
    }

    #[test]
    fn compaction_keeps_pending_messages_readable() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        for i in 0..20 {
            ob.push(|s| log(s, "t", i)).unwrap();
        }
        for s in (1..=20).filter(|s| s % 3 != 0) {
            ob.ack(s).unwrap();
        }
        ob.compact().unwrap();
        let want: Vec<u64> = (1..=20).filter(|s| s % 3 == 0).collect();
        assert_eq!(ob.pending_seqs().collect::<Vec<_>>(), want);
        for s in &want {
            assert_eq!(ob.get(*s).unwrap().unwrap(), log(*s, "t", s - 1));
        }
        // Appending after a compaction lands at the right position.
        let s = ob.push(|s| log(s, "t", 77)).unwrap();
        assert_eq!(ob.get(s).unwrap().unwrap(), log(21, "t", 77));
        drop(ob);
        let ob = Outbox::open(d.path()).unwrap();
        assert_eq!(ob.len(), want.len() + 1);
        assert_eq!(ob.get(21).unwrap().unwrap(), log(21, "t", 77));
    }

    #[test]
    fn automatic_compaction_bounds_the_journal() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        for i in 0..(COMPACT_DEAD as u64 * 3) {
            let s = ob.push(|s| log(s, "t", i)).unwrap();
            ob.ack(s).unwrap();
        }
        let size = std::fs::metadata(d.path().join(JOURNAL)).unwrap().len();
        assert!(
            size < 200 * COMPACT_DEAD as u64,
            "journal grew to {size} bytes"
        );
        assert_eq!(ob.last_seq(), COMPACT_DEAD as u64 * 3);
    }

    #[test]
    fn torn_final_record_is_cut_off() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        ob.push(|s| log(s, "t", 0)).unwrap();
        ob.push(|s| log(s, "t", 1)).unwrap();
        drop(ob);
        let p = d.path().join(JOURNAL);
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(b"{\"msg\":{\"type\":\"log\",\"seq\":3,\"ta")
            .unwrap();
        drop(f);
        let mut ob = Outbox::open(d.path()).unwrap();
        assert_eq!(ob.pending_seqs().collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(ob.push(|s| log(s, "t", 2)).unwrap(), 3);
        drop(ob);
        let ob = Outbox::open(d.path()).unwrap();
        assert_eq!(ob.pending_seqs().collect::<Vec<_>>(), vec![1, 2, 3]);
        assert_eq!(ob.get(3).unwrap().unwrap(), log(3, "t", 2));
    }

    #[test]
    fn next_after_walks_the_pending_set() {
        let d = tempfile::tempdir().unwrap();
        let mut ob = Outbox::open(d.path()).unwrap();
        for i in 0..5 {
            ob.push(|s| log(s, "t", i)).unwrap();
        }
        ob.ack(3).unwrap();
        assert_eq!(ob.next_after(0), Some(1));
        assert_eq!(ob.next_after(2), Some(4));
        assert_eq!(ob.next_after(5), None);
        assert_eq!(ob.next_after(u64::MAX), None);
    }

    #[test]
    fn seq_and_task_extraction() {
        assert_eq!(seq_of(&WorkerMsg::Bye { reason: "x".into() }), None);
        assert_eq!(seq_of(&log(9, "t", 0)), Some(9));
        assert_eq!(task_of(&log(9, "t", 0)), Some(&TaskId::new("t")));
    }
}
