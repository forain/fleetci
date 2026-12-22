//! The log store: the scrubbed logs workers stream, as files under the
//! state directory with an index in the database.
//!
//! Workers scrub before anything leaves their host (design 10.6); the
//! server stores what it gets. A chunk carries its byte offset, so a resend
//! after a reconnect changes nothing.

use crate::engine::store::LogRow;
use crate::hub::Core;
use anyhow::{Context, Result};
use fleet_proto::TaskId;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

/// The most bytes one read returns.
pub const READ_CHUNK: usize = 64 * 1024;

/// A task id is used as a file name: letters, digits, `.`, `_` and `-`
/// only, and no `..`.
pub fn safe_task_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !id.contains("..")
        && !id.starts_with('.')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn rel_path(task: &TaskId) -> String {
    let job = task.as_str().split(".t").next().unwrap_or("misc");
    format!("{job}/{task}.log")
}

impl Core {
    pub fn log_dir(&self) -> PathBuf {
        self.cfg.state_dir().join("logs")
    }

    /// Stores one chunk of a task's log at its offset.
    pub(crate) async fn log_append(&self, task: &TaskId, offset: u64, data: &str) -> Result<()> {
        if !safe_task_id(task.as_str()) {
            tracing::warn!("log chunk for an unusable task id dropped");
            return Ok(());
        }
        let _guard = self.log_lock.lock().await;
        let now = self.clock.now();
        let mut row = match self.db.log_row(task).await? {
            Some(r) => r,
            None => {
                if !self.db.task_exists(task).await? {
                    return Ok(());
                }
                LogRow {
                    task: task.clone(),
                    path: rel_path(task),
                    bytes: 0,
                    lines: 0,
                    closed: false,
                }
            }
        };
        let bytes = data.as_bytes();
        let end = offset + bytes.len() as u64;
        if end <= row.bytes {
            return Ok(()); // a resend
        }
        let skip = row.bytes.saturating_sub(offset) as usize;
        let fresh = &bytes[skip.min(bytes.len())..];
        let at = offset.max(row.bytes);
        let path = self.log_dir().join(&row.path);
        loop {
            let (path, data) = (path.clone(), fresh.to_vec());
            let write = move || -> std::io::Result<()> {
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir)?;
                }
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(false)
                    .open(&path)?;
                f.seek(SeekFrom::Start(at))?;
                f.write_all(&data)
            };
            match tokio::task::spawn_blocking(write).await? {
                // At the same offset again once there is room.
                Err(e) if e.kind() == std::io::ErrorKind::StorageFull => {
                    self.db.room.make_room(&e.to_string()).await;
                }
                r => break r.with_context(|| format!("writing the log of {task}"))?,
            }
        }
        row.lines += fresh.iter().filter(|b| **b == b'\n').count() as u64;
        row.bytes = end;
        self.db.save_log_row(&row, now).await?;
        self.bump();
        Ok(())
    }

    /// Reads up to [`READ_CHUNK`] bytes of a task's log from `offset`.
    /// `None` when the task has no log.
    pub async fn log_read(&self, task: &TaskId, offset: u64) -> Result<Option<(Vec<u8>, LogRow)>> {
        if !safe_task_id(task.as_str()) {
            return Ok(None);
        }
        let Some(row) = self.db.log_row(task).await? else {
            return Ok(None);
        };
        if offset >= row.bytes {
            return Ok(Some((Vec::new(), row)));
        }
        let path = self.log_dir().join(&row.path);
        let want = ((row.bytes - offset) as usize).min(READ_CHUNK);
        let data = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
            let mut f = std::fs::File::open(&path)?;
            f.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; want];
            let mut got = 0;
            while got < want {
                let n = f.read(&mut buf[got..])?;
                if n == 0 {
                    break;
                }
                got += n;
            }
            buf.truncate(got);
            Ok(buf)
        })
        .await??;
        Ok(Some((data, row)))
    }

    /// The whole log of a task as text (lossy where a chunk border split a
    /// character).
    pub async fn log_text(&self, task: &TaskId) -> Result<Option<String>> {
        let mut out = Vec::new();
        loop {
            match self.log_read(task, out.len() as u64).await? {
                None => return Ok(None),
                Some((data, _)) if data.is_empty() => break,
                Some((data, _)) => out.extend_from_slice(&data),
            }
        }
        Ok(Some(String::from_utf8_lossy(&out).into_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_ids_that_could_leave_the_log_dir_are_refused() {
        assert!(safe_task_id("j-000001.t7"));
        for bad in ["", "../x", "a/b", "j-1..t1", ".hidden", "a\\b", "a b"] {
            assert!(!safe_task_id(bad), "{bad:?}");
        }
        assert_eq!(
            rel_path(&TaskId::new("j-000001.t7")),
            "j-000001/j-000001.t7.log"
        );
    }
}
