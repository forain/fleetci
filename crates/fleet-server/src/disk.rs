//! The server's own disk space: seen early, and survived when it runs out.
//!
//! - [`Watch`] looks at the file systems of the state directory (with the
//!   database), the artifact store and temporary files. Below `warn_gb` it
//!   alerts; below `stop_gb` the server takes no uploads any more, so that
//!   the database still has room when the uploads have used up theirs.
//! - [`Room`] is what the database does when a write fails for lack of
//!   space. The write waits and is tried again until it succeeds, so nothing
//!   that calls it ever sees a half-done step, no worker is dropped, and no
//!   message is lost. A reserve file next to the database is given up at
//!   the first such failure, which ends most of them at once.

use crate::hub::Core;
use anyhow::Result;
use fleet_web::{Alert, AlertLevel};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// `[disk]` of the server config.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct DiskConfig {
    /// Alert below this much free space, in GB.
    pub warn_gb: f64,
    /// Take no uploads below this much free space, in GB.
    pub stop_gb: f64,
    /// Size of the reserve file next to the database, in MB. 0: none.
    pub reserve_mb: u64,
    /// The evidence of failed commands takes no more than this, in GB; the
    /// oldest goes first. 0: none is kept.
    pub evidence_gb: f64,
}

impl Default for DiskConfig {
    fn default() -> Self {
        Self {
            warn_gb: 10.0,
            stop_gb: 5.0,
            reserve_mb: 64,
            evidence_gb: 2.0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Ok,
    Warn,
    Stop,
}

/// One watched place.
#[derive(Clone, Debug, PartialEq)]
pub struct Place {
    pub what: &'static str,
    pub path: PathBuf,
    pub free_mb: u64,
    pub level: Level,
}

impl Place {
    pub fn text(&self) -> String {
        let more = match self.level {
            Level::Stop if self.what != TEMP => ": no uploads are taken until there is room",
            _ => "",
        };
        format!(
            "server: {:.1} GB free for the {} ({}){more}",
            self.free_mb as f64 / 1024.0,
            self.what,
            self.path.display()
        )
    }
}

type Probe = Box<dyn Fn(&Path) -> Option<u64> + Send + Sync>;

/// Free MB of the file system `path` is on, or will be.
pub fn free_mb(path: &Path) -> Option<u64> {
    let mut p = path;
    loop {
        match nix::sys::statvfs::statvfs(p) {
            #[allow(clippy::unnecessary_cast)] // not the same type everywhere
            Ok(s) => return Some((s.blocks_available() as u64 * s.fragment_size() as u64) >> 20),
            Err(nix::errno::Errno::ENOENT) => p = p.parent()?,
            Err(_) => return None,
        }
    }
}

pub struct Watch {
    probe: Mutex<Probe>,
    places: Mutex<Vec<Place>>,
}

impl Default for Watch {
    fn default() -> Self {
        Self {
            probe: Mutex::new(Box::new(free_mb)),
            places: Mutex::new(Vec::new()),
        }
    }
}

impl Watch {
    /// Tests: what `free_mb` is to answer.
    pub fn set_probe(&self, f: impl Fn(&Path) -> Option<u64> + Send + Sync + 'static) {
        *self.probe.lock().expect("not poisoned") = Box::new(f);
    }

    pub fn places(&self) -> Vec<Place> {
        self.places.lock().expect("not poisoned").clone()
    }

    fn level(&self, what: &str) -> Level {
        let places = self.places.lock().expect("not poisoned");
        places
            .iter()
            .find(|p| p.what == what)
            .map_or(Level::Ok, |p| p.level)
    }
}

const STATE: &str = "database and logs";
const STORE: &str = "artifact store";
const TEMP: &str = "temporary files";

impl Core {
    /// Measures again, tells changes, and renews the database's reserve.
    pub(crate) async fn check_disks(&self) -> Result<()> {
        let cfg = &self.cfg.disk;
        let mb = |gb: f64| (gb * 1024.0) as u64;
        let mut now = Vec::new();
        {
            let probe = self.disks.probe.lock().expect("not poisoned");
            for (what, path) in [
                (STATE, self.cfg.state_dir()),
                (STORE, self.cfg.artifact_dir()),
                (TEMP, std::env::temp_dir()),
            ] {
                let Some(free_mb) = probe(&path) else {
                    continue;
                };
                let level = if free_mb < mb(cfg.stop_gb) {
                    Level::Stop
                } else if free_mb < mb(cfg.warn_gb) {
                    Level::Warn
                } else {
                    Level::Ok
                };
                now.push(Place {
                    what,
                    path,
                    free_mb,
                    level,
                });
            }
        }
        let before = {
            let mut places = self.disks.places.lock().expect("not poisoned");
            std::mem::replace(&mut *places, now.clone())
        };
        let roomy = now.iter().any(|p| p.what == STATE && p.level == Level::Ok);
        if roomy {
            let room = self.db.room.clone();
            let bytes = cfg.reserve_mb << 20;
            tokio::task::spawn_blocking(move || room.renew_reserve(bytes)).await?;
        }
        for p in &now {
            let was = before
                .iter()
                .find(|b| b.what == p.what)
                .map_or(Level::Ok, |b| b.level);
            if was == p.level {
                continue;
            }
            tracing::warn!("{}", p.text());
            let kind = if p.level > Level::Ok {
                "alert.server-disk"
            } else {
                "server.disk-ok"
            };
            let detail = json!({"what": p.what, "free_mb": p.free_mb, "message": p.text()});
            self.emit(kind, None, "server", detail).await?;
        }
        Ok(())
    }

    /// Why no upload is taken now, if none is: the store's own disk, or the
    /// database's, which would be the next to fill up.
    pub(crate) fn uploads_stopped(&self) -> Option<String> {
        let places = self.disks.places();
        places
            .iter()
            .find(|p| p.level == Level::Stop && p.what != TEMP)
            .map(Place::text)
    }

    pub(crate) fn disk_alerts(&self) -> Vec<Alert> {
        let mut out: Vec<Alert> = self
            .disks
            .places()
            .iter()
            .filter(|p| p.level > Level::Ok)
            .map(|p| Alert {
                level: if p.level == Level::Stop {
                    AlertLevel::Bad
                } else {
                    AlertLevel::Warn
                },
                machine: None,
                text: p.text(),
            })
            .collect();
        if self.db.room.waiting() {
            out.push(Alert {
                level: AlertLevel::Bad,
                machine: None,
                text: "server: the database cannot be written, its disk is full; everything waits"
                    .to_string(),
            });
        }
        debug_assert!(self.disks.level(STATE) >= Level::Ok);
        out
    }
}

/// What a database (and log) write does when there is no space.
#[derive(Debug, Default)]
pub struct Room {
    reserve: Option<PathBuf>,
    /// Writes that wait for space right now.
    waiting: AtomicU64,
    last: Mutex<Option<Instant>>,
    /// Tests: every write fails as on a full disk.
    pub pretend_full: AtomicBool,
}

impl Room {
    pub fn new(db_path: &Path) -> Self {
        Self {
            reserve: Some(db_path.with_extension("reserve")),
            ..Default::default()
        }
    }

    /// Writes wait for space. Also true for a moment after a try, so that
    /// it does not flicker between one try and the next.
    pub fn waiting(&self) -> bool {
        self.waiting.load(Ordering::SeqCst) > 0 || self.tried_within(Duration::from_secs(1))
    }

    fn tried_within(&self, d: Duration) -> bool {
        let last = self.last.lock().expect("not poisoned");
        last.is_some_and(|t| t.elapsed() < d)
    }

    /// A write had to wait within this time: messages may have piled up.
    pub fn stalled_within(&self, d: Duration) -> bool {
        self.waiting.load(Ordering::SeqCst) > 0 || self.tried_within(d)
    }

    /// Called after a write failed for lack of space, before the next try.
    pub async fn make_room(&self, error: &str) {
        let again = self.tried_within(Duration::from_secs(2));
        let first = self.waiting.fetch_add(1, Ordering::SeqCst) == 0 && !again;
        // Also when the caller gives up while it waits here.
        struct Done<'a>(&'a Room);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                *self.0.last.lock().expect("not poisoned") = Some(Instant::now());
                self.0.waiting.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _done = Done(self);
        let freed = self
            .reserve
            .as_ref()
            .is_some_and(|r| std::fs::remove_file(r).is_ok());
        if freed {
            tracing::error!("no space for a write ({error}); the reserve is given up");
            return;
        }
        if first {
            tracing::error!("no space for a write ({error}); it waits for room");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    /// Writes the reserve file if there is none. Real blocks, no hole.
    fn renew_reserve(&self, bytes: u64) {
        let Some(path) = self.reserve.as_ref().filter(|_| bytes > 0) else {
            return;
        };
        if path.metadata().is_ok_and(|m| m.len() >= bytes) {
            return;
        }
        let write = || -> std::io::Result<()> {
            use std::io::Write;
            let mut f = std::fs::File::create(path)?;
            let block = vec![0xA5u8; 1 << 20];
            for _ in 0..bytes.div_ceil(1 << 20) {
                f.write_all(&block)?;
            }
            f.sync_all()
        };
        if let Err(e) = write() {
            tracing::warn!("no reserve for the database: {e}");
            let _ = std::fs::remove_file(path);
        }
    }
}

/// True when a write failed because the disk (or its quota) is full.
pub fn is_full(e: &sqlx::Error) -> bool {
    match e {
        // SQLITE_FULL; the same found while the write-ahead log grows:
        // SQLITE_IOERR_WRITE and SQLITE_IOERR_SHMSIZE.
        sqlx::Error::Database(d) => {
            matches!(d.code().as_deref(), Some("13" | "778" | "4874"))
        }
        sqlx::Error::Io(e) => e.kind() == std::io::ErrorKind::StorageFull,
        sqlx::Error::Protocol(s) => s == PRETENDED,
        _ => false,
    }
}

const PRETENDED: &str = "database or disk is full (pretended)";

impl Room {
    /// The error of a pretended full disk, if one is pretended.
    pub fn pretended(&self) -> sqlx::Result<()> {
        if self.pretend_full.load(Ordering::SeqCst) {
            return Err(sqlx::Error::Protocol(PRETENDED.into()));
        }
        Ok(())
    }
}

/// Runs a write until it did not fail for lack of space. The expression is
/// evaluated anew for every try.
#[macro_export]
macro_rules! durable {
    ($db:expr, $write:expr) => {
        loop {
            let result = match $db.room.pretended() {
                Ok(()) => $write.await,
                Err(e) => Err(e),
            };
            match result {
                Err(e) if $crate::disk::is_full(&e) => $db.room.make_room(&e.to_string()).await,
                done => break done,
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    async fn sqlites_own_error_is_recognised_and_the_reserve_is_given_up() {
        let t = tempfile::tempdir().unwrap();
        let file = t.path().join("a.db");
        let url = format!("sqlite://{}?mode=rwc", file.display());
        let mut c = sqlx::SqliteConnection::connect(&url).await.unwrap();
        sqlx::query("CREATE TABLE t (x BLOB)")
            .execute(&mut c)
            .await
            .unwrap();
        // SQLite's own limit gives the error of a full disk.
        sqlx::query("PRAGMA max_page_count = 4")
            .execute(&mut c)
            .await
            .unwrap();
        let e = sqlx::query("INSERT INTO t VALUES (zeroblob(100000))")
            .execute(&mut c)
            .await
            .unwrap_err();
        assert!(is_full(&e), "{e:?}");
        let e = sqlx::query("INSERT INTO none VALUES (1)")
            .execute(&mut c)
            .await;
        assert!(!is_full(&e.unwrap_err()));

        let room = Room::new(&file);
        room.renew_reserve(3 << 20);
        let reserve = t.path().join("a.reserve");
        assert_eq!(reserve.metadata().unwrap().len(), 3 << 20);
        assert!(!room.stalled_within(Duration::from_secs(60)));
        let t0 = Instant::now();
        room.make_room("full").await;
        assert!(!reserve.exists() && t0.elapsed() < Duration::from_millis(200));
        assert!(room.stalled_within(Duration::from_secs(60)));
    }
}
