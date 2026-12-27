//! Watches this host while tests run: storage that does not answer, and
//! pauses of the whole machine.
//!
//! A guest cannot tell a disk that stalls below its image from a fault of
//! its own driver: both look like a request that takes half a minute. So the
//! host is asked, by the counters its kernel keeps for the disk the images
//! are on; no request is made for it. What the guest says never counts here:
//! a lock held for long inside a guest whose host was fine stays the guest's.
//!
//! The runner writes a line into the task's log ([`STALL`]), and the ledger
//! puts it next to the command that failed at that time. It is still a
//! failure.

use std::path::Path;
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::time::Duration;

/// Begins the log line of a stall, after the runner's own mark.
pub use fleet_proto::HOST_STALL as STALL;

const EVERY: Duration = Duration::from_secs(1);

/// What the kernel counts for a disk (`/proc/diskstats`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Disk {
    /// Requests completed, and the milliseconds they took together.
    done: u64,
    ms: u64,
    in_flight: u64,
}

/// The line of the disk `major:minor`.
pub fn parse_diskstats(text: &str, major: u64, minor: u64) -> Option<Disk> {
    let f = text.lines().find_map(|l| {
        let f: Vec<&str> = l.split_ascii_whitespace().collect();
        let id = (f.first()?.parse().ok()?, f.get(1)?.parse().ok()?);
        (id == (major, minor)).then_some(f)
    })?;
    // Reads, writes, discards, flushes; older kernels lack the last ones.
    let sum = |at: [usize; 4]| {
        let get = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        at.map(get).iter().sum()
    };
    Some(Disk {
        done: sum([3, 7, 14, 18]),
        ms: sum([6, 10, 17, 19]),
        in_flight: f.get(11)?.parse().ok()?,
    })
}

/// Finds stalls in readings taken every [`EVERY`].
struct Watch {
    limit: f64,
    /// Time and counters of the last reading.
    last: Option<(f64, Option<Disk>)>,
    /// Since when the disk has work and completed none.
    stuck: Option<f64>,
    /// When the present stall was last reported.
    told: Option<f64>,
}

impl Watch {
    fn new(limit: Duration) -> Self {
        Self {
            limit: limit.as_secs_f64(),
            last: None,
            stuck: None,
            told: None,
        }
    }

    /// A reading at `now` seconds of a clock that also runs while the
    /// machine sleeps. Returns what there is to report.
    fn step(&mut self, now: f64, disk: Option<Disk>) -> Option<String> {
        let (at, before) = self.last.replace((now, disk))?;
        let gap = now - at - EVERY.as_secs_f64();
        if gap >= self.limit {
            // Nothing ran, so the counters say nothing about the disk.
            (self.stuck, self.told) = (None, None);
            return Some(format!("this machine stood still for {gap:.0} s"));
        }
        let (a, b) = (before?, disk?);
        let done = b.done.saturating_sub(a.done);
        if done == 0 && b.in_flight > 0 {
            let since = *self.stuck.get_or_insert(at);
            let due = now - self.told.unwrap_or(since) >= self.limit;
            return due.then(|| {
                self.told = Some(now);
                format!("the disk completed nothing for {:.0} s", now - since)
            });
        }
        let since = self.stuck.take();
        if self.told.take().is_some() {
            let s = now - since.unwrap_or(now);
            return Some(format!("the disk completed nothing for {s:.0} s"));
        }
        // Some disks go on, but each request waits long.
        let each = b.ms.saturating_sub(a.ms) as f64 / 1000.0 / done.max(1) as f64;
        (done > 0 && each >= self.limit)
            .then(|| format!("the disk took {each:.0} s for each of {done} request(s)"))
    }
}

/// Watches until it is dropped.
pub struct Watcher {
    stop: Option<Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Watcher {
    /// Reports stalls of at least `limit` of the disk `dir` is on. A zero
    /// limit: off.
    pub fn start(dir: &Path, limit: Duration, say: impl Fn(String) + Send + 'static) -> Self {
        if limit.is_zero() {
            return Self {
                stop: None,
                thread: None,
            };
        }
        let read = imp::disk(dir);
        let (stop, stopped) = channel::<()>();
        let thread = std::thread::spawn(move || {
            let mut w = Watch::new(limit);
            loop {
                if let Some(what) = w.step(imp::now(), read()) {
                    say(format!("{STALL}{what}"));
                }
                if stopped.recv_timeout(EVERY) != Err(RecvTimeoutError::Timeout) {
                    return;
                }
            }
        });
        Self {
            stop: Some(stop),
            thread: Some(thread),
        }
    }
}

impl Drop for Watcher {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

mod imp {
    use super::Disk;
    use nix::libc;
    use std::path::Path;

    /// Seconds of a clock that also counts while the machine sleeps.
    pub fn now() -> f64 {
        #[cfg(target_os = "linux")]
        let clock = libc::CLOCK_BOOTTIME;
        #[cfg(not(target_os = "linux"))]
        let clock = libc::CLOCK_MONOTONIC;
        let mut t = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: the call fills the local variable.
        unsafe { libc::clock_gettime(clock, &mut t) };
        t.tv_sec as f64 + t.tv_nsec as f64 / 1e9
    }

    /// A reader of the counters of the disk `dir` is on. It gives nothing
    /// where the kernel has none for it: elsewhere than on Linux, and on
    /// filesystems without one disk.
    pub fn disk(dir: &Path) -> impl Fn() -> Option<Disk> + Send + 'static {
        let id = id(dir);
        move || {
            let (major, minor) = id?;
            let text = std::fs::read_to_string("/proc/diskstats").ok()?;
            super::parse_diskstats(&text, major, minor)
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn id(_: &Path) -> Option<(u64, u64)> {
        None
    }

    /// The whole disk: flushes are only counted there.
    #[cfg(target_os = "linux")]
    pub fn id(dir: &Path) -> Option<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        let dev = std::fs::metadata(dir).ok()?.dev();
        let own = format!("{}:{}", libc::major(dev), libc::minor(dev));
        let sys = Path::new("/sys/dev/block").join(&own);
        let sys = std::fs::canonicalize(sys).ok()?;
        let text = match sys.join("partition").exists() {
            true => std::fs::read_to_string(sys.parent()?.join("dev")).ok()?,
            false => own,
        };
        let (major, minor) = text.trim().split_once(':')?;
        Some((major.parse().ok()?, minor.parse().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disk(done: u64, ms: u64, in_flight: u64) -> Option<Disk> {
        Some(Disk {
            done,
            ms,
            in_flight,
        })
    }

    /// One reading a second, from second 0.
    fn run(readings: &[Option<Disk>]) -> Vec<(usize, String)> {
        let mut w = Watch::new(Duration::from_secs(5));
        let each = readings.iter().enumerate();
        each.filter_map(|(i, d)| Some((i, w.step(i as f64, *d)?)))
            .collect()
    }

    #[test]
    fn reads_the_kernels_counters() {
        let text = " 179 0 mmcblk0 10 1 80 100 20 2 160 900 3 500 1000 4 0 8 40 5 60\n \
                    179 1 mmcblk0p1 1 0 8 1 0 0 0 0 0 1 1\n";
        assert_eq!(parse_diskstats(text, 179, 0), disk(39, 1100, 3));
        assert_eq!(parse_diskstats(text, 179, 1), disk(1, 1, 0));
        assert_eq!(parse_diskstats(text, 8, 0), None);
    }

    #[test]
    fn a_disk_that_completes_nothing_is_a_stall() {
        // Busy, stuck for 7 s, and then it goes on.
        let mut r = vec![disk(100, 50, 1), disk(150, 80, 2)];
        r.extend([disk(150, 80, 2); 7]);
        r.push(disk(190, 9000, 0));
        assert_eq!(
            run(&r),
            [
                (6, "the disk completed nothing for 5 s".to_string()),
                (9, "the disk completed nothing for 8 s".to_string()),
            ]
        );
        // Reported again while it lasts, for the next command that fails.
        let long = run(&[disk(1, 1, 1); 13]);
        assert_eq!(long.iter().map(|l| l.0).collect::<Vec<_>>(), [5, 10]);
    }

    #[test]
    fn an_idle_or_a_busy_disk_is_none() {
        assert!(run(&[disk(7, 7, 0); 30]).is_empty());
        let busy: Vec<_> = (0..30).map(|i| disk(i * 9, i * 900, 8)).collect();
        assert!(run(&busy).is_empty());
        let short: Vec<_> = (0..30).map(|i| disk(i / 4, i, 1)).collect();
        assert!(run(&short).is_empty());
        assert!(run(&[None; 30]).is_empty());
    }

    #[test]
    fn requests_that_wait_long_are_a_stall_too() {
        let got = run(&[disk(1, 1, 9), disk(3, 24_001, 9)]);
        assert_eq!(
            got,
            [(1, "the disk took 12 s for each of 2 request(s)".into())]
        );
    }

    #[test]
    fn a_machine_that_stood_still_is_told_apart() {
        let mut w = Watch::new(Duration::from_secs(5));
        let d = disk(1, 1, 1);
        assert_eq!(w.step(0.0, d), None);
        assert_eq!(w.step(4.0, d), None);
        let got = w.step(35.0, d).unwrap();
        assert_eq!(got, "this machine stood still for 30 s");
        assert_eq!(w.step(36.0, d), None);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn finds_the_whole_disk_of_a_directory() {
        // Not every filesystem has one disk.
        if let Some((major, minor)) = imp::id(&std::env::current_dir().unwrap()) {
            let text = std::fs::read_to_string("/proc/diskstats").unwrap();
            assert!(parse_diskstats(&text, major, minor).is_some());
            let part = format!("/sys/dev/block/{major}:{minor}/partition");
            assert!(!Path::new(&part).exists());
        }
    }

    #[test]
    fn the_watcher_ends_when_it_is_dropped() {
        let dir = std::env::current_dir().unwrap();
        for limit in [0, 3600] {
            let w = Watcher::start(&dir, Duration::from_secs(limit), |l| panic!("{l}"));
            assert_eq!(w.thread.is_some(), limit > 0);
            let t0 = std::time::Instant::now();
            drop(w);
            assert!(t0.elapsed() < EVERY);
        }
    }
}
