//! The server's notion of "now". Injected so tests never sleep through the
//! heartbeat and alert timeouts.

use fleet_proto::Ts;
use std::sync::atomic::{AtomicI64, Ordering};

pub trait Clock: Send + Sync + 'static {
    /// Seconds since the Unix epoch.
    fn now(&self) -> Ts;
}

/// The wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Ts {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as Ts)
            .unwrap_or(0)
    }
}

/// A clock that only moves when told to.
#[derive(Debug)]
pub struct ManualClock(AtomicI64);

impl ManualClock {
    pub fn new(start: Ts) -> Self {
        Self(AtomicI64::new(start))
    }
    pub fn set(&self, ts: Ts) {
        self.0.store(ts, Ordering::SeqCst);
    }
    pub fn advance(&self, secs: i64) {
        self.0.fetch_add(secs, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Ts {
        self.0.load(Ordering::SeqCst)
    }
}

/// Parses `90s`, `15m`, `1h`, `2d` or a bare number of seconds.
pub fn parse_duration_s(s: &str) -> Option<i64> {
    let s = s.trim();
    let (num, mul) = match s.char_indices().last()? {
        (i, 's') => (&s[..i], 1),
        (i, 'm') => (&s[..i], 60),
        (i, 'h') => (&s[..i], 3600),
        (i, 'd') => (&s[..i], 86400),
        _ => (s, 1),
    };
    let n: i64 = num.parse().ok()?;
    if n < 0 {
        return None;
    }
    n.checked_mul(mul)
}

/// Resolves an API `since=` value: a relative duration with a unit suffix
/// (`1h`, measured back from the server clock) or an absolute Unix timestamp.
pub fn resolve_since(s: &str, now: Ts) -> Option<Ts> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if s.bytes().all(|b| b.is_ascii_digit()) {
        return s.parse().ok();
    }
    parse_duration_s(s).map(|d| now - d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration_s("90s"), Some(90));
        assert_eq!(parse_duration_s("15m"), Some(900));
        assert_eq!(parse_duration_s("1h"), Some(3600));
        assert_eq!(parse_duration_s("2d"), Some(172800));
        assert_eq!(parse_duration_s("x"), None);
        assert_eq!(parse_duration_s("-1h"), None);
        assert_eq!(parse_duration_s(""), None);
    }

    #[test]
    fn since_relative_and_absolute() {
        assert_eq!(resolve_since("1h", 10_000), Some(6_400));
        assert_eq!(resolve_since("1700000000", 10_000), Some(1_700_000_000));
        assert_eq!(resolve_since("soon", 10_000), None);
    }
}
