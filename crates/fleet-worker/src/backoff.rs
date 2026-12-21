//! Reconnect backoff: exponential with jitter, 1 s to 60 s (design 10.1).

use std::time::Duration;

/// Exponential backoff with "equal jitter": the n-th delay is drawn uniformly
/// from `[cap/2, cap]` where `cap = min(max, min * 2^n)`.
#[derive(Clone, Debug)]
pub struct Backoff {
    min: Duration,
    max: Duration,
    attempt: u32,
}

impl Default for Backoff {
    fn default() -> Self {
        Self::new(Duration::from_secs(1), Duration::from_secs(60))
    }
}

impl Backoff {
    pub fn new(min: Duration, max: Duration) -> Self {
        let min = min.max(Duration::from_millis(1));
        Self {
            min,
            max: max.max(min),
            attempt: 0,
        }
    }

    /// Upper bound of the next delay (no jitter applied).
    pub fn cap(&self) -> Duration {
        let factor = 1u64.checked_shl(self.attempt).unwrap_or(u64::MAX);
        let ms = (self.min.as_millis() as u64).saturating_mul(factor);
        Duration::from_millis(ms).min(self.max)
    }

    /// The next delay; each call doubles the cap until it reaches the maximum.
    pub fn next_delay(&mut self) -> Duration {
        let cap = self.cap().as_millis() as u64;
        self.attempt = self.attempt.saturating_add(1).min(32);
        let lo = cap / 2;
        Duration::from_millis(lo + fastrand::u64(0..=cap - lo))
    }

    /// Call after a successful `Welcome`.
    pub fn reset(&mut self) {
        self.attempt = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_to_the_cap_with_jitter() {
        let mut b = Backoff::default();
        let caps = [1u64, 2, 4, 8, 16, 32, 60, 60, 60];
        for want in caps {
            assert_eq!(b.cap(), Duration::from_secs(want));
            let d = b.next_delay();
            assert!(
                d >= Duration::from_millis(want * 500),
                "{d:?} below half of {want}s"
            );
            assert!(d <= Duration::from_secs(want), "{d:?} above {want}s");
        }
    }

    #[test]
    fn never_overflows_and_resets() {
        let mut b = Backoff::default();
        for _ in 0..200 {
            assert!(b.next_delay() <= Duration::from_secs(60));
        }
        b.reset();
        assert!(b.next_delay() <= Duration::from_secs(1));
    }

    #[test]
    fn jitter_varies() {
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..50 {
            let mut b = Backoff::new(Duration::from_secs(8), Duration::from_secs(60));
            seen.insert(b.next_delay());
        }
        assert!(seen.len() > 5, "no jitter: {seen:?}");
    }
}
