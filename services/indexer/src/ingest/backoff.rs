//! Retry pacing for the live ingest loop.
//!
//! The loop sleeps *after* each run completes, so a slow run can never cause
//! back-to-back calls. A success waits the normal poll interval; consecutive
//! failures back off exponentially (with jitter) up to [`MAX_INGEST_BACKOFF`],
//! so an RPC or database outage does not log an error every poll tick.

use std::time::Duration;

/// Upper bound on the delay between failed ingest attempts.
pub const MAX_INGEST_BACKOFF: Duration = Duration::from_secs(300);

/// Smallest base delay used for backoff, so a zero poll interval cannot spin.
const MIN_BACKOFF_BASE: Duration = Duration::from_secs(1);

/// Largest fraction of a failure delay removed by jitter, in per-mille.
const MAX_JITTER_PER_MILLE: u64 = 100;

/// Delay before the next attempt after `consecutive_failures` failed runs.
///
/// `0` failures returns `poll_interval` unchanged. Otherwise the delay is
/// `max(poll_interval, 1s) * 2^failures`, capped at `max_delay` (which is
/// never allowed to be shorter than `poll_interval`).
pub fn backoff_delay(
    poll_interval: Duration,
    max_delay: Duration,
    consecutive_failures: u32,
) -> Duration {
    if consecutive_failures == 0 {
        return poll_interval;
    }
    let cap = max_delay.max(poll_interval);
    // 2^20 is already far past any sane cap; clamping keeps the shift in range.
    let factor = 1u32 << consecutive_failures.min(20);
    poll_interval
        .max(MIN_BACKOFF_BASE)
        .saturating_mul(factor)
        .min(cap)
}

/// Shave up to 10% off `delay`, chosen by `entropy`, so several indexers that
/// failed together do not retry in lockstep. Never exceeds `delay`.
pub fn apply_jitter(delay: Duration, entropy: u64) -> Duration {
    let per_mille = (entropy % (MAX_JITTER_PER_MILLE + 1)) as u32;
    delay - (delay / 1000) * per_mille
}

/// Tracks consecutive failures of the ingest loop and picks the next delay.
#[derive(Debug, Clone)]
pub struct IngestBackoff {
    poll_interval: Duration,
    max_delay: Duration,
    consecutive_failures: u32,
}

impl IngestBackoff {
    pub fn new(poll_interval: Duration, max_delay: Duration) -> Self {
        Self {
            poll_interval,
            max_delay,
            consecutive_failures: 0,
        }
    }

    /// Record a successful run: resets the failure count and returns the poll interval.
    pub fn on_success(&mut self) -> Duration {
        self.consecutive_failures = 0;
        self.poll_interval
    }

    /// Record a failed run and return the (un-jittered) delay before the next attempt.
    pub fn on_failure(&mut self) -> Duration {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        backoff_delay(
            self.poll_interval,
            self.max_delay,
            self.consecutive_failures,
        )
    }

    /// Number of failed runs since the last success.
    pub fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const POLL: Duration = Duration::from_secs(5);

    #[test]
    fn delay_grows_while_failing_then_caps() {
        let mut backoff = IngestBackoff::new(POLL, MAX_INGEST_BACKOFF);
        let delays: Vec<Duration> = (0..12).map(|_| backoff.on_failure()).collect();

        assert_eq!(delays[0], Duration::from_secs(10));
        assert_eq!(delays[1], Duration::from_secs(20));
        assert_eq!(delays[2], Duration::from_secs(40));
        for pair in delays.windows(2) {
            assert!(pair[1] >= pair[0], "delays must never shrink: {delays:?}");
        }
        assert!(delays.iter().all(|d| *d <= MAX_INGEST_BACKOFF));
        assert_eq!(*delays.last().unwrap(), MAX_INGEST_BACKOFF);
        assert_eq!(backoff.consecutive_failures(), 12);
    }

    #[test]
    fn one_success_resets_to_poll_interval() {
        let mut backoff = IngestBackoff::new(POLL, MAX_INGEST_BACKOFF);
        for _ in 0..8 {
            backoff.on_failure();
        }

        assert_eq!(backoff.on_success(), POLL);
        assert_eq!(backoff.consecutive_failures(), 0);
        // The next failure starts the curve over instead of continuing from the cap.
        assert_eq!(backoff.on_failure(), Duration::from_secs(10));
    }

    #[test]
    fn many_failures_do_not_overflow() {
        assert_eq!(
            backoff_delay(POLL, MAX_INGEST_BACKOFF, u32::MAX),
            MAX_INGEST_BACKOFF
        );
        let mut backoff = IngestBackoff {
            poll_interval: POLL,
            max_delay: MAX_INGEST_BACKOFF,
            consecutive_failures: u32::MAX,
        };
        assert_eq!(backoff.on_failure(), MAX_INGEST_BACKOFF);
    }

    #[test]
    fn zero_poll_interval_still_backs_off() {
        assert_eq!(
            backoff_delay(Duration::ZERO, MAX_INGEST_BACKOFF, 0),
            Duration::ZERO
        );
        assert_eq!(
            backoff_delay(Duration::ZERO, MAX_INGEST_BACKOFF, 1),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn cap_is_never_below_poll_interval() {
        let poll = Duration::from_secs(600);
        assert_eq!(backoff_delay(poll, MAX_INGEST_BACKOFF, 3), poll);
    }

    #[test]
    fn jitter_only_shortens_by_at_most_ten_percent() {
        let delay = Duration::from_secs(40);
        for entropy in [0, 1, 50, 100, 101, 12_345, u64::MAX] {
            let jittered = apply_jitter(delay, entropy);
            assert!(jittered <= delay);
            assert!(jittered >= Duration::from_secs(36), "{jittered:?}");
        }
        assert_eq!(apply_jitter(delay, 0), delay);
        assert_eq!(apply_jitter(delay, 100), Duration::from_secs(36));
    }

    #[test]
    fn jittered_delays_still_grow() {
        // Worst case: maximum jitter on the larger delay, none on the smaller one.
        for failures in 1..6 {
            let prev = backoff_delay(POLL, MAX_INGEST_BACKOFF, failures);
            let next = backoff_delay(POLL, MAX_INGEST_BACKOFF, failures + 1);
            assert!(apply_jitter(next, 100) > prev);
        }
    }
}
