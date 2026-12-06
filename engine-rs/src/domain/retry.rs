//! F2 retry policy: exponential backoff with a cap, server `Retry-After`
//! override, and the terminal-failure attempt limit.
//!
//! The sidecar decides whether an error is retryable and supplies an optional
//! `retryAfter` hint. These helpers only compute the schedule, matching the
//! Go engine exactly.

use std::time::Duration;

/// First backoff delay after a retryable upload failure.
#[allow(dead_code)]
pub const RETRY_BASE_DEFAULT: Duration = Duration::from_secs(1);
/// Maximum exponential backoff.
pub const RETRY_BACKOFF_MAX: Duration = Duration::from_secs(5 * 60);
/// Consecutive retryable failures after which a node is marked terminally
/// errored (surfaced in the Inbox until a fresh local edit clears it).
pub const MAX_UPLOAD_RETRIES: i64 = 10;

/// Computes `base * 2^(count - 1)`, capped at [`RETRY_BACKOFF_MAX`].
///
/// `count` is the number of consecutive failures including the one being
/// scheduled, so the first failure uses `base` itself. The exponent is
/// clamped to 10 (as in the Go engine) before the cap is applied.
pub fn retry_backoff(base: Duration, count: i64) -> Duration {
    let shift = count.saturating_sub(1).clamp(0, 10) as u32;
    let delay = base.saturating_mul(1u32 << shift);
    delay.min(RETRY_BACKOFF_MAX)
}

/// Chooses the delay for a failure, honoring a server hint over the computed
/// schedule.
pub fn retry_delay(base: Duration, count: i64, retry_after: Option<Duration>) -> Duration {
    retry_after.unwrap_or_else(|| retry_backoff(base, count))
}

/// Reports whether another retryable failure may be attempted.
///
/// `count` is the failure count after incrementing; `MAX_UPLOAD_RETRIES`
/// itself is already terminal (the Go engine errors the node at `>=`).
pub fn should_retry(count: i64) -> bool {
    count < MAX_UPLOAD_RETRIES
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_schedule_doubles_from_the_base() {
        assert_eq!(
            retry_backoff(Duration::from_secs(1), 1),
            Duration::from_secs(1)
        );
        assert_eq!(
            retry_backoff(Duration::from_secs(1), 2),
            Duration::from_secs(2)
        );
        assert_eq!(
            retry_backoff(Duration::from_secs(1), 3),
            Duration::from_secs(4)
        );
        assert_eq!(
            retry_backoff(Duration::from_secs(1), 4),
            Duration::from_secs(8)
        );
    }

    #[test]
    fn schedule_is_capped_at_five_minutes() {
        let base = Duration::from_secs(1);
        assert_eq!(retry_backoff(base, 9), Duration::from_secs(256));
        assert_eq!(retry_backoff(base, 10), RETRY_BACKOFF_MAX);
        assert_eq!(retry_backoff(base, 100), RETRY_BACKOFF_MAX);
    }

    #[test]
    fn non_positive_counts_use_the_base_delay() {
        assert_eq!(
            retry_backoff(Duration::from_secs(2), 0),
            Duration::from_secs(2)
        );
        assert_eq!(
            retry_backoff(Duration::from_secs(2), -3),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn retry_after_overrides_the_computed_schedule() {
        let base = Duration::from_secs(1);
        assert_eq!(
            retry_delay(base, 3, Some(Duration::from_secs(60))),
            Duration::from_secs(60)
        );
        assert_eq!(retry_delay(base, 3, None), Duration::from_secs(4));
    }

    #[test]
    fn attempt_limit_matches_the_go_engine() {
        assert!(should_retry(1));
        assert!(should_retry(9));
        assert!(!should_retry(10));
        assert!(!should_retry(11));
    }
}
