//! F3 mass-deletion guard: more than 20 deletes **or** more than 25% of the
//! synced nodes within a 60-second window trips the guard and requires an
//! explicit user resume.
//!
//! The window is kept in memory; the durable pause flag lives in the state
//! DB (`meta.guard_paused`) and is owned by the engine. This type is pure
//! accounting: callers record a delete and pause when it returns `true`.

use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use std::time::Duration;

/// Sliding window length.
pub const WINDOW: Duration = Duration::from_secs(60);
/// Absolute delete count that trips the guard (strictly greater than this).
pub const MAX_DELETES: usize = 20;
/// Fraction of synced nodes that trips the guard (strictly greater).
pub const MAX_RATIO: f64 = 0.25;

/// Sliding-window accounting for propagated (remote) deletes.
#[derive(Debug, Clone)]
pub struct DeleteGuard {
    hits: VecDeque<DateTime<Utc>>,
    window: Duration,
    max_deletes: usize,
    max_ratio: f64,
}

impl DeleteGuard {
    /// Creates a guard with explicit thresholds.
    pub fn new(window: Duration, max_deletes: usize, max_ratio: f64) -> Self {
        Self {
            hits: VecDeque::new(),
            window,
            max_deletes,
            max_ratio,
        }
    }

    /// Guard with the SPEC F3 thresholds.
    pub fn default_thresholds() -> Self {
        Self::new(WINDOW, MAX_DELETES, MAX_RATIO)
    }

    /// Records a propagated delete at `now` and returns whether the guard is
    /// tripped. A tripped result means the caller must auto-pause instead of
    /// performing the delete.
    pub fn record_and_check(&mut self, now: DateTime<Utc>, synced_total: usize) -> bool {
        while let Some(front) = self.hits.front() {
            let age = now.signed_duration_since(*front);
            let expired = age.to_std().map(|age| age >= self.window).unwrap_or(false);
            if !expired {
                break;
            }
            self.hits.pop_front();
        }
        self.hits.push_back(now);
        self.tripped(synced_total)
    }

    /// Reports whether the current window trips the guard.
    pub fn tripped(&self, synced_total: usize) -> bool {
        let count = self.hits.len();
        if count > self.max_deletes {
            return true;
        }
        synced_total > 0 && count as f64 > self.max_ratio * synced_total as f64
    }

    /// Deletes currently inside the window.
    pub fn window_len(&self) -> usize {
        self.hits.len()
    }

    /// Clears the window. An explicit user resume is the confirmation.
    pub fn reset(&mut self) {
        self.hits.clear();
    }
}

impl Default for DeleteGuard {
    fn default() -> Self {
        Self::default_thresholds()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn at(offset_secs: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 7, 12, 0, 0).unwrap()
            + chrono::Duration::seconds(offset_secs)
    }

    #[test]
    fn count_threshold_trips_above_20() {
        let mut guard = DeleteGuard::default();
        for i in 0..20 {
            assert!(
                !guard.record_and_check(at(i), 1000),
                "hit {i} tripped the guard"
            );
        }
        assert!(guard.record_and_check(at(21), 1000));
    }

    #[test]
    fn ratio_threshold_trips_above_25_percent() {
        let mut guard = DeleteGuard::default();
        for i in 0..10 {
            assert!(!guard.record_and_check(at(i), 40));
        }
        assert!(guard.record_and_check(at(11), 40));
    }

    #[test]
    fn ratio_limb_boundary_on_tiny_trees() {
        // Strict `deletes > 25% of synced`: 1 > 0.5 on a 2-node tree trips,
        // but 1 > 1.0 is false on a 4-node tree.
        let mut two = DeleteGuard::default();
        assert!(two.record_and_check(at(0), 2));

        let mut four = DeleteGuard::default();
        assert!(!four.record_and_check(at(0), 4));
    }

    #[test]
    fn window_expiry_resets_count() {
        let mut guard = DeleteGuard::default();
        for i in 0..15 {
            guard.record_and_check(at(i), 1000);
        }
        // At +70 s the hits aged 56..70 s: the 11 oldest expire, 4 remain.
        assert!(!guard.record_and_check(at(70), 1000));
        assert_eq!(guard.window_len(), 5);
    }

    #[test]
    fn reset_clears_window() {
        let mut guard = DeleteGuard::default();
        for i in 0..5 {
            guard.record_and_check(at(i), 100);
        }
        guard.reset();
        assert_eq!(guard.window_len(), 0);
        assert!(!guard.tripped(100));
    }
}
