//! Clock abstraction so timestamps and retry deadlines are testable.
//!
//! The engine never reads the wall clock directly: production code uses
//! [`SystemClock`], tests use [`TestClock`] and advance it explicitly.

use chrono::{DateTime, Utc};
#[cfg(test)]
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

/// Source of wall-clock instants used for conflict names, guard windows,
/// and retry deadlines.
pub trait Clock: Send + Sync {
    /// Current UTC instant.
    fn now(&self) -> DateTime<Utc>;
}

/// Real system clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        let since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        DateTime::from_timestamp(since_epoch.as_secs() as i64, since_epoch.subsec_nanos())
            .unwrap_or_else(epoch)
    }
}

fn epoch() -> DateTime<Utc> {
    DateTime::from_timestamp(0, 0).expect("unix epoch is representable")
}

/// Manually advanced clock for deterministic tests.
#[cfg(test)]
#[derive(Debug)]
pub struct TestClock {
    now: Mutex<DateTime<Utc>>,
}

#[cfg(test)]
impl TestClock {
    /// Creates a clock fixed at `now`.
    pub fn new(now: DateTime<Utc>) -> Self {
        Self {
            now: Mutex::new(now),
        }
    }

    /// Replaces the current instant.
    pub fn set(&self, now: DateTime<Utc>) {
        *self.now.lock().unwrap_or_else(|e| e.into_inner()) = now;
    }

    /// Moves the clock forward (or backward for a negative delta).
    pub fn advance(&self, delta: chrono::Duration) {
        let mut now = self.now.lock().unwrap_or_else(|e| e.into_inner());
        *now += delta;
    }

    /// Current instant without going through the trait.
    pub fn get(&self) -> DateTime<Utc> {
        *self.now.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
impl Clock for TestClock {
    fn now(&self) -> DateTime<Utc> {
        self.get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn test_clock_advances_deterministically() {
        let start = Utc.with_ymd_and_hms(2026, 10, 23, 14, 5, 0).unwrap();
        let clock = TestClock::new(start);
        assert_eq!(clock.now(), start);
        clock.advance(chrono::Duration::seconds(90));
        assert_eq!(
            clock.now(),
            Utc.with_ymd_and_hms(2026, 10, 23, 14, 6, 30).unwrap()
        );
        clock.set(start);
        assert_eq!(clock.now(), start);
    }

    #[test]
    fn system_clock_is_after_epoch() {
        let now = SystemClock.now();
        assert!(now.timestamp() > 0);
    }
}
