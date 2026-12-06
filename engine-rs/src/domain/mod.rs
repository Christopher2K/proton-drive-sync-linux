//! Pure domain policies: relative paths, keep-both conflicts, the
//! mass-deletion guard, retry/backoff, and a deterministic clock.
//!
//! Everything in this module is side-effect free (except the clock trait
//! implementation) so the engine actor can reason about policy without I/O.

pub mod clock;
pub mod conflict;
pub mod guard;
pub mod path;
pub mod retry;

/// Serializes tests that mutate process-global environment variables.
///
/// Rust runs unit tests on parallel threads; `set_var` is process-wide and
/// is `unsafe` in edition 2024 for exactly that reason. Every test that
/// changes `XDG_DATA_HOME`/`HOME`/`PDS_*` takes this lock for the duration of
/// its environment override and restores the previous values on drop.
#[cfg(test)]
pub(crate) mod test_support {
    use std::env;
    use std::ffi::OsString;
    use std::sync::{Mutex, MutexGuard, OnceLock};

    fn env_mutex() -> &'static Mutex<()> {
        static MUTEX: OnceLock<Mutex<()>> = OnceLock::new();
        MUTEX.get_or_init(|| Mutex::new(()))
    }

    /// Holds the process-environment lock and restores every changed
    /// variable when dropped.
    pub(crate) struct EnvScope {
        _lock: MutexGuard<'static, ()>,
        saved: Vec<(String, Option<OsString>)>,
    }

    impl EnvScope {
        pub(crate) fn new() -> Self {
            Self {
                _lock: env_mutex().lock().unwrap_or_else(|e| e.into_inner()),
                saved: Vec::new(),
            }
        }

        /// Sets `key`, remembering the previous value for restoration.
        pub(crate) fn set(&mut self, key: &str, value: impl Into<OsString>) {
            self.remember(key);
            // SAFETY: EnvScope holds the process-wide mutex, so no other
            // test in this crate reads/writes the environment concurrently.
            unsafe { env::set_var(key, value.into()) };
        }

        /// Unsets `key`, remembering the previous value for restoration.
        pub(crate) fn remove(&mut self, key: &str) {
            self.remember(key);
            // SAFETY: see `EnvScope::set`.
            unsafe { env::remove_var(key) };
        }

        fn remember(&mut self, key: &str) {
            if !self.saved.iter().any(|(k, _)| k == key) {
                self.saved.push((key.to_owned(), env::var_os(key)));
            }
        }
    }

    impl Drop for EnvScope {
        fn drop(&mut self) {
            for (key, value) in self.saved.drain(..) {
                // SAFETY: the environment mutex is still held until the
                // guard is dropped after this method returns.
                unsafe {
                    match value {
                        Some(value) => env::set_var(&key, value),
                        None => env::remove_var(&key),
                    }
                }
            }
        }
    }
}
