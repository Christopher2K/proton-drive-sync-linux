//! Open-handle bookkeeping.
//!
//! The VFS records every open after a successful hydration and removes it on
//! release. Open files are never evicted: the kernel may still hold the fd
//! even when the mount path is gone, and eviction must not unlink content out
//! from under it.
//!
//! Handle counts are per path and strictly non-negative; removing an absent
//! or already-zero path is a no-op, matching the Go store.

use std::collections::HashMap;

use super::{Store, lock_mutex};

/// Per-path open-handle counts.
pub(crate) struct HandleState {
    open: HashMap<String, u32>,
}

impl HandleState {
    pub(crate) fn new() -> Self {
        Self {
            open: HashMap::new(),
        }
    }

    pub(crate) fn add(&mut self, rel: &str) {
        *self.open.entry(rel.to_owned()).or_insert(0) += 1;
    }

    pub(crate) fn remove(&mut self, rel: &str) {
        if let Some(count) = self.open.get_mut(rel) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.open.remove(rel);
            }
        }
    }

    pub(crate) fn is_open(&self, rel: &str) -> bool {
        self.open.get(rel).is_some_and(|count| *count > 0)
    }

    #[cfg(test)]
    pub(crate) fn count(&self, rel: &str) -> u32 {
        self.open.get(rel).copied().unwrap_or(0)
    }

    pub(crate) fn forget(&mut self, rel: &str) {
        self.open.remove(rel);
    }

    pub(crate) fn forget_tree(&mut self, keep: &dyn Fn(&str) -> bool) {
        self.open.retain(|rel, _| keep(rel));
    }
}

impl Store {
    /// Records that an open handle appeared for `rel`.
    pub fn add_open_handle(&self, rel: &str) {
        lock_mutex(&self.mu).handles.add(rel);
    }

    /// Records that an open handle for `rel` closed.
    ///
    /// Extra removals are ignored; a path is never left with a negative
    /// count.
    pub fn remove_open_handle(&self, rel: &str) {
        lock_mutex(&self.mu).handles.remove(rel);
    }

    /// Reports whether `rel` is held open by the VFS right now.
    pub fn is_open(&self, rel: &str) -> bool {
        lock_mutex(&self.mu).handles.is_open(rel)
    }

    /// Current open-handle count for `rel` (tests/diagnostics).
    #[cfg(test)]
    pub fn open_handle_count(&self, rel: &str) -> u32 {
        lock_mutex(&self.mu).handles.count(rel)
    }
}
