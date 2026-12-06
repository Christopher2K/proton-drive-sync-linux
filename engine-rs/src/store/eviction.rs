//! LRU access bookkeeping and eviction protection queries.
//!
//! The engine's eviction pass asks for hydrated paths oldest-first, then
//! skips pinned, dirty, open, write-pending, and just-hydrated entries. Pin
//! and dirty state live in SQLite, so this module exposes only what the store
//! itself knows: access order, open handles, and queued/in-flight writes.
//! [`Store::is_evict_protected`] combines the latter two; callers must still
//! skip pinned, non-synced, and the freshly hydrated path.
//!
//! Access is ordered by a monotonic counter, not wall time: no clock skew and
//! a strict total order even for same-second reads.

use std::collections::HashMap;

use super::{Store, lock_mutex};

/// One hydrated path and its LRU age (lower is older).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HydratedAge {
    pub rel: String,
    pub age: u64,
}

/// Per-path LRU counters.
pub(crate) struct LruState {
    last_access: HashMap<String, u64>,
    access_counter: u64,
}

impl LruState {
    pub(crate) fn new() -> Self {
        Self {
            last_access: HashMap::new(),
            access_counter: 0,
        }
    }

    /// Records a use of `rel` and returns its new age.
    pub(crate) fn record_access(&mut self, rel: &str) -> u64 {
        self.access_counter += 1;
        self.last_access.insert(rel.to_owned(), self.access_counter);
        self.access_counter
    }

    pub(crate) fn age(&self, rel: &str) -> u64 {
        self.last_access.get(rel).copied().unwrap_or(0)
    }

    pub(crate) fn forget(&mut self, rel: &str) {
        self.last_access.remove(rel);
    }

    pub(crate) fn forget_tree(&mut self, keep: &dyn Fn(&str) -> bool) {
        self.last_access.retain(|rel, _| keep(rel));
    }
}

impl Store {
    /// Records a read (or hydration-triggering open) of `rel` for LRU order.
    pub fn record_access(&self, rel: &str) {
        lock_mutex(&self.mu).lru.record_access(rel);
    }

    /// Returns hydrated paths oldest access first.
    ///
    /// Ties (never-accessed entries at age 0) fall back to path so the order
    /// is deterministic despite the map's arbitrary iteration order.
    pub fn hydrated_by_age(&self) -> Vec<HydratedAge> {
        let inner = lock_mutex(&self.mu);
        let mut entries: Vec<HydratedAge> = inner
            .hydration
            .hydrated_rels()
            .map(|rel| HydratedAge {
                rel: rel.clone(),
                age: inner.lru.age(rel),
            })
            .collect();
        entries.sort_by(|left, right| {
            left.age
                .cmp(&right.age)
                .then_with(|| left.rel.cmp(&right.rel))
        });
        entries
    }

    /// Reports whether the store itself protects `rel` from eviction: it is
    /// open or has queued/in-flight local writes.
    ///
    /// Pinned/dirty protection and the just-hydrated path are the caller's
    /// responsibility (they live in SQLite / call context).
    #[cfg(test)]
    pub fn is_evict_protected(&self, rel: &str) -> bool {
        self.is_open(rel) || self.is_write_pending(rel)
    }
}
