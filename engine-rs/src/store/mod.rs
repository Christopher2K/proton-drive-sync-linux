//! Engine ↔ VFS shared store.
//!
//! Placeholder mode never writes synced files into the visible root: the
//! FUSE filesystem serves structure from snapshots the engine publishes
//! here, and file content from backing files the engine downloads on
//! demand. The flow for an open is:
//!
//! 1. The VFS calls [`Store::begin_hydrate`] from its own OS thread and the
//!    actor is woken through [`Store::notifier`].
//! 2. The engine downloads into the backing directory and installs the
//!    result through [`Store::install_hydration`] (generation-fenced) or
//!    adopts content a local writer already produced.
//! 3. The VFS re-reads the published snapshot and its reads succeed.
//!
//! This module is a port of `engine-go/internal/store`; the Go behavior and
//! tests are authoritative. It owns only in-memory coordination state:
//!
//! - published snapshots and backing-path readiness,
//! - ordered, deduplicated work queues with delete → rename → write
//!   priority resolved atomically,
//! - rename/overwrite merging and rename conflict budgets,
//! - hydration request/generation fencing, prompt sticky failure, and
//!   local-mutation supersession,
//! - open-handle and write-pending bookkeeping,
//! - LRU access ordering for eviction.
//!
//! Deliberate boundaries:
//!
//! - No engine, SQLite, or FUSE types. The store never queries rows and
//!   never touches the filesystem; callers supply existence/install
//!   decisions through closures.
//! - All mutating operations are synchronous and short. FUSE callbacks may
//!   call them from dedicated threads; nothing here spawns tasks or owns a
//!   process.
//! - Wake-ups use a coalescing [`tokio::sync::Notify`] (the Rust equivalent
//!   of the Go store's channel). The actor should hold the [`Arc`] returned
//!   by [`Store::notifier`] and select on `notified()`. Delayed write
//!   retries publish their earliest deadline through
//!   [`Store::next_write_deadline`] so the actor can combine the wake with a
//!   timer; the store never spawns a timer thread of its own.

pub mod eviction;
pub mod handles;
pub mod hydration;
pub mod queue;
pub mod snapshot;

pub use hydration::InstallOutcome;
pub use queue::WorkKind;
#[cfg(test)]
pub use queue::{MetadataChange, PendingCounts, RENAME_MAX_CONFLICT_RETRIES, RenameRequest};
pub use snapshot::RootSnapshot;
pub use snapshot::VNode;

use std::collections::{HashSet, VecDeque};
#[cfg(test)]
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Notify;

use crate::store::eviction::LruState;
use crate::store::handles::HandleState;
use crate::store::hydration::HydrationState;
use crate::store::queue::WorkQueues;

/// Locks a mutex, recovering the guard if a previous holder panicked.
///
/// Store state is plain coordination data; a panicking caller must not
/// wedge the FUSE threads that share it.
fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Coordination state behind the store's single mutex.
struct Inner {
    snapshot: RootSnapshot,
    next_generation: u64,
    /// Paths deleted through the mount that the served snapshot may still
    /// list until the engine drains their tombstones and republishes.
    /// Outlives the delete queue so the VFS's rmdir emptiness check can
    /// ignore them.
    deleted: HashSet<String>,
    /// Engine-deleted paths whose VFS overlay/write handles still need disposal.
    view_discards: VecDeque<String>,
    hydration: HydrationState,
    queues: WorkQueues,
    handles: HandleState,
    lru: LruState,
}

impl Inner {
    fn new() -> Self {
        Self {
            snapshot: RootSnapshot::new(),
            next_generation: 0,
            deleted: HashSet::new(),
            view_discards: VecDeque::new(),
            hydration: HydrationState::new(),
            queues: WorkQueues::new(),
            handles: HandleState::new(),
            lru: LruState::new(),
        }
    }
}

/// The engine ↔ VFS shared state.
///
/// Cheap to share behind an [`Arc`]; every method is thread-safe.
pub struct Store {
    mu: Mutex<Inner>,
    /// Serializes VFS backing-content mutations (and their generation
    /// bookkeeping) against the short install phase of hydration. Network
    /// transfers never hold this lock.
    backing_mu: Mutex<()>,
    wake: Arc<Notify>,
}

impl Store {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self {
            mu: Mutex::new(Inner::new()),
            backing_mu: Mutex::new(()),
            wake: Arc::new(Notify::new()),
        }
    }

    /// Returns a handle to the coalescing wake signal for the actor's select
    /// loop.
    ///
    /// `notify_one` semantics match the Go store's buffered channel: one
    /// pending wake is stored, further wakes coalesce, and one
    /// `notified().await` consumes it.
    pub fn notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.wake)
    }

    /// Wakes the engine after store work changed.
    fn wake(&self) {
        self.wake.notify_one();
    }

    /// Current snapshot generation (cheap; no map clone).
    pub fn generation(&self) -> u64 {
        lock_mutex(&self.mu).snapshot.generation
    }

    /// Asks the VFS to discard overlay state and open-write uploads for `rel`.
    ///
    /// Engine-originated deletes cannot call back into FUSE synchronously. The
    /// filesystem drains this queue before serving or finishing writes.
    pub fn discard_from_view(&self, rel: &str) {
        let mut inner = lock_mutex(&self.mu);
        if !inner.view_discards.iter().any(|queued| queued == rel) {
            inner.view_discards.push_back(rel.to_owned());
        }
    }

    /// Takes all pending VFS overlay/write-handle discards.
    pub fn take_view_discards(&self) -> Vec<String> {
        lock_mutex(&self.mu).view_discards.drain(..).collect()
    }

    /// Drops a path from every queue (row deleted, or hydration failed).
    ///
    /// Parity note: the Go store leaves `deleted` marks and hydration
    /// mutation generations alone here; those settle through snapshot
    /// publication and hydration completion respectively.
    pub fn forget(&self, rel: &str) {
        let mut inner = lock_mutex(&self.mu);
        inner.hydration.forget(rel);
        inner.queues.forget(rel);
        inner.handles.forget(rel);
        inner.lru.forget(rel);
    }

    /// Drops `rel` and every path below it. Used when a folder is removed
    /// recursively through the mount.
    pub fn forget_tree(&self, rel: &str) {
        let prefix = format!("{rel}/");
        let keep = |path: &str| path != rel && !path.starts_with(&prefix);
        let mut inner = lock_mutex(&self.mu);
        inner.hydration.forget_tree(&keep);
        inner.queues.forget_tree(&keep);
        inner.handles.forget_tree(&keep);
        inner.lru.forget_tree(&keep);
    }

    /// Re-indexes backing/hydration bookkeeping for `rel` and its subtree
    /// without touching queued work or open handles.
    ///
    /// A rename moves rows and backing content but a write queued against the
    /// new path must survive the re-index; [`Self::forget_tree`] would drop it.
    pub fn forget_backing_tree(&self, rel: &str) {
        let prefix = format!("{rel}/");
        let keep = |path: &str| path != rel && !path.starts_with(&prefix);
        let mut inner = lock_mutex(&self.mu);
        inner.hydration.forget_tree(&keep);
        inner.lru.forget_tree(&keep);
    }
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

/// Backing file path for a hydrated placeholder: `<backing_dir>/<rel>`.
///
/// The backing tree mirrors the visible tree, keeping eviction, conversion,
/// and debugging simple. `rel` is root-relative and `/`-separated.
#[cfg(test)]
pub fn backing_file_path(backing_dir: &Path, rel: &str) -> PathBuf {
    backing_dir.join(rel)
}

#[cfg(test)]
mod tests;
