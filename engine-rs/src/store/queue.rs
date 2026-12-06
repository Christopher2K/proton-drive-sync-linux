//! Ordered work queues and rename/overwrite merging.
//!
//! Three queues feed the engine's main loop: deletes, renames, and writes
//! (plus folder creates and metadata-only changes that are drained
//! separately). [`Store::next_work_request`] pops across all three under one
//! lock with strict delete → rename → write priority. The atomic pop matters:
//! an overwrite-rename queues delete + rename + write together, and separate
//! per-queue pops would let the write drain first and trash the destination
//! node it just uploaded.
//!
//! Rename chains merge: `a→b` followed by `b→c` becomes `a→c`, and renaming
//! back onto the source cancels the pair. A queued or in-flight upload follows
//! the rename so the engine never looks for a backing file at the old path.
//!
//! Port of the queue seam in `engine-go/internal/store/store.go`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use super::{Inner, Store, lock_mutex};

/// How many consecutive name-conflict failures a rename pair survives before
/// it is dropped.
///
/// Each failure is a round trip to the API; more than a handful of collisions
/// on one move means the remote name is not freeing up. Dropping the pair lets
/// the loop reach the tombstone drain that can unblock it.
pub const RENAME_MAX_CONFLICT_RETRIES: u32 = 5;

/// Kind of one unit of local work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkKind {
    Delete,
    Rename,
    Write,
}

/// One unit of local work popped atomically with delete → rename → write
/// priority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkRequest {
    pub kind: WorkKind,
    /// Primary path: delete/write path, or the rename source.
    pub rel: String,
    /// Rename destination; empty for other kinds.
    pub new_rel: String,
}

/// One queued rename (source, destination).
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenameRequest {
    pub old_rel: String,
    pub new_rel: String,
}

/// One coalesced metadata-only change from the VFS (`setattr` mtime/mode).
///
/// Metadata changes are deliberately separate from writes: unchanged content
/// must not create a revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataChange {
    pub rel: String,
    pub mtime: Option<i64>,
    pub mode: Option<u32>,
}

/// Queue depths for tests and diagnostics.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingCounts {
    pub deletes: usize,
    pub renames: usize,
    pub writes: usize,
}

/// One queued rename pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RenamePair {
    old_rel: String,
    new_rel: String,
}

impl RenamePair {
    fn new(old_rel: &str, new_rel: &str) -> Self {
        Self {
            old_rel: old_rel.to_owned(),
            new_rel: new_rel.to_owned(),
        }
    }
}

/// FIFO queue of unique strings.
#[derive(Default)]
struct OrderedSet {
    queue: VecDeque<String>,
    set: HashSet<String>,
}

impl OrderedSet {
    fn new() -> Self {
        Self::default()
    }

    fn contains(&self, rel: &str) -> bool {
        self.set.contains(rel)
    }

    fn push_back(&mut self, rel: &str) {
        if self.set.insert(rel.to_owned()) {
            self.queue.push_back(rel.to_owned());
        }
    }

    fn push_front(&mut self, rel: &str) {
        if self.set.insert(rel.to_owned()) {
            self.queue.push_front(rel.to_owned());
        }
    }

    fn pop_front(&mut self) -> Option<String> {
        let rel = self.queue.pop_front()?;
        self.set.remove(&rel);
        Some(rel)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.queue.len()
    }

    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    fn retain(&mut self, keep: impl Fn(&str) -> bool) {
        self.queue.retain(|rel| keep(rel));
        self.set = self.queue.iter().cloned().collect();
    }
}

/// All in-memory queues owned by the store.
pub(crate) struct WorkQueues {
    /// Write-created or write-modified files awaiting upload, oldest first.
    pending_writes: OrderedSet,
    /// Files whose upload is currently in flight.
    uploading: HashSet<String>,
    /// Failed writes that must not be served until their retry deadline.
    write_retry_at: HashMap<String, Instant>,
    /// Metadata-only changes, coalesced per path (latest value wins) while
    /// retaining first-queue position.
    pending_metadata: Vec<MetadataChange>,
    /// Folders created through the mount, awaiting a remote mirror.
    pending_mkdirs: OrderedSet,
    /// Paths deleted through the mount, awaiting a remote trash.
    pending_deletes: OrderedSet,
    /// Delete entries that belong to an inbound overwrite-rename. They exist
    /// only to order the destination cleanup ahead of the rename/write; the
    /// destination node is replaced, so draining one must not create a user
    /// tombstone. An explicit later `record_delete` removes the mark and turns
    /// the same queued delete back into a real one (rename, then unlink).
    overwrite_deletes: HashSet<String>,
    /// Renames made through the mount, oldest first.
    pending_renames: VecDeque<RenamePair>,
    /// Consecutive name-conflict failures per rename pair.
    rename_conflicts: HashMap<RenamePair, u32>,
}

impl WorkQueues {
    pub(crate) fn new() -> Self {
        Self {
            pending_writes: OrderedSet::new(),
            uploading: HashSet::new(),
            write_retry_at: HashMap::new(),
            pending_metadata: Vec::new(),
            pending_mkdirs: OrderedSet::new(),
            pending_deletes: OrderedSet::new(),
            overwrite_deletes: HashSet::new(),
            pending_renames: VecDeque::new(),
            rename_conflicts: HashMap::new(),
        }
    }

    /// Pops the next eligible write and marks it uploading.
    ///
    /// Entries whose upload is still in flight and entries whose retry
    /// deadline has not matured are held, preserving their relative order.
    fn next_write(&mut self, now: Instant) -> Option<String> {
        let mut skipped: Vec<String> = Vec::new();
        while let Some(rel) = self.pending_writes.pop_front() {
            if self.uploading.contains(&rel) {
                skipped.push(rel);
                continue;
            }
            let retry_at = self.write_retry_at.get(&rel).copied();
            if let Some(retry_at) = retry_at {
                if now < retry_at {
                    skipped.push(rel);
                    continue;
                }
                self.write_retry_at.remove(&rel);
            }
            self.uploading.insert(rel.clone());
            // Restore skipped entries to the FRONT, newest-skipped first,
            // so their original relative order survives.
            for skipped_rel in skipped.iter().rev() {
                self.pending_writes.push_front(skipped_rel);
            }
            return Some(rel);
        }
        for skipped_rel in skipped.iter().rev() {
            self.pending_writes.push_front(skipped_rel);
        }
        None
    }

    fn finish_write(&mut self, rel: &str, ok: bool) {
        self.uploading.remove(rel);
        self.write_retry_at.remove(rel);
        if !ok {
            self.pending_writes.push_back(rel);
        }
    }

    fn finish_write_delayed(&mut self, rel: &str, retry_at: Instant) {
        self.uploading.remove(rel);
        self.pending_writes.push_back(rel);
        self.write_retry_at.insert(rel.to_owned(), retry_at);
    }

    #[cfg(test)]
    fn next_write_deadline(&self) -> Option<Instant> {
        self.write_retry_at.values().copied().min()
    }

    fn record_metadata(&mut self, rel: &str, mtime: Option<i64>, mode: Option<u32>) {
        if let Some(entry) = self
            .pending_metadata
            .iter_mut()
            .find(|entry| entry.rel == rel)
        {
            if mtime.is_some() {
                entry.mtime = mtime;
            }
            if mode.is_some() {
                entry.mode = mode;
            }
            return;
        }
        self.pending_metadata.push(MetadataChange {
            rel: rel.to_owned(),
            mtime,
            mode,
        });
    }

    fn next_metadata(&mut self) -> Option<MetadataChange> {
        if self.pending_metadata.is_empty() {
            None
        } else {
            Some(self.pending_metadata.remove(0))
        }
    }

    fn contains_rename(&self, old_rel: &str, new_rel: &str) -> bool {
        self.pending_renames
            .iter()
            .any(|pair| pair.old_rel == old_rel && pair.new_rel == new_rel)
    }

    pub(crate) fn forget(&mut self, rel: &str) {
        self.pending_writes.retain(|queued| queued != rel);
        self.uploading.remove(rel);
        self.write_retry_at.remove(rel);
        self.pending_mkdirs.retain(|queued| queued != rel);
        self.pending_deletes.retain(|queued| queued != rel);
        self.overwrite_deletes.remove(rel);
        self.pending_renames
            .retain(|pair| pair.old_rel != rel && pair.new_rel != rel);
        self.rename_conflicts
            .retain(|pair, _| pair.old_rel != rel && pair.new_rel != rel);
        // Parity: pending metadata changes are not cleared by Forget in the
        // Go store; the engine no-ops on a missing row when it drains one.
    }

    pub(crate) fn forget_tree(&mut self, keep: &dyn Fn(&str) -> bool) {
        self.pending_writes.retain(keep);
        self.uploading.retain(|rel| keep(rel));
        self.write_retry_at.retain(|rel, _| keep(rel));
        self.pending_mkdirs.retain(keep);
        self.pending_deletes.retain(keep);
        self.overwrite_deletes.retain(|rel| keep(rel));
        self.pending_renames
            .retain(|pair| keep(&pair.old_rel) && keep(&pair.new_rel));
        // Parity: rename conflict counters and pending metadata are left
        // alone by the Go store's ForgetTree.
    }
}

impl Store {
    /// Records a finished write to a backing file and wakes the engine to
    /// upload it.
    ///
    /// Re-queues while an upload is in flight: the newer content must be
    /// uploaded again after the current attempt (latest content wins — the
    /// engine re-hashes at upload time).
    pub fn record_write(&self, rel: &str) {
        let (first, cleared_retry) = {
            let mut inner = lock_mutex(&self.mu);
            // Re-created after a delete: drop the stale snapshot mark.
            inner.deleted.remove(rel);
            // A fresh local write supersedes any scheduled retry. Report
            // that so the actor is woken even when the path is already
            // queued: removing the earliest retry deadline changes
            // `next_write_deadline`, and without a wake a parked actor could
            // sleep past newly eligible content.
            let cleared_retry = inner.queues.write_retry_at.remove(rel).is_some();
            let first = !inner.queues.pending_writes.contains(rel);
            if first {
                inner.queues.pending_writes.push_back(rel);
            }
            (first, cleared_retry)
        };
        if first || cleared_retry {
            self.wake();
        }
    }

    /// Records a metadata-only change (`setattr` mtime/mode).
    ///
    /// Coalesced per path (latest value wins) and deliberately separate from
    /// [`Store::record_write`]. `None` fields are left untouched.
    pub fn record_metadata(&self, rel: &str, mtime: Option<i64>, mode: Option<u32>) {
        lock_mutex(&self.mu)
            .queues
            .record_metadata(rel, mtime, mode);
        self.wake();
    }

    /// Returns the next metadata-only change to apply.
    pub fn next_metadata_request(&self) -> Option<MetadataChange> {
        lock_mutex(&self.mu).queues.next_metadata()
    }

    /// Returns the next write-created/-modified file to upload, if any.
    ///
    /// Entries whose previous upload is still in flight or whose retry
    /// deadline has not matured stay queued.
    #[cfg(test)]
    pub fn next_write_request(&self) -> Option<String> {
        lock_mutex(&self.mu).queues.next_write(Instant::now())
    }

    /// Marks one upload attempt from the write queue finished.
    ///
    /// On failure the file re-queues for the next main-loop pass.
    pub fn finish_write(&self, rel: &str, ok: bool) {
        lock_mutex(&self.mu).queues.finish_write(rel, ok);
    }

    /// Requeues a transiently missing backing file without making it
    /// eligible until `delay` has elapsed.
    ///
    /// The store does not spawn a timer: [`Store::next_write_deadline`]
    /// publishes the earliest deadline so the actor can select on its own
    /// sleep, while [`Store::next_write_request`] remains the authority on
    /// eligibility.
    pub fn finish_write_delayed(&self, rel: &str, delay: Duration) {
        lock_mutex(&self.mu)
            .queues
            .finish_write_delayed(rel, Instant::now() + delay);
    }

    /// Earliest delayed-write retry deadline, if any.
    #[cfg(test)]
    pub fn next_write_deadline(&self) -> Option<Instant> {
        lock_mutex(&self.mu).queues.next_write_deadline()
    }

    /// Reports true while the engine is uploading `rel`.
    #[cfg(test)]
    pub fn is_uploading(&self, rel: &str) -> bool {
        lock_mutex(&self.mu).queues.uploading.contains(rel)
    }

    /// Reports queued or in-flight local content for `rel`.
    ///
    /// Eviction uses it to avoid deleting a newly installed atomic-save
    /// revision before upload.
    pub fn is_write_pending(&self, rel: &str) -> bool {
        let inner = lock_mutex(&self.mu);
        inner.queues.uploading.contains(rel) || inner.queues.pending_writes.contains(rel)
    }

    /// Number of queued plus in-flight write uploads (status display).
    #[cfg(test)]
    pub fn pending_writes(&self) -> usize {
        let inner = lock_mutex(&self.mu);
        inner.queues.pending_writes.len() + inner.queues.uploading.len()
    }

    /// Queues a folder created through the mount (VFS `mkdir`).
    pub fn record_mkdir(&self, rel: &str) {
        let first = {
            let mut inner = lock_mutex(&self.mu);
            let first = !inner.queues.pending_mkdirs.contains(rel);
            if first {
                inner.queues.pending_mkdirs.push_back(rel);
            }
            // Re-created after a delete: the stale tombstone snapshot mark no
            // longer describes this path.
            inner.deleted.remove(rel);
            first
        };
        if first {
            self.wake();
        }
    }

    /// Returns the next folder to create remotely; parents sort before
    /// children because the VFS queues them parent-first.
    pub fn next_mkdir_request(&self) -> Option<String> {
        lock_mutex(&self.mu).queues.pending_mkdirs.pop_front()
    }

    /// Puts a folder back after a failed remote create.
    pub fn requeue_mkdir(&self, rel: &str) {
        lock_mutex(&self.mu).queues.pending_mkdirs.push_back(rel);
    }

    /// Queues a path removed through the mount (VFS `unlink`/`rmdir`).
    ///
    /// Deletion order is the VFS's problem (children are unlinked first); the
    /// engine mirrors each as a durable tombstone + trash.
    pub fn record_delete(&self, rel: &str) {
        let first = {
            let mut inner = lock_mutex(&self.mu);
            // An explicit delete after an overwrite is a real removal, not the
            // overwrite's ordering cleanup.
            inner.queues.overwrite_deletes.remove(rel);
            let first = !inner.queues.pending_deletes.contains(rel);
            if first {
                inner.queues.pending_deletes.push_back(rel);
            }
            inner.deleted.insert(rel.to_owned());
            first
        };
        if first {
            self.wake();
        }
    }

    /// Returns the next path to delete remotely, oldest first.
    #[cfg(test)]
    pub fn next_delete_request(&self) -> Option<String> {
        lock_mutex(&self.mu).queues.pending_deletes.pop_front()
    }

    /// Queues an overwrite-rename atomically: `dest_rel` is replaced by a
    /// rename of `old_rel` onto `new_rel`.
    ///
    /// Equivalent to delete + rename under a single lock with a single
    /// wake-up, so the engine can never drain the delete before the rename is
    /// queued and tear down the content the rename is delivering. The
    /// destination's upload follows the pair because the overwrite delivers
    /// new content there.
    pub fn record_overwrite(&self, dest_rel: &str, old_rel: &str, new_rel: &str) {
        {
            let mut inner = lock_mutex(&self.mu);
            let Inner {
                deleted, queues, ..
            } = &mut *inner;
            if !queues.pending_deletes.contains(dest_rel) {
                queues.pending_deletes.push_back(dest_rel);
            }
            // Tag this delete as part of the overwrite ordering. The
            // destination node is replaced by the rename, so the delete lane
            // must not tombstone it (or feed the mass-deletion guard) before
            // the replacement revision uploads.
            queues.overwrite_deletes.insert(dest_rel.to_owned());
            deleted.insert(dest_rel.to_owned());

            // Re-key queued renames whose destination is this source: the
            // file they describe is the one now moving again.
            for pair in queues.pending_renames.iter_mut() {
                if pair.new_rel == old_rel {
                    pair.new_rel = new_rel.to_owned();
                }
            }
            // A pair renamed back onto itself cancels.
            queues
                .pending_renames
                .retain(|pair| pair.old_rel != pair.new_rel);
            // Drop the source's queued upload (its row follows the rename;
            // the content now lives at the destination) and queue the
            // destination unconditionally. Queue even while a destination
            // upload is in flight: the write pop holds in-flight entries
            // until they finish, then this entry delivers fresh content.
            queues
                .pending_writes
                .retain(|queued| queued != old_rel && queued != new_rel);
            queues.pending_writes.push_back(new_rel);
            if let Some(retry_at) = queues.write_retry_at.remove(old_rel) {
                queues.write_retry_at.insert(new_rel.to_owned(), retry_at);
            }
            if !queues.contains_rename(old_rel, new_rel) {
                queues
                    .pending_renames
                    .push_back(RenamePair::new(old_rel, new_rel));
            }
        }
        self.wake();
    }

    /// Returns the queue depths: deletes, renames, writes.
    #[cfg(test)]
    pub fn pending_counts(&self) -> PendingCounts {
        let inner = lock_mutex(&self.mu);
        PendingCounts {
            deletes: inner.queues.pending_deletes.len(),
            renames: inner.queues.pending_renames.len(),
            writes: inner.queues.pending_writes.len(),
        }
    }

    /// Pops one unit of work with delete → rename → write priority under a
    /// single lock.
    pub fn next_work_request(&self) -> Option<WorkRequest> {
        let mut inner = lock_mutex(&self.mu);
        if let Some(rel) = inner.queues.pending_deletes.pop_front() {
            return Some(WorkRequest {
                kind: WorkKind::Delete,
                rel,
                new_rel: String::new(),
            });
        }
        if let Some(pair) = inner.queues.pending_renames.pop_front() {
            return Some(WorkRequest {
                kind: WorkKind::Rename,
                rel: pair.old_rel,
                new_rel: pair.new_rel,
            });
        }
        if let Some(rel) = inner.queues.next_write(Instant::now()) {
            return Some(WorkRequest {
                kind: WorkKind::Write,
                rel,
                new_rel: String::new(),
            });
        }
        None
    }

    /// Reports whether `rel` has a delete queued or still marked as deleted
    /// from the mount.
    ///
    /// The VFS uses this to answer `rmdir`'s emptiness check for children
    /// that are gone on disk but still served until the engine drains their
    /// tombstones.
    pub fn has_pending_delete(&self, rel: &str) -> bool {
        let inner = lock_mutex(&self.mu);
        inner.queues.pending_deletes.contains(rel) || inner.deleted.contains(rel)
    }

    /// Consumes the overwrite-ordering mark for a just-popped delete.
    ///
    /// Returns `true` when the delete only exists because an inbound
    /// overwrite-rename is replacing the destination node. `record_delete`
    /// removes the mark, so an explicit later unlink of the same path is a
    /// normal tombstone even when the ordered delete entry was reused.
    pub fn take_overwrite_delete(&self, rel: &str) -> bool {
        lock_mutex(&self.mu).queues.overwrite_deletes.remove(rel)
    }

    /// Queues a rename made through the mount (VFS `rename`).
    ///
    /// Chained renames merge and a rename back onto itself cancels. Queued or
    /// in-flight uploads of the source follow the rename so the engine does
    /// not look for a vanished backing file; a queued upload of the
    /// destination is superseded by the rename.
    pub fn record_rename(&self, old_rel: &str, new_rel: &str) {
        let notify = {
            let mut inner = lock_mutex(&self.mu);
            let queues = &mut inner.queues;
            // Re-key queued renames whose destination is this source.
            let mut rekeyed = false;
            for pair in queues.pending_renames.iter_mut() {
                if pair.new_rel == old_rel {
                    pair.new_rel = new_rel.to_owned();
                    rekeyed = true;
                }
            }
            // A pair renamed back onto itself cancels.
            queues
                .pending_renames
                .retain(|pair| pair.old_rel != pair.new_rel);

            if queues.pending_writes.contains(old_rel) {
                queues
                    .pending_writes
                    .retain(|queued| queued != old_rel && queued != new_rel);
                queues.pending_writes.push_back(new_rel);
            } else {
                queues.pending_writes.retain(|queued| queued != new_rel);
            }
            // An in-flight upload of the source refers to the old path and
            // would fail with "backing file vanished"; re-queue it under the
            // new path so the content still uploads after the rename.
            if queues.uploading.remove(old_rel) {
                queues.pending_writes.push_back(new_rel);
            }
            if let Some(retry_at) = queues.write_retry_at.remove(old_rel) {
                queues.write_retry_at.insert(new_rel.to_owned(), retry_at);
            }

            let mut notify = if rekeyed {
                // The new rename is expressed by the merged pair (or
                // cancelled); a standalone entry would move a source path
                // that no longer exists.
                !queues.pending_renames.is_empty()
            } else if queues.contains_rename(old_rel, new_rel) {
                false
            } else {
                queues
                    .pending_renames
                    .push_back(RenamePair::new(old_rel, new_rel));
                true
            };
            // A re-keyed write queue entry may need the engine awake even
            // when the rename itself deduped away.
            notify = notify
                || (!queues.pending_writes.is_empty() && !queues.uploading.contains(new_rel));
            notify
        };
        if notify {
            self.wake();
        }
    }

    /// Returns the next queued rename; `None` if only cancelled pairs
    /// remain.
    #[cfg(test)]
    pub fn next_rename_request(&self) -> Option<RenameRequest> {
        let mut inner = lock_mutex(&self.mu);
        loop {
            let pair = inner.queues.pending_renames.pop_front()?;
            if pair.old_rel == pair.new_rel {
                continue; // renamed back to itself; no-op
            }
            return Some(RenameRequest {
                old_rel: pair.old_rel,
                new_rel: pair.new_rel,
            });
        }
    }

    /// Finishes a drained rename.
    ///
    /// `ok == false` re-queues it unless `permanent` (a name conflict) has
    /// exhausted the pair's budget. Returns `false` when the pair was
    /// dropped, so the main loop can reach the tombstone drain that frees the
    /// remote name. Dropping or succeeding clears the conflict count, giving
    /// a later re-issued rename a fresh budget.
    pub fn finish_rename(&self, old_rel: &str, new_rel: &str, ok: bool, permanent: bool) -> bool {
        let mut inner = lock_mutex(&self.mu);
        let key = RenamePair::new(old_rel, new_rel);
        if ok {
            inner.queues.rename_conflicts.remove(&key);
            return true;
        }
        if permanent {
            let conflicts = inner
                .queues
                .rename_conflicts
                .entry(key.clone())
                .or_insert(0);
            *conflicts += 1;
            if *conflicts >= RENAME_MAX_CONFLICT_RETRIES {
                inner.queues.rename_conflicts.remove(&key);
                return false;
            }
        }
        if !inner.queues.contains_rename(old_rel, new_rel) {
            inner.queues.pending_renames.push_back(key);
        }
        true
    }

    /// Reports whether a queued rename targets `rel`.
    ///
    /// An overwrite-rename's destination must not be torn down by the delete
    /// queue entry for the same path while the rename delivers its content.
    pub fn rename_inbound(&self, rel: &str) -> bool {
        lock_mutex(&self.mu)
            .queues
            .pending_renames
            .iter()
            .any(|pair| pair.new_rel == rel)
    }
}
