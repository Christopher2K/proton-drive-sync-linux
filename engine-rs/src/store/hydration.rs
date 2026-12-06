//! On-demand hydration requests, generation fencing, and install/adopt
//! decisions.
//!
//! Content races are resolved by generation: a download captures the local
//! mutation generation when its request is queued/started and may install
//! only while no VFS write has superseded it. Installation is additionally
//! serialized with backing-content mutations by [`Store::begin_local_mutation`]
//! so a verified temp is renamed into place either wholly before or wholly
//! after a local writer, never in the middle.
//!
//! Local content always wins: when a generation mismatch is detected the
//! caller keeps the local bytes and discards only its download temp.
//!
//! Port of the hydration seam in `engine-go/internal/store/store.go`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::MutexGuard;

use super::{Store, lock_mutex};

/// One queued hydration request and the mutation generation it must still
/// preserve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HydrateRequest {
    pub rel: String,
    /// Local mutation generation captured at pop time.
    pub generation: u64,
}

/// Result of [`Store::install_hydration`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallOutcome {
    /// The verified download was installed and registered as backing
    /// content.
    Installed,
    /// A newer local mutation superseded the download; keep the local bytes
    /// and discard the download temp.
    Superseded,
}

/// Guard returned by [`Store::begin_local_mutation`].
///
/// Holds the backing-content lock until dropped. The guard deliberately
/// borrows the store immutably, so other store queries remain callable while
/// a VFS writer mutates backing content. It is `!Send` (it wraps a
/// `MutexGuard`); filesystem work must stay on the calling thread.
pub struct LocalMutation<'a> {
    _backing: MutexGuard<'a, ()>,
}

/// Hydration bookkeeping.
pub(crate) struct HydrationState {
    /// Open requests awaiting hydration, oldest first.
    pending: VecDeque<String>,
    /// Membership mirror of `pending` for O(1) dedup.
    pending_set: HashSet<String>,
    /// Requests the engine is currently downloading.
    hydrating: HashSet<String>,
    /// Latest terminal failure per path, so waiting opens fail promptly
    /// instead of polling until their safety deadline.
    hydrate_failed: HashSet<String>,
    /// Local backing-content mutation counter per path.
    mutations: HashMap<String, u64>,
    /// `rel` → backing file path for hydrated files.
    hydrated: HashMap<String, String>,
}

impl HydrationState {
    pub(crate) fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            pending_set: HashSet::new(),
            hydrating: HashSet::new(),
            hydrate_failed: HashSet::new(),
            mutations: HashMap::new(),
            hydrated: HashMap::new(),
        }
    }

    pub(crate) fn generation(&self, rel: &str) -> u64 {
        self.mutations.get(rel).copied().unwrap_or(0)
    }

    pub(crate) fn set_backing(&mut self, rel: &str, backing: &str) {
        self.hydrated.insert(rel.to_owned(), backing.to_owned());
    }

    pub(crate) fn backing_path(&self, rel: &str) -> Option<String> {
        self.hydrated.get(rel).cloned()
    }

    #[cfg(test)]
    pub(crate) fn hydrated_count(&self) -> usize {
        self.hydrated.len()
    }

    pub(crate) fn hydrated_rels(&self) -> impl Iterator<Item = &String> {
        self.hydrated.keys()
    }

    pub(crate) fn pop_pending(&mut self) -> Option<String> {
        let rel = self.pending.pop_front()?;
        self.pending_set.remove(&rel);
        Some(rel)
    }

    pub(crate) fn forget(&mut self, rel: &str) {
        self.hydrated.remove(rel);
        self.hydrating.remove(rel);
        self.hydrate_failed.remove(rel);
        self.pending.retain(|pending| pending != rel);
        self.pending_set.remove(rel);
    }

    pub(crate) fn forget_tree(&mut self, keep: &dyn Fn(&str) -> bool) {
        self.hydrated.retain(|rel, _| keep(rel));
        self.hydrating.retain(|rel| keep(rel));
        self.hydrate_failed.retain(|rel| keep(rel));
        self.pending.retain(|rel| keep(rel));
        self.pending_set.retain(|rel| keep(rel));
    }
}

impl Store {
    /// Queues an open of a not-yet-hydrated file.
    ///
    /// Returns `true` when this caller is the first requester, in which case
    /// the engine has been woken (one wake for many waiters).
    pub fn begin_hydrate(&self, rel: &str) -> bool {
        let first = {
            let mut inner = lock_mutex(&self.mu);
            let hydration = &mut inner.hydration;
            let first = !hydration.hydrated.contains_key(rel)
                && !hydration.hydrating.contains(rel)
                && !hydration.pending_set.contains(rel);
            if first {
                hydration.pending.push_back(rel.to_owned());
                hydration.pending_set.insert(rel.to_owned());
                hydration.hydrate_failed.remove(rel);
            }
            first
        };
        if first {
            self.wake();
        }
        first
    }

    /// Pops the next queued hydration request with the mutation generation
    /// it must preserve.
    ///
    /// The generation is captured while the request is popped, so a
    /// concurrent VFS mutation cannot become an unnoticed baseline for the
    /// download.
    pub fn next_hydrate_request(&self) -> Option<HydrateRequest> {
        let mut inner = lock_mutex(&self.mu);
        loop {
            let rel = inner.hydration.pop_pending()?;
            if inner.hydration.hydrated.contains_key(&rel) {
                continue; // content landed meanwhile
            }
            inner.hydration.hydrating.insert(rel.clone());
            inner.hydration.hydrate_failed.remove(&rel);
            let generation = inner.hydration.generation(&rel);
            return Some(HydrateRequest { rel, generation });
        }
    }

    /// Finishes a hydration attempt.
    ///
    /// Failure is sticky until a new request starts, so current VFS waiters
    /// fail promptly while a later open can retry. Success records the
    /// hydration as the most recent LRU use.
    pub fn finish_hydrate(&self, rel: &str, ok: bool) {
        let mut inner = lock_mutex(&self.mu);
        if ok {
            inner.hydration.hydrate_failed.remove(rel);
            inner.lru.record_access(rel);
        } else {
            inner.hydration.hydrated.remove(rel);
            inner.hydration.hydrate_failed.insert(rel.to_owned());
        }
        inner.hydration.hydrating.remove(rel);
        inner.hydration.mutations.remove(rel);
    }

    /// Reports whether the most recently finished attempt failed and is
    /// still the terminal state for this path.
    pub fn hydration_failed(&self, rel: &str) -> bool {
        let inner = lock_mutex(&self.mu);
        let hydration = &inner.hydration;
        hydration.hydrate_failed.contains(rel)
            && !hydration.hydrating.contains(rel)
            && !hydration.pending_set.contains(rel)
    }

    /// Marks an engine-originated hydration (pin/retry) active and captures
    /// the same generation used by queued VFS requests.
    #[allow(dead_code)]
    pub fn begin_direct_hydration(&self, rel: &str) -> u64 {
        let mut inner = lock_mutex(&self.mu);
        inner.hydration.hydrating.insert(rel.to_owned());
        inner.hydration.hydrate_failed.remove(rel);
        inner.hydration.generation(rel)
    }

    /// Returns the local mutation generation a download must still match
    /// before its bytes may replace the destination.
    pub fn hydration_generation(&self, rel: &str) -> u64 {
        lock_mutex(&self.mu).hydration.generation(rel)
    }

    /// Marks backing content as locally changed and excludes hydration
    /// installation until the returned guard is dropped.
    ///
    /// Exact-path activity bumps the path's generation; a mutation of a
    /// folder bumps every active or queued hydration beneath it. Paths
    /// without active/queued hydration need no generation bookkeeping: their
    /// existing backing is preserved before any future download. That also
    /// keeps one-off atomic-save temp names from growing the map forever.
    pub fn begin_local_mutation<'a>(&'a self, rels: &[&str]) -> LocalMutation<'a> {
        let backing = lock_mutex(&self.backing_mu);
        {
            let mut inner = lock_mutex(&self.mu);
            let hydration = &mut inner.hydration;
            for rel in rels {
                let prefix = format!("{rel}/");
                if hydration.hydrating.contains(*rel) || hydration.pending_set.contains(*rel) {
                    *hydration.mutations.entry((*rel).to_owned()).or_insert(0) += 1;
                }
                for path in &hydration.hydrating {
                    if path.starts_with(&prefix) {
                        *hydration.mutations.entry(path.clone()).or_insert(0) += 1;
                    }
                }
                for path in &hydration.pending_set {
                    if path.starts_with(&prefix) {
                        *hydration.mutations.entry(path.clone()).or_insert(0) += 1;
                    }
                }
            }
        }
        LocalMutation { _backing: backing }
    }

    /// Registers content already installed by a completed local mutation.
    ///
    /// `exists` is evaluated while the backing lock is held, so the decision
    /// cannot race an in-flight rename that moved the content away.
    pub fn adopt_existing_backing<F>(&self, rel: &str, backing: &str, exists: F) -> bool
    where
        F: FnOnce() -> bool,
    {
        let _backing = lock_mutex(&self.backing_mu);
        if !exists() {
            return false;
        }
        self.set_backing(rel, backing);
        true
    }

    /// Atomically installs a verified temporary download only if no local
    /// mutation has superseded it.
    ///
    /// `Ok(Superseded)` means local content won the race: the caller must
    /// retain it and discard only its temp file. `Err` is the install
    /// closure's failure; nothing was registered as backing content.
    ///
    /// Registration is deliberately left to the caller after it has published
    /// the new snapshot. Readers wait on [`Store::backing_path`]; registering
    /// here would wake them while the snapshot still described the path as a
    /// placeholder (`content_ready = false`), so an open could immediately
    /// observe stale metadata or start a redundant hydration against content
    /// that is already installed.
    pub fn install_hydration<E, F>(
        &self,
        rel: &str,
        generation: u64,
        install: F,
    ) -> Result<InstallOutcome, E>
    where
        F: FnOnce() -> Result<(), E>,
    {
        let _backing = lock_mutex(&self.backing_mu);
        let current = self.hydration_generation(rel);
        if current != generation {
            return Ok(InstallOutcome::Superseded);
        }
        install()?;
        Ok(InstallOutcome::Installed)
    }

    /// Number of files currently being downloaded (status display).
    pub fn hydrating_count(&self) -> usize {
        lock_mutex(&self.mu).hydration.hydrating.len()
    }

    /// Number of hydration requests queued and not yet popped.
    #[cfg(test)]
    pub fn pending_hydrations(&self) -> usize {
        lock_mutex(&self.mu).hydration.pending_set.len()
    }
}
