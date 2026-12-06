//! Published VFS snapshots and backing-content registration.
//!
//! A [`RootSnapshot`] is an immutable view of the tree the FUSE filesystem
//! serves. [`Store::publish_snapshot`] replaces it atomically and advances a
//! monotonic generation, so readers can detect a republish without copying
//! the whole tree.

use std::collections::HashMap;

use super::{Inner, Store, lock_mutex};

/// What the VFS needs to know about one node.
///
/// Path-keyed; mirrors the relevant `nodes` row columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VNode {
    /// Root-relative, `/`-separated path.
    pub rel: String,
    /// Parent `rel`; the root's children carry `""`.
    pub parent: String,
    /// Final path component.
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub mtime: i64,
    /// POSIX permission bits for attrs (files default 0644, dirs 0755; a
    /// locally persisted executable bit survives eviction).
    pub mode: u32,
    /// Marks a backing file with the full content, ready to serve.
    pub content_ready: bool,
}

/// An immutable view of the tree the VFS serves.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RootSnapshot {
    /// Monotonic publication generation; 0 before the first publish.
    pub generation: u64,
    pub by_path: HashMap<String, VNode>,
    /// Parent `rel` → child rels, sorted by path (and therefore by name
    /// for siblings) for stable `readdir`.
    pub children: HashMap<String, Vec<String>>,
}

impl RootSnapshot {
    /// Returns an empty snapshot at generation 0.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Store {
    /// Atomically replaces the tree snapshot and advances the generation.
    ///
    /// `nodes` is keyed by each node's `rel`; a duplicate `rel` keeps the
    /// last value, mirroring the Go map contract. Children lists are sorted
    /// for stable `readdir`.
    pub fn publish_snapshot<I>(&self, nodes: I)
    where
        I: IntoIterator<Item = VNode>,
    {
        let mut by_path = HashMap::new();
        for node in nodes {
            by_path.insert(node.rel.clone(), node);
        }
        let mut children: HashMap<String, Vec<String>> = HashMap::new();
        for node in by_path.values() {
            children
                .entry(node.parent.clone())
                .or_default()
                .push(node.rel.clone());
        }
        for list in children.values_mut() {
            list.sort();
        }

        let mut inner = lock_mutex(&self.mu);
        inner.next_generation += 1;
        let generation = inner.next_generation;
        inner.snapshot = RootSnapshot {
            generation,
            by_path,
            children,
        };
        // Deletes the new snapshot has absorbed are settled; forget them.
        let Inner {
            snapshot, deleted, ..
        } = &mut *inner;
        deleted.retain(|rel| snapshot.by_path.contains_key(rel));
    }

    /// Returns the current snapshot (deep copy; readers own their view).
    pub fn snapshot(&self) -> RootSnapshot {
        lock_mutex(&self.mu).snapshot.clone()
    }

    /// Registers a hydrated backing file (engine, after a download lands).
    pub fn set_backing(&self, rel: &str, backing: &str) {
        lock_mutex(&self.mu).hydration.set_backing(rel, backing);
    }

    /// Removes the backing entry (row deleted, or eviction).
    #[allow(dead_code)]
    pub fn clear_backing(&self, rel: &str) {
        self.forget(rel);
    }

    /// Returns the backing file of a hydrated file, if ready.
    pub fn backing_path(&self, rel: &str) -> Option<String> {
        lock_mutex(&self.mu).hydration.backing_path(rel)
    }

    /// Number of files whose content is registered as ready in the backing
    /// cache (diagnostics/tests).
    #[cfg(test)]
    pub fn hydrated_count(&self) -> usize {
        lock_mutex(&self.mu).hydration.hydrated_count()
    }
}
