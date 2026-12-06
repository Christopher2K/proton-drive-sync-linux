//! Inode assignment over the engine's published snapshots.
//!
//! Paths are the engine's vocabulary; FUSE is inode-keyed. [`Tree`] maps
//! between them and keeps inodes stable across snapshot publications for
//! unchanged paths. New nodes receive the next free inode; nodes that vanish
//! from the snapshot release their inode so the map never grows without bound.
//!
//! Refreshing is generation-gated: a publication that did not move the
//! generation skips the rebuild. This mirrors `engine-go/internal/vfs/tree.go`
//! and the historical Rust `vfs-linux/src/tree.rs`.
//!
//! Two synthetic entries always exist:
//!
//! - inode 1 is the mount root (`""`), and
//! - inode 2 is the `.pds` state proxy, so the control socket stays reachable
//!   through the mount.

use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::ffi::OsStr;
use std::sync::{Mutex, MutexGuard};

use fuser::INodeNo;

use crate::store::RootSnapshot;

/// Virtual entry for the real `<root>/.pds` state directory.
pub const STATE_PROXY: &str = ".pds";
/// The mount root's inode. A filesystem that fails the root lookup is
/// unmountable (AGENT.md gotcha), so this must always resolve.
pub const ROOT_INO: INodeNo = INodeNo::ROOT;
/// Inode of the synthetic `.pds` directory.
pub const STATE_PROXY_INO: INodeNo = INodeNo(2);
/// Write-overlay inodes start here. Snapshot inodes grow from 3; a session
/// would need millions of nodes to collide.
pub const OVERLAY_INO_BASE: u64 = 1 << 40;
/// The path-hash overlay inode span.
pub const OVERLAY_INO_SPAN: u64 = 1 << 32;

/// Locks a mutex, recovering the guard if a previous holder panicked.
///
/// The tree is plain coordination state; a panicking callback must not wedge
/// the FUSE threads that share it.
pub(crate) fn lock_mutex<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One servable node: snapshot data plus its assigned inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TNode {
    pub ino: INodeNo,
    pub is_dir: bool,
    pub size: u64,
    pub mtime: i64,
    pub mode: u32,
    pub content_ready: bool,
}

#[derive(Debug)]
struct Inner {
    generation: u64,
    by_path: HashMap<String, TNode>,
    /// parent rel → children rels, sorted; the root's parent key is `""`.
    children: HashMap<String, Vec<String>>,
    path_to_ino: HashMap<String, INodeNo>,
    ino_to_path: HashMap<INodeNo, String>,
    next_ino: u64,
}

/// Maps between the path-keyed snapshot and inode-keyed FUSE requests.
#[derive(Debug)]
pub struct Tree {
    inner: Mutex<Inner>,
}

impl Default for Tree {
    fn default() -> Self {
        Self::new()
    }
}

impl Tree {
    /// Returns an empty tree with the root and `.pds` proxy pre-registered.
    pub fn new() -> Self {
        let mut children = HashMap::new();
        // The `.pds` proxy is visible even before the first publication (an
        // empty account publishes an empty tree at generation 1).
        children.insert(String::new(), vec![STATE_PROXY.to_owned()]);
        let mut inner = Inner {
            generation: 0,
            by_path: HashMap::new(),
            children,
            path_to_ino: HashMap::new(),
            ino_to_path: HashMap::new(),
            next_ino: 3, // 1 = root, 2 = .pds proxy
        };
        inner.path_to_ino.insert(String::new(), ROOT_INO);
        inner.ino_to_path.insert(ROOT_INO, String::new());
        inner
            .path_to_ino
            .insert(STATE_PROXY.to_owned(), STATE_PROXY_INO);
        inner
            .ino_to_path
            .insert(STATE_PROXY_INO, STATE_PROXY.to_owned());
        Self {
            inner: Mutex::new(inner),
        }
    }

    /// Current snapshot generation the tree has indexed.
    pub fn generation(&self) -> u64 {
        lock_mutex(&self.inner).generation
    }

    /// Re-indexes when the snapshot generation moved.
    ///
    /// Surviving paths keep their inode; ``.pds` is appended to the root
    /// listing and sorted first. A child is indexed even when its parent node
    /// is missing or not a directory yet — snapshot publications can be torn.
    pub fn refresh(&self, snapshot: &RootSnapshot) {
        let mut inner = lock_mutex(&self.inner);
        if snapshot.generation == inner.generation {
            return;
        }

        let mut by_path = HashMap::with_capacity(snapshot.by_path.len());
        for (rel, vnode) in &snapshot.by_path {
            let ino = match inner.path_to_ino.get(rel) {
                Some(ino) => *ino,
                None => {
                    let ino = INodeNo(inner.next_ino);
                    inner.next_ino += 1;
                    inner.path_to_ino.insert(rel.clone(), ino);
                    inner.ino_to_path.insert(ino, rel.clone());
                    ino
                }
            };
            by_path.insert(
                rel.clone(),
                TNode {
                    ino,
                    is_dir: vnode.is_dir,
                    size: vnode.size,
                    mtime: vnode.mtime,
                    mode: vnode.mode,
                    content_ready: vnode.content_ready,
                },
            );
        }

        // Release inodes of vanished nodes. The root and proxy are permanent.
        inner.path_to_ino.retain(|rel, _| {
            rel.is_empty() || rel == STATE_PROXY || snapshot.by_path.contains_key(rel)
        });
        let live: HashSet<INodeNo> = inner.path_to_ino.values().copied().collect();
        inner.ino_to_path.retain(|ino, _| live.contains(ino));

        let mut children = snapshot.children.clone();
        let root = children.entry(String::new()).or_default();
        if !root.iter().any(|rel| rel == STATE_PROXY) {
            root.push(STATE_PROXY.to_owned());
        }
        root.sort();

        inner.by_path = by_path;
        inner.children = children;
        inner.generation = snapshot.generation;
    }

    fn rel_of_inner(inner: &Inner, ino: INodeNo) -> Option<String> {
        match ino {
            ROOT_INO => Some(String::new()),
            _ => inner.ino_to_path.get(&ino).cloned(),
        }
    }

    /// Resolves an inode to its path; `""` is the root.
    pub fn rel_of(&self, ino: INodeNo) -> Option<String> {
        let inner = lock_mutex(&self.inner);
        Self::rel_of_inner(&inner, ino)
    }

    /// Inode of `rel`, defaulting to the root for unknown paths.
    ///
    /// Legacy accessor: other callers rely on the fallback. Callers that must
    /// distinguish an unknown path from the root (for example `rmdir`'s
    /// emptiness check) use [`Tree::ino_of_opt`].
    pub fn ino_of(&self, rel: &str) -> INodeNo {
        self.ino_of_opt(rel).unwrap_or(ROOT_INO)
    }

    /// Like [`Tree::ino_of`] but distinguishes unknown paths from the root.
    pub fn ino_of_opt(&self, rel: &str) -> Option<INodeNo> {
        let inner = lock_mutex(&self.inner);
        if rel.is_empty() {
            return Some(ROOT_INO);
        }
        inner.path_to_ino.get(rel).copied()
    }

    /// Resolves `name` under `parent` to a child path.
    ///
    /// Rejects names containing `/`, empty names, `.` and `..`.
    #[cfg(test)]
    pub fn child_rel(&self, parent: INodeNo, name: &OsStr) -> Option<String> {
        let parent_rel = self.rel_of(parent)?;
        let name = name.to_str()?;
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return None;
        }
        Some(join_rel(&parent_rel, name))
    }

    /// Node data for a path, including the synthetic `.pds` directory and the
    /// root itself (`""` → synthetic root directory entry).
    pub fn node(&self, rel: &str) -> Option<TNode> {
        let inner = lock_mutex(&self.inner);
        if rel.is_empty() {
            return Some(TNode {
                ino: ROOT_INO,
                is_dir: true,
                size: 0,
                mtime: 0,
                mode: 0o755,
                content_ready: true,
            });
        }
        if rel == STATE_PROXY {
            return Some(TNode {
                ino: STATE_PROXY_INO,
                is_dir: true,
                size: 0,
                mtime: 0,
                mode: 0o755,
                content_ready: true,
            });
        }
        inner.by_path.get(rel).copied()
    }

    /// Child paths of a directory inode.
    ///
    /// Returns `Some(empty)` for the synthetic `.pds` directory (it exposes no
    /// entries through the mount) and `None` when the inode is unknown or not
    /// a directory.
    pub fn children(&self, ino: INodeNo) -> Option<Vec<String>> {
        let inner = lock_mutex(&self.inner);
        let rel = Self::rel_of_inner(&inner, ino)?;
        if rel == STATE_PROXY {
            return Some(Vec::new());
        }
        if !rel.is_empty() {
            let node = inner.by_path.get(&rel)?;
            if !node.is_dir {
                return None;
            }
        }
        Some(inner.children.get(&rel).cloned().unwrap_or_default())
    }

    /// Inode of the parent of `ino` (the root's parent is the root).
    #[cfg(test)]
    pub fn parent_ino(&self, ino: INodeNo) -> INodeNo {
        let Some(rel) = self.rel_of(ino) else {
            return ROOT_INO;
        };
        match rel.rfind('/') {
            Some(index) => self.ino_of(&rel[..index]),
            None => ROOT_INO,
        }
    }
}

/// `parent` (`""` for the root) + `name` → root-relative path.
pub fn join_rel(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}/{name}")
    }
}

/// Deterministic overlay inode for a path.
///
/// Overlay inodes are path-hash based (FNV-1a), so they stay stable across
/// sessions and never collide with the snapshot inode range that grows from 3.
/// This matches the Go `StableInoFor`.
pub fn stable_ino_for(rel: &str) -> INodeNo {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in rel.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100_0000_01b3);
    }
    let mut ino = OVERLAY_INO_BASE + (hash % OVERLAY_INO_SPAN);
    // Never collide with the reserved low part of the overlay range.
    if ino < OVERLAY_INO_BASE + 16 {
        ino += 16;
    }
    INodeNo(ino)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{Store, VNode};

    fn vnode(rel: &str, is_dir: bool) -> VNode {
        let (parent, name) = match rel.rfind('/') {
            Some(index) => (&rel[..index], &rel[index + 1..]),
            None => ("", rel),
        };
        VNode {
            rel: rel.to_owned(),
            parent: parent.to_owned(),
            name: name.to_owned(),
            is_dir,
            size: 1,
            mtime: 0,
            mode: 0o644,
            content_ready: false,
        }
    }

    fn snap(generation: u64, nodes: &[&str]) -> RootSnapshot {
        let store = Store::new();
        let mut published = Vec::new();
        for (index, rel) in nodes.iter().enumerate() {
            let mut node = vnode(rel, index % 2 == 1);
            node.size = index as u64;
            published.push(node);
        }
        store.publish_snapshot(published);
        let mut snapshot = store.snapshot();
        // Keep the generation supplied by the test (the store starts at 1).
        snapshot.generation = generation;
        snapshot
    }

    #[test]
    fn inos_are_stable_across_refresh() {
        let tree = Tree::new();
        tree.refresh(&snap(1, &["a.txt", "dir"]));
        let ino_a = tree.node("a.txt").unwrap().ino;

        tree.refresh(&snap(2, &["a.txt", "dir", "dir/b.txt"]));
        assert_eq!(
            tree.node("a.txt").unwrap().ino,
            ino_a,
            "stable across generations"
        );
        assert!(tree.node("dir/b.txt").is_some());

        tree.refresh(&snap(3, &["dir", "dir/b.txt"]));
        assert!(tree.node("a.txt").is_none(), "vanished nodes are dropped");
        let b = tree.node("dir/b.txt").unwrap();
        assert_eq!(tree.rel_of(b.ino).as_deref(), Some("dir/b.txt"));
    }

    #[test]
    fn proxy_sorts_first_and_child_rel_rejects_traversal() {
        let tree = Tree::new();
        tree.refresh(&snap(1, &["b.txt", "a.txt", "dir"]));
        let kids = tree.children(ROOT_INO).unwrap();
        assert_eq!(kids[0], STATE_PROXY, ".pds sorts first");
        assert!(kids.contains(&"a.txt".to_owned()));
        assert_eq!(
            tree.child_rel(ROOT_INO, OsStr::new("a.txt")).as_deref(),
            Some("a.txt")
        );
        assert!(tree.child_rel(ROOT_INO, OsStr::new("../etc")).is_none());
        assert!(tree.child_rel(ROOT_INO, OsStr::new("")).is_none());
        assert_eq!(
            tree.child_rel(tree.ino_of("dir"), OsStr::new("child"))
                .as_deref(),
            Some("dir/child")
        );
    }

    #[test]
    fn proxy_is_a_directory_with_an_empty_listing() {
        let tree = Tree::new();
        tree.refresh(&snap(1, &[]));
        assert!(tree.node(STATE_PROXY).unwrap().is_dir);
        assert_eq!(tree.children(STATE_PROXY_INO), Some(Vec::new()));
    }

    #[test]
    fn proxy_is_listed_before_the_first_publication() {
        let tree = Tree::new();
        assert_eq!(tree.children(ROOT_INO), Some(vec![STATE_PROXY.to_owned()]));
    }

    #[test]
    fn parent_ino_walks_up() {
        let tree = Tree::new();
        tree.refresh(&snap(1, &["dir", "dir/b.txt"]));
        let b = tree.node("dir/b.txt").unwrap();
        let dir = tree.node("dir").unwrap();
        assert_eq!(tree.parent_ino(b.ino), dir.ino);
        assert_eq!(tree.parent_ino(dir.ino), ROOT_INO);
        assert_eq!(tree.parent_ino(ROOT_INO), ROOT_INO);
    }

    #[test]
    fn ino_of_opt_distinguishes_unknown_from_root() {
        // Regression: a fallback that answered ROOT for unknown paths made
        // rmdir's emptiness check consult the root's children for an
        // overlay-only folder → spurious ENOTEMPTY.
        let tree = Tree::new();
        tree.refresh(&snap(1, &["dir"]));
        assert_eq!(tree.ino_of_opt(""), Some(ROOT_INO));
        assert!(tree.ino_of_opt("dir").is_some());
        assert_eq!(tree.ino_of_opt("overlay-only"), None);
        // Legacy accessor keeps its ROOT fallback.
        assert_eq!(tree.ino_of("overlay-only"), ROOT_INO);
    }

    #[test]
    fn stable_ino_is_deterministic_and_above_the_reserved_range() {
        let a = stable_ino_for("some/file.txt");
        assert_eq!(a, stable_ino_for("some/file.txt"));
        assert_ne!(a, stable_ino_for("other/file.txt"));
        assert!(a.0 >= OVERLAY_INO_BASE + 16);
    }
}
