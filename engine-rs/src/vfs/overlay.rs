//! Write overlay and pending-size bookkeeping.
//!
//! Files and folders created through the mount, and renames that have not yet
//! been published by the engine, are served from an in-memory overlay ahead of
//! the snapshot. The overlay is keyed both ways:
//!
//! - `by_rel` holds entries that should appear in lookups/readdir.
//! - `by_ino` keeps an inode → path alias even after the snapshot starts
//!   covering a path ([`Overlay::retire`]). The kernel may still hold a dentry
//!   with the overlay inode for its attribute TTL window, and operations on
//!   that inode must keep resolving (AGENT.md M3.2 gotcha).
//!
//! [`VfsState::pending_sizes`] tracks the local size of a revision file whose
//! upload has not republished the snapshot yet. Without it, `getattr` reports
//! the old remote size immediately after close/truncate and the kernel clips
//! reads at the stale EOF even though the backing file already grew.

use std::collections::HashMap;

use fuser::INodeNo;

/// One overlay entry: a file or directory that exists through the mount but
/// is not (yet) in an engine snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteEntry {
    pub ino: INodeNo,
    pub size: u64,
    pub mtime: i64,
    pub mode: u32,
    pub is_dir: bool,
}

/// Rel→entry and ino→rel views of the write overlay.
#[derive(Debug, Default)]
pub struct Overlay {
    by_rel: HashMap<String, WriteEntry>,
    by_ino: HashMap<INodeNo, String>,
}

impl Overlay {
    /// Inserts or replaces `rel`'s overlay entry.
    pub fn insert(&mut self, rel: &str, entry: WriteEntry) {
        self.by_ino.insert(entry.ino, rel.to_owned());
        self.by_rel.insert(rel.to_owned(), entry);
    }

    /// Drops an entry and every inode alias for the path (unlinked, or the
    /// source of a rename that re-inserts under a new path).
    pub fn remove(&mut self, rel: &str) {
        self.by_rel.remove(rel);
        self.by_ino.retain(|_, path| path != rel);
    }

    /// The snapshot now covers `rel`: drop it from listings but keep the
    /// inode → path alias so kernel dentries resolve.
    pub fn retire(&mut self, rel: &str) {
        self.by_rel.remove(rel);
    }

    pub fn entry(&self, rel: &str) -> Option<WriteEntry> {
        self.by_rel.get(rel).copied()
    }

    pub fn rel_of(&self, ino: INodeNo) -> Option<String> {
        self.by_ino.get(&ino).cloned()
    }

    /// Re-keys the source entry and, for directories, its subtree to the new
    /// prefix while preserving inodes (so kernel dentries stay valid).
    ///
    /// Returns `true` when the source path itself had an overlay entry.
    pub fn rekey(&mut self, old_rel: &str, new_rel: &str, is_dir: bool, mtime: i64) -> bool {
        let prefix = format!("{old_rel}/");
        let moves: Vec<(String, WriteEntry)> = self
            .by_rel
            .iter()
            .filter(|(path, _)| path.as_str() == old_rel || (is_dir && path.starts_with(&prefix)))
            .map(|(path, entry)| (path.clone(), *entry))
            .collect();

        let mut moved_source = false;
        for (path, mut entry) in moves {
            let new_path = if path == old_rel {
                moved_source = true;
                new_rel.to_owned()
            } else {
                format!("{new_rel}/{}", &path[old_rel.len() + 1..])
            };
            self.remove(&path);
            entry.mtime = mtime;
            self.by_ino.insert(entry.ino, new_path.clone());
            self.by_rel.insert(new_path, entry);
        }
        moved_source
    }

    /// Points `ino` at `rel` without adding a listing entry.
    ///
    /// Used to redirect a snapshot inode whose path was renamed: the kernel
    /// may hold it even when the overlay entry uses a different (path-hash)
    /// inode.
    pub fn alias(&mut self, ino: INodeNo, rel: &str) {
        self.by_ino.insert(ino, rel.to_owned());
    }

    /// Re-keys every inode alias pointing at `old_rel`/its subtree, including
    /// aliases kept after the snapshot retired their listing entry.
    ///
    /// [`Self::rekey`] only walks live entries (`by_rel`). A file created
    /// through the mount keeps its original overlay inode in a kernel dentry
    /// even after the snapshot published it (the entry is retired, not
    /// removed); a later rename must redirect that alias too or opening the
    /// old dentry resolves back to the pre-rename path and fails ENOENT.
    pub fn rekey_aliases(&mut self, old_rel: &str, new_rel: &str, is_dir: bool) {
        let prefix = format!("{old_rel}/");
        for path in self.by_ino.values_mut() {
            if path == old_rel {
                *path = new_rel.to_owned();
            } else if is_dir && let Some(rest) = path.strip_prefix(&prefix) {
                *path = format!("{new_rel}/{rest}");
            }
        }
    }

    /// Iterates overlay entries directly under `dir_rel` (one path component).
    ///
    /// The root's direct children are found with `dir_rel == ""`.
    pub fn children_of(&self, dir_rel: &str) -> Vec<(String, WriteEntry)> {
        let prefix = if dir_rel.is_empty() {
            String::new()
        } else {
            format!("{dir_rel}/")
        };
        self.by_rel
            .iter()
            .filter_map(|(rel, entry)| {
                let name = rel.strip_prefix(&prefix)?;
                if name.is_empty() || name.contains('/') {
                    return None;
                }
                Some((name.to_owned(), *entry))
            })
            .collect()
    }

    /// Entries that still have a live listing entry (retired aliases excluded).
    pub fn listed_entries(&self) -> impl Iterator<Item = (&String, &WriteEntry)> {
        self.by_rel.iter()
    }
}

/// Coordination state guarded by the filesystem's state mutex.
#[derive(Debug, Default)]
pub struct VfsState {
    pub overlay: Overlay,
    /// Paths whose local size is newer than the published snapshot.
    pub pending_sizes: HashMap<String, u64>,
    /// Rename destination → source path for moves whose source was a pure
    /// placeholder (no backing bytes at rename time).
    ///
    /// A read of the destination must not hydrate the *pre-rename* snapshot
    /// row that still occupies that path; the engine delivers the source
    /// content there when it applies the rename. The marker clears once the
    /// source path leaves the published snapshot.
    pub pending_renames: HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(ino: u64, is_dir: bool) -> WriteEntry {
        WriteEntry {
            ino: INodeNo(ino),
            size: 7,
            mtime: 1,
            mode: 0o644,
            is_dir,
        }
    }

    #[test]
    fn insert_remove_and_retire() {
        let mut overlay = Overlay::default();
        overlay.insert("a.txt", entry(10, false));
        assert_eq!(overlay.rel_of(INodeNo(10)).as_deref(), Some("a.txt"));

        // Retire drops the listing but keeps the inode alias.
        overlay.retire("a.txt");
        assert!(overlay.entry("a.txt").is_none());
        assert_eq!(overlay.rel_of(INodeNo(10)).as_deref(), Some("a.txt"));

        // Remove drops both.
        overlay.remove("a.txt");
        assert_eq!(overlay.rel_of(INodeNo(10)), None);
    }

    #[test]
    fn rekey_moves_a_file_and_preserves_inodes() {
        let mut overlay = Overlay::default();
        overlay.insert("a.txt", entry(10, false));
        assert!(overlay.rekey("a.txt", "b.txt", false, 99));
        assert!(overlay.entry("a.txt").is_none());
        let moved = overlay.entry("b.txt").unwrap();
        assert_eq!(moved.ino, INodeNo(10));
        assert_eq!(moved.mtime, 99);
        assert_eq!(overlay.rel_of(INodeNo(10)).as_deref(), Some("b.txt"));
    }

    #[test]
    fn rekey_aliases_redirects_retired_entries_after_a_rename() {
        let mut overlay = Overlay::default();
        overlay.insert("a.txt", entry(10, false));
        // Snapshot publication retired the listing entry but the kernel still
        // holds inode 10 from create/open.
        overlay.retire("a.txt");
        overlay.rekey_aliases("a.txt", "b.txt", false);
        assert_eq!(overlay.rel_of(INodeNo(10)).as_deref(), Some("b.txt"));
        assert!(overlay.entry("a.txt").is_none());
    }

    #[test]
    fn rekey_moves_a_directory_subtree() {
        let mut overlay = Overlay::default();
        overlay.insert("dir", entry(10, true));
        overlay.insert("dir/a.txt", entry(11, false));
        overlay.insert("other.txt", entry(12, false));
        assert!(overlay.rekey("dir", "moved", true, 5));
        assert!(overlay.entry("dir/a.txt").is_none());
        assert!(overlay.entry("moved").is_some());
        assert_eq!(
            overlay.entry("moved/a.txt").unwrap().ino,
            INodeNo(11),
            "children keep their inodes"
        );
        assert!(overlay.entry("other.txt").is_some());
    }

    #[test]
    fn children_of_only_returns_direct_entries() {
        let mut overlay = Overlay::default();
        overlay.insert("a.txt", entry(10, false));
        overlay.insert("dir", entry(11, true));
        overlay.insert("dir/b.txt", entry(12, false));
        let root = overlay.children_of("");
        let names: Vec<&str> = root.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names.len(), 2);
        assert!(names.contains(&"a.txt") && names.contains(&"dir"));
        let inside: Vec<String> = overlay
            .children_of("dir")
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(inside, ["b.txt"]);
    }
}
