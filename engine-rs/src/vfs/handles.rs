//! Open-handle bookkeeping for the FUSE view.
//!
//! Two kinds of handles exist:
//!
//! - [`WriteHandle`] for `create`, writable opens, and revision writes. It owns
//!   a backing file and the path the writes belong to.
//! - [`ReadHandle`] for read opens. Holding the open file (not just its path)
//!   keeps the descriptor's bytes alive across `rename(2)` and `unlink(2)`,
//!   exactly like a POSIX fd on a local filesystem.
//!
//! Handles pin their inode at open. A re-derived inode would follow a recycled
//! path after rename-over/unlink while POSIX keeps the fd's inode. Renames
//! re-key handle paths; unlinking or replacing a path marks matching write
//! handles `discarded` so their bytes are never uploaded to the path's new
//! occupant.

use std::collections::HashMap;
use std::fs::File;

use fuser::{FileHandle, INodeNo};

use super::tree::lock_mutex;

/// Per-open state of a write handle.
#[derive(Debug)]
pub struct WriteHandle {
    pub rel: String,
    pub file: File,
    /// Inode pinned at open (stable across rename/unlink for `getattr`).
    pub ino: INodeNo,
    /// POSIX mode captured at open; used when the path no longer resolves.
    pub mode: u32,
    pub dirty: bool,
    /// True for files created through the mount (no snapshot row yet).
    pub overlay: bool,
    /// The path was unlinked or replaced while this handle was open. The
    /// descriptor still points at the unlinked inode, so writes must be
    /// discarded rather than uploaded to a recycled path.
    pub discarded: bool,
}

/// Per-open state of a read handle.
#[derive(Debug)]
pub struct ReadHandle {
    pub rel: String,
    pub file: File,
    /// Inode pinned at open.
    pub ino: INodeNo,
    /// Whether this handle registered with the store's open-handle guard
    /// (snapshot-backed files only; overlay files are not evictable).
    pub tracked: bool,
}

/// Open handles keyed by FUSE file handle.
#[derive(Debug, Default)]
pub struct HandleTable {
    writes: HashMap<u64, WriteHandle>,
    reads: HashMap<u64, ReadHandle>,
    next_fh: u64,
}

impl HandleTable {
    pub fn new() -> Self {
        Self {
            writes: HashMap::new(),
            reads: HashMap::new(),
            next_fh: 1,
        }
    }

    fn allocate(&mut self) -> FileHandle {
        let fh = self.next_fh;
        self.next_fh = self.next_fh.wrapping_add(1).max(1);
        FileHandle(fh)
    }

    /// Inserts a write handle and returns its file handle.
    pub fn insert_write(&mut self, handle: WriteHandle) -> FileHandle {
        let fh = self.allocate();
        self.writes.insert(fh.0, handle);
        fh
    }

    /// Inserts a read handle and returns its file handle.
    pub fn insert_read(&mut self, handle: ReadHandle) -> FileHandle {
        let fh = self.allocate();
        self.reads.insert(fh.0, handle);
        fh
    }

    pub fn write(&self, fh: FileHandle) -> Option<&WriteHandle> {
        self.writes.get(&fh.0)
    }

    pub fn write_mut(&mut self, fh: FileHandle) -> Option<&mut WriteHandle> {
        self.writes.get_mut(&fh.0)
    }

    pub fn read(&self, fh: FileHandle) -> Option<&ReadHandle> {
        self.reads.get(&fh.0)
    }

    pub fn remove_write(&mut self, fh: FileHandle) -> Option<WriteHandle> {
        self.writes.remove(&fh.0)
    }

    pub fn remove_read(&mut self, fh: FileHandle) -> Option<ReadHandle> {
        self.reads.remove(&fh.0)
    }

    /// Path of a write handle, if it is still open.
    pub fn write_rel(&self, fh: FileHandle) -> Option<String> {
        self.writes.get(&fh.0).map(|handle| handle.rel.clone())
    }

    /// Every open write handle currently owning `rel`.
    ///
    /// A path-level `truncate(2)` must act on these descriptors (POSIX: the
    /// truncate changes the inode, not just the name) and defer its upload to
    /// `release`/`fsync`; queueing a separate revision here would upload an
    /// intermediate generation while the fd is still being written.
    pub fn write_handles_for(&self, rel: &str) -> Vec<FileHandle> {
        self.writes
            .iter()
            .filter(|(_, handle)| handle.rel == rel)
            .map(|(fh, _)| FileHandle(*fh))
            .collect()
    }

    /// Live size of a file with open write handles (max across handles).
    ///
    /// `O_APPEND` and `getattr` use this: the snapshot size is stale until the
    /// upload republishes it, which would make append compute its next offset
    /// from an old length and let readers stop at the old EOF.
    pub fn open_write_size(&self, rel: &str) -> Option<u64> {
        self.writes
            .values()
            .filter(|handle| handle.rel == rel)
            .filter_map(|handle| handle.file.metadata().ok().map(|meta| meta.len()))
            .max()
    }

    /// Re-keys open handles after a rename/move. An fd stays valid across
    /// `rename(2)` and its writes belong to the new path on release.
    ///
    /// Returns every moved `(old_rel, new_rel, tracked)` triple. `tracked`
    /// marks handles registered with the store's open-handle eviction guard;
    /// the caller moves their guard entries too, so a renamed open file stays
    /// protected at its new path and the old path stops leaking a count.
    pub fn rekey(
        &mut self,
        old_rel: &str,
        new_rel: &str,
        is_dir: bool,
    ) -> Vec<(String, String, bool)> {
        let rekey = |rel: &str| -> Option<String> {
            if rel == old_rel {
                return Some(new_rel.to_owned());
            }
            if is_dir {
                let prefix = format!("{old_rel}/");
                if let Some(rest) = rel.strip_prefix(&prefix) {
                    return Some(format!("{new_rel}/{rest}"));
                }
            }
            None
        };
        let mut moved = Vec::new();
        for handle in self.writes.values_mut() {
            if let Some(rel) = rekey(&handle.rel) {
                moved.push((handle.rel.clone(), rel.clone(), !handle.overlay));
                handle.rel = rel;
            }
        }
        for handle in self.reads.values_mut() {
            if let Some(rel) = rekey(&handle.rel) {
                moved.push((handle.rel.clone(), rel.clone(), handle.tracked));
                handle.rel = rel;
            }
        }
        moved
    }

    /// Marks write handles for `rel` discarded after an unlink or a replaced
    /// rename destination.
    pub fn discard_writes(&mut self, rel: &str) {
        for handle in self.writes.values_mut() {
            if handle.rel == rel {
                handle.discarded = true;
            }
        }
    }

    /// A file descriptor's length (the authoritative size while open).
    pub fn file_size(file: &File) -> u64 {
        file.metadata().map(|meta| meta.len()).unwrap_or(0)
    }
}

/// Locks the handle table, recovering from a panicking holder.
pub(crate) fn lock_handles(
    handles: &std::sync::Mutex<HandleTable>,
) -> std::sync::MutexGuard<'_, HandleTable> {
    lock_mutex(handles)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn temp_handle(tag: &str) -> (tempfile::TempDir, File) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(tag);
        let mut file = File::create(&path).unwrap();
        file.write_all(b"hello").unwrap();
        (dir, file)
    }

    fn write_handle(rel: &str, file: File) -> WriteHandle {
        WriteHandle {
            rel: rel.to_owned(),
            file,
            ino: INodeNo(10),
            mode: 0o644,
            dirty: false,
            overlay: false,
            discarded: false,
        }
    }

    #[test]
    fn handles_get_unique_ids_and_can_be_removed() {
        let (_dir, file) = temp_handle("a");
        let mut table = HandleTable::new();
        let fh = table.insert_write(write_handle("a", file));
        assert!(table.write(fh).is_some());
        assert_eq!(table.write_rel(fh).as_deref(), Some("a"));
        assert!(table.remove_write(fh).is_some());
        assert!(table.write(fh).is_none());
    }

    #[test]
    fn rekey_moves_handles_and_directory_children() {
        let (_dir_a, file_a) = temp_handle("a");
        let (_dir_b, file_b) = temp_handle("b");
        let mut table = HandleTable::new();
        let fh_a = table.insert_write(write_handle("dir/a.txt", file_a));
        let fh_b = table.insert_write(write_handle("other.txt", file_b));
        let moved = table.rekey("dir", "moved", true);
        assert_eq!(
            moved,
            vec![("dir/a.txt".to_owned(), "moved/a.txt".to_owned(), true)]
        );
        assert_eq!(table.write_rel(fh_a).as_deref(), Some("moved/a.txt"));
        assert_eq!(table.write_rel(fh_b).as_deref(), Some("other.txt"));
    }

    #[test]
    fn discard_only_marks_the_target_path() {
        let (_dir_a, file_a) = temp_handle("a");
        let (_dir_b, file_b) = temp_handle("b");
        let mut table = HandleTable::new();
        let fh_a = table.insert_write(write_handle("a.txt", file_a));
        let fh_b = table.insert_write(write_handle("b.txt", file_b));
        table.discard_writes("a.txt");
        assert!(table.write(fh_a).unwrap().discarded);
        assert!(!table.write(fh_b).unwrap().discarded);
    }

    #[test]
    fn open_write_size_takes_the_maximum() {
        let (_dir_a, file_a) = temp_handle("a");
        let (_dir_b, mut file_b) = temp_handle("bb");
        file_b.write_all(b"more").unwrap();
        let mut table = HandleTable::new();
        table.insert_write(write_handle("a.txt", file_a));
        table.insert_write(write_handle("a.txt", file_b));
        assert_eq!(table.open_write_size("a.txt"), Some(9));
        assert_eq!(table.open_write_size("b.txt"), None);
    }
}
