//! FUSE filesystem presenting the remote tree with on-demand placeholders.
//!
//! Structure (`lookup`/`getattr`/`readdir`) is served from the engine's
//! published [`crate::store::Store`] snapshot — no Drive traffic, no local
//! copies. Opening a placeholder queues a hydration request; the first read
//! blocks (bounded) until the engine downloads the backing file, then serves
//! bytes from it.
//!
//! Writes go through to the engine (M3.2/M3.3): `create` makes an ephemeral
//! backing file, the final write queues an upload through the engine's normal
//! machinery (F7, retries, pause), `unlink`/`rmdir` queue remote trashes, and
//! `mkdir` queues remote folder creation. Ephemeral (not yet uploaded) files
//! appear through a write overlay consulted before the snapshot. `.pds` is
//! answered from the real `<root>/.pds` metadata so the CLI control socket
//! stays reachable through the mount.
//!
//! This is a port of `engine-go/internal/vfs/fs.go`, the authoritative
//! behaviour. The historical `crates/vfs-linux/src/fs.rs` guided the `fuser`
//! plumbing only.
//!
//! The FUSE callbacks are thin adapters over plain methods returning
//! `Result<_, Errno>` so the entire filesystem can be unit-tested without a
//! kernel mount.

use std::{
    collections::HashMap,
    ffi::OsStr,
    fs::{File, OpenOptions},
    io,
    os::unix::{
        ffi::OsStrExt,
        fs::{FileExt, OpenOptionsExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use fuser::{
    Errno, FileAttr, FileHandle, FileType, FopenFlags, Generation, INodeNo, KernelConfig,
    OpenAccMode, OpenFlags, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyEmpty, ReplyEntry, ReplyStatfs, ReplyWrite, ReplyXattr, Request, TimeOrNow, WriteFlags,
};

use crate::store::Store;
use crate::store::hydration::LocalMutation;

use super::handles::{HandleTable, ReadHandle, WriteHandle, lock_handles};
use super::overlay::{VfsState, WriteEntry};
use super::tree::{
    STATE_PROXY, STATE_PROXY_INO, TNode, Tree, join_rel, lock_mutex, stable_ino_for,
};

/// Attribute/entry validity window. Short on purpose: hydrations and remote
/// events must become visible promptly.
const TTL: Duration = Duration::from_secs(1);
/// Upper bound a read/open waits for one hydration. Generous: fetching a large
/// file on explicit user action beats an EIO, but nothing hangs forever on a
/// dead engine.
const DEFAULT_HYDRATE_WAIT: Duration = Duration::from_secs(120);
/// Poll slice while waiting (the store is a plain mutex; no condvar).
const DEFAULT_HYDRATE_POLL: Duration = Duration::from_millis(50);
/// With no `statvfs` answer (path on a detached mount), a sane non-zero 1 TiB
/// synthetic filesystem beats a zero-byte one.
const SYNTHETIC_STATFS_BYTES: u64 = 1 << 40;

type WaitFlags = Vec<Weak<AtomicBool>>;
type WaitRegistry = Mutex<HashMap<usize, WaitFlags>>;

/// Cancellation flags for hydration waits, keyed by the shared Store.
///
/// The engine actor owns shutdown, while FUSE callbacks block on dedicated
/// threads that never call it. This registry lets the actor's shutdown hook
/// release every wait for its Store without changing the Store API or
/// coupling the VFS to engine types. A Store address can only collide while
/// the old filesystem is alive; dead weak entries are pruned on registration
/// and cancellation.
fn wait_registry() -> &'static WaitRegistry {
    static REGISTRY: OnceLock<WaitRegistry> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

fn registry_lock() -> MutexGuard<'static, HashMap<usize, WaitFlags>> {
    wait_registry()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn store_key(store: &Store) -> usize {
    store as *const Store as usize
}

/// Registers a fresh cancellation flag for one filesystem/store pair.
fn register_hydration_waits(store: &Store) -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    let mut registry = registry_lock();
    let entry = registry.entry(store_key(store)).or_default();
    entry.retain(|weak| weak.strong_count() > 0);
    entry.push(Arc::downgrade(&flag));
    flag
}

/// Releases every FUSE hydration wait attached to `store`.
///
/// Called from the engine's shutdown hook, before the mount is torn down.
/// Idempotent; a later mount registers a fresh flag.
pub(crate) fn cancel_hydration_waits(store: &Store) {
    let mut registry = registry_lock();
    let key = store_key(store);
    let Some(flags) = registry.get_mut(&key) else {
        return;
    };
    flags.retain(|weak| {
        let Some(flag) = weak.upgrade() else {
            return false;
        };
        flag.store(true, Ordering::Release);
        true
    });
    if flags.is_empty() {
        registry.remove(&key);
    }
}

/// Metadata served for one path, combining overlay, snapshot, and pending
/// local size.
#[derive(Debug, Clone, Copy)]
struct NodeMeta {
    is_dir: bool,
    size: u64,
    mtime: i64,
    content_ready: bool,
    mode: u32,
}

/// One directory entry for `readdir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DirEntryInfo {
    pub ino: INodeNo,
    pub kind: FileType,
    pub name: String,
}

/// Filesystem statistics returned by `statfs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StatfsData {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
    pub frsize: u32,
}

/// The placeholder-view filesystem.
///
/// Cheap to share behind an `Arc`; all methods are safe to call from the
/// dedicated FUSE threads. The filesystem talks to the engine **only** through
/// [`Store`]; it never opens the database, the sidecar, or engine state.
pub struct PdsFs {
    tree: Tree,
    store: Arc<Store>,
    /// Real `<root>/.pds` directory, answered at the `.pds` mount entry.
    state_dir: PathBuf,
    /// Backing cache root (`<root>/.pds-vfs-backing`) — hydrated content and
    /// ephemeral write-through files.
    backing_dir: PathBuf,
    state: Mutex<VfsState>,
    handles: Mutex<HandleTable>,
    uid: u32,
    gid: u32,
    hydrate_wait: Duration,
    hydrate_poll: Duration,
    /// Set by the engine's shutdown hook so blocking hydration waits return
    /// promptly instead of holding up the unmount/process-exit window.
    waits_cancelled: Arc<AtomicBool>,
}

impl PdsFs {
    /// Builds the filesystem. `store` must be the same store the engine
    /// publishes snapshots and hydration results into.
    pub fn new(
        store: Arc<Store>,
        state_dir: impl Into<PathBuf>,
        backing_dir: impl Into<PathBuf>,
    ) -> Self {
        let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
        let waits_cancelled = register_hydration_waits(&store);
        Self {
            tree: Tree::new(),
            store,
            state_dir: state_dir.into(),
            backing_dir: backing_dir.into(),
            state: Mutex::new(VfsState::default()),
            handles: Mutex::new(HandleTable::new()),
            uid,
            gid,
            hydrate_wait: DEFAULT_HYDRATE_WAIT,
            hydrate_poll: DEFAULT_HYDRATE_POLL,
            waits_cancelled,
        }
    }

    /// Whether hydration waits were released by engine shutdown.
    fn hydration_cancelled(&self) -> bool {
        self.waits_cancelled.load(Ordering::Acquire)
    }

    /// Shortens the bounded hydration wait (tests only).
    #[cfg(test)]
    pub(crate) fn with_hydrate_timing(mut self, wait: Duration, poll: Duration) -> Self {
        self.hydrate_wait = wait;
        self.hydrate_poll = poll;
        self
    }

    fn lock_state(&self) -> MutexGuard<'_, VfsState> {
        lock_mutex(&self.state)
    }

    fn lock_handles(&self) -> MutexGuard<'_, HandleTable> {
        lock_handles(&self.handles)
    }

    fn to_abs(&self, rel: &str) -> PathBuf {
        self.backing_dir.join(rel)
    }

    fn now_secs() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0)
    }

    /// Overlay metadata for `rel`, if this session created it.
    fn overlay_entry(&self, rel: &str) -> Option<WriteEntry> {
        self.lock_state().overlay.entry(rel)
    }

    /// POSIX mode served for `rel`: overlay first (this session's writes),
    /// then the persisted snapshot mode. Synthetic directories are 0755.
    fn node_mode(&self, rel: &str) -> u32 {
        if let Some(entry) = self.overlay_entry(rel) {
            return entry.mode;
        }
        if rel.is_empty() || rel == STATE_PROXY {
            return 0o755;
        }
        self.tree.node(rel).map(|node| node.mode).unwrap_or(0o644)
    }

    /// Inode → path, consulting the overlay first (overlay inodes are not in
    /// the tree, and a rename of a snapshot-backed file must keep the inode the
    /// kernel already holds pointing at the new path), then the snapshot tree.
    /// `""` is the root.
    fn rel_of_any(&self, ino: INodeNo) -> Option<String> {
        if let Some(rel) = self.lock_state().overlay.rel_of(ino) {
            return Some(rel);
        }
        self.tree.rel_of(ino)
    }

    fn ino_for_attr(&self, rel: &str) -> INodeNo {
        if rel.is_empty() {
            return super::tree::ROOT_INO;
        }
        if rel == STATE_PROXY {
            return STATE_PROXY_INO;
        }
        if let Some(entry) = self.overlay_entry(rel) {
            return entry.ino;
        }
        self.tree.ino_of(rel)
    }

    /// Applies engine-originated deletes to state that lives only in the VFS.
    fn apply_view_discards(&self) {
        for rel in self.store.take_view_discards() {
            self.lock_handles().discard_writes(&rel);
            self.clear_pending_size(&rel);
            self.lock_state().overlay.remove(&rel);
        }
    }

    /// Refreshes the tree only when the engine published a new generation, so
    /// the common path does not clone the snapshot map.
    fn refresh(&self) {
        self.apply_view_discards();
        let generation = self.store.generation();
        if self.tree.generation() != generation {
            self.tree.refresh(&self.store.snapshot());
        }
        self.reconcile_overlay();
    }

    /// Drops overlay entries the snapshot now covers (uploaded file, mirrored
    /// mkdir): the tree's row is authoritative and serving both would list the
    /// path twice. The inode alias stays so kernel dentries still holding the
    /// overlay inode keep resolving during the TTL window.
    ///
    /// A covered path is not necessarily *current*: an overwrite-rename
    /// reuses the destination path, whose old snapshot row stays visible until
    /// the engine applies the rename and republishes. Retiring the rename
    /// shadow then would serve the replaced file's pre-rename size and bytes
    /// (regression: immediate read-after-rename returned the old destination).
    /// Queued/in-flight local work proves the row is stale, so keep the
    /// overlay until the engine has both drained the rename and uploaded the
    /// delivered content.
    fn reconcile_overlay(&self) {
        {
            // A marker's source must still be visible in the snapshot. Once
            // the engine publishes the rename the source path is gone and the
            // destination row is authoritative again.
            let mut state = self.lock_state();
            state
                .pending_renames
                .retain(|_, source| self.tree.node(source).is_some());
        }
        let mut covered: Vec<String> = {
            let state = self.lock_state();
            state
                .overlay
                .listed_entries()
                .filter(|(rel, _)| self.tree.node(rel).is_some())
                .map(|(rel, _)| rel.clone())
                .collect()
        };
        // Shallow paths first so a retained directory can protect the
        // overlay children that belong to its shadow.
        covered.sort_by_key(|rel| rel.matches('/').count());
        let mut kept: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut retire: Vec<String> = Vec::new();
        for rel in covered {
            if has_kept_ancestor(&rel, &kept)
                || self.store.rename_inbound(&rel)
                || self.store.is_write_pending(&rel)
            {
                kept.insert(rel);
            } else {
                retire.push(rel);
            }
        }
        if retire.is_empty() {
            return;
        }
        let mut state = self.lock_state();
        for rel in retire {
            state.overlay.retire(&rel);
        }
    }

    /// Snapshot size overridden by the local size of a revision file whose
    /// upload has not republished the snapshot yet. Entries clear themselves
    /// once the upload publishes the matching size (or the path disappears).
    fn pending_size(&self, rel: &str) -> Option<u64> {
        let mut state = self.lock_state();
        let size = *state.pending_sizes.get(rel)?;
        if self.tree.node(rel).is_none_or(|node| node.size == size) {
            state.pending_sizes.remove(rel);
            return None;
        }
        Some(size)
    }

    fn set_pending_size(&self, rel: &str, size: u64) {
        self.lock_state().pending_sizes.insert(rel.to_owned(), size);
    }

    fn clear_pending_size(&self, rel: &str) {
        self.lock_state().pending_sizes.remove(rel);
    }

    /// Source path of an in-progress placeholder rename to `rel`, if any.
    fn pending_rename_source(&self, rel: &str) -> Option<String> {
        self.lock_state().pending_renames.get(rel).cloned()
    }

    /// Metadata for `rel`: overlay, then synthetic entries, then snapshot plus
    /// pending local size.
    fn node_meta(&self, rel: &str) -> Option<NodeMeta> {
        if let Some(entry) = self.overlay_entry(rel) {
            return Some(NodeMeta {
                is_dir: entry.is_dir,
                size: entry.size,
                mtime: entry.mtime,
                content_ready: true,
                mode: entry.mode,
            });
        }
        if rel == STATE_PROXY || rel.is_empty() {
            return Some(NodeMeta {
                is_dir: true,
                size: 0,
                mtime: 0,
                content_ready: true,
                mode: 0o755,
            });
        }
        let node: TNode = self.tree.node(rel)?;
        let size = self.pending_size(rel).unwrap_or(node.size);
        Some(NodeMeta {
            is_dir: node.is_dir,
            size,
            mtime: node.mtime,
            content_ready: node.content_ready,
            mode: node.mode,
        })
    }

    /// Size served for `rel`, taking an open write handle's live size into
    /// account (append and truncate-grow outrun the published snapshot).
    fn effective_size(&self, rel: &str, base: u64) -> u64 {
        self.lock_handles()
            .open_write_size(rel)
            .map_or(base, |live| live.max(base))
    }

    fn attr_for(&self, ino: INodeNo, is_dir: bool, size: u64, mtime: i64, mode: u32) -> FileAttr {
        let when = unix_time(mtime);
        let kind = if is_dir {
            FileType::Directory
        } else {
            FileType::RegularFile
        };
        FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime: when,
            mtime: when,
            ctime: when,
            crtime: when,
            kind,
            perm: (mode & 0o777) as u16,
            nlink: 1,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    /// Bounded wait for a backing file, requesting hydration on the first
    /// attempt. Returns `None` on prompt engine failure or timeout.
    fn wait_for_backing(&self, rel: &str) -> Option<File> {
        let abs = self.to_abs(rel);
        // Existing content is authoritative even when the store has not
        // registered it yet: write-through files whose snapshot was published
        // mid-upload, converted backing content, or an overlay that was just
        // retired all live at the same path. Hydrating would needlessly queue
        // a second download and stall the reader.
        let regular = std::fs::symlink_metadata(&abs).is_ok_and(|meta| meta.file_type().is_file());
        if regular && let Ok(file) = File::open(&abs) {
            self.store.set_backing(rel, &abs.to_string_lossy());
            self.store.record_access(rel);
            return Some(file);
        }
        if let Some(source) = self.pending_rename_source(rel) {
            // The destination path still carries its pre-rename snapshot row
            // until the engine publishes the rename. Hydrating it now would
            // download the replaced file's bytes. Wait for the engine to move
            // the source content there and retire its snapshot row instead.
            let deadline = Instant::now() + self.hydrate_wait;
            loop {
                if self.hydration_cancelled() {
                    eprintln!("vfs: rename wait cancelled by shutdown: {rel} <- {source}");
                    return None;
                }
                if let Ok(file) = File::open(&abs) {
                    self.store.set_backing(rel, &abs.to_string_lossy());
                    self.store.record_access(rel);
                    return Some(file);
                }
                self.refresh();
                if self.tree.node(&source).is_none() {
                    // Rename published: the destination row is authoritative.
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    eprintln!("vfs: rename wait expired: {rel} <- {source}");
                    break;
                }
                std::thread::sleep(self.hydrate_poll.min(deadline - now));
            }
        }
        self.store.begin_hydrate(rel);
        let deadline = Instant::now() + self.hydrate_wait;
        loop {
            if self.hydration_cancelled() {
                eprintln!("vfs: hydration wait cancelled by shutdown: {rel}");
                return None;
            }
            if let Some(path) = self.store.backing_path(rel)
                && let Ok(file) = File::open(&path)
            {
                return Some(file);
            }
            if self.store.hydration_failed(rel) {
                eprintln!("vfs: hydration failed: {rel}");
                return None;
            }
            let now = Instant::now();
            if now >= deadline {
                eprintln!("vfs: hydration wait expired: {rel}");
                return None;
            }
            std::thread::sleep(self.hydrate_poll.min(deadline - now));
        }
    }

    /// Opens `rel`'s backing file read-write, waiting (bounded) for the engine
    /// to hydrate it first. Creates parent directories so an
    /// unlinked-then-recreated path still works.
    fn open_backing_rw(&self, rel: &str) -> Option<File> {
        let abs = self.to_abs(rel);
        let deadline = Instant::now() + self.hydrate_wait;
        loop {
            if self.hydration_cancelled() {
                eprintln!("vfs: revision open cancelled by shutdown: {rel}");
                return None;
            }
            if let Some(parent) = abs.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(file) = OpenOptions::new().read(true).write(true).open(&abs) {
                return Some(file);
            }
            if self.store.hydration_failed(rel) {
                eprintln!("vfs: revision open: hydration failed: {rel}");
                return None;
            }
            let now = Instant::now();
            if now >= deadline {
                eprintln!("vfs: revision open: hydration wait expired: {rel}");
                return None;
            }
            std::thread::sleep(self.hydrate_poll.min(deadline - now));
        }
    }

    /// Snapshot children + overlay children check (`rmdir` and the directory
    /// arm of an overwrite rename share it). A folder still only in the
    /// overlay has no snapshot children by definition.
    fn dir_is_empty(&self, rel: &str) -> bool {
        let pending_delete = |child: &String| self.store.has_pending_delete(child);
        if let Some(ino) = self.tree.ino_of_opt(rel)
            && let Some(children) = self.tree.children(ino)
            && children.iter().any(|child| !pending_delete(child))
        {
            return false;
        }
        let prefix = format!("{rel}/");
        let state = self.lock_state();
        !state
            .overlay
            .listed_entries()
            .any(|(child, _)| child.starts_with(&prefix) && !pending_delete(child))
    }

    /// A finished write (release with dirty data, or fsync): fix up the
    /// overlay size and hand the file to the engine for upload.
    fn finalize_write(&self, rel: &str, size: u64) {
        if rel.is_empty() {
            return;
        }
        let overlay = {
            let mut state = self.lock_state();
            if let Some(entry) = state.overlay.entry(rel) {
                let mut entry = entry;
                entry.size = size;
                entry.mtime = Self::now_secs();
                state.overlay.insert(rel, entry);
                true
            } else {
                false
            }
        };
        if !overlay {
            // Keep getattr/read at the real local size until the upload
            // republishes the snapshot.
            self.set_pending_size(rel, size);
        }
        self.store.record_write(rel);
    }

    /// Pins the handle's current path for one backing write.
    ///
    /// A rename may have re-keyed the handle between the first path read and
    /// lock acquisition, so retry until the locked path and handle path agree.
    fn lock_handle_mutation<'a>(
        &'a self,
        fh: FileHandle,
    ) -> Result<(String, LocalMutation<'a>), Errno> {
        loop {
            let rel = self.lock_handles().write_rel(fh).ok_or(Errno::EIO)?;
            let guard = self.store.begin_local_mutation(&[rel.as_str()]);
            let current = self.lock_handles().write_rel(fh);
            match current {
                Some(current) if current == rel => return Ok((rel, guard)),
                Some(_) => continue,
                None => return Err(Errno::EIO),
            }
        }
    }

    fn child_rel(&self, parent: INodeNo, name: &OsStr) -> Result<String, Errno> {
        let name = name.to_str().ok_or(Errno::ENOENT)?;
        if name.is_empty() || name.contains('/') || name == "." || name == ".." {
            return Err(Errno::ENOENT);
        }
        let parent_rel = self.rel_of_any(parent).ok_or(Errno::ENOENT)?;
        Ok(join_rel(&parent_rel, name))
    }

    fn child_rel_for_create(
        &self,
        parent: INodeNo,
        name: &OsStr,
        reject_pdsw: bool,
    ) -> Result<String, Errno> {
        let name = name.to_str().ok_or(Errno::EINVAL)?;
        if name.is_empty()
            || name.contains('/')
            || name == "."
            || name == ".."
            || (reject_pdsw && name.starts_with(".pdsw-"))
        {
            return Err(Errno::EINVAL);
        }
        let parent_rel = self.rel_of_any(parent).ok_or(Errno::ENOENT)?;
        let rel = join_rel(&parent_rel, name);
        if is_state_path(&rel) {
            return Err(Errno::EPERM);
        }
        Ok(rel)
    }

    /// Look up `name` under `parent`.
    fn lookup_entry(&self, parent: INodeNo, name: &OsStr) -> Result<(INodeNo, FileAttr), Errno> {
        self.refresh();
        let rel = self.child_rel(parent, name).map_err(|_| Errno::ENOENT)?;
        if rel == STATE_PROXY {
            let meta = std::fs::symlink_metadata(&self.state_dir).map_err(|_| Errno::ENOENT)?;
            let mtime = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs() as i64)
                .unwrap_or(0);
            return Ok((
                STATE_PROXY_INO,
                self.attr_for(STATE_PROXY_INO, true, 0, mtime, 0o755),
            ));
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        let ino = self.ino_for_attr(&rel);
        let size = if meta.is_dir {
            meta.size
        } else {
            self.effective_size(&rel, meta.size)
        };
        let mode = self.node_mode(&rel);
        Ok((ino, self.attr_for(ino, meta.is_dir, size, meta.mtime, mode)))
    }

    /// Return attributes for an inode, preferring an open handle's inode and
    /// live size when the kernel supplied one.
    fn getattr_entry(&self, ino: INodeNo, fh: Option<FileHandle>) -> Result<FileAttr, Errno> {
        self.refresh();
        if let Some(fh) = fh
            && fh.0 != 0
        {
            let write = {
                let handles = self.lock_handles();
                handles.write(fh).map(|handle| {
                    (
                        handle.rel.clone(),
                        handle.ino,
                        handle.mode,
                        HandleTable::file_size(&handle.file),
                    )
                })
            };
            if let Some((rel, pinned, captured_mode, size)) = write {
                let meta = self.node_meta(&rel);
                let mtime = meta.map(|meta| meta.mtime).unwrap_or_else(Self::now_secs);
                let mode = meta.map(|meta| meta.mode).unwrap_or(captured_mode);
                return Ok(self.attr_for(pinned, false, size, mtime, mode));
            }
            let read = {
                let handles = self.lock_handles();
                handles.read(fh).map(|handle| {
                    (
                        handle.rel.clone(),
                        handle.ino,
                        HandleTable::file_size(&handle.file),
                    )
                })
            };
            if let Some((rel, pinned, size)) = read {
                let meta = self.node_meta(&rel);
                let mtime = meta.map(|meta| meta.mtime).unwrap_or_else(Self::now_secs);
                let mode = meta.map(|meta| meta.mode).unwrap_or(0o644);
                return Ok(self.attr_for(pinned, false, size, mtime, mode));
            }
        }

        let rel = self.rel_of_any(ino).ok_or(Errno::ENOENT)?;
        if rel == STATE_PROXY {
            let meta = std::fs::symlink_metadata(&self.state_dir).map_err(|_| Errno::ENOENT)?;
            let mtime = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs() as i64)
                .unwrap_or(0);
            return Ok(self.attr_for(ino, true, 0, mtime, 0o755));
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        let size = if meta.is_dir {
            meta.size
        } else {
            self.effective_size(&rel, meta.size)
        };
        let mode = self.node_mode(&rel);
        Ok(self.attr_for(ino, meta.is_dir, size, meta.mtime, mode))
    }

    /// Directory entries for `ino`, including `.`, `..`, snapshot children,
    /// and unretired overlay children.
    fn readdir_entries(&self, ino: INodeNo) -> Result<Vec<DirEntryInfo>, Errno> {
        self.refresh();
        let rel = self.rel_of_any(ino).ok_or(Errno::ENOENT)?;
        if rel == STATE_PROXY {
            return Ok(vec![
                DirEntryInfo {
                    ino: STATE_PROXY_INO,
                    kind: FileType::Directory,
                    name: ".".to_owned(),
                },
                DirEntryInfo {
                    ino: super::tree::ROOT_INO,
                    kind: FileType::Directory,
                    name: "..".to_owned(),
                },
            ]);
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        if !meta.is_dir {
            return Err(Errno::ENOTDIR);
        }

        let parent_ino = match rel.rfind('/') {
            Some(index) => self.ino_for_attr(&rel[..index]),
            None => super::tree::ROOT_INO,
        };
        let mut entries = vec![
            DirEntryInfo {
                ino,
                kind: FileType::Directory,
                name: ".".to_owned(),
            },
            DirEntryInfo {
                ino: parent_ino,
                kind: FileType::Directory,
                name: "..".to_owned(),
            },
        ];
        let mut seen = std::collections::HashSet::new();
        seen.insert(".".to_owned());
        seen.insert("..".to_owned());

        if let Some(children) = self.tree.children(ino) {
            for child in children {
                let Some(node) = self.tree.node(&child) else {
                    continue;
                };
                let name = child.rsplit('/').next().unwrap_or(&child).to_owned();
                if !seen.insert(name.clone()) {
                    continue;
                }
                let kind = if node.is_dir {
                    FileType::Directory
                } else {
                    FileType::RegularFile
                };
                entries.push(DirEntryInfo {
                    ino: node.ino,
                    kind,
                    name,
                });
            }
        }
        {
            let state = self.lock_state();
            for (name, entry) in state.overlay.children_of(&rel) {
                if !seen.insert(name.clone()) {
                    continue;
                }
                let kind = if entry.is_dir {
                    FileType::Directory
                } else {
                    FileType::RegularFile
                };
                entries.push(DirEntryInfo {
                    ino: entry.ino,
                    kind,
                    name,
                });
            }
        }
        entries.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(entries)
    }

    /// Opens `ino` and returns a FUSE file handle.
    fn open_entry(&self, ino: INodeNo, flags: OpenFlags) -> Result<FileHandle, Errno> {
        self.refresh();
        let rel = self.rel_of_any(ino).ok_or(Errno::ENOENT)?;
        if rel == STATE_PROXY {
            return Err(Errno::EISDIR);
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        if meta.is_dir {
            return Ok(FileHandle(0));
        }

        let writable = flags.acc_mode() != OpenAccMode::O_RDONLY;
        let overlay = self.overlay_entry(&rel);

        if writable && let Some(overlay) = overlay {
            // Writable open of an overlay (created-this-session, not yet
            // snapshotted) file: `cp src dst` may reopen dst with
            // O_WRONLY|O_TRUNC before the upload landed. Serve a real write
            // handle on the backing file.
            let truncate = flags.0 & libc::O_TRUNC != 0;
            let _mutation = self.store.begin_local_mutation(&[rel.as_str()]);
            let abs = self.to_abs(&rel);
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(truncate)
                .open(&abs)
                .map_err(|error| {
                    eprintln!("vfs: overlay rewrite open failed: {rel}: {error}");
                    Errno::EIO
                })?;
            let handle = WriteHandle {
                rel: rel.clone(),
                file,
                ino: overlay.ino,
                mode: overlay.mode,
                // O_TRUNC already destroyed the old content; even a close
                // with no writes must re-upload.
                dirty: truncate,
                overlay: true,
                discarded: false,
            };
            let fh = self.lock_handles().insert_write(handle);
            if truncate {
                let mut state = self.lock_state();
                if let Some(mut entry) = state.overlay.entry(&rel) {
                    entry.size = 0;
                    state.overlay.insert(&rel, entry);
                }
            }
            return Ok(fh);
        }

        if writable {
            // Revision write (M3.3): hydration must land first and the handle
            // serves the hydrated bytes RW.
            if !meta.content_ready {
                self.store.begin_hydrate(&rel);
            }
            let file = self.open_backing_rw(&rel).ok_or_else(|| {
                eprintln!("vfs: backing file unavailable for writable handle: {rel}");
                Errno::EIO
            })?;
            let handle = WriteHandle {
                rel: rel.clone(),
                file,
                ino: self.ino_for_attr(&rel),
                mode: self.node_mode(&rel),
                dirty: false,
                overlay: false,
                discarded: false,
            };
            let fh = self.lock_handles().insert_write(handle);
            self.store.record_access(&rel);
            // Revision handles keep the file evict-protected too.
            self.store.add_open_handle(&rel);
            return Ok(fh);
        }

        // Read open: hydrate (bounded) and hold the backing file so this
        // descriptor keeps its bytes across rename(2)/unlink(2).
        let file = self.wait_for_backing(&rel).ok_or_else(|| {
            eprintln!("vfs: backing unavailable for read handle: {rel}");
            Errno::EIO
        })?;
        let tracked = overlay.is_none();
        let handle = ReadHandle {
            rel: rel.clone(),
            file,
            ino: self.ino_for_attr(&rel),
            tracked,
        };
        let fh = self.lock_handles().insert_read(handle);
        self.store.record_access(&rel);
        if tracked {
            self.store.add_open_handle(&rel);
        }
        Ok(fh)
    }

    /// Reads from a handle's authoritative descriptor, or (legacy `fh == 0`)
    /// from the path after a bounded hydration.
    fn read_entry(
        &self,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
    ) -> Result<Vec<u8>, Errno> {
        self.refresh();
        let held = {
            let handles = self.lock_handles();
            handles
                .write(fh)
                .and_then(|handle| {
                    handle
                        .file
                        .try_clone()
                        .ok()
                        .map(|file| (handle.rel.clone(), file))
                })
                .or_else(|| {
                    handles.read(fh).and_then(|handle| {
                        handle
                            .file
                            .try_clone()
                            .ok()
                            .map(|file| (handle.rel.clone(), file))
                    })
                })
        };

        let (rel, node_size, file) = match held {
            Some((rel, file)) => {
                let len = HandleTable::file_size(&file);
                (rel, len, file)
            }
            None => {
                let rel = self.rel_of_any(ino).ok_or(Errno::ENOENT)?;
                let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
                if meta.is_dir {
                    return Err(Errno::EISDIR);
                }
                let file = self.wait_for_backing(&rel).ok_or(Errno::EIO)?;
                (rel, meta.size, file)
            }
        };

        // LRU touch on every read pass (cheap; open covers the cold case).
        if self.overlay_entry(&rel).is_none() {
            self.store.record_access(&rel);
        }
        if offset >= node_size {
            return Ok(Vec::new());
        }
        let want = u64::from(size).min(node_size - offset);
        if want == 0 {
            return Ok(Vec::new());
        }
        let mut buffer = vec![0u8; want as usize];
        let mut filled = 0usize;
        while filled < buffer.len() {
            match file.read_at(&mut buffer[filled..], offset + filled as u64) {
                Ok(0) => break,
                Ok(read) => filled += read,
                Err(error) => {
                    eprintln!("vfs: read failed: {rel} at {offset}: {error}");
                    return Err(Errno::EIO);
                }
            }
        }
        buffer.truncate(filled);
        Ok(buffer)
    }

    fn write_entry(&self, fh: FileHandle, offset: u64, data: &[u8]) -> Result<u32, Errno> {
        self.apply_view_discards();
        let (rel, _mutation) = self.lock_handle_mutation(fh)?;
        let file = {
            let handles = self.lock_handles();
            handles
                .write(fh)
                .ok_or(Errno::EIO)?
                .file
                .try_clone()
                .map_err(|_| Errno::EIO)?
        };
        let mut written = 0usize;
        while written < data.len() {
            match file.write_at(&data[written..], offset + written as u64) {
                Ok(0) => return Err(Errno::EIO),
                Ok(count) => written += count,
                Err(error) => {
                    eprintln!("vfs: write failed: {rel} at {offset}: {error}");
                    return Err(Errno::EIO);
                }
            }
        }
        {
            let mut handles = self.lock_handles();
            if let Some(handle) = handles.write_mut(fh) {
                handle.dirty = true;
            }
        }
        // Keep an overlay file's size current for getattr while open
        // (revision files keep the snapshot size until publication).
        if self.overlay_entry(&rel).is_some()
            && let Ok(meta) = file.metadata()
        {
            let mut state = self.lock_state();
            if let Some(mut entry) = state.overlay.entry(&rel) {
                entry.size = entry.size.max(meta.len());
                state.overlay.insert(&rel, entry);
            }
        }
        Ok(written as u32)
    }

    fn flush_entry(&self, fh: FileHandle) {
        let file = {
            let handles = self.lock_handles();
            handles
                .write(fh)
                .and_then(|handle| handle.file.try_clone().ok())
        };
        if let Some(file) = file {
            let _ = file.sync_all();
        }
    }

    fn release_entry(&self, fh: FileHandle) {
        self.apply_view_discards();
        let is_write = self.lock_handles().write(fh).is_some();
        if is_write {
            // Serialize the final path capture + queue against a concurrent
            // rename/replace. `rename_entry` holds the same mutation guard
            // while it re-keys this handle; without it a release could record
            // the write under the old name just after the rename moved the
            // queued work to the new name, stranding the final content.
            let Ok((_, _mutation)) = self.lock_handle_mutation(fh) else {
                return;
            };
            let removed = self.lock_handles().remove_write(fh);
            if let Some(handle) = removed {
                if handle.dirty && !handle.discarded {
                    let size = HandleTable::file_size(&handle.file);
                    let _ = handle.file.sync_all();
                    // A rename can land between fd creation and release. The
                    // handle's pinned inode is authoritative; the overlay alias
                    // resolves it to the new path so the write is queued there.
                    let rel = self
                        .rel_of_any(handle.ino)
                        .unwrap_or_else(|| handle.rel.clone());
                    self.finalize_write(&rel, size);
                }
                if !handle.overlay {
                    let rel = self
                        .rel_of_any(handle.ino)
                        .unwrap_or_else(|| handle.rel.clone());
                    self.store.remove_open_handle(&rel);
                }
            }
            return;
        }
        if let Some(handle) = self.lock_handles().remove_read(fh)
            && handle.tracked
        {
            self.store.remove_open_handle(&handle.rel);
        }
    }

    fn fsync_entry(&self, fh: FileHandle) {
        self.apply_view_discards();
        let file = {
            let handles = self.lock_handles();
            handles
                .write(fh)
                .and_then(|handle| handle.file.try_clone().ok())
        };
        if let Some(file) = file {
            let _ = file.sync_all();
        }
        // Same rename serialization as release: the final queue must use the
        // path the handle owns once the rename has settled. Re-read the handle
        // under the guard so a write that landed after the sync is not lost.
        let Ok((handle_rel, _mutation)) = self.lock_handle_mutation(fh) else {
            return;
        };
        let current = {
            let mut handles = self.lock_handles();
            handles.write_mut(fh).map(|handle| {
                let dirty = handle.dirty && !handle.discarded;
                if dirty {
                    handle.dirty = false;
                }
                (dirty, handle.ino, HandleTable::file_size(&handle.file))
            })
        };
        let Some((dirty, ino, size)) = current else {
            return;
        };
        if dirty {
            let rel = self.rel_of_any(ino).unwrap_or(handle_rel);
            self.finalize_write(&rel, size);
        }
    }

    /// Keeps `getattr`/`read` at the truncated size until the upload
    /// republishes the row. Overlay entries update in place; snapshot-backed
    /// revisions use the pending-size override that `effective_size` consults.
    fn record_truncated_size(&self, rel: &str, size: u64) {
        {
            let mut state = self.lock_state();
            if let Some(mut entry) = state.overlay.entry(rel) {
                entry.size = size;
                entry.mtime = Self::now_secs();
                state.overlay.insert(rel, entry);
                return;
            }
        }
        self.set_pending_size(rel, size);
    }

    /// Truncates every open write handle for `rel` and defers the upload to
    /// `release`/`fsync`.
    ///
    /// The kernel may send an `O_TRUNC` `setattr(size, fh = None)` when it
    /// performs the truncate through the path instead of the fd (fuser never
    /// negotiates `ATOMIC_O_TRUNC`). That is still part of the same write
    /// sequence as an already-open descriptor: applying it as a bare
    /// `truncate(2)` would queue the zero-length intermediate, and the
    /// sidecar could then read bytes written by the still-running caller
    /// while the engine records the intermediate hash. Treat it exactly like
    /// truncate-with-fh: resize the descriptor's inode, mark the handle dirty,
    /// and let the final release upload one revision.
    ///
    /// Returns `false` when no write handle owns `rel`, so the caller uses the
    /// path truncate (and its immediate upload queue).
    fn truncate_open_write_handles(&self, rel: &str, size: u64) -> Result<bool, Errno> {
        let handles = self.lock_handles().write_handles_for(rel);
        if handles.is_empty() {
            return Ok(false);
        }
        let _mutation = self.store.begin_local_mutation(&[rel]);
        let mut applied = false;
        for fh in handles {
            let file = self
                .lock_handles()
                .write(fh)
                .and_then(|handle| handle.file.try_clone().ok());
            let Some(file) = file else {
                continue; // closed between the snapshot and this lookup
            };
            file.set_len(size).map_err(|error| {
                eprintln!("vfs: truncate via open handle failed: {rel}: {error}");
                Errno::EIO
            })?;
            applied = true;
            if let Some(handle) = self.lock_handles().write_mut(fh) {
                handle.dirty = true;
            }
        }
        if applied {
            self.record_truncated_size(rel, size);
        }
        Ok(applied)
    }

    /// Truncates through an open handle: the fd's inode is authoritative and
    /// the upload is deferred to release/fsync so `open(O_TRUNC)` → write →
    /// close is one revision, not an empty intermediate.
    fn truncate_handle(&self, fh: FileHandle, size: u64) -> Result<(), Errno> {
        let (rel, _mutation) = self.lock_handle_mutation(fh)?;
        let file = {
            let handles = self.lock_handles();
            handles
                .write(fh)
                .ok_or(Errno::EIO)?
                .file
                .try_clone()
                .map_err(|_| Errno::EIO)?
        };
        file.set_len(size).map_err(|error| {
            eprintln!("vfs: truncate via handle failed: {error}");
            Errno::EIO
        })?;
        self.record_truncated_size(&rel, size);
        if let Some(handle) = self.lock_handles().write_mut(fh) {
            handle.dirty = true;
        }
        Ok(())
    }

    /// Truncates by path (`truncate(2)` outside a handle). Hydration must land
    /// first so the truncate operates on real content, and the revision is
    /// queued immediately.
    fn truncate_path(&self, rel: &str, size: u64) -> Result<(), Errno> {
        self.refresh();
        let meta = self.node_meta(rel).ok_or(Errno::ENOENT)?;
        if meta.is_dir {
            return Err(Errno::EISDIR);
        }
        let overlay = self.overlay_entry(rel).is_some();
        // Existing content needs no hydration; only a placeholder without a
        // backing file must be fetched first.
        if !overlay && !self.to_abs(rel).is_file() {
            let file = self.wait_for_backing(rel).ok_or_else(|| {
                eprintln!("vfs: truncate: backing hydration failed: {rel}");
                Errno::EIO
            })?;
            drop(file);
            self.store.record_access(rel);
        }
        let _mutation = self.store.begin_local_mutation(&[rel]);
        let file = OpenOptions::new()
            .write(true)
            .open(self.to_abs(rel))
            .map_err(|error| {
                eprintln!("vfs: truncate failed: {rel}: {error}");
                Errno::EIO
            })?;
        file.set_len(size).map_err(|error| {
            eprintln!("vfs: truncate failed: {rel}: {error}");
            Errno::EIO
        })?;
        drop(file);
        if overlay {
            // No pending-size entry for overlay files (they are not in the
            // snapshot); keep the overlay's served size current instead.
            let mut state = self.lock_state();
            if let Some(mut entry) = state.overlay.entry(rel) {
                entry.size = size;
                entry.mtime = Self::now_secs();
                state.overlay.insert(rel, entry);
            }
        } else {
            self.set_pending_size(rel, size);
        }
        // Truncate outside a handle queues the revision upload directly.
        self.store.record_write(rel);
        Ok(())
    }

    /// Applies `setattr` (truncate, chmod, chown, utimes) and returns the
    /// resulting attributes.
    #[allow(clippy::too_many_arguments)]
    fn setattr_entry(
        &self,
        ino: INodeNo,
        mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        fh: Option<FileHandle>,
    ) -> Result<FileAttr, Errno> {
        self.refresh();
        let write_fh = fh.filter(|fh| fh.0 != 0 && self.lock_handles().write(*fh).is_some());

        let rel = match write_fh {
            Some(fh) => self.lock_handles().write_rel(fh).ok_or(Errno::ENOENT)?,
            None => self.rel_of_any(ino).ok_or(Errno::ENOENT)?,
        };
        if rel.is_empty() || is_state_path(&rel) {
            // The mount root and engine state are never writable through the
            // placeholder view.
            return Err(Errno::EPERM);
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        let mut cur_size = meta.size;
        let mut cur_mtime = meta.mtime;
        let mut cur_mode = self.node_mode(&rel);

        if let Some(new_size) = size {
            if meta.is_dir {
                return Err(Errno::EISDIR);
            }
            if let Some(fh) = write_fh {
                self.truncate_handle(fh, new_size)?;
            } else if !self.truncate_open_write_handles(&rel, new_size)? {
                self.truncate_path(&rel, new_size)?;
            }
            cur_size = new_size;
        }

        if let Some(new_mode) = mode {
            cur_mode = new_mode & 0o777;
            {
                let mut state = self.lock_state();
                if let Some(mut entry) = state.overlay.entry(&rel) {
                    entry.mode = cur_mode;
                    state.overlay.insert(&rel, entry);
                }
            }
            let abs = self.to_abs(&rel);
            if abs.is_file() {
                set_file_mode(&abs, cur_mode);
            }
            self.store.record_metadata(&rel, None, Some(cur_mode));
        }

        if let Some(new_mtime) = mtime {
            cur_mtime = time_or_now(new_mtime);
            {
                let mut state = self.lock_state();
                if let Some(mut entry) = state.overlay.entry(&rel) {
                    entry.mtime = cur_mtime;
                    state.overlay.insert(&rel, entry);
                }
            }
            let abs = self.to_abs(&rel);
            if abs.is_file() {
                let atime_secs = atime.map(time_or_now).unwrap_or_else(Self::now_secs);
                set_file_times(&abs, atime_secs, cur_mtime);
            }
            self.store.record_metadata(&rel, Some(cur_mtime), None);
        }

        let size = if meta.is_dir {
            cur_size
        } else {
            self.effective_size(&rel, cur_size)
        };
        Ok(self.attr_for(ino, meta.is_dir, size, cur_mtime, cur_mode))
    }

    /// Creates a backing file + overlay entry, optionally returning a write
    /// handle (`create`) or only the entry (`mknod`).
    fn create_node(
        &self,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        with_handle: bool,
    ) -> Result<(Option<FileHandle>, INodeNo, FileAttr), Errno> {
        self.refresh();
        let rel = self.child_rel_for_create(parent, name, true)?;
        if self.node_meta(&rel).is_some() {
            return Err(Errno::EEXIST);
        }
        let _mutation = self.store.begin_local_mutation(&[rel.as_str()]);
        let abs = self.to_abs(&rel);
        if let Some(parent) = abs.parent() {
            std::fs::create_dir_all(parent).map_err(|error| {
                eprintln!("vfs: backing mkdir failed: {rel}: {error}");
                Errno::EIO
            })?;
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o644)
            .open(&abs)
            .map_err(|error| {
                eprintln!("vfs: backing create failed: {rel}: {error}");
                Errno::EIO
            })?;
        // Preserve the creator's requested mode locally (D2): an executable
        // script created through the mount keeps `+x`.
        let perm = if mode == 0 {
            0o644
        } else {
            mode & !umask & 0o777
        };
        let _ = std::fs::set_permissions(&abs, std::fs::Permissions::from_mode(perm));
        let ino = stable_ino_for(&rel);
        let mtime = Self::now_secs();
        let entry = WriteEntry {
            ino,
            size: 0,
            mtime,
            mode: perm,
            is_dir: false,
        };
        self.lock_state().overlay.insert(&rel, entry);
        let fh = if with_handle {
            let handle = WriteHandle {
                rel: rel.clone(),
                file,
                ino,
                mode: perm,
                // A newly created file is itself un-uploaded content, even at
                // zero bytes: `touch`/open(O_CREAT)+close must upload an empty
                // file (regression: empty creates were silently dropped).
                dirty: true,
                overlay: true,
                discarded: false,
            };
            Some(self.lock_handles().insert_write(handle))
        } else {
            drop(file);
            // `mknod` regular files have no release to carry the upload.
            self.store.record_write(&rel);
            None
        };
        Ok((fh, ino, self.attr_for(ino, false, 0, mtime, perm)))
    }

    fn mkdir_entry(
        &self,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
    ) -> Result<(INodeNo, FileAttr), Errno> {
        self.refresh();
        let rel = self.child_rel_for_create(parent, name, false)?;
        if self.node_meta(&rel).is_some() {
            return Err(Errno::EEXIST);
        }
        let abs = self.to_abs(&rel);
        std::fs::create_dir_all(&abs).map_err(|error| {
            eprintln!("vfs: backing mkdir failed: {rel}: {error}");
            Errno::EIO
        })?;
        self.store.record_mkdir(&rel);
        let ino = stable_ino_for(&rel);
        let mtime = Self::now_secs();
        let entry = WriteEntry {
            ino,
            size: 0,
            mtime,
            mode: 0o755,
            is_dir: true,
        };
        self.lock_state().overlay.insert(&rel, entry);
        Ok((ino, self.attr_for(ino, true, 0, mtime, 0o755)))
    }

    fn unlink_entry(&self, parent: INodeNo, name: &OsStr) -> Result<(), Errno> {
        self.refresh();
        let rel = self.child_rel(parent, name)?;
        if is_state_path(&rel) {
            return Err(Errno::EPERM);
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        if meta.is_dir {
            return Err(Errno::EISDIR);
        }
        let _mutation = self.store.begin_local_mutation(&[rel.as_str()]);
        self.lock_handles().discard_writes(&rel);
        self.clear_pending_size(&rel);
        self.lock_state().overlay.remove(&rel);
        let _ = std::fs::remove_file(self.to_abs(&rel));
        self.store.forget(&rel);
        self.store.record_delete(&rel);
        Ok(())
    }

    fn rmdir_entry(&self, parent: INodeNo, name: &OsStr) -> Result<(), Errno> {
        self.refresh();
        let rel = self.child_rel(parent, name)?;
        if is_state_path(&rel) {
            return Err(Errno::EPERM);
        }
        let meta = self.node_meta(&rel).ok_or(Errno::ENOENT)?;
        if !meta.is_dir {
            return Err(Errno::ENOTDIR);
        }
        // POSIX: only empty directories are removable. A folder still only in
        // the overlay has no snapshot children by definition; resolving its
        // inode would fall back to the root and answer for it.
        if !self.dir_is_empty(&rel) {
            return Err(Errno::ENOTEMPTY);
        }
        let _mutation = self.store.begin_local_mutation(&[rel.as_str()]);
        self.lock_state().overlay.remove(&rel);
        let _ = std::fs::remove_dir(self.to_abs(&rel));
        self.store.forget_tree(&rel);
        self.store.record_delete(&rel);
        Ok(())
    }

    fn rename_entry(
        &self,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
    ) -> Result<(), Errno> {
        self.refresh();
        let old_parent_rel = self.rel_of_any(parent).ok_or(Errno::ENOENT)?;
        let new_parent_rel = self.rel_of_any(newparent).ok_or(Errno::ENOENT)?;
        let name = name.to_str().ok_or(Errno::EINVAL)?;
        let newname = newname.to_str().ok_or(Errno::EINVAL)?;
        for candidate in [name, newname] {
            if candidate.is_empty()
                || candidate.contains('/')
                || candidate == "."
                || candidate == ".."
            {
                return Err(Errno::EINVAL);
            }
        }
        if flags.contains(RenameFlags::RENAME_EXCHANGE)
            || flags.contains(RenameFlags::RENAME_WHITEOUT)
        {
            return Err(Errno::EINVAL);
        }
        let old_rel = join_rel(&old_parent_rel, name);
        let new_rel = join_rel(&new_parent_rel, newname);
        if old_rel.is_empty()
            || new_rel.is_empty()
            || is_state_path(&old_rel)
            || is_state_path(&new_rel)
        {
            return Err(Errno::EPERM);
        }
        let noreplace = flags.contains(RenameFlags::RENAME_NOREPLACE);

        let Some(src_meta) = self.node_meta(&old_rel) else {
            return Err(Errno::ENOENT);
        };
        let src_is_dir = src_meta.is_dir;
        // Attribute replies use the live size of an open write handle: a
        // rename can arrive before the write is released/uploaded, and a
        // stale zero-size attr makes the kernel cache an empty file.
        let src_size = if src_is_dir {
            src_meta.size
        } else {
            // A close/release can be mid-flight (handle removed, finalize not
            // yet done) when the rename lands. The backing file is written
            // synchronously, so its length is the authoritative local size.
            let mut size = self.effective_size(&old_rel, src_meta.size);
            if let Ok(meta) = std::fs::metadata(self.to_abs(&old_rel))
                && meta.file_type().is_file()
            {
                size = size.max(meta.len());
            }
            size
        };

        if old_rel == new_rel {
            if noreplace {
                return Err(Errno::EEXIST);
            }
            return Ok(()); // rename(2) onto itself is a successful no-op
        }
        // Renaming a folder into its own subtree is invalid.
        if src_is_dir && new_rel.starts_with(&format!("{old_rel}/")) {
            return Err(Errno::EINVAL);
        }

        let _mutation = self
            .store
            .begin_local_mutation(&[old_rel.as_str(), new_rel.as_str()]);

        // Destination handling per rename(2): a file replaces a file, a
        // directory replaces an EMPTY directory, anything else is an error.
        // The replaced destination is mirrored as a remote delete — queued
        // together with the rename (record_overwrite), so the engine can never
        // drain the delete without seeing the inbound rename.
        let mut replaced = false;
        if let Some(dst) = self.node_meta(&new_rel) {
            if noreplace {
                return Err(Errno::EEXIST);
            }
            if dst.is_dir && !src_is_dir {
                return Err(Errno::EISDIR);
            }
            if src_is_dir && !dst.is_dir {
                return Err(Errno::ENOTDIR);
            }
            if src_is_dir && dst.is_dir && !self.dir_is_empty(&new_rel) {
                return Err(Errno::ENOTEMPTY);
            }
            replaced = true;
            // Fds open on the replaced destination keep the old inode
            // readable, but their writes must not land on the incoming path.
            self.lock_handles().discard_writes(&new_rel);
            self.clear_pending_size(&new_rel);
            self.lock_state().overlay.remove(&new_rel);
            let abs = self.to_abs(&new_rel);
            if dst.is_dir {
                let _ = std::fs::remove_dir(&abs);
                self.store.forget_tree(&new_rel);
            } else {
                let _ = std::fs::remove_file(&abs);
                self.store.forget(&new_rel);
            }
        }

        // 1. Move the backing content (hydrated or write-created). A pure
        //    placeholder has none — its content arrives by path later.
        let from = self.to_abs(&old_rel);
        let to = self.to_abs(&new_rel);
        let source_had_backing = from.exists();
        if source_had_backing {
            if let Some(parent) = to.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            std::fs::rename(&from, &to).map_err(|error| {
                eprintln!("vfs: backing rename failed: {old_rel} -> {new_rel}: {error}");
                Errno::EIO
            })?;
        }

        // 2. Overlay: re-key this entry and any children to the new prefix
        //    (same inodes, so kernel dentries stay valid). A snapshot-backed
        //    source gets an overlay alias under its ORIGINAL inode: the kernel
        //    has already renamed the dentry and keeps resolving that inode,
        //    which must now map to the new path.
        let src_mode = self.node_mode(&old_rel);
        let src_ino = self.ino_for_attr(&old_rel);
        {
            let mut state = self.lock_state();
            // A rename replaces the marker of any path it touches; directory
            // moves shift markers for files below the old prefix.
            state.pending_renames.remove(&old_rel);
            state.pending_renames.remove(&new_rel);
            if src_is_dir {
                let prefix = format!("{old_rel}/");
                let moved: Vec<(String, String)> = state.pending_renames.drain().collect();
                for (dest, source) in moved {
                    let rekey = |path: &str| {
                        if path == old_rel {
                            Some(new_rel.to_owned())
                        } else {
                            path.strip_prefix(&prefix)
                                .map(|rest| format!("{new_rel}/{rest}"))
                        }
                    };
                    let dest = rekey(&dest).unwrap_or(dest);
                    let source = rekey(&source).unwrap_or(source);
                    state.pending_renames.insert(dest, source);
                }
            }
            let had_source = state
                .overlay
                .rekey(&old_rel, &new_rel, src_is_dir, Self::now_secs());
            // Retired aliases (snapshot covered the path) are not in `by_rel`;
            // the kernel still holds them from create/open.
            state.overlay.rekey_aliases(&old_rel, &new_rel, src_is_dir);
            // The kernel may hold the snapshot inode for the source path
            // instead of (or in addition to) an overlay inode. Both must keep
            // resolving to the new path or a getattr/read lands back on the
            // old snapshot row (regression: immediate stat after revision
            // rename intermittently reported the pre-write size).
            if let Some(tree_ino) = self.tree.ino_of_opt(&old_rel) {
                state.overlay.alias(tree_ino, &new_rel);
            }
            if !had_source {
                state.overlay.insert(
                    &new_rel,
                    WriteEntry {
                        ino: src_ino,
                        size: src_size,
                        mtime: Self::now_secs(),
                        mode: src_mode,
                        is_dir: src_is_dir,
                    },
                );
            }
            if !src_is_dir && !source_had_backing {
                // The source was a pure placeholder: the destination still
                // carries the replaced row (or no row) until the engine
                // applies the rename. Keep reads from hydrating that stale
                // row; see `wait_for_backing`.
                state
                    .pending_renames
                    .insert(new_rel.clone(), old_rel.clone());
            }
        }

        // 3. Queue the remote work. An overwrite-rename queues the destination
        //    delete and the rename atomically.
        let moved_handles = self.lock_handles().rekey(&old_rel, &new_rel, src_is_dir);
        for (from, to, tracked) in moved_handles {
            if tracked {
                // Eviction protection follows the fd to its new path
                // (AGENT.md: open files are never evicted).
                self.store.add_open_handle(&to);
                self.store.remove_open_handle(&from);
            }
        }
        let moved_size = {
            let mut state = self.lock_state();
            state.pending_sizes.remove(&old_rel)
        };
        if let Some(size) = moved_size {
            self.set_pending_size(&new_rel, size);
        }
        if replaced {
            self.store.record_overwrite(&new_rel, &old_rel, &new_rel);
        } else {
            self.store.record_rename(&old_rel, &new_rel);
        }
        Ok(())
    }

    /// Filesystem statistics for the backing filesystem: placeholder sizes are
    /// remote sizes, not local usage, so the cache directory is the honest
    /// answer for `df` and for installers that refuse a 0-byte filesystem.
    /// Never answers zeros.
    fn statfs_data(&self) -> StatfsData {
        if let Some(stats) = self
            .backing_dir
            .ancestors()
            .find_map(statvfs_for)
            .or_else(|| self.state_dir.ancestors().find_map(statvfs_for))
        {
            return statfs_from_unix(&stats);
        }
        synthetic_statfs()
    }
}

/// Reports whether `rel` is the state proxy or below it. The placeholder view
/// never accepts writes into engine state.
fn is_state_path(rel: &str) -> bool {
    rel == STATE_PROXY || rel.starts_with(&format!("{STATE_PROXY}/"))
}

/// Reports whether any ancestor path of `rel` is in `kept`.
///
/// Used when an overlay directory shadow must survive reconciliation: its
/// live overlay children must stay visible too.
fn has_kept_ancestor(rel: &str, kept: &std::collections::HashSet<String>) -> bool {
    let mut end = rel.len();
    while let Some(index) = rel[..end].rfind('/') {
        end = index;
        if kept.contains(&rel[..end]) {
            return true;
        }
    }
    false
}

/// Regular-file `mknod` behaves like `create`; every other node type is a
/// special file and is refused (symlinks, FIFOs, sockets, devices).
pub(crate) fn is_regular_mknod(mode: u32) -> bool {
    mode & libc::S_IFMT == libc::S_IFREG
}

fn unix_time(seconds: i64) -> SystemTime {
    if seconds > 0 {
        UNIX_EPOCH + Duration::from_secs(seconds as u64)
    } else {
        UNIX_EPOCH
    }
}

fn time_or_now(time: TimeOrNow) -> i64 {
    match time {
        TimeOrNow::SpecificTime(time) => time
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0),
        TimeOrNow::Now => PdsFs::now_secs(),
    }
}

fn set_file_mode(path: &Path, mode: u32) {
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode & 0o777));
}

fn set_file_times(path: &Path, atime: i64, mtime: i64) {
    use std::ffi::CString;

    let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
        return;
    };
    let times = [
        libc::timespec {
            tv_sec: atime.max(0) as libc::time_t,
            tv_nsec: 0,
        },
        libc::timespec {
            tv_sec: mtime.max(0) as libc::time_t,
            tv_nsec: 0,
        },
    ];
    unsafe {
        libc::utimensat(libc::AT_FDCWD, path.as_ptr(), times.as_ptr(), 0);
    }
}

fn statvfs_for(path: &Path) -> Option<libc::statvfs> {
    use std::ffi::CString;
    use std::mem::MaybeUninit;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut output = MaybeUninit::<libc::statvfs>::uninit();
    if unsafe { libc::statvfs(c_path.as_ptr(), output.as_mut_ptr()) } == 0 {
        Some(unsafe { output.assume_init() })
    } else {
        None
    }
}

fn clamp_u32(value: u64) -> u32 {
    value.min(u64::from(u32::MAX)) as u32
}

fn statfs_from_unix(stats: &libc::statvfs) -> StatfsData {
    StatfsData {
        blocks: stats.f_blocks.max(1),
        bfree: stats.f_bfree,
        bavail: stats.f_bavail.max(1),
        files: stats.f_files.max(1),
        ffree: stats.f_ffree,
        bsize: clamp_u32(stats.f_bsize.max(1)),
        namelen: clamp_u32(stats.f_namemax.max(255)),
        frsize: clamp_u32(stats.f_frsize.max(1)),
    }
}

fn synthetic_statfs() -> StatfsData {
    const BLOCK: u32 = 4096;
    let blocks = SYNTHETIC_STATFS_BYTES / u64::from(BLOCK);
    StatfsData {
        blocks,
        bfree: blocks,
        bavail: blocks,
        files: 1_000_000,
        ffree: 1_000_000,
        bsize: BLOCK,
        namelen: 255,
        frsize: BLOCK,
    }
}

impl fuser::Filesystem for PdsFs {
    fn init(&mut self, _request: &Request, _config: &mut KernelConfig) -> io::Result<()> {
        // Prime the tree so the mount is browsable immediately.
        self.refresh();
        Ok(())
    }

    fn destroy(&mut self) {
        // The session is going away; never leave a FUSE thread waiting for a
        // hydration that can no longer complete.
        self.waits_cancelled.store(true, Ordering::Release);
    }

    fn lookup(&self, _request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        match self.lookup_entry(parent, name) {
            Ok((_ino, attr)) => reply.entry(&TTL, &attr, Generation(0)),
            Err(error) => reply.error(error),
        }
    }

    fn getattr(&self, _request: &Request, ino: INodeNo, fh: Option<FileHandle>, reply: ReplyAttr) {
        match self.getattr_entry(ino, fh) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(error) => reply.error(error),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn setattr(
        &self,
        _request: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<fuser::BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        match self.setattr_entry(ino, mode, uid, gid, size, atime, mtime, fh) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(error) => reply.error(error),
        }
    }

    fn readlink(&self, _request: &Request, _ino: INodeNo, reply: ReplyData) {
        // Special files are never followed or served through the mount.
        reply.error(Errno::ENOENT);
    }

    fn mknod(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _rdev: u32,
        reply: ReplyEntry,
    ) {
        if !is_regular_mknod(mode) {
            return reply.error(Errno::EPERM);
        }
        match self.create_node(parent, name, mode, umask, false) {
            Ok((_fh, _ino, attr)) => reply.entry(&TTL, &attr, Generation(0)),
            Err(error) => reply.error(error),
        }
    }

    fn mkdir(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        reply: ReplyEntry,
    ) {
        match self.mkdir_entry(parent, name, mode, umask) {
            Ok((_ino, attr)) => reply.entry(&TTL, &attr, Generation(0)),
            Err(error) => reply.error(error),
        }
    }

    fn unlink(&self, _request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        match self.unlink_entry(parent, name) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn rmdir(&self, _request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        match self.rmdir_entry(parent, name) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn symlink(
        &self,
        _request: &Request,
        _parent: INodeNo,
        _link_name: &OsStr,
        _target: &Path,
        reply: ReplyEntry,
    ) {
        // Symlinks are special files: never followed, created, or uploaded.
        reply.error(Errno::EPERM);
    }

    fn rename(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        match self.rename_entry(parent, name, newparent, newname, flags) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(error),
        }
    }

    fn link(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _newparent: INodeNo,
        _newname: &OsStr,
        reply: ReplyEntry,
    ) {
        // Hard links are not supported by the Drive model; nlink > 1 is
        // materialized as independent regular files by the engine.
        reply.error(Errno::EPERM);
    }

    fn open(&self, _request: &Request, ino: INodeNo, flags: OpenFlags, reply: fuser::ReplyOpen) {
        match self.open_entry(ino, flags) {
            Ok(fh) => reply.opened(fh, FopenFlags::empty()),
            Err(error) => reply.error(error),
        }
    }

    fn read(
        &self,
        _request: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: ReplyData,
    ) {
        match self.read_entry(ino, fh, offset, size) {
            Ok(data) => reply.data(&data),
            Err(error) => reply.error(error),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn write(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: ReplyWrite,
    ) {
        match self.write_entry(fh, offset, data) {
            Ok(written) => reply.written(written),
            Err(error) => reply.error(error),
        }
    }

    fn flush(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _lock_owner: fuser::LockOwner,
        reply: ReplyEmpty,
    ) {
        // Sync only; the upload happens on release (final close) or fsync.
        // Flush fires before every close — uploading here would make
        // `echo x > f` upload twice.
        self.flush_entry(fh);
        reply.ok();
    }

    fn release(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.release_entry(fh);
        reply.ok();
    }

    fn fsync(
        &self,
        _request: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        self.fsync_entry(fh);
        reply.ok();
    }

    fn opendir(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _flags: OpenFlags,
        reply: fuser::ReplyOpen,
    ) {
        reply.opened(FileHandle(0), FopenFlags::empty());
    }

    fn readdir(
        &self,
        _request: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let entries = match self.readdir_entries(ino) {
            Ok(entries) => entries,
            Err(error) => return reply.error(error),
        };
        for (index, entry) in entries.iter().enumerate().skip(offset as usize) {
            if reply.add(entry.ino, (index + 1) as u64, entry.kind, &entry.name) {
                break; // buffer full; the kernel re-asks from this offset
            }
        }
        reply.ok();
    }

    fn releasedir(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn fsyncdir(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        reply.ok();
    }

    fn statfs(&self, _request: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let stats = self.statfs_data();
        reply.statfs(
            stats.blocks,
            stats.bfree,
            stats.bavail,
            stats.files,
            stats.ffree,
            stats.bsize,
            stats.namelen,
            stats.frsize,
        );
    }

    fn setxattr(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _name: &OsStr,
        _value: &[u8],
        _flags: i32,
        _position: u32,
        reply: ReplyEmpty,
    ) {
        reply.error(Errno::ENODATA);
    }

    fn getxattr(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _name: &OsStr,
        _size: u32,
        reply: ReplyXattr,
    ) {
        reply.error(Errno::ENODATA);
    }

    fn listxattr(&self, _request: &Request, _ino: INodeNo, size: u32, reply: ReplyXattr) {
        // No extended attributes. `size == 0` is the size query; when the
        // kernel supplies a buffer the answer must be the (empty) data itself
        // — replying with the size form here makes the kernel fail the caller
        // with EIO (e.g. every `ls -l` entry).
        if size == 0 {
            reply.size(0);
        } else {
            reply.data(&[]);
        }
    }

    fn removexattr(&self, _request: &Request, _ino: INodeNo, _name: &OsStr, reply: ReplyEmpty) {
        reply.error(Errno::ENODATA);
    }

    fn access(
        &self,
        _request: &Request,
        _ino: INodeNo,
        _mask: fuser::AccessFlags,
        reply: ReplyEmpty,
    ) {
        // We report 0644/0755 owned by the user; let it pass.
        reply.ok();
    }

    fn create(
        &self,
        _request: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        match self.create_node(parent, name, mode, umask, true) {
            Ok((fh, _ino, attr)) => {
                let fh = fh.unwrap_or(FileHandle(0));
                reply.created(&TTL, &attr, Generation(0), fh, FopenFlags::empty());
            }
            Err(error) => reply.error(error),
        }
    }
}

#[cfg(test)]
mod tests;
