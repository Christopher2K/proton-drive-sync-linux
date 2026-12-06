//! Keep-both conflict path selection and remote/local copy workflows.
//!
//! This is the Rust port of the current Go F7 behavior:
//!
//! * `conflict::Name` (already ported in [`crate::domain::conflict`]) builds
//!   `name (conflict YYYY-MM-DD HHmm).ext` in UTC.
//! * Dedup is existence-based against both the visible path and the state DB,
//!   advancing monotonically to `… (2)`, `… (3)`, and never overwriting an
//!   existing user file, a skewed-clock conflict copy, or another conflict.
//! * A remote node that collides with local content renames the *local* item
//!   aside and rekeys its row subtree. The local row keeps its identity when it
//!   belongs to the remote; a same-UID type change drops the remote identity so
//!   the displaced content re-uploads as a new node.
//! * A dirty upload whose remote head moved keeps the remote head locally as a
//!   fresh conflict copy (`download_remote_head_as_conflict`).
//! * A 409 "revision is no longer up to date" parks the row as
//!   `remote_conflicted`; the next remote event that lands content clears the
//!   parking through [`clear_upload_blocks`].
//!
//! No shared state/domain/store code is modified: every operation goes through
//! the existing [`StateDb`] queries, the [`Store`] surface, and the
//! [`RemoteGateway`] seam owned by `remote_events`.

use std::{
    fs::{self, File, FileTimes},
    io,
    os::unix::{fs::FileTypeExt, fs::PermissionsExt},
    path::{Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

use chrono::{DateTime, Utc};
use sha1::{Digest, Sha1};

use crate::{
    domain::{clock::Clock, conflict, path::to_abs},
    sidecar::{Error as SidecarError, Node, NodeKind},
    state::db::{
        ErroredUpload, Move, NodeKind as DbNodeKind, NodeRow, StateDb, StateError, SyncState,
        like_under,
    },
    store::Store,
};

use super::remote_events::{RemoteError, RemoteGateway, RemoteObserver};

/// Rich text for one conflict copy created by the remote pipeline.
pub const CONFLICT_DETAIL_PREFIX: &str = "kept both; local copy renamed to ";

/// Error surface for conflict workflows.
#[derive(Debug, thiserror::Error)]
pub enum ConflictError {
    #[error("state: {0}")]
    State(#[from] StateError),
    #[error("I/O: {0}")]
    Io(#[from] io::Error),
    #[error("sidecar: {0}")]
    Sidecar(#[from] SidecarError),
}

impl From<ConflictError> for RemoteError {
    fn from(error: ConflictError) -> Self {
        match error {
            ConflictError::State(error) => RemoteError::State(error),
            ConflictError::Io(error) => RemoteError::Io(error),
            ConflictError::Sidecar(error) => RemoteError::from_sidecar(error),
        }
    }
}

/// What the sync pipeline must do with an on-disk entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalEntry {
    Directory,
    File,
    Missing,
}

/// Classifies a local entry without following symlinks.
///
/// The second value names a skipped special file (`symbolic link`, `FIFO`, …),
/// matching the Go `classifyLocalEntry` contract.
pub fn classify_local_entry(path: &Path) -> (LocalEntry, Option<&'static str>) {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(_) => return (LocalEntry::Missing, None),
    };
    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        (LocalEntry::Missing, Some("symbolic link"))
    } else if file_type.is_dir() {
        (LocalEntry::Directory, None)
    } else if file_type.is_file() {
        (LocalEntry::File, None)
    } else if file_type.is_fifo() {
        (LocalEntry::Missing, Some("FIFO"))
    } else if file_type.is_socket() {
        (LocalEntry::Missing, Some("socket"))
    } else if file_type.is_block_device() {
        (LocalEntry::Missing, Some("block device"))
    } else if file_type.is_char_device() {
        (LocalEntry::Missing, Some("character device"))
    } else {
        (LocalEntry::Missing, Some("special file"))
    }
}

/// Reports whether a path is a regular file (following symlinks, like Go's
/// `isRegularFile`).
pub fn is_regular_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|meta| meta.is_file())
        .unwrap_or(false)
}

/// Streams a file and returns `(hex sha1, byte length)`.
pub fn sha1_file(path: &Path) -> io::Result<(String, u64)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha1::new();
    let mut size = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        use std::io::Read;
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
    Ok((hex_lower(&hasher.finalize()), size))
}

/// Reports whether on-disk content differs from the row's recorded hash.
///
/// Unreadable content is treated as *not* diverged, matching Go: a permission
/// error must never make a remote delete destroy the row and filesystem.
pub fn local_content_diverged(row: &NodeRow, abs: &Path) -> bool {
    match sha1_file(abs) {
        Ok((sha, _)) => row.sha1.as_deref() != Some(sha.as_str()),
        Err(_) => false,
    }
}

/// Applies remote mtime then mode to an installed file.
///
/// Times are set first: a restrictive mode would block the write-open.
#[allow(dead_code)]
pub fn apply_file_metadata(path: &Path, mtime: Option<i64>, mode: Option<u32>) -> io::Result<()> {
    if let Some(mtime) = mtime {
        let when = UNIX_EPOCH + Duration::from_secs(mtime.max(0) as u64);
        let times = FileTimes::new().set_accessed(when).set_modified(when);
        File::options().write(true).open(path)?.set_times(times)?;
    }
    if let Some(mode) = mode {
        fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o777))?;
    }
    Ok(())
}

/// Builds the F7 conflict path at `at`, deduped against disk *and* DB.
///
/// The search starts at the stamped name and then monotonically advances
/// through `… (2)`, `… (3)`, …; a candidate is accepted only when neither the
/// content path nor a state row exists.
pub fn free_conflict_rel_at(
    db: &StateDb,
    content_root: &Path,
    rel: &str,
    at: DateTime<Utc>,
) -> Result<String, ConflictError> {
    let name = path_name(rel);
    let stamped = conflict::name(name, at);
    let mut candidate = stamped.clone();
    let mut counter = 2u32;
    loop {
        let candidate_rel = sibling(rel, &candidate);
        let on_disk = match fs::symlink_metadata(to_abs(content_root, &candidate_rel)) {
            Ok(_) => true,
            Err(error) => error.kind() != io::ErrorKind::NotFound,
        };
        if !on_disk && db.node_by_path(&candidate_rel)?.is_none() {
            return Ok(candidate_rel);
        }
        candidate = with_suffix_before_ext(&stamped, &format!(" ({counter})"));
        counter += 1;
    }
}

/// Computes the conflict path for `rel` using the supplied clock.
#[allow(dead_code)]
pub fn free_conflict_rel(
    db: &StateDb,
    content_root: &Path,
    rel: &str,
    clock: &dyn Clock,
) -> Result<String, ConflictError> {
    free_conflict_rel_at(db, content_root, rel, clock.now())
}

/// Moves one local file aside as a pending upload (Go `renameForConflict`).
///
/// Used when an incoming remote update meets local content that diverged. The
/// remote node keeps `rel`; the local bytes survive under the conflict name and
/// re-upload as a new node. This variant does not touch the remote name (the
/// original remote node is not the displaced item).
pub fn move_local_aside(
    db: &StateDb,
    content_root: &Path,
    rel: &str,
    at: DateTime<Utc>,
) -> Result<String, ConflictError> {
    let new_rel = free_conflict_rel_at(db, content_root, rel, at)?;
    let from = to_abs(content_root, rel);
    let to = to_abs(content_root, &new_rel);
    ensure_parent(&to)?;
    match fs::rename(&from, &to) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }

    if let Some(mut row) = db.node_by_path(rel)? {
        db.remove_node(rel)?;
        row.local_path = new_rel.clone();
        row.name = path_name(&new_rel).to_string();
        row.node_uid = format!("pending:{new_rel}");
        row.sync_state = SyncState::Dirty;
        if let Ok((sha, size)) = sha1_file(&to) {
            row.sha1 = Some(sha);
            row.size = Some(size as i64);
        }
        if let Ok(metadata) = fs::metadata(&to)
            && let Ok(modified) = metadata.modified()
            && let Ok(since) = modified.duration_since(UNIX_EPOCH)
        {
            row.mtime = Some(since.as_secs() as i64);
        }
        db.upsert_node(&row)?;
    }
    Ok(new_rel)
}

/// Renames a local item (and tracked subtree) aside for an incoming remote
/// node, rekeying the DB in one transaction (Go `renameLocalForConflict`).
///
/// A local row that already belongs to the remote keeps its UID and is renamed
/// remotely too, so history survives. A same-UID type change drops the remote
/// identity (`pending:`) so the displaced content uploads as a new node.
#[allow(clippy::too_many_arguments)]
pub async fn displace_local_path<G, O>(
    db: &StateDb,
    content_root: &Path,
    store: Option<&Store>,
    gateway: &G,
    observer: &mut O,
    rel: &str,
    incoming_uid: &str,
    at: DateTime<Utc>,
) -> Result<String, ConflictError>
where
    G: RemoteGateway,
    O: RemoteObserver,
{
    let new_rel = free_conflict_rel_at(db, content_root, rel, at)?;
    let from = to_abs(content_root, rel);
    let to = to_abs(content_root, &new_rel);
    ensure_parent(&to)?;
    match fs::rename(&from, &to) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }

    let mut rows = db.nodes_under(&like_under(rel))?;
    if let Some(row) = db.node_by_path(rel)? {
        rows.push(row);
    }
    let new_name = path_name(&new_rel);
    let mut moves = Vec::with_capacity(rows.len());
    for mut row in rows {
        let old_path = row.local_path.clone();
        let was_root = old_path == rel;
        if was_root {
            row.local_path = new_rel.clone();
            row.name = new_name.to_string();
        } else {
            row.local_path = format!("{new_rel}/{}", &old_path[rel.len() + 1..]);
        }
        if row.sync_state != SyncState::Synced {
            row.sync_state = SyncState::Dirty;
        }
        moves.push(Move { old: old_path, row });
    }
    if !moves.is_empty() {
        db.rekey(&moves)?;
    }

    if let Some(mut row) = db.node_by_path(&new_rel)? {
        if row.node_uid == incoming_uid {
            row.node_uid = format!("pending:{new_rel}");
            row.sync_state = SyncState::Dirty;
            db.upsert_node(&row)?;
        } else if !row.node_uid.starts_with("pending:") {
            if let Err(error) = gateway.rename_node(&row.node_uid, new_name).await {
                observer.note(&format!(
                    "{new_rel}: remote rename for conflict failed; local copy kept ({error})"
                ));
            }
        } else {
            row.node_uid = format!("pending:{new_rel}");
            row.sync_state = SyncState::Dirty;
            db.upsert_node(&row)?;
        }
    }

    if let Some(store) = store {
        store.forget_tree(rel);
        register_backing(db, content_root, store, &new_rel)?;
    }
    observer.rekey_local_inodes(rel, &new_rel);
    observer.note(&format!(
        "local item renamed aside for conflict: {rel} -> {new_rel}"
    ));
    Ok(new_rel)
}

/// Downloads the current remote head to a fresh conflict sibling and tracks it
/// as a dirty pending node (Go `downloadRemoteHeadAsConflict`).
///
/// The gateway is responsible for installing verified bytes at the supplied
/// root-relative path; this function applies metadata, hashes the result, and
/// writes the pending row.
#[allow(clippy::too_many_arguments)]
#[allow(dead_code)]
pub async fn download_remote_head_as_conflict<G, O>(
    db: &StateDb,
    content_root: &Path,
    gateway: &G,
    observer: &mut O,
    rel: &str,
    row: &NodeRow,
    node: &Node,
    at: DateTime<Utc>,
) -> Result<String, ConflictError>
where
    G: RemoteGateway,
    O: RemoteObserver,
{
    let conflict_rel = fresh_conflict_rel(db, content_root, gateway, rel, row, at).await?;
    let abs = to_abs(content_root, &conflict_rel);
    ensure_parent(&abs)?;
    gateway.download_file(&node.uid, &conflict_rel).await?;
    apply_file_metadata(&abs, node.mtime, None)?;
    let (sha, size) = sha1_file(&abs)?;
    let parent = row.parent_uid.clone().or_else(|| node.parent_uid.clone());
    let pending = NodeRow {
        local_path: conflict_rel.clone(),
        node_uid: format!("pending:{conflict_rel}"),
        parent_uid: parent,
        name: path_name(&conflict_rel).to_string(),
        kind: DbNodeKind::File,
        size: Some(size as i64),
        sha1: Some(sha),
        mtime: node.mtime,
        mode: None,
        sync_state: SyncState::Dirty,
        pinned: false,
        synced_sha1: None,
    };
    db.upsert_node(&pending)?;
    observer.conflict(
        rel,
        &format!("remote head saved as {conflict_rel}; local edit will re-upload"),
    );
    Ok(conflict_rel)
}

/// Picks a conflict path next to `rel`, deduped locally and (best effort)
/// against remote sibling names (Go `freshConflictRel`).
#[allow(dead_code)]
pub async fn fresh_conflict_rel<G>(
    db: &StateDb,
    content_root: &Path,
    gateway: &G,
    rel: &str,
    row: &NodeRow,
    at: DateTime<Utc>,
) -> Result<String, ConflictError>
where
    G: RemoteGateway,
{
    let local_rel = free_conflict_rel_at(db, content_root, rel, at)?;
    if let Some(parent_uid) = row.parent_uid.as_deref() {
        let wanted = path_name(&local_rel);
        if let Ok(available) = gateway.get_available_name(parent_uid, wanted).await
            && available != wanted
        {
            let remote_rel = sibling(rel, &available);
            let missing_on_disk = matches!(
                fs::symlink_metadata(to_abs(content_root, &remote_rel)),
                Err(error) if error.kind() == io::ErrorKind::NotFound
            );
            if missing_on_disk && db.node_by_path(&remote_rel)?.is_none() {
                return Ok(remote_rel);
            }
        }
    }
    Ok(local_rel)
}

/// Frees `rel` for an incoming remote node, displacing any local collision
/// (Go `clearRemotePath`).
///
/// Returns the conflict path when a local item was moved aside.
#[allow(clippy::too_many_arguments)]
pub async fn clear_remote_path<G, O>(
    db: &StateDb,
    content_root: &Path,
    store: Option<&Store>,
    gateway: &G,
    observer: &mut O,
    node: &Node,
    rel: &str,
    relocating: bool,
    at: DateTime<Utc>,
) -> Result<Option<String>, ConflictError>
where
    G: RemoteGateway,
    O: RemoteObserver,
{
    if let Some(row) = db.node_by_path(rel)?
        && row.node_uid == node.uid
    {
        return Ok(None); // this IS the node: a normal update in place
    }
    let abs = to_abs(content_root, rel);
    let (existing_kind, _) = classify_local_entry(&abs);
    let type_clash = if node.kind == NodeKind::Folder {
        existing_kind == LocalEntry::File
    } else {
        existing_kind == LocalEntry::Directory
    };
    let dest_taken = relocating && fs::symlink_metadata(&abs).is_ok();
    let row_clash = db.node_by_path(rel)?.is_some();
    if row_clash || type_clash || dest_taken {
        let conflict = displace_local_path(
            db,
            content_root,
            store,
            gateway,
            observer,
            rel,
            &node.uid,
            at,
        )
        .await?;
        observer.conflict(rel, &format!("{CONFLICT_DETAIL_PREFIX}{conflict}"));
        return Ok(Some(conflict));
    }
    Ok(None)
}

/// Clears every failure state that parks a node's upload queue.
pub fn clear_upload_blocks(db: &StateDb, rel: &str) -> Result<(), StateError> {
    db.clear_upload_failures(rel)?;
    db.set_remote_conflicted(rel, false)
}

/// Parks a stale-base upload as a remote conflict, unless the row is a
/// never-uploaded `pending:` node (Go `isRevisionConflict` precondition).
///
/// Returns `true` when the row was parked.
#[allow(dead_code)]
pub fn park_stale_base(db: &StateDb, rel: &str) -> Result<bool, StateError> {
    let Some(row) = db.node_by_path(rel)? else {
        return Ok(false);
    };
    if row.node_uid.starts_with("pending:") {
        return Ok(false);
    }
    db.set_remote_conflicted(rel, true)?;
    Ok(true)
}

/// Recognises the sidecar's stale-base revision conflict (code 1005 or the
/// API's "no longer up to date" message).
#[allow(dead_code)]
pub fn is_revision_conflict(code: i64, message: &str) -> bool {
    code == crate::sidecar::ERR_CODE_CONFLICT
        || message.to_lowercase().contains("no longer up to date")
}

/// Reads the Inbox's parked-conflict paths in stable order.
pub fn parked_conflicts(db: &StateDb) -> Result<Vec<String>, StateError> {
    let mut paths = db.remote_conflicted_paths()?;
    paths.sort();
    Ok(paths)
}

/// Reads the Inbox's errored uploads in stable order.
#[allow(dead_code)]
pub fn errored_uploads(db: &StateDb) -> Result<Vec<ErroredUpload>, StateError> {
    db.errored_uploads()
}

fn register_backing(
    db: &StateDb,
    content_root: &Path,
    store: &Store,
    root_rel: &str,
) -> Result<(), StateError> {
    for child in db.nodes_under(&like_under(root_rel))? {
        let abs = to_abs(content_root, &child.local_path);
        if is_regular_file(&abs) {
            store.set_backing(&child.local_path, &abs.to_string_lossy());
        }
    }
    let abs = to_abs(content_root, root_rel);
    if is_regular_file(&abs) {
        store.set_backing(root_rel, &abs.to_string_lossy());
    }
    Ok(())
}

fn path_name(rel: &str) -> &str {
    rel.rsplit('/').next().unwrap_or(rel)
}

fn sibling(rel: &str, name: &str) -> String {
    match rel.rfind('/') {
        Some(index) => format!("{}{name}", &rel[..=index]),
        None => name.to_string(),
    }
}

fn with_suffix_before_ext(name: &str, suffix: &str) -> String {
    match name.rfind('.') {
        Some(index) if index > 0 => {
            format!("{}{suffix}{}", &name[..index], &name[index..])
        }
        _ => format!("{name}{suffix}"),
    }
}

fn ensure_parent(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Convenience alias used by callers that build paths from the sync root.
#[allow(dead_code)]
pub fn conflict_path(content_root: &Path, rel: &str) -> PathBuf {
    to_abs(content_root, rel)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::clock::TestClock,
        engine::remote_events::DownloadDisposition,
        sidecar::NodeKind,
        state::db::{NodeRow, SyncState},
    };
    use chrono::TimeZone;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use tempfile::tempdir;

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 10, 23, 14, 5, 0).unwrap()
    }

    fn sha(bytes: &[u8]) -> String {
        hex_lower(&Sha1::digest(bytes))
    }

    fn row(rel: &str, uid: &str, sha: &str) -> NodeRow {
        NodeRow {
            local_path: rel.into(),
            node_uid: uid.into(),
            parent_uid: Some("root".into()),
            name: path_name(rel).into(),
            kind: DbNodeKind::File,
            size: None,
            sha1: Some(sha.into()),
            mtime: None,
            mode: None,
            sync_state: SyncState::Synced,
            pinned: false,
            synced_sha1: Some(sha.into()),
        }
    }

    struct Gateway {
        nodes: Mutex<HashMap<String, Node>>,
        #[allow(dead_code)]
        available: Mutex<HashMap<String, String>>,
        renames: Mutex<Vec<(String, String)>>,
        content: Mutex<HashMap<String, Vec<u8>>>,
    }

    impl Gateway {
        fn new() -> Self {
            Self {
                nodes: Mutex::new(HashMap::new()),
                available: Mutex::new(HashMap::new()),
                renames: Mutex::new(Vec::new()),
                content: Mutex::new(HashMap::new()),
            }
        }
    }

    impl RemoteGateway for Gateway {
        fn get_node<'a>(
            &'a self,
            uid: &'a str,
        ) -> impl std::future::Future<Output = Result<Node, SidecarError>> + Send + 'a {
            let result =
                self.nodes.lock().unwrap().get(uid).cloned().ok_or_else(|| {
                    SidecarError::Rpc(crate::sidecar::RpcError::new(1099, "missing"))
                });
            async move { result }
        }

        async fn get_root(&self) -> Result<Node, SidecarError> {
            Ok(Node {
                uid: "root".into(),
                parent_uid: None,
                name: String::new(),
                kind: NodeKind::Folder,
                size: None,
                mtime: None,
                sha1: None,
                tree_event_scope_id: "scope".into(),
            })
        }

        async fn list_children(&self, _parent_uid: &str) -> Result<Vec<Node>, SidecarError> {
            Ok(Vec::new())
        }

        fn get_available_name<'a>(
            &'a self,
            parent_uid: &'a str,
            name: &'a str,
        ) -> impl std::future::Future<Output = Result<String, SidecarError>> + Send + 'a {
            let key = format!("{parent_uid}/{name}");
            let result = self
                .available
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or_else(|| name.to_string());
            async move { Ok(result) }
        }

        fn rename_node<'a>(
            &'a self,
            uid: &'a str,
            new_name: &'a str,
        ) -> impl std::future::Future<Output = Result<Node, SidecarError>> + Send + 'a {
            self.renames
                .lock()
                .unwrap()
                .push((uid.to_string(), new_name.to_string()));
            let node = self.nodes.lock().unwrap().get(uid).cloned().unwrap();
            async move { Ok(node) }
        }

        fn download_file<'a>(
            &'a self,
            uid: &'a str,
            _rel: &'a str,
        ) -> impl std::future::Future<Output = Result<DownloadDisposition, SidecarError>> + Send + 'a
        {
            let content = self.content.lock().unwrap().get(uid).cloned();
            async move {
                match content {
                    Some(_) => Ok(DownloadDisposition::Installed),
                    None => Err(SidecarError::Rpc(crate::sidecar::RpcError::new(
                        1099,
                        "no content",
                    ))),
                }
            }
        }
    }

    #[derive(Default)]
    struct Observer {
        conflicts: Vec<(String, String)>,
        notes: Vec<String>,
    }

    impl RemoteObserver for Observer {
        fn conflict(&mut self, rel: &str, detail: &str) {
            self.conflicts.push((rel.to_string(), detail.to_string()));
        }

        fn note(&mut self, message: &str) {
            self.notes.push(message.to_string());
        }
    }

    #[test]
    fn conflict_names_dedup_disk_and_db_and_never_overwrite() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        // A skewed-clock conflict copy already occupies the stamped name.
        fs::write(
            dir.path().join("hello (conflict 2026-10-23 1405).txt"),
            b"older",
        )
        .unwrap();
        // Another candidate exists only in the DB.
        let db_taken = "hello (conflict 2026-10-23 1405) (2).txt";
        db.upsert_node(&row(db_taken, "node-x", "abc")).unwrap();

        let picked = free_conflict_rel_at(&db, dir.path(), "hello.txt", at()).unwrap();
        assert_eq!(picked, "hello (conflict 2026-10-23 1405) (3).txt");
        // The search is stable across calls until a candidate is consumed.
        assert_eq!(
            free_conflict_rel_at(&db, dir.path(), "hello.txt", at()).unwrap(),
            picked
        );
    }

    #[test]
    fn move_local_aside_rekeys_row_as_pending_and_hashes_content() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        fs::write(dir.path().join("hello.txt"), b"local edit").unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", &sha(b"old")))
            .unwrap();

        let moved = move_local_aside(&db, dir.path(), "hello.txt", at()).unwrap();
        assert_eq!(moved, "hello (conflict 2026-10-23 1405).txt");
        assert!(!dir.path().join("hello.txt").exists());
        assert_eq!(fs::read(dir.path().join(&moved)).unwrap(), b"local edit");
        assert!(db.node_by_path("hello.txt").unwrap().is_none());
        let moved_row = db.node_by_path(&moved).unwrap().unwrap();
        assert_eq!(moved_row.node_uid, format!("pending:{moved}"));
        assert_eq!(moved_row.sync_state, SyncState::Dirty);
        assert_eq!(moved_row.sha1.as_deref(), Some(sha(b"local edit").as_str()));
    }

    #[test]
    fn stale_base_parking_ignores_pending_rows() {
        let db = StateDb::open_in_memory().unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", "abc"))
            .unwrap();
        assert!(park_stale_base(&db, "hello.txt").unwrap());
        assert!(db.is_remote_conflicted("hello.txt").unwrap());
        clear_upload_blocks(&db, "hello.txt").unwrap();
        assert!(!db.is_remote_conflicted("hello.txt").unwrap());

        let mut pending = row("draft.txt", "pending:draft.txt", "abc");
        pending.sync_state = SyncState::Dirty;
        db.upsert_node(&pending).unwrap();
        assert!(!park_stale_base(&db, "draft.txt").unwrap());
        assert!(!db.is_remote_conflicted("draft.txt").unwrap());
    }

    #[test]
    fn revision_conflict_classification_matches_go() {
        assert!(is_revision_conflict(1005, "conflict"));
        assert!(is_revision_conflict(
            1099,
            "POST /revisions 409 'Current revision is no longer up to date'"
        ));
        assert!(!is_revision_conflict(1099, "integrity check failed"));
    }

    #[tokio::test]
    async fn displace_moves_whole_subtree_and_keeps_identity() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        fs::create_dir_all(dir.path().join("Docs/sub")).unwrap();
        fs::write(dir.path().join("Docs/sub/a.txt"), b"a").unwrap();
        let mut folder = row("Docs", "node-docs", "");
        folder.kind = DbNodeKind::Folder;
        folder.sha1 = None;
        folder.synced_sha1 = None;
        db.upsert_node(&folder).unwrap();
        db.upsert_node(&row("Docs/sub/a.txt", "node-a", &sha(b"a")))
            .unwrap();

        let gateway = Gateway::new();
        gateway.nodes.lock().unwrap().insert(
            "node-docs".into(),
            Node {
                uid: "node-docs".into(),
                parent_uid: Some("root".into()),
                name: "Docs".into(),
                kind: NodeKind::Folder,
                size: None,
                mtime: None,
                sha1: None,
                tree_event_scope_id: "scope".into(),
            },
        );
        let mut observer = Observer::default();
        let moved = displace_local_path(
            &db,
            dir.path(),
            None,
            &gateway,
            &mut observer,
            "Docs",
            "node-new-folder",
            at(),
        )
        .await
        .unwrap();

        assert_eq!(moved, "Docs (conflict 2026-10-23 1405)");
        assert_eq!(
            fs::read(dir.path().join(&moved).join("sub/a.txt")).unwrap(),
            b"a"
        );
        let folder = db.node_by_path(&moved).unwrap().unwrap();
        let child = db
            .node_by_path(&format!("{moved}/sub/a.txt"))
            .unwrap()
            .unwrap();
        assert_eq!(folder.node_uid, "node-docs");
        assert_eq!(child.node_uid, "node-a");
        assert!(db.node_by_path("Docs").unwrap().is_none());
        // The displaced local node was renamed remotely too.
        assert_eq!(
            gateway.renames.lock().unwrap().as_slice(),
            &[(
                "node-docs".to_string(),
                "Docs (conflict 2026-10-23 1405)".to_string()
            )]
        );
    }

    #[test]
    fn clock_drives_conflict_stamp() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        assert_eq!(
            free_conflict_rel(&db, dir.path(), "report.pdf", &clock).unwrap(),
            "report (conflict 2026-10-23 1405).pdf"
        );
    }
}
