//! Event cursor, ancestors, remote upsert/delete, and remote rekey workflows.
//!
//! This module ports the current Go F6/F7 event application from
//! `engine-go/internal/engine/sync.go`:
//!
//! * A `drive.event` is applied in arrival order. The resume token is written
//!   only after the event's work completes, keyed by the event's own scope id
//!   (`event_cursor(scope_id)`), so a reconnect replays the event that was not
//!   fully applied.
//! * Auth (1001/1002) and transport failures return a deferred error and never
//!   advance the cursor; the caller buffers the event for replay. Other node
//!   fetch failures are treated as "node vanished" and skipped.
//! * `fast_forward` only advances the cursor. `tree_refresh` re-enumerates the
//!   remote tree and materializes missing/changed mirror content.
//! * Remote nodes are resolved by UID first. A rename/move rekeys the row (and
//!   a folder's whole subtree) in one DB transaction and moves the content
//!   after the transaction commits.
//! * Unknown ancestors are fetched and inserted parent-first so a child event
//!   that arrives before its moved parent still lands at the final path once
//!   the parent event arrives.
//! * Remote deletes hash local content first: a local edit inside the watcher
//!   debounce window keeps the local copy and clears upload parking instead of
//!   being destroyed.
//!
//! The module owns no actor, sidecar process, Store, or state code. It reaches
//! them through the existing query/Store seams and the
//! [`RemoteGateway`]/[`RemoteObserver`] traits, which the orchestrator wires to
//! the transfer/download and activity projections.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    future::Future,
    path::{Path, PathBuf},
};

use crate::{
    domain::{
        clock::Clock,
        path::{path_limit_reason, to_abs},
    },
    sidecar::{DriveEvent, Error as SidecarError, EventKind, Node, NodeKind, auth_error_code},
    state::db::{
        ErroredUpload, Move, NodeKind as DbNodeKind, NodeRow, StateDb, StateError, SyncState,
        like_under,
    },
    store::Store,
};

use super::conflicts::{
    LocalEntry, classify_local_entry, clear_remote_path, clear_upload_blocks,
    local_content_diverged, move_local_aside,
};

/// Result of asking the gateway to install a remote file.
///
/// The integration layer starts the sidecar download and returns
/// [`DownloadDisposition::Started`]; the event is buffered (cursor parked) and
/// replayed after `transfer.done`, when the installed final file makes the
/// gateway answer [`DownloadDisposition::Installed`] without a second transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadDisposition {
    /// Verified bytes are already installed at the destination.
    Installed,
    /// A download transfer was started; the event must be replayed after it
    /// completes.
    Started {
        /// Sidecar transfer id.
        transfer_id: String,
    },
}

/// Prefix for local-only rows that have not been uploaded yet.
#[allow(dead_code)]
pub const PENDING_PREFIX: &str = "pending:";

/// External Drive operations needed to apply events.
///
/// Implemented by the integration layer over the sidecar client. `download_file`
/// must install verified bytes at `content_root/<rel>` (the download workflow
/// owns retries, temp files, metadata, and row updates); this module calls it
/// only after deciding that the remote head must replace local content.
pub trait RemoteGateway: Send + Sync {
    fn get_node<'a>(
        &'a self,
        uid: &'a str,
    ) -> impl Future<Output = Result<Node, SidecarError>> + Send + 'a;

    fn get_root<'a>(&'a self) -> impl Future<Output = Result<Node, SidecarError>> + Send + 'a;

    fn list_children<'a>(
        &'a self,
        parent_uid: &'a str,
    ) -> impl Future<Output = Result<Vec<Node>, SidecarError>> + Send + 'a;

    #[allow(dead_code)]
    fn get_available_name<'a>(
        &'a self,
        parent_uid: &'a str,
        name: &'a str,
    ) -> impl Future<Output = Result<String, SidecarError>> + Send + 'a;

    fn rename_node<'a>(
        &'a self,
        node_uid: &'a str,
        new_name: &'a str,
    ) -> impl Future<Output = Result<Node, SidecarError>> + Send + 'a;

    fn download_file<'a>(
        &'a self,
        node_uid: &'a str,
        rel: &'a str,
    ) -> impl Future<Output = Result<DownloadDisposition, SidecarError>> + Send + 'a;
}

/// Side effects the workflow reports to the actor.
///
/// All methods are synchronous and short: the actor owns activity projection,
/// inode bookkeeping, and VFS snapshot publication. The default implementation
/// is a no-op (handy for focused tests).
pub trait RemoteObserver: Send {
    /// Reports a conflict copy that was kept.
    fn conflict(&mut self, _rel: &str, _detail: &str) {}

    /// Reports a remote path that cannot be represented locally.
    fn skipped(&mut self, _rel: &str, _detail: &str) {}

    /// Mirrors the watcher's inode map after a local/dir rename.
    fn rekey_local_inodes(&mut self, _old: &str, _new: &str) {}

    /// Remembers a directory inode after creation/materialization.
    fn remember_dir(&mut self, _rel: &str) {}

    /// Remembers a file inode after a rename.
    fn remember_file(&mut self, _rel: &str) {}

    /// Drops stale inode/path aliases after a remote delete.
    fn forget_path(&mut self, _rel: &str) {}

    /// The logical tree changed; republish the VFS snapshot if any.
    fn tree_changed(&mut self) {}

    /// Free-form diagnostic that maps to the engine log.
    fn note(&mut self, _message: &str) {}
}

impl RemoteObserver for () {}

/// Deferred/fatal event-application errors.
#[derive(Debug, thiserror::Error)]
pub enum RemoteError {
    /// The event was not applied; re-authenticate and replay it.
    #[error("authentication required ({code}): {message}")]
    Auth { code: i64, message: String },
    /// The sidecar transport died; the event was not applied and must replay.
    #[error("transport lost: {0}")]
    Transport(String),
    /// A download transfer was started; the event is buffered and replayed
    /// after the completion notification.
    #[error("download started ({transfer_id}) for {rel}")]
    TransferPending {
        /// Sidecar transfer id.
        transfer_id: String,
        /// Root-relative destination.
        rel: String,
    },
    /// Local state failure.
    #[error("state: {0}")]
    State(#[from] StateError),
    /// Local filesystem failure.
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
    /// Sidecar error that is neither auth nor transport.
    #[error("sidecar: {0}")]
    Sidecar(#[from] SidecarError),
}

impl RemoteError {
    /// Maps a sidecar error to the auth/transport deferred classes or a fatal
    /// event error.
    pub fn from_sidecar(error: SidecarError) -> Self {
        if let Some(code) = auth_error_code(&error) {
            return RemoteError::Auth {
                code,
                message: error.to_string(),
            };
        }
        if error.is_connection_lost() {
            return RemoteError::Transport(error.to_string());
        }
        RemoteError::Sidecar(error)
    }

    /// Whether the caller must buffer this event instead of advancing the
    /// cursor.
    pub fn is_deferred(&self) -> bool {
        matches!(
            self,
            RemoteError::Auth { .. }
                | RemoteError::Transport(_)
                | RemoteError::TransferPending { .. }
        )
    }
}

/// Result of one successfully applied event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOutcome {
    /// The event was applied and its cursor persisted.
    Applied,
    /// The event referenced a node that vanished before it could be fetched.
    Skipped,
}

/// How many successful upload heads stay eligible for self-echo recognition.
///
/// Echoes normally arrive immediately after `transfer.done`, so a short
/// per-node history is enough. Keeping a bounded history (rather than only the
/// current baseline) is what lets a stale echo of `v1` be recognised after the
/// follow-up `v2` revision already became the row's synced head.
const UPLOADED_HEAD_HISTORY: usize = 8;

/// Recent remote heads this engine uploaded, keyed by node UID.
///
/// An event whose hash is one of these heads is the engine's own upload echo,
/// not a foreign edit. The current row baseline is not enough: the actor can
/// start the queued follow-up revision between two already-delivered echo
/// events, so by the time the older echo is replayed the baseline has moved on.
#[derive(Debug, Clone, Default)]
pub struct UploadedHeads {
    heads: HashMap<String, VecDeque<String>>,
}

impl UploadedHeads {
    /// Records one successful upload as the node's latest known remote head.
    pub fn record(&mut self, node_uid: &str, sha1: &str) {
        if node_uid.is_empty() || sha1.is_empty() {
            return;
        }
        let heads = self.heads.entry(node_uid.to_owned()).or_default();
        if let Some(index) = heads.iter().position(|head| head == sha1) {
            heads.remove(index);
        }
        heads.push_front(sha1.to_owned());
        heads.truncate(UPLOADED_HEAD_HISTORY);
    }

    /// Whether `sha1` was a remote head this engine uploaded for `node_uid`.
    pub fn contains(&self, node_uid: &str, sha1: &str) -> bool {
        self.heads
            .get(node_uid)
            .is_some_and(|heads| heads.iter().any(|head| head == sha1))
    }
}

/// Per-session event application over one state DB and root layout.
pub struct RemoteEvents<'a> {
    db: &'a StateDb,
    root: &'a Path,
    content_root: &'a Path,
    placeholders: bool,
    store: Option<&'a Store>,
    clock: &'a dyn Clock,
    own_heads: Option<&'a UploadedHeads>,
}

impl<'a> RemoteEvents<'a> {
    /// Builds the workflow. In mirror mode pass the sync root as
    /// `content_root`; in placeholder mode pass the backing directory and a
    /// Store.
    pub fn new(
        db: &'a StateDb,
        root: &'a Path,
        content_root: &'a Path,
        placeholders: bool,
        store: Option<&'a Store>,
        clock: &'a dyn Clock,
    ) -> Self {
        Self {
            db,
            root,
            content_root,
            placeholders,
            store,
            clock,
            own_heads: None,
        }
    }

    /// Supplies the session's recent engine-uploaded heads.
    ///
    /// This is what distinguishes a stale echo of an earlier upload from a
    /// genuine remote change beyond the current baseline.
    pub fn with_own_heads(mut self, own_heads: &'a UploadedHeads) -> Self {
        self.own_heads = Some(own_heads);
        self
    }

    /// Reads the persisted resume token for a scope.
    #[allow(dead_code)]
    pub fn cursor(&self, scope_id: &str) -> Result<Option<String>, StateError> {
        self.db.event_cursor(scope_id)
    }

    /// Applies one `drive.event` in order.
    ///
    /// On `Ok` the event cursor was persisted. A deferred error (auth or
    /// transport) leaves the cursor untouched so the caller can replay the
    /// event. `tree_refresh` failures are fatal; node upsert/delete failures
    /// other than auth/transport are logged and the cursor still advances,
    /// matching the Go engine.
    pub async fn apply<G, O>(
        &self,
        gateway: &G,
        observer: &mut O,
        event: &DriveEvent,
    ) -> Result<EventOutcome, RemoteError>
    where
        G: RemoteGateway,
        O: RemoteObserver,
    {
        let mut outcome = EventOutcome::Applied;
        match event.kind {
            EventKind::FastForward => {}
            EventKind::NodeCreated | EventKind::NodeUpdated => {
                if let Some(uid) = event.node_uid.as_deref().filter(|uid| !uid.is_empty()) {
                    if event.is_trashed.unwrap_or(false) {
                        // Go intentionally ignores delete errors here; the
                        // cursor still advances.
                        let _ = self.apply_remote_delete(uid, observer).await;
                    } else {
                        match self.apply_node_upsert(uid, gateway, observer).await {
                            Ok(applied) => outcome = applied,
                            Err(error) => {
                                // Auth/transport mean the event was not
                                // applied: propagate so the caller parks it for
                                // replay.
                                if error.is_deferred() {
                                    return Err(error);
                                }
                                observer.note(&format!(
                                    "failed to apply node event for {uid}: {error}"
                                ));
                            }
                        }
                    }
                }
            }
            EventKind::NodeDeleted | EventKind::TreeRemove => {
                if let Some(uid) = event.node_uid.as_deref().filter(|uid| !uid.is_empty()) {
                    let _ = self.apply_remote_delete(uid, observer).await;
                }
            }
            EventKind::TreeRefresh => {
                self.refresh_tree(gateway, observer).await?;
            }
        }

        // Persist the resume token after applying (protocol F6).
        self.db.set_event_cursor(&event.scope_id, &event.event_id)?;
        observer.tree_changed();
        Ok(outcome)
    }

    /// Ensures every ancestor of `node` has a row, inserting parent-first.
    async fn resolve_unknown_ancestors<G, O>(
        &self,
        node: &Node,
        gateway: &G,
        observer: &mut O,
    ) -> Result<(), RemoteError>
    where
        G: RemoteGateway,
        O: RemoteObserver,
    {
        let root_uid = self.db.meta("root_uid")?.unwrap_or_default();
        let mut chain = Vec::new();
        let mut seen = HashSet::new();
        seen.insert(node.uid.clone());

        let mut parent = node.parent_uid.clone();
        while let Some(uid) = parent {
            if uid == root_uid {
                break;
            }
            if seen.contains(uid.as_str()) {
                observer.note(&format!(
                    "remote parent cycle detected at {uid}; stopping ancestor walk"
                ));
                break;
            }
            seen.insert(uid.clone());
            if self.db.node_by_uid(&uid)?.is_some() {
                break;
            }
            match gateway.get_node(&uid).await {
                Ok(ancestor) => {
                    parent = ancestor.parent_uid.clone();
                    chain.push(ancestor);
                }
                // Unknown ancestor vanished. Anchor the child at the root.
                Err(_) => break,
            }
        }

        // `chain` is nearest-first; the farthest ancestor must land first.
        for ancestor in chain.iter().rev() {
            let rel = self.local_path_for(ancestor)?;
            // A missing root UID must never create an empty-path row.
            if rel.is_empty() {
                continue;
            }
            self.upsert_from_node(ancestor, &rel)?;
            if !ancestor.is_folder() || self.placeholders {
                continue;
            }
            if path_limit_reason(self.root, &rel).is_some() {
                // Keep the logical row; skip the directory.
                continue;
            }
            fs::create_dir_all(to_abs(self.root, &rel))?;
            observer.remember_dir(&rel);
        }
        Ok(())
    }

    /// Fetches a node and reconciles it locally.
    pub async fn apply_node_upsert<G, O>(
        &self,
        uid: &str,
        gateway: &G,
        observer: &mut O,
    ) -> Result<EventOutcome, RemoteError>
    where
        G: RemoteGateway,
        O: RemoteObserver,
    {
        let node = match gateway.get_node(uid).await {
            Ok(node) => node,
            Err(error) => {
                let error = RemoteError::from_sidecar(error);
                if error.is_deferred() {
                    return Err(error);
                }
                // Node vanished before fetch; skip it.
                return Ok(EventOutcome::Skipped);
            }
        };

        self.resolve_unknown_ancestors(&node, gateway, observer)
            .await?;
        let rel = self.local_path_for(&node)?;

        // A remote path the local filesystem cannot hold must fail visibly
        // before any FS/transfer work.
        if !self.placeholders
            && let Some(reason) = path_limit_reason(self.root, &rel)
        {
            if node.is_folder() {
                self.upsert_from_node(&node, &rel)?;
            }
            observer.skipped(&rel, &reason);
            return Ok(EventOutcome::Skipped);
        }

        // Resolve by node UID FIRST: a remote rename/move changes the derived
        // path while the row still sits at the old path.
        let existing = self.db.node_by_uid(uid)?;
        let relocating = existing.as_ref().is_some_and(|row| row.local_path != rel);

        // Never overwrite whatever already lives at the destination (F7).
        clear_remote_path(
            self.db,
            self.content_root,
            self.store,
            gateway,
            observer,
            &node,
            &rel,
            relocating,
            self.clock.now(),
        )
        .await?;

        if let Some(existing) = existing.as_ref()
            && relocating
        {
            self.rekey_remote_node(existing, &node, &rel, observer)?;
        }

        // A Drive event for the head the engine just uploaded is its own echo,
        // not a foreign edit. The row may already be Dirty with a newer queued
        // revision (a write raced the transfer), so treating the echo as
        // divergence would rename those newer bytes aside and download the
        // older head over them. Keep the row and its follow-up state untouched;
        // the normal upload pump completes the newer revision.
        if let Some(existing) = existing.as_ref()
            && is_own_uploaded_head(existing, &node, self.own_heads)
        {
            observer.note(&format!(
                "{rel}: ignoring remote echo of the engine's own uploaded head ({})",
                node.uid
            ));
            return Ok(EventOutcome::Applied);
        }

        if node.is_folder() {
            if !self.placeholders {
                let abs = to_abs(self.root, &rel);
                if fs::symlink_metadata(&abs).is_err() {
                    fs::create_dir_all(&abs)?;
                }
                observer.remember_dir(&rel);
            }
            self.upsert_from_node(&node, &rel)?;
            return Ok(EventOutcome::Applied);
        }

        // File: keep both whenever the local copy carries content the remote
        // does not know about (F7).
        let abs = self.content_path(&rel);
        if classify_local_entry(&abs).0 == LocalEntry::File {
            let row = self.db.node_by_path(&rel)?;
            let diverged = match row.as_ref() {
                None => true, // untracked local file in the way
                Some(row) => match row.sync_state {
                    // A failed download keeps the previous synced bytes on
                    // disk. Replaying its parked event after backoff is safe
                    // when those bytes still match the row baseline; a real
                    // local edit during the failure must still keep both.
                    SyncState::Synced | SyncState::Downloading => local_content_diverged(row, &abs),
                    _ => true,
                },
            };
            if diverged {
                let conflicted =
                    move_local_aside(self.db, self.content_root, &rel, self.clock.now())?;
                observer.conflict(
                    &rel,
                    &format!("kept both; local copy renamed to {conflicted}"),
                );
            }
        }

        if let Some(row) = self.db.node_by_path(&rel)?
            && row.sync_state == SyncState::Synced
            && row.sha1 == node.sha1
        {
            // Already current: a replay must not re-download or duplicate.
            return Ok(EventOutcome::Applied);
        }
        if self.placeholders {
            self.upsert_from_node(&node, &rel)?;
            return Ok(EventOutcome::Applied);
        }
        match gateway
            .download_file(&node.uid, &rel)
            .await
            .map_err(RemoteError::from_sidecar)?
        {
            DownloadDisposition::Started { transfer_id } => {
                return Err(RemoteError::TransferPending { transfer_id, rel });
            }
            DownloadDisposition::Installed => {}
        }
        // The download workflow installs content and row metadata; rewriting
        // the row here keeps the event transactionally consistent even for a
        // simplified gateway that only writes bytes.
        self.upsert_from_node(&node, &rel)?;
        Ok(EventOutcome::Applied)
    }

    /// Re-keys a remote node (and, for folders, every descendant) from its old
    /// local path to the path derived from its current remote parent/name.
    ///
    /// All row moves happen in one transaction; content is moved after the
    /// commit so a crash can never leave both old and new rows.
    fn rekey_remote_node<O>(
        &self,
        old: &NodeRow,
        node: &Node,
        new_rel: &str,
        observer: &mut O,
    ) -> Result<(), RemoteError>
    where
        O: RemoteObserver,
    {
        let old_rel = old.local_path.as_str();
        let mut rows = if !old.is_file() {
            self.db.nodes_under(&like_under(old_rel))?
        } else {
            Vec::new()
        };
        rows.push(old.clone());

        let mut moves = Vec::with_capacity(rows.len());
        for mut row in rows {
            let old_path = row.local_path.clone();
            let was_root = old_path == old_rel;
            if was_root {
                row.local_path = new_rel.to_string();
                // Relocation only: content metadata stays as-is so a rename
                // combined with a remote content change still compares hashes.
                row.name = node.name.clone();
                row.parent_uid = node.parent_uid.clone();
                row.kind = kind_from_node(node);
            } else {
                row.local_path = format!("{new_rel}/{}", &old_path[old_rel.len() + 1..]);
            }
            moves.push(Move { old: old_path, row });
        }
        self.db.rekey(&moves)?;

        let from = self.content_path(old_rel);
        let to = self.content_path(new_rel);
        if fs::symlink_metadata(&from).is_ok() {
            if let Some(parent) = to.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::rename(&from, &to)?;
        }

        if let Some(store) = self.store {
            store.forget_tree(old_rel);
            for child in self.db.nodes_under(&like_under(new_rel))? {
                let abs = self.content_path(&child.local_path);
                if crate::engine::conflicts::is_regular_file(&abs) {
                    store.set_backing(&child.local_path, &abs.to_string_lossy());
                }
            }
            if crate::engine::conflicts::is_regular_file(&to) {
                store.set_backing(new_rel, &to.to_string_lossy());
            }
        }
        observer.rekey_local_inodes(old_rel, new_rel);
        if old.is_file() {
            observer.remember_file(new_rel);
        }
        observer.note(&format!(
            "remote rename/move applied: {old_rel} -> {new_rel} ({})",
            node.uid
        ));
        Ok(())
    }

    /// Removes a remote-deleted node locally, unless local content diverged.
    async fn apply_remote_delete<O>(
        &self,
        uid: &str,
        observer: &mut O,
    ) -> Result<EventOutcome, RemoteError>
    where
        O: RemoteObserver,
    {
        let Some(row) = self.db.node_by_uid(uid)? else {
            return Ok(EventOutcome::Skipped);
        };
        let content_abs = self.content_path(&row.local_path);
        // The row's state alone can LIE — hash the on-disk content before
        // destroying anything (M4 soak find).
        let locally_unsynced =
            row.sync_state != SyncState::Synced || local_content_diverged(&row, &content_abs);
        if locally_unsynced {
            // Local unsynced changes win; the dirty row re-uploads under an
            // available name. Unpark it so the upload path can re-key.
            clear_upload_blocks(self.db, &row.local_path)?;
            observer.note(&format!(
                "{}: remote delete of dirty local node: keeping local copy",
                row.local_path
            ));
            return Ok(EventOutcome::Skipped);
        }

        remove_path(&content_abs);
        if self.placeholders {
            if let Some(store) = self.store {
                store.clear_backing(&row.local_path);
            }
        } else {
            remove_path(&to_abs(self.root, &row.local_path));
        }
        observer.forget_path(&row.local_path);
        self.remove_node_recursive(&row.local_path)?;
        Ok(EventOutcome::Applied)
    }

    /// Re-enumerates the remote tree (allowed only on tree refresh) and
    /// materializes missing/changed mirror content, keeping local divergence.
    pub async fn refresh_tree<G, O>(&self, gateway: &G, observer: &mut O) -> Result<(), RemoteError>
    where
        G: RemoteGateway,
        O: RemoteObserver,
    {
        let root = gateway
            .get_root()
            .await
            .map_err(RemoteError::from_sidecar)?;
        let mut stack = vec![(root, String::new())];
        while let Some((parent, rel_dir)) = stack.pop() {
            let children = gateway
                .list_children(&parent.uid)
                .await
                .map_err(RemoteError::from_sidecar)?;
            for child in children {
                let rel = if rel_dir.is_empty() {
                    child.name.clone()
                } else {
                    format!("{rel_dir}/{}", child.name)
                };
                if !self.placeholders
                    && let Some(reason) = path_limit_reason(self.root, &rel)
                {
                    if child.is_folder() {
                        self.upsert_from_node(&child, &rel)?;
                    }
                    observer.skipped(&rel, &reason);
                    continue;
                }
                // Do not clobber a dirty row whose head baseline equals this
                // remote node: that node is the engine's own completed upload,
                // and the row still holds newer local bytes queued as the next
                // revision. Upserting here would mark the older head synced and
                // the mirror reconciliation below would then revert/download
                // over the newer content. Any remote hash beyond the baseline
                // still takes the normal conflict path.
                if self
                    .db
                    .node_by_uid(&child.uid)?
                    .as_ref()
                    .is_some_and(|row| is_own_uploaded_head(row, &child, self.own_heads))
                {
                    observer.note(&format!(
                        "{rel}: tree refresh kept the dirty row over the engine's own head ({})",
                        child.uid
                    ));
                    continue;
                }
                self.upsert_from_node(&child, &rel)?;
                if child.is_folder() {
                    if !self.placeholders {
                        let abs = to_abs(self.root, &rel);
                        if fs::symlink_metadata(&abs).is_err() {
                            fs::create_dir_all(&abs)?;
                        }
                        observer.remember_dir(&rel);
                    }
                    stack.push((child, rel));
                }
            }
        }

        if self.placeholders {
            return Ok(());
        }
        for row in self.db.nodes_with_state(SyncState::Synced)? {
            if !row.is_file() {
                continue;
            }
            let abs = to_abs(self.root, &row.local_path);
            if fs::metadata(&abs).is_err() {
                match gateway
                    .download_file(&row.node_uid, &row.local_path)
                    .await
                    .map_err(RemoteError::from_sidecar)?
                {
                    DownloadDisposition::Started { transfer_id } => {
                        return Err(RemoteError::TransferPending {
                            transfer_id,
                            rel: row.local_path.clone(),
                        });
                    }
                    DownloadDisposition::Installed => {}
                }
                self.upsert_from_node_row(&row)?;
                continue;
            }
            if local_content_diverged(&row, &abs) {
                let conflicted =
                    move_local_aside(self.db, self.root, &row.local_path, self.clock.now())?;
                observer.conflict(
                    &row.local_path,
                    &format!("kept both; local copy renamed to {conflicted}"),
                );
                match gateway
                    .download_file(&row.node_uid, &row.local_path)
                    .await
                    .map_err(RemoteError::from_sidecar)?
                {
                    DownloadDisposition::Started { transfer_id } => {
                        return Err(RemoteError::TransferPending {
                            transfer_id,
                            rel: row.local_path.clone(),
                        });
                    }
                    DownloadDisposition::Installed => {}
                }
                self.upsert_from_node_row(&row)?;
            }
        }
        Ok(())
    }

    /// Computes the local relative path by walking parent UIDs through the DB.
    ///
    /// Unknown parents anchor at the root (M1); a cycle stops the walk.
    pub fn local_path_for(&self, node: &Node) -> Result<String, StateError> {
        let mut parts = vec![node.name.clone()];
        let mut parent = node.parent_uid.clone();
        let mut seen = HashSet::new();
        seen.insert(node.uid.clone());
        while let Some(uid) = parent {
            if seen.contains(uid.as_str()) {
                break;
            }
            seen.insert(uid.clone());
            let Some(row) = self.db.node_by_uid(&uid)? else {
                break; // parent unknown → anchor at root
            };
            parts.push(row.name);
            parent = row.parent_uid;
        }
        parts.reverse();
        Ok(parts.join("/"))
    }

    /// Inserts/updates a synced remote node row, preserving the local mode and
    /// clearing stale upload parking.
    pub fn upsert_from_node(&self, node: &Node, rel: &str) -> Result<(), RemoteError> {
        let mode = self.db.node_by_path(rel)?.and_then(|row| row.mode);
        let row = NodeRow {
            local_path: rel.to_string(),
            node_uid: node.uid.clone(),
            parent_uid: node.parent_uid.clone(),
            name: node.name.clone(),
            kind: kind_from_node(node),
            size: node.size,
            sha1: node.sha1.clone(),
            mtime: node.mtime,
            mode,
            sync_state: SyncState::Synced,
            pinned: false,
            synced_sha1: node.sha1.clone(),
        };
        self.db.upsert_node(&row)?;
        clear_upload_blocks(self.db, rel)?;
        Ok(())
    }

    fn upsert_from_node_row(&self, node: &NodeRow) -> Result<(), RemoteError> {
        self.db.upsert_node(node)?;
        clear_upload_blocks(self.db, &node.local_path)?;
        Ok(())
    }

    fn remove_node_recursive(&self, rel: &str) -> Result<(), RemoteError> {
        // Children first (their rows carry the path prefix).
        for row in self.db.nodes_under(&like_under(rel))? {
            self.db.remove_node(&row.local_path)?;
        }
        self.db.remove_node(rel)?;
        Ok(())
    }

    fn content_path(&self, rel: &str) -> PathBuf {
        to_abs(self.content_root, rel)
    }
}

fn kind_from_node(node: &Node) -> DbNodeKind {
    if node.kind == NodeKind::Folder {
        DbNodeKind::Folder
    } else {
        DbNodeKind::File
    }
}

/// Reports whether `node` is a remote head this engine itself uploaded.
///
/// There are two shapes to recognise:
///
/// * the row still holds newer local bytes while its recorded baseline is the
///   echoed head (`Dirty`/`Uploading`), and
/// * the follow-up revision already completed, so the row is `Synced` with a
///   newer hash while the older echo is still queued.
///
/// The second shape is why the bounded [`UploadedHeads`] history is needed: the
/// row baseline has moved on, but the event is still the engine's own stale
/// echo. Anything else — notably a remote hash the engine never uploaded — is
/// a real remote change and keeps normal F7 keep-both semantics.
fn is_own_uploaded_head(row: &NodeRow, node: &Node, own_heads: Option<&UploadedHeads>) -> bool {
    if !row.is_file() || node.kind != NodeKind::File {
        return false;
    }
    let Some(remote) = node.sha1.as_deref() else {
        return false;
    };
    let recorded_baseline = row.synced_sha1.as_deref() == Some(remote);
    let uploaded_before = own_heads.is_some_and(|heads| heads.contains(&node.uid, remote));
    match row.sync_state {
        // A newer local revision is pending/in flight; both the current
        // baseline and any earlier engine head are self echoes.
        SyncState::Dirty | SyncState::Uploading => recorded_baseline || uploaded_before,
        // The follow-up revision already completed. Only an older engine head
        // is a stale echo; a current-hash event is handled by the caller's
        // already-current check.
        SyncState::Synced => !recorded_baseline && uploaded_before,
        SyncState::Downloading => false,
    }
}

/// Removes a file or directory, ignoring a missing path (Go `removePath`).
fn remove_path(path: &Path) {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => {
            let _ = fs::remove_dir_all(path);
        }
        Ok(_) => {
            let _ = fs::remove_file(path);
        }
        Err(_) => {}
    }
}

/// Inbox view backed by the same state rows the events maintain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteInbox {
    /// Parked remote-conflict paths in stable order.
    pub conflicts: Vec<String>,
    /// Terminally errored uploads in stable order.
    pub errored: Vec<ErroredUpload>,
}

impl RemoteInbox {
    /// Reads the Inbox from the state DB.
    pub fn load(db: &StateDb) -> Result<Self, StateError> {
        let mut conflicts = db.remote_conflicted_paths()?;
        conflicts.sort();
        Ok(Self {
            conflicts,
            errored: db.errored_uploads()?,
        })
    }
}

/// A tiny in-memory `RemoteGateway` used by the focused tests below and by
/// integration tests that only need fixed nodes/content.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct FakeGateway {
    pub nodes: std::sync::Mutex<HashMap<String, Node>>,
    pub children: std::sync::Mutex<HashMap<String, Vec<Node>>>,
    pub content: std::sync::Mutex<HashMap<String, Vec<u8>>>,
    pub root: std::sync::Mutex<Option<Node>>,
    pub downloads: std::sync::Mutex<Vec<(String, String)>>,
    pub download_root: std::sync::Mutex<Option<PathBuf>>,
    pub get_node_error: std::sync::Mutex<Option<SidecarError>>,
    #[allow(dead_code)]
    pub available: std::sync::Mutex<HashMap<String, String>>,
    pub renames: std::sync::Mutex<Vec<(String, String)>>,
}

#[cfg(test)]
impl FakeGateway {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_root(mut self, uid: &str) -> Self {
        *self.root.get_mut().unwrap() = Some(Node {
            uid: uid.into(),
            parent_uid: None,
            name: String::new(),
            kind: NodeKind::Folder,
            size: None,
            mtime: None,
            sha1: None,
            tree_event_scope_id: "scope-1".into(),
        });
        self
    }
}

#[cfg(test)]
impl RemoteGateway for FakeGateway {
    fn get_node<'a>(
        &'a self,
        uid: &'a str,
    ) -> impl Future<Output = Result<Node, SidecarError>> + Send + 'a {
        let error = self.get_node_error.lock().unwrap().clone();
        let found = self.nodes.lock().unwrap().get(uid).cloned();
        async move {
            if let Some(error) = error {
                return Err(error);
            }
            found.ok_or_else(|| {
                SidecarError::Rpc(crate::sidecar::RpcError::new(1099, "node vanished"))
            })
        }
    }

    fn get_root<'a>(&'a self) -> impl Future<Output = Result<Node, SidecarError>> + Send + 'a {
        let root = self.root.lock().unwrap().clone();
        async move { root.ok_or(SidecarError::Closed) }
    }

    fn list_children<'a>(
        &'a self,
        parent_uid: &'a str,
    ) -> impl Future<Output = Result<Vec<Node>, SidecarError>> + Send + 'a {
        let children = self
            .children
            .lock()
            .unwrap()
            .get(parent_uid)
            .cloned()
            .unwrap_or_default();
        async move { Ok(children) }
    }

    fn get_available_name<'a>(
        &'a self,
        parent_uid: &'a str,
        name: &'a str,
    ) -> impl Future<Output = Result<String, SidecarError>> + Send + 'a {
        let key = format!("{parent_uid}/{name}");
        let value = self
            .available
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_else(|| name.to_string());
        async move { Ok(value) }
    }

    fn rename_node<'a>(
        &'a self,
        node_uid: &'a str,
        new_name: &'a str,
    ) -> impl Future<Output = Result<Node, SidecarError>> + Send + 'a {
        self.renames
            .lock()
            .unwrap()
            .push((node_uid.to_string(), new_name.to_string()));
        let mut nodes = self.nodes.lock().unwrap();
        let node = nodes.get_mut(node_uid).map(|node| {
            node.name = new_name.to_string();
            node.clone()
        });
        async move {
            node.ok_or_else(|| {
                SidecarError::Rpc(crate::sidecar::RpcError::new(1099, "node vanished"))
            })
        }
    }

    fn download_file<'a>(
        &'a self,
        node_uid: &'a str,
        rel: &'a str,
    ) -> impl Future<Output = Result<DownloadDisposition, SidecarError>> + Send + 'a {
        self.downloads
            .lock()
            .unwrap()
            .push((node_uid.to_string(), rel.to_string()));
        let content = self.content.lock().unwrap().get(node_uid).cloned();
        let root = self.download_root.lock().unwrap().clone();
        let result = match (content, root) {
            (Some(content), Some(root)) => {
                let path = to_abs(&root, rel);
                if let Some(parent) = path.parent() {
                    let _ = fs::create_dir_all(parent);
                }
                fs::write(path, content)
                    .map(|()| DownloadDisposition::Installed)
                    .map_err(|error| SidecarError::Io(format!("write fake download: {error}")))
            }
            _ => Ok(DownloadDisposition::Installed),
        };
        async move { result }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::clock::TestClock,
        state::db::{NodeRow, SyncState},
    };
    use chrono::{TimeZone, Utc};
    use sha1::{Digest, Sha1};
    use tempfile::tempdir;

    fn at() -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 10, 23, 14, 5, 0).unwrap()
    }

    fn sha(bytes: &[u8]) -> String {
        let digest = Sha1::digest(bytes);
        let mut out = String::new();
        for byte in digest {
            out.push_str(&format!("{byte:02x}"));
        }
        out
    }

    fn node(
        uid: &str,
        parent: Option<&str>,
        name: &str,
        kind: NodeKind,
        sha1: Option<&str>,
    ) -> Node {
        Node {
            uid: uid.into(),
            parent_uid: parent.map(str::to_string),
            name: name.into(),
            kind,
            size: sha1.map(|_| 3),
            mtime: Some(1_700_000_000),
            sha1: sha1.map(str::to_string),
            tree_event_scope_id: "scope-1".into(),
        }
    }

    fn file_node(uid: &str, parent: &str, name: &str, bytes: &[u8]) -> Node {
        let sha = sha(bytes);
        Node {
            uid: uid.into(),
            parent_uid: Some(parent.into()),
            name: name.into(),
            kind: NodeKind::File,
            size: Some(bytes.len() as i64),
            mtime: Some(1_700_000_000),
            sha1: Some(sha),
            tree_event_scope_id: "scope-1".into(),
        }
    }

    fn row(rel: &str, uid: &str, parent: &str, bytes: &[u8]) -> NodeRow {
        NodeRow {
            local_path: rel.into(),
            node_uid: uid.into(),
            parent_uid: Some(parent.into()),
            name: rel.rsplit('/').next().unwrap().into(),
            kind: DbNodeKind::File,
            size: Some(bytes.len() as i64),
            sha1: Some(sha(bytes)),
            mtime: Some(1_700_000_000),
            mode: None,
            sync_state: SyncState::Synced,
            pinned: false,
            synced_sha1: Some(sha(bytes)),
        }
    }

    fn event(kind: EventKind, uid: Option<&str>, event_id: &str) -> DriveEvent {
        DriveEvent {
            scope_id: "scope-1".into(),
            event_id: event_id.into(),
            kind,
            node_uid: uid.map(str::to_string),
            parent_node_uid: None,
            is_trashed: None,
        }
    }

    #[derive(Default)]
    struct Observer {
        conflicts: Vec<(String, String)>,
        skipped: Vec<(String, String)>,
        tree_changes: usize,
    }

    impl RemoteObserver for Observer {
        fn conflict(&mut self, rel: &str, detail: &str) {
            self.conflicts.push((rel.to_string(), detail.to_string()));
        }

        fn skipped(&mut self, rel: &str, detail: &str) {
            self.skipped.push((rel.to_string(), detail.to_string()));
        }

        fn tree_changed(&mut self) {
            self.tree_changes += 1;
        }
    }

    fn fixture<'a>(
        dir: &'a tempfile::TempDir,
        db: &'a StateDb,
        clock: &'a TestClock,
        placeholders: bool,
        store: Option<&'a Store>,
    ) -> RemoteEvents<'a> {
        RemoteEvents::new(db, dir.path(), dir.path(), placeholders, store, clock)
    }

    fn dirty_after_upload(
        rel: &str,
        uid: &str,
        parent: &str,
        uploaded: &[u8],
        newer: &[u8],
    ) -> NodeRow {
        let mut dirty = row(rel, uid, parent, uploaded);
        dirty.sha1 = Some(sha(newer));
        dirty.size = Some(newer.len() as i64);
        dirty.sync_state = SyncState::Dirty;
        dirty
    }

    fn echo_gateway(dir: &Path, node: Node, uploaded: &[u8]) -> FakeGateway {
        let uid = node.uid.clone();
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(uid.clone(), node);
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert(uid, uploaded.to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.to_path_buf());
        gateway
    }

    #[tokio::test]
    async fn cursor_is_scope_scoped_and_only_advances_on_success() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let gateway = FakeGateway::new();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::FastForward, None, "evt-1"),
            )
            .await
            .unwrap();
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-1")
        );
        assert_eq!(db.event_cursor("scope-2").unwrap(), None);

        // A different scope keeps its own last-event token.
        let mut other = event(EventKind::FastForward, None, "evt-9");
        other.scope_id = "scope-2".into();
        remote.apply(&gateway, &mut observer, &other).await.unwrap();
        assert_eq!(
            db.event_cursor("scope-2").unwrap().as_deref(),
            Some("evt-9")
        );
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-1")
        );
    }

    #[tokio::test]
    async fn auth_failure_defers_event_without_moving_cursor() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let gateway = FakeGateway::new();
        *gateway.get_node_error.lock().unwrap() = Some(SidecarError::Rpc(
            crate::sidecar::RpcError::new(1001, "authentication required"),
        ));
        let mut observer = Observer::default();

        let error = remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeCreated, Some("node-x"), "evt-auth"),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RemoteError::Auth { code: 1001, .. }));
        assert!(error.is_deferred());
        assert_eq!(db.event_cursor("scope-1").unwrap(), None);
    }

    #[tokio::test]
    async fn transport_failure_defers_event_without_moving_cursor() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let gateway = FakeGateway::new();
        *gateway.get_node_error.lock().unwrap() = Some(SidecarError::Closed);
        let mut observer = Observer::default();

        let error = remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-x"), "evt-transport"),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, RemoteError::Transport(_)));
        assert_eq!(db.event_cursor("scope-1").unwrap(), None);
    }

    #[tokio::test]
    async fn remote_delete_removes_clean_local_and_rows() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-hello".into(),
            file_node("node-hello", "root", "hello.txt", b"hello"),
        );
        let content = b"hello";
        fs::write(dir.path().join("hello.txt"), content).unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", "root", content))
            .unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeDeleted, Some("node-hello"), "evt-del"),
            )
            .await
            .unwrap();

        assert!(!dir.path().join("hello.txt").exists());
        assert!(db.node_by_path("hello.txt").unwrap().is_none());
        assert!(db.node_by_uid("node-hello").unwrap().is_none());
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-del")
        );
    }

    #[tokio::test]
    async fn remote_delete_keeps_diverged_local_content_and_clears_parking() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let gateway = FakeGateway::new().with_root("root");
        fs::write(dir.path().join("hello.txt"), b"local edit").unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", "root", b"remote old"))
            .unwrap();
        db.set_remote_conflicted("hello.txt", true).unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::TreeRemove, Some("node-hello"), "evt-del"),
            )
            .await
            .unwrap();

        assert_eq!(
            fs::read(dir.path().join("hello.txt")).unwrap(),
            b"local edit"
        );
        assert!(db.node_by_path("hello.txt").unwrap().is_some());
        assert!(!db.is_remote_conflicted("hello.txt").unwrap());
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-del")
        );
    }

    #[tokio::test]
    async fn remote_rename_rekeys_by_uid_and_moves_content_once() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-hello".into(),
            node(
                "node-hello",
                Some("root"),
                "renamed.txt",
                NodeKind::File,
                Some(&sha(b"hello")),
            ),
        );
        fs::write(dir.path().join("hello.txt"), b"hello").unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", "root", b"hello"))
            .unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-ren"),
            )
            .await
            .unwrap();

        assert!(!dir.path().join("hello.txt").exists());
        assert_eq!(fs::read(dir.path().join("renamed.txt")).unwrap(), b"hello");
        assert!(db.node_by_path("hello.txt").unwrap().is_none());
        let row = db.node_by_path("renamed.txt").unwrap().unwrap();
        assert_eq!(row.node_uid, "node-hello");
        assert_eq!(row.name, "renamed.txt");
        assert_eq!(db.all_nodes().unwrap().len(), 1);
        assert!(gateway.downloads.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn folder_move_rekeys_subtree_after_unknown_ancestors_land() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-docs".into(),
            node(
                "node-docs",
                Some("node-outer"),
                "Documents",
                NodeKind::Folder,
                None,
            ),
        );
        gateway.nodes.get_mut().unwrap().insert(
            "node-outer".into(),
            node("node-outer", Some("root"), "Outer", NodeKind::Folder, None),
        );
        fs::create_dir_all(dir.path().join("Documents/nested")).unwrap();
        fs::write(dir.path().join("Documents/nested/nested.txt"), b"before").unwrap();
        let mut folder = row("Documents", "node-docs", "root", b"ignored");
        folder.kind = DbNodeKind::Folder;
        folder.sha1 = None;
        folder.synced_sha1 = None;
        db.upsert_node(&folder).unwrap();
        db.upsert_node(&row(
            "Documents/nested/nested.txt",
            "node-nested",
            "node-docs",
            b"before",
        ))
        .unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-docs"), "evt-move"),
            )
            .await
            .unwrap();

        let moved = db
            .node_by_path("Outer/Documents/nested/nested.txt")
            .unwrap()
            .unwrap();
        assert_eq!(moved.node_uid, "node-nested");
        assert!(db.node_by_path("Documents").unwrap().is_none());
        assert!(
            db.node_by_path("Documents/nested/nested.txt")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            fs::read(dir.path().join("Outer/Documents/nested/nested.txt")).unwrap(),
            b"before"
        );
        assert!(dir.path().join("Outer").is_dir());
        assert_eq!(gateway.downloads.lock().unwrap().as_slice(), &[]);
    }

    #[tokio::test]
    async fn remote_update_keeps_diverged_local_copy_and_downloads_head() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        let remote_node = file_node("node-hello", "root", "hello.txt", b"remote edit");
        gateway
            .nodes
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), remote_node.clone());
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), b"remote edit".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        fs::write(dir.path().join("hello.txt"), b"local edit").unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", "root", b"old remote"))
            .unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-conf"),
            )
            .await
            .unwrap();

        assert_eq!(
            fs::read(dir.path().join("hello.txt")).unwrap(),
            b"remote edit"
        );
        let conflict = "hello (conflict 2026-10-23 1405).txt";
        assert_eq!(fs::read(dir.path().join(conflict)).unwrap(), b"local edit");
        let conflict_row = db.node_by_path(conflict).unwrap().unwrap();
        assert_eq!(conflict_row.node_uid, format!("pending:{conflict}"));
        assert_eq!(conflict_row.sync_state, SyncState::Dirty);
        let head = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(head.sync_state, SyncState::Synced);
        assert_eq!(head.sha1, remote_node.sha1);
        assert_eq!(observer.conflicts.len(), 1);
    }

    #[tokio::test]
    async fn replaying_a_failed_download_baseline_does_not_create_a_conflict_copy() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-hello".into(),
            file_node("node-hello", "root", "hello.txt", b"remote edit"),
        );
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), b"remote edit".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        // The previous synced bytes are still on disk; only the row state says
        // a download attempt failed.
        fs::write(dir.path().join("hello.txt"), b"old remote").unwrap();
        let mut downloading = row("hello.txt", "node-hello", "root", b"old remote");
        downloading.sync_state = SyncState::Downloading;
        db.upsert_node(&downloading).unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-retry"),
            )
            .await
            .unwrap();

        assert!(
            observer.conflicts.is_empty(),
            "a retry must not rename unchanged synced bytes aside"
        );
        assert_eq!(
            fs::read(dir.path().join("hello.txt")).unwrap(),
            b"remote edit"
        );
        assert!(
            !dir.path()
                .join("hello (conflict 2026-10-23 1405).txt")
                .exists()
        );
        assert_eq!(gateway.downloads.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_local_edit_during_a_failed_download_still_keeps_both() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-hello".into(),
            file_node("node-hello", "root", "hello.txt", b"remote edit"),
        );
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), b"remote edit".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        fs::write(dir.path().join("hello.txt"), b"local edit during failure").unwrap();
        let mut downloading = row("hello.txt", "node-hello", "root", b"old remote");
        downloading.sync_state = SyncState::Downloading;
        db.upsert_node(&downloading).unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-retry-edit"),
            )
            .await
            .unwrap();

        assert_eq!(observer.conflicts.len(), 1);
        assert_eq!(
            fs::read(dir.path().join("hello.txt")).unwrap(),
            b"remote edit"
        );
        let conflict = "hello (conflict 2026-10-23 1405).txt";
        assert_eq!(
            fs::read(dir.path().join(conflict)).unwrap(),
            b"local edit during failure"
        );
    }

    #[tokio::test]
    async fn stale_base_park_heals_through_remote_event() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-hello".into(),
            file_node("node-hello", "root", "hello.txt", b"remote fresh"),
        );
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), b"remote fresh".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        fs::write(dir.path().join("hello.txt"), b"local edit").unwrap();
        let mut dirty = row("hello.txt", "node-hello", "root", b"remote old");
        dirty.sync_state = SyncState::Dirty;
        db.upsert_node(&dirty).unwrap();
        assert!(crate::engine::conflicts::park_stale_base(&db, "hello.txt").unwrap());
        assert!(db.is_remote_conflicted("hello.txt").unwrap());
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-heal"),
            )
            .await
            .unwrap();

        assert!(!db.is_remote_conflicted("hello.txt").unwrap());
        assert_eq!(
            fs::read(dir.path().join("hello.txt")).unwrap(),
            b"remote fresh"
        );
        let conflict = "hello (conflict 2026-10-23 1405).txt";
        assert_eq!(fs::read(dir.path().join(conflict)).unwrap(), b"local edit");
        let healed = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(healed.sync_state, SyncState::Synced);
        assert_eq!(healed.sha1.as_deref(), Some(sha(b"remote fresh").as_str()));
    }

    #[tokio::test]
    async fn replayed_event_does_not_download_twice() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-new".into(),
            file_node("node-new", "root", "new.txt", b"v1"),
        );
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-new".into(), b"v1".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        let mut observer = Observer::default();
        let created = event(EventKind::NodeCreated, Some("node-new"), "evt-1");

        remote
            .apply(&gateway, &mut observer, &created)
            .await
            .unwrap();
        remote
            .apply(&gateway, &mut observer, &created)
            .await
            .unwrap();

        assert_eq!(gateway.downloads.lock().unwrap().len(), 1);
        let rows = db
            .all_nodes()
            .unwrap()
            .into_iter()
            .filter(|row| row.node_uid == "node-new")
            .count();
        assert_eq!(rows, 1);
    }

    #[tokio::test]
    async fn unmaterializable_remote_file_is_skipped_and_reported() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let long_name = "x".repeat(crate::domain::path::NAME_MAX_BYTES + 1);
        let mut gateway = FakeGateway::new().with_root("root");
        gateway.nodes.get_mut().unwrap().insert(
            "node-long".into(),
            file_node("node-long", "root", &long_name, b"body"),
        );
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-long".into(), b"body".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        let mut observer = Observer::default();

        let outcome = remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeCreated, Some("node-long"), "evt-long"),
            )
            .await
            .unwrap();

        assert_eq!(outcome, EventOutcome::Skipped);
        assert_eq!(observer.skipped.len(), 1);
        assert!(observer.skipped[0].1.contains("NAME_MAX 255"));
        assert!(gateway.downloads.lock().unwrap().is_empty());
        assert_eq!(db.all_nodes().unwrap().len(), 0);
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-long")
        );
    }

    #[tokio::test]
    async fn unknown_parent_anchors_at_root() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let node = node(
            "node-child",
            Some("node-unknown"),
            "child.txt",
            NodeKind::File,
            Some("abc"),
        );
        assert_eq!(remote.local_path_for(&node).unwrap(), "child.txt");
    }

    #[tokio::test]
    async fn tree_refresh_enumerates_remote_tree_and_advances_cursor() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        let docs = node(
            "node-docs",
            Some("root"),
            "Documents",
            NodeKind::Folder,
            None,
        );
        let file = file_node("node-a", "node-docs", "a.txt", b"a");
        gateway
            .children
            .get_mut()
            .unwrap()
            .insert("root".into(), vec![docs.clone()]);
        gateway
            .children
            .get_mut()
            .unwrap()
            .insert("node-docs".into(), vec![file.clone()]);
        gateway.nodes.get_mut().unwrap().insert(
            "root".into(),
            node("root", None, "", NodeKind::Folder, None),
        );
        gateway
            .nodes
            .get_mut()
            .unwrap()
            .insert("node-docs".into(), docs);
        gateway
            .nodes
            .get_mut()
            .unwrap()
            .insert("node-a".into(), file);
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::TreeRefresh, None, "evt-refresh"),
            )
            .await
            .unwrap();

        assert!(db.node_by_path("Documents").unwrap().is_some());
        assert!(db.node_by_path("Documents/a.txt").unwrap().is_some());
        assert!(dir.path().join("Documents").is_dir());
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-refresh")
        );
    }

    #[tokio::test]
    async fn update_before_moved_parent_lands_at_final_path() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let mut gateway = FakeGateway::new().with_root("root");
        // Remote truth: Documents has moved under Outer, but the engine has
        // only seen the child update so far.
        gateway.nodes.get_mut().unwrap().insert(
            "node-nested".into(),
            file_node("node-nested", "node-docs", "nested.txt", b"changed"),
        );
        gateway.nodes.get_mut().unwrap().insert(
            "node-docs".into(),
            node(
                "node-docs",
                Some("node-outer"),
                "Documents",
                NodeKind::Folder,
                None,
            ),
        );
        gateway.nodes.get_mut().unwrap().insert(
            "node-outer".into(),
            node("node-outer", Some("root"), "Outer", NodeKind::Folder, None),
        );
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-nested".into(), b"changed".to_vec());
        *gateway.download_root.lock().unwrap() = Some(dir.path().to_path_buf());
        fs::create_dir_all(dir.path().join("Documents")).unwrap();
        fs::write(dir.path().join("Documents/nested.txt"), b"before").unwrap();
        let mut docs = row("Documents", "node-docs", "root", b"ignored");
        docs.kind = DbNodeKind::Folder;
        docs.sha1 = None;
        docs.synced_sha1 = None;
        db.upsert_node(&docs).unwrap();
        db.upsert_node(&row(
            "Documents/nested.txt",
            "node-nested",
            "node-docs",
            b"before",
        ))
        .unwrap();
        let mut observer = Observer::default();

        // Child update: the parent row still points at the old path.
        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-nested"), "evt-child"),
            )
            .await
            .unwrap();
        assert_eq!(
            fs::read(dir.path().join("Documents/nested.txt")).unwrap(),
            b"changed"
        );

        // Parent move: the child must land under the final path.
        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-docs"), "evt-parent"),
            )
            .await
            .unwrap();

        assert_eq!(
            fs::read(dir.path().join("Outer/Documents/nested.txt")).unwrap(),
            b"changed"
        );
        assert!(
            db.node_by_path("Outer/Documents/nested.txt")
                .unwrap()
                .is_some()
        );
        assert!(db.node_by_path("Documents/nested.txt").unwrap().is_none());
        assert_eq!(
            db.all_nodes()
                .unwrap()
                .into_iter()
                .filter(|row| row.node_uid == "node-nested")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn node_updated_echo_after_transfer_done_keeps_newer_dirty_bytes() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let node = file_node("node-hello", "root", "hello.txt", b"v1");
        let gateway = echo_gateway(dir.path(), node.clone(), b"v1");
        fs::write(dir.path().join("hello.txt"), b"v2").unwrap();
        db.upsert_node(&dirty_after_upload(
            "hello.txt",
            "node-hello",
            "root",
            b"v1",
            b"v2",
        ))
        .unwrap();
        let mut observer = Observer::default();

        let outcome = remote
            .apply(
                &gateway,
                &mut observer,
                &event(
                    EventKind::NodeUpdated,
                    Some("node-hello"),
                    "evt-self-update",
                ),
            )
            .await
            .unwrap();

        assert_eq!(outcome, EventOutcome::Applied);
        assert!(
            observer.conflicts.is_empty(),
            "the engine's own uploaded head is not a conflict"
        );
        assert!(
            gateway.downloads.lock().unwrap().is_empty(),
            "the engine must not download the head it just uploaded"
        );
        assert_eq!(
            fs::read(dir.path().join("hello.txt")).unwrap(),
            b"v2",
            "newer dirty local bytes must survive"
        );
        let row = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert_eq!(row.node_uid, "node-hello");
        assert_eq!(row.sha1.as_deref(), Some(sha(b"v2").as_str()));
        assert_eq!(row.synced_sha1.as_deref(), Some(sha(b"v1").as_str()));
        assert_eq!(
            db.all_nodes()
                .unwrap()
                .into_iter()
                .filter(|row| row.node_uid == "node-hello")
                .count(),
            1
        );
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-self-update")
        );
    }

    #[tokio::test]
    async fn node_created_echo_after_transfer_done_keeps_newer_dirty_bytes() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let node = file_node("node-note", "root", "note.txt", b"v1");
        let gateway = echo_gateway(dir.path(), node.clone(), b"v1");
        fs::write(dir.path().join("note.txt"), b"v2").unwrap();
        db.upsert_node(&dirty_after_upload(
            "note.txt",
            "node-note",
            "root",
            b"v1",
            b"v2",
        ))
        .unwrap();
        let mut observer = Observer::default();

        let outcome = remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeCreated, Some("node-note"), "evt-self-create"),
            )
            .await
            .unwrap();

        assert_eq!(outcome, EventOutcome::Applied);
        assert!(observer.conflicts.is_empty());
        assert!(gateway.downloads.lock().unwrap().is_empty());
        assert_eq!(fs::read(dir.path().join("note.txt")).unwrap(), b"v2");
        let row = db.node_by_path("note.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert_eq!(row.synced_sha1.as_deref(), Some(sha(b"v1").as_str()));
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-self-create")
        );
    }

    #[tokio::test]
    async fn tree_refresh_echo_after_transfer_done_keeps_newer_dirty_bytes() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let node = file_node("node-hello", "root", "hello.txt", b"v1");
        let mut gateway = echo_gateway(dir.path(), node.clone(), b"v1");
        gateway
            .children
            .get_mut()
            .unwrap()
            .insert("root".into(), vec![node]);
        fs::write(dir.path().join("hello.txt"), b"v2").unwrap();
        db.upsert_node(&dirty_after_upload(
            "hello.txt",
            "node-hello",
            "root",
            b"v1",
            b"v2",
        ))
        .unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::TreeRefresh, None, "evt-self-refresh"),
            )
            .await
            .unwrap();

        assert!(observer.conflicts.is_empty());
        assert!(
            gateway.downloads.lock().unwrap().is_empty(),
            "tree refresh must not re-download the engine's own head"
        );
        assert_eq!(fs::read(dir.path().join("hello.txt")).unwrap(), b"v2");
        let row = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert_eq!(row.sha1.as_deref(), Some(sha(b"v2").as_str()));
        assert_eq!(row.synced_sha1.as_deref(), Some(sha(b"v1").as_str()));
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-self-refresh")
        );
    }

    #[tokio::test]
    async fn remote_change_beyond_the_self_head_still_keeps_both() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, false, None);
        let node = file_node("node-hello", "root", "hello.txt", b"v1");
        let mut gateway = echo_gateway(dir.path(), node, b"v1");
        fs::write(dir.path().join("hello.txt"), b"v2").unwrap();
        db.upsert_node(&dirty_after_upload(
            "hello.txt",
            "node-hello",
            "root",
            b"v1",
            b"v2",
        ))
        .unwrap();
        let mut observer = Observer::default();

        // The engine's own head echo is ignored...
        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-self"),
            )
            .await
            .unwrap();
        assert!(observer.conflicts.is_empty());

        // ...but a later foreign head beyond the baseline keeps both.
        let foreign = file_node("node-hello", "root", "hello.txt", b"v3");
        gateway
            .nodes
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), foreign);
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), b"v3".to_vec());
        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-foreign"),
            )
            .await
            .unwrap();

        assert_eq!(observer.conflicts.len(), 1);
        assert_eq!(gateway.downloads.lock().unwrap().len(), 1);
        assert_eq!(fs::read(dir.path().join("hello.txt")).unwrap(), b"v3");
        let conflict = "hello (conflict 2026-10-23 1405).txt";
        assert_eq!(fs::read(dir.path().join(conflict)).unwrap(), b"v2");
        let head = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(head.sync_state, SyncState::Synced);
        assert_eq!(head.sha1.as_deref(), Some(sha(b"v3").as_str()));
    }

    #[tokio::test]
    async fn stale_self_echo_after_a_newer_revision_still_allows_foreign_conflicts() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let node_v1 = file_node("node-hello", "root", "hello.txt", b"v1");
        let mut gateway = echo_gateway(dir.path(), node_v1, b"v1");

        // The revision already completed: the row is Synced at v2 while the
        // older v1 echo is still queued behind the actor's transfer slot.
        fs::write(dir.path().join("hello.txt"), b"v2").unwrap();
        db.upsert_node(&row("hello.txt", "node-hello", "root", b"v2"))
            .unwrap();
        let mut heads = UploadedHeads::default();
        heads.record("node-hello", &sha(b"v1"));
        heads.record("node-hello", &sha(b"v2"));
        let remote = fixture(&dir, &db, &clock, false, None).with_own_heads(&heads);
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-stale-self"),
            )
            .await
            .unwrap();

        assert!(observer.conflicts.is_empty());
        assert!(
            gateway.downloads.lock().unwrap().is_empty(),
            "a stale echo of an engine-uploaded head must not be re-downloaded"
        );
        assert_eq!(fs::read(dir.path().join("hello.txt")).unwrap(), b"v2");
        let row = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.sha1.as_deref(), Some(sha(b"v2").as_str()));

        // A remote head beyond anything this engine uploaded remains a real
        // conflict even though the own-head history is populated.
        fs::write(dir.path().join("hello.txt"), b"v3").unwrap();
        db.upsert_node(&dirty_after_upload(
            "hello.txt",
            "node-hello",
            "root",
            b"v2",
            b"v3",
        ))
        .unwrap();
        let foreign = file_node("node-hello", "root", "hello.txt", b"v4");
        gateway
            .nodes
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), foreign);
        gateway
            .content
            .get_mut()
            .unwrap()
            .insert("node-hello".into(), b"v4".to_vec());

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-foreign"),
            )
            .await
            .unwrap();

        assert_eq!(observer.conflicts.len(), 1);
        assert_eq!(gateway.downloads.lock().unwrap().len(), 1);
        assert_eq!(fs::read(dir.path().join("hello.txt")).unwrap(), b"v4");
        let conflict = "hello (conflict 2026-10-23 1405).txt";
        assert_eq!(fs::read(dir.path().join(conflict)).unwrap(), b"v3");
    }

    #[tokio::test]
    async fn placeholder_self_head_events_keep_dirty_follow_up() {
        let dir = tempdir().unwrap();
        let db = StateDb::open_in_memory().unwrap();
        let clock = TestClock::new(at());
        let remote = fixture(&dir, &db, &clock, true, None);
        let node = file_node("node-hello", "root", "hello.txt", b"v1");
        let mut gateway = echo_gateway(dir.path(), node.clone(), b"v1");
        gateway
            .children
            .get_mut()
            .unwrap()
            .insert("root".into(), vec![node]);
        fs::write(dir.path().join("hello.txt"), b"v2").unwrap();
        db.upsert_node(&dirty_after_upload(
            "hello.txt",
            "node-hello",
            "root",
            b"v1",
            b"v2",
        ))
        .unwrap();
        let mut observer = Observer::default();

        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeCreated, Some("node-hello"), "evt-ph-create"),
            )
            .await
            .unwrap();
        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::NodeUpdated, Some("node-hello"), "evt-ph-update"),
            )
            .await
            .unwrap();
        remote
            .apply(
                &gateway,
                &mut observer,
                &event(EventKind::TreeRefresh, None, "evt-ph-refresh"),
            )
            .await
            .unwrap();

        assert!(observer.conflicts.is_empty());
        assert!(gateway.downloads.lock().unwrap().is_empty());
        assert_eq!(fs::read(dir.path().join("hello.txt")).unwrap(), b"v2");
        let row = db.node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert_eq!(row.sha1.as_deref(), Some(sha(b"v2").as_str()));
        assert_eq!(row.synced_sha1.as_deref(), Some(sha(b"v1").as_str()));
        assert_eq!(
            db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-ph-refresh")
        );
    }
}
