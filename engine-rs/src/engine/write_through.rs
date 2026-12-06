//! VFS write-through: create/revision row preparation and vanished-file grace.
//!
//! Port of the current Go write-through path
//! (`engine-go/internal/engine/placeholder.go::uploadWriteOne` /
//! `writeUploadRow`) composed against the existing Rust local-upload
//! machinery.
//!
//! The VFS owns no rows. It writes bytes into the backing cache and queues the
//! path in the shared [`Store`]; the engine drains that queue here:
//!
//! 1. Read/hash the backing content. An unreadable file is a local
//!    environment failure (row parked `dirty` with an error, never uploaded
//!    empty); a missing file is [`WriteResult::Vanished`].
//! 2. Resolve/create the remote parent chain and check for a remote name
//!    collision (F7). The local backing path never moves; a collision uploads
//!    under the available remote name while the row keeps the local path.
//! 3. Create or update the `dirty` row. Unchanged synced content is a no-op
//!    (a chmod still persists the mode). A revision of an existing remote node
//!    cancels a same-node stale tombstone and preserves `synced_sha1` as the
//!    F7 upload precondition.
//! 4. Hand the row to the normal upload pump (`begin_upload` /
//!    `finish_upload_*`), which owns retries, pause buffering, auth parking,
//!    and the stale-base conflict path. This module only marks store bookkeeping
//!    finished.
//!
//! # Vanished-file grace
//!
//! A backing file can disappear because a rename or delete through the mount
//! owns the path now (and its queue entry may not have been re-keyed yet).
//! Requeueing forever would hot-loop, so a vanished write is held for
//! [`WRITE_VANISH_GRACE`] in [`WRITE_VANISH_RETRY`] slices, then dropped: the
//! rename/delete path is responsible for the content.
//!
//! # Integration (owned by the orchestrator)
//!
//! Drain `Store::next_work_request()` write entries through
//! [`WriteThrough::process`] before/alongside the normal upload pump, and then
//! run `LocalEngine::pump_uploads` (the actor's existing `start_next_upload`
//! loop). Do not upload inline from this module: the actor must keep owning the
//! single notification stream.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use crate::{
    domain::path::to_abs,
    engine::{
        EngineError,
        bootstrap::{ActivityKind, LocalEngine, log_line},
        conflicts::sha1_file,
        placeholder::publish_snapshot,
        trash::cancel_stale_tombstone,
    },
    state::{NodeKind, NodeRow, SyncState},
    store::Store,
};

/// How long a vanished backing write is retried before it is dropped.
pub const WRITE_VANISH_GRACE: Duration = Duration::from_secs(5);
/// Delay between vanished-backing retries (keeps the loop responsive).
pub const WRITE_VANISH_RETRY: Duration = Duration::from_millis(100);

/// Result of one write-through preparation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteResult {
    /// The row is `dirty` and the normal upload pump owns it.
    Queued {
        /// Existing remote node UID for a revision; `None` for a new file.
        node_uid: Option<String>,
    },
    /// Content already matches the synced revision; nothing to upload.
    Unchanged,
    /// The backing file is gone; a rename/delete path may own it.
    Vanished,
    /// The backing file exists but cannot be read; the row was parked errored.
    LocalFailure,
}

/// What the store queue should do after one preparation attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteDisposition {
    /// The upload pump owns the row now.
    Prepared,
    /// A transient failure: requeue immediately.
    Retry,
    /// A vanished file inside the grace window: requeue after the retry delay.
    Delayed,
    /// The vanished-file grace expired; the entry was dropped.
    Dropped,
}

/// One vanished backing write waiting out the rename/delete grace window.
#[derive(Debug, Clone, Copy)]
struct VanishedWrite {
    first: Instant,
    next_retry_at: Instant,
}

/// Vanished-write grace bookkeeping and row preparation.
#[derive(Debug, Clone)]
pub struct WriteThrough {
    vanished: HashMap<String, VanishedWrite>,
    grace: Duration,
    retry: Duration,
}

impl Default for WriteThrough {
    fn default() -> Self {
        Self::new(WRITE_VANISH_GRACE, WRITE_VANISH_RETRY)
    }
}

impl WriteThrough {
    /// Builds the writer; tests shrink the grace/retry windows.
    pub fn new(grace: Duration, retry: Duration) -> Self {
        Self {
            vanished: HashMap::new(),
            grace,
            retry,
        }
    }

    /// Paths currently inside the vanished grace window (diagnostics/tests).
    #[cfg(test)]
    pub fn vanished_paths(&self) -> usize {
        self.vanished.len()
    }

    /// Earliest delayed vanished-write retry, if any.
    ///
    /// The Store deliberately spawns no timer; the engine actor combines this
    /// deadline with its other retry deadlines so a delayed write can never
    /// be stranded after the queue holds it back.
    pub fn next_retry_deadline(&self) -> Option<Instant> {
        self.vanished
            .values()
            .map(|entry| entry.next_retry_at)
            .min()
    }

    /// Moves every already-due retry one slice into the future.
    ///
    /// `next_retry_deadline` must never return an instant in the past: the
    /// actor's select would otherwise wake continuously. This is called when
    /// the retry deadline fires and before the pump re-attempts the work.
    pub fn rearm_due_retries(&mut self, now: Instant) {
        for entry in self.vanished.values_mut() {
            if entry.next_retry_at <= now {
                entry.next_retry_at = now + self.retry;
            }
        }
    }

    /// Reads/hashes one backing file and creates or updates its dirty row.
    ///
    /// Does not start an upload and never awaits a transfer. Remote parent
    /// creation and the F7 name probe are the only sidecar calls.
    pub async fn prepare(
        &mut self,
        local: &mut LocalEngine,
        rel: &str,
    ) -> Result<WriteResult, EngineError> {
        let content_root = local.content_root().to_path_buf();
        let abs = to_abs(&content_root, rel);

        match std::fs::File::open(&abs) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(WriteResult::Vanished);
            }
            Err(error) => {
                record_local_failure(
                    local,
                    rel,
                    format!("read local file {}: {error}", abs.display()),
                );
                return Ok(WriteResult::LocalFailure);
            }
        }
        let meta = match std::fs::metadata(&abs) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(WriteResult::Vanished);
            }
            Err(error) => {
                record_local_failure(
                    local,
                    rel,
                    format!("stat local file {}: {error}", abs.display()),
                );
                return Ok(WriteResult::LocalFailure);
            }
        };
        let (sha1, size) = match sha1_file(&abs) {
            Ok(values) => values,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(WriteResult::Vanished);
            }
            Err(error) => {
                record_local_failure(
                    local,
                    rel,
                    format!("read local file {}: {error}", abs.display()),
                );
                return Ok(WriteResult::LocalFailure);
            }
        };
        let mtime = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs() as i64);
        let mode = {
            use std::os::unix::fs::PermissionsExt;
            (meta.permissions().mode() & 0o777) as u32
        };
        let name = rel.rsplit('/').next().unwrap_or(rel).to_owned();

        let parent_rel = rel.rsplit_once('/').map(|(parent, _)| parent);

        let (parent_uid, node_uid, synced_sha1) = {
            let row = local
                .db()
                .node_by_path(rel)
                .map_err(|error| EngineError::Workflow(error.to_string()))?;
            match row {
                Some(row) => {
                    if row.sync_state == SyncState::Synced
                        && row.sha1.as_deref() == Some(sha1.as_str())
                    {
                        // Content identical to the synced revision: the write
                        // wins over any queued delete for this node; a chmod
                        // may still have changed the local mode.
                        let _ = cancel_stale_tombstone(local.db(), rel, &row.node_uid);
                        if row.mode != Some(mode) {
                            let mut updated = row;
                            updated.mode = Some(mode);
                            local
                                .db()
                                .upsert_node(&updated)
                                .map_err(|error| EngineError::Workflow(error.to_string()))?;
                        }
                        return Ok(WriteResult::Unchanged);
                    }
                    let pending = row.node_uid.starts_with("pending:");
                    let parent = match row.parent_uid.clone() {
                        Some(parent) => Some(parent),
                        None if pending => Some(match parent_rel {
                            Some(parent) => local
                                .ensure_remote_folder(parent)
                                .await
                                .map_err(|error| EngineError::Workflow(error.to_string()))?,
                            None => local
                                .root_uid()
                                .map_err(|error| EngineError::Workflow(error.to_string()))?,
                        }),
                        None => None,
                    };
                    let node = if pending {
                        None
                    } else {
                        Some(row.node_uid.clone())
                    };
                    (parent, node, row.synced_sha1.clone())
                }
                None => {
                    // New file: ensure the folder chain exists remotely, then
                    // check for a remote sibling collision (F7) — without
                    // moving the file.
                    let parent = match parent_rel {
                        Some(parent) => local
                            .ensure_remote_folder(parent)
                            .await
                            .map_err(|error| EngineError::Workflow(error.to_string()))?,
                        None => local
                            .root_uid()
                            .map_err(|error| EngineError::Workflow(error.to_string()))?,
                    };
                    let api = local.api_clone();
                    let remote_name = match local.call(api.get_available_name(&parent, &name)).await
                    {
                        Ok(available) if available != name => {
                            log_line(&format!(
                                "{rel}: remote name collision on write-through (renamed to {available})"
                            ));
                            available
                        }
                        Ok(_) => name.clone(),
                        Err(error) => {
                            log_line(&format!(
                                "{rel}: write-through available-name probe failed; using {name}: {error}"
                            ));
                            name.clone()
                        }
                    };
                    local
                        .db()
                        .upsert_node(&NodeRow {
                            local_path: rel.to_owned(),
                            node_uid: format!("pending:{rel}"),
                            parent_uid: Some(parent),
                            name: remote_name,
                            kind: NodeKind::File,
                            size: Some(size as i64),
                            sha1: Some(sha1.clone()),
                            mtime,
                            mode: Some(mode),
                            sync_state: SyncState::Dirty,
                            pinned: false,
                            synced_sha1: None,
                        })
                        .map_err(|error| EngineError::Workflow(error.to_string()))?;
                    // The second upsert must not clobber the parent/name the
                    // first one resolved: keep the tuple empty and re-read.
                    (None, None, None)
                }
            }
        };

        // Re-read: for a brand-new file the upsert above already resolved the
        // parent uid (and possibly a collision-renamed remote name).
        let Some(current) = local
            .db()
            .node_by_path(rel)
            .map_err(|error| EngineError::Workflow(error.to_string()))?
        else {
            return Ok(WriteResult::Unchanged);
        };
        let uid = node_uid.clone().unwrap_or_else(|| current.node_uid.clone());
        let parent = parent_uid.or_else(|| current.parent_uid.clone());
        local
            .db()
            .upsert_node(&NodeRow {
                local_path: rel.to_owned(),
                node_uid: uid,
                parent_uid: parent,
                name: current.name.clone(),
                kind: NodeKind::File,
                size: Some(size as i64),
                sha1: Some(sha1),
                mtime,
                mode: Some(mode),
                sync_state: SyncState::Dirty,
                pinned: current.pinned,
                synced_sha1,
            })
            .map_err(|error| EngineError::Workflow(error.to_string()))?;
        let _ = local.db().clear_upload_failures(rel);
        local.clear_retry(rel);
        self.vanished.remove(rel);

        // A revision just reached an existing remote node. A same-node
        // tombstone is stale: the dirty row (or its retry) owns the content and
        // must never be trashed by the delete lane that queued it.
        if let Some(uploaded) = node_uid.as_deref()
            && cancel_stale_tombstone(local.db(), rel, uploaded).unwrap_or(false)
        {
            log_line(&format!(
                "{rel}: cancelled stale tombstone: in-place update superseded the queued delete"
            ));
        }

        Ok(WriteResult::Queued { node_uid })
    }

    /// Applies the vanished-grace policy and finishes the store queue entry.
    pub fn finish(
        &mut self,
        store: &Store,
        rel: &str,
        result: &Result<WriteResult, EngineError>,
    ) -> WriteDisposition {
        match result {
            Ok(WriteResult::Queued { .. })
            | Ok(WriteResult::Unchanged)
            | Ok(WriteResult::LocalFailure) => {
                self.vanished.remove(rel);
                store.finish_write(rel, true);
                WriteDisposition::Prepared
            }
            Ok(WriteResult::Vanished) => {
                let now = Instant::now();
                let entry = self
                    .vanished
                    .entry(rel.to_owned())
                    .or_insert(VanishedWrite {
                        first: now,
                        next_retry_at: now,
                    });
                if entry.first.elapsed() < self.grace {
                    entry.next_retry_at = now + self.retry;
                    log_line(&format!(
                        "{rel}: backing file vanished; allowing in-flight rename/write to settle"
                    ));
                    store.finish_write_delayed(rel, self.retry);
                    return WriteDisposition::Delayed;
                }
                self.vanished.remove(rel);
                log_line(&format!(
                    "{rel}: dropping vanished write after {:?}",
                    self.grace
                ));
                store.finish_write(rel, true);
                WriteDisposition::Dropped
            }
            Err(error) => {
                self.vanished.remove(rel);
                log_line(&format!("{rel}: write upload failed: {error}"));
                store.finish_write(rel, false);
                WriteDisposition::Retry
            }
        }
    }

    /// Prepares one write, applies grace/finish bookkeeping, and republishes
    /// the snapshot. The normal upload pump performs the transfer afterwards.
    pub async fn process(
        &mut self,
        local: &mut LocalEngine,
        store: &Store,
        rel: &str,
    ) -> Result<WriteResult, EngineError> {
        let result = self.prepare(local, rel).await;
        self.finish(store, rel, &result);
        if let Err(error) = publish_snapshot(local.db(), store, local.content_root()) {
            log_line(&format!("post-write VFS snapshot failed: {error}"));
        }
        result
    }
}

/// Records a local source that could not be read. Never contacts the uploader
/// with it; a fresh write heals the row.
fn record_local_failure(local: &mut LocalEngine, rel: &str, message: String) {
    {
        let db = local.db();
        let _ = db.set_sync_state(rel, SyncState::Dirty);
        let _ = db.mark_upload_errored(rel, &message);
    }
    local.clear_retry(rel);
    log_line(&format!(
        "{rel}: local upload source unreadable; node marked errored: {message}"
    ));
    local.emit_activity(ActivityKind::UploadErrored, rel, message);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::bootstrap::{
            LocalEngineConfig, LocalFuture, UploadFailure, UploadOutcome, UploadTransport,
            test_support::{NoopMaterializer, RecordingActions},
        },
        layout::SyncMode,
        sidecar::{
            Notification, NotificationStream, SidecarClient, UploadParams,
            mock::{Mock, MockHandle},
        },
        store::Store,
    };
    use std::{path::PathBuf, sync::Arc, time::Duration};
    use tokio::sync::Mutex as AsyncMutex;

    struct Rig {
        _dir: tempfile::TempDir,
        backing: PathBuf,
        mock: MockHandle,
        local: LocalEngine,
        store: Arc<Store>,
        writes: WriteThrough,
        client: SidecarClient,
    }

    struct UploadImpl {
        client: SidecarClient,
        notifications: Arc<AsyncMutex<NotificationStream>>,
    }

    impl UploadTransport for UploadImpl {
        fn upload<'a>(
            &'a mut self,
            params: &'a UploadParams,
        ) -> LocalFuture<'a, Result<UploadOutcome, UploadFailure>> {
            Box::pin(async move {
                let transfer_id = self
                    .client
                    .upload(params)
                    .await
                    .map_err(|error| UploadFailure::from_sidecar(&error))?;
                loop {
                    let notification = match tokio::time::timeout(
                        Duration::from_secs(5),
                        self.notifications.lock().await.recv(),
                    )
                    .await
                    {
                        Ok(Some(notification)) => notification,
                        Ok(None) => {
                            return Err(UploadFailure::aborted(
                                "sidecar notification stream closed",
                            ));
                        }
                        Err(_) => {
                            return Err(UploadFailure::aborted("transfer completion timed out"));
                        }
                    };
                    match notification {
                        Notification::TransferDone {
                            transfer_id: id,
                            node_uid,
                            ..
                        } if id == transfer_id => {
                            return Ok(UploadOutcome {
                                node_uid,
                                transfer_id: Some(transfer_id),
                            });
                        }
                        Notification::TransferError {
                            transfer_id: id,
                            code,
                            message,
                            retryable,
                            retry_after,
                        } if id == transfer_id => {
                            return Err(UploadFailure {
                                code,
                                message,
                                retryable,
                                retry_after,
                                aborted: false,
                                connection_lost: false,
                            });
                        }
                        _ => {}
                    }
                }
            })
        }
    }

    impl Rig {
        async fn with_remote(extra: &[(&str, &str, &[u8])]) -> Self {
            let dir = tempfile::Builder::new()
                .prefix("pds-w4-write-through-")
                .tempdir()
                .expect("tempdir");
            let root = dir.path().join("sync");
            let backing = dir.path().join("backing");
            std::fs::create_dir_all(&root).expect("root");
            std::fs::create_dir_all(&backing).expect("backing");
            let db_path = dir.path().join("state.db");
            let mock = Mock::new();
            let (client, notifications, handle) = mock.connect().await;
            let notifications = Arc::new(AsyncMutex::new(notifications));
            for (parent, name, content) in extra {
                handle.remote_create_file(parent, name, content);
            }
            let mut local = LocalEngine::new(
                client.clone(),
                crate::state::StateDb::open(&db_path).expect("db"),
                LocalEngineConfig {
                    root,
                    backing_dir: Some(backing.clone()),
                    mode: SyncMode::Placeholders,
                    watch_local: false,
                    retry_base: Duration::from_millis(1),
                    watcher_gate: None,
                },
                Box::new(NoopMaterializer),
                Box::new(UploadImpl {
                    client: client.clone(),
                    notifications,
                }),
                Box::new(RecordingActions::default()),
            );
            local.startup().await.expect("startup");
            let store = Arc::new(Store::new());
            publish_snapshot(local.db(), &store, &backing).expect("publish");
            Self {
                _dir: dir,
                backing,
                mock: handle,
                local,
                store,
                writes: WriteThrough::new(Duration::from_millis(20), Duration::from_millis(5)),
                client,
            }
        }

        fn write_backing(&self, rel: &str, content: &[u8]) {
            let abs = to_abs(&self.backing, rel);
            if let Some(parent) = abs.parent() {
                std::fs::create_dir_all(parent).expect("parent");
            }
            std::fs::write(abs, content).expect("backing write");
        }

        async fn process_and_upload(&mut self, rel: &str) -> WriteResult {
            self.store.record_write(rel);
            let request = self.store.next_work_request().expect("write request");
            assert_eq!(request.kind, crate::store::WorkKind::Write);
            let result = self
                .writes
                .process(&mut self.local, &self.store, &request.rel)
                .await
                .expect("process");
            self.local.pump_uploads().await.expect("pump");
            result
        }

        async fn shutdown(mut self) {
            let _ = self.local.shutdown().await;
            let _ = self.client;
            let _ = self.mock;
        }
    }

    #[tokio::test]
    async fn write_through_creates_then_revises_the_same_node() {
        let mut rig = Rig::with_remote(&[]).await;
        rig.write_backing("new.txt", b"fresh bytes");
        let result = rig.process_and_upload("new.txt").await;
        assert_eq!(result, WriteResult::Queued { node_uid: None });

        let uid = rig
            .mock
            .find_uid("root", "new.txt")
            .expect("uploaded new file");
        assert_eq!(
            rig.mock.file_content(&uid).as_deref(),
            Some(&b"fresh bytes"[..])
        );
        let row = rig.local.db().node_by_path("new.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.node_uid, uid);

        rig.write_backing("new.txt", b"changed bytes");
        let result = rig.process_and_upload("new.txt").await;
        assert_eq!(
            result,
            WriteResult::Queued {
                node_uid: Some(uid.clone())
            }
        );
        assert_eq!(
            rig.mock.file_content(&uid).as_deref(),
            Some(&b"changed bytes"[..])
        );
        assert_eq!(rig.mock.find_uid("root", "new.txt"), Some(uid));
        assert_eq!(
            rig.mock
                .child_names("root")
                .iter()
                .filter(|name| name.as_str() == "new.txt")
                .count(),
            1
        );
        assert!(rig.mock.trashed_uids().is_empty());
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn unchanged_synced_content_persists_mode_without_uploading() {
        let mut rig = Rig::with_remote(&[]).await;
        // hello.txt is already tracked and synced with known bytes.
        rig.write_backing("hello.txt", b"hello drive");
        rig.store.record_write("hello.txt");
        let request = rig.store.next_work_request().expect("write");
        let result = rig
            .writes
            .process(&mut rig.local, &rig.store, &request.rel)
            .await
            .expect("process");
        assert_eq!(result, WriteResult::Unchanged);
        assert!(rig.mock.uploaded_names().is_empty());
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.mode, Some(0o644));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn vanished_backing_file_is_delayed_then_dropped() {
        let mut rig = Rig::with_remote(&[]).await;
        rig.store.record_write("ghost.txt");
        let request = rig.store.next_work_request().expect("write");
        let result = rig
            .writes
            .process(&mut rig.local, &rig.store, &request.rel)
            .await
            .expect("process");
        assert_eq!(result, WriteResult::Vanished);
        // Not eligible until the retry delay elapses, and nothing was uploaded.
        assert!(rig.store.next_work_request().is_none());
        assert!(rig.mock.uploaded_names().is_empty());
        assert_eq!(rig.writes.vanished_paths(), 1);

        tokio::time::sleep(Duration::from_millis(30)).await;
        let request = rig.store.next_work_request().expect("retry write");
        let result = rig
            .writes
            .process(&mut rig.local, &rig.store, &request.rel)
            .await
            .expect("process");
        assert_eq!(result, WriteResult::Vanished);
        assert_eq!(rig.writes.vanished_paths(), 0);
        assert!(rig.local.db().node_by_path("ghost.txt").unwrap().is_none());
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn vanished_write_publishes_and_rearms_its_retry_deadline() {
        let mut rig = Rig::with_remote(&[]).await;
        rig.store.record_write("ghost.txt");
        let request = rig.store.next_work_request().expect("write");
        let result = rig
            .writes
            .process(&mut rig.local, &rig.store, &request.rel)
            .await
            .expect("process");
        assert_eq!(result, WriteResult::Vanished);
        let first = rig
            .writes
            .next_retry_deadline()
            .expect("delayed write must publish a deadline");
        assert!(first > Instant::now(), "deadline must be in the future");
        tokio::time::sleep(Duration::from_millis(10)).await;
        rig.writes.rearm_due_retries(Instant::now());
        let rearmed = rig
            .writes
            .next_retry_deadline()
            .expect("deadline stays set");
        assert!(
            rearmed > Instant::now(),
            "a due deadline must never spin the actor"
        );
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn unreadable_backing_content_is_errored_without_uploading() {
        if unsafe { libc::geteuid() } == 0 {
            return; // permission bits do not stop root
        }
        let mut rig = Rig::with_remote(&[]).await;
        rig.write_backing("hello.txt", b"hello drive");
        let abs = to_abs(&rig.backing, "hello.txt");
        std::fs::set_permissions(&abs, std::os::unix::fs::PermissionsExt::from_mode(0o000))
            .expect("chmod");
        let result = rig.process_and_upload("hello.txt").await;
        assert_eq!(result, WriteResult::LocalFailure);
        assert!(rig.mock.uploaded_names().is_empty());
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert!(rig.local.db().upload_error("hello.txt").unwrap().is_some());
        let _ = std::fs::set_permissions(&abs, std::os::unix::fs::PermissionsExt::from_mode(0o644));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn remote_name_collision_uploads_available_name_without_moving_local_path() {
        let mut rig = Rig::with_remote(&[]).await;
        // Remote-only sibling created after enumeration: the engine has no row
        // for the path, so this is the write-through F7 collision branch.
        rig.mock
            .remote_create_file("root", "collide.txt", b"remote original");
        rig.write_backing("collide.txt", b"local replacement");
        let result = rig.process_and_upload("collide.txt").await;
        assert_eq!(result, WriteResult::Queued { node_uid: None });
        let row = rig.local.db().node_by_path("collide.txt").unwrap().unwrap();
        assert_eq!(row.name, "collide (1).txt");
        assert_eq!(row.local_path, "collide.txt");
        let mut names = rig.mock.child_names("root");
        names.sort();
        assert!(names.contains(&"collide.txt".to_owned()));
        assert!(names.contains(&"collide (1).txt".to_owned()));
        assert!(to_abs(&rig.backing, "collide.txt").exists());
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn write_through_creates_missing_parent_folders() {
        let mut rig = Rig::with_remote(&[]).await;
        rig.write_backing("Projects/deep/note.txt", b"nested");
        let result = rig.process_and_upload("Projects/deep/note.txt").await;
        assert_eq!(result, WriteResult::Queued { node_uid: None });
        let projects = rig.mock.find_uid("root", "Projects").expect("Projects");
        let deep = rig.mock.find_uid(&projects, "deep").expect("deep");
        assert!(rig.mock.find_uid(&deep, "note.txt").is_some());
        let row = rig
            .local
            .db()
            .node_by_path("Projects/deep/note.txt")
            .unwrap()
            .unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        rig.shutdown().await;
    }
}
