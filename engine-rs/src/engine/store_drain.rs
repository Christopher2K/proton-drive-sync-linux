//! Exact Store work priority and dispatch.
//!
//! Port of the current Go main-loop store drain
//! (`engine-go/internal/engine/placeholder.go::drainStoreWork`). One call
//! handles exactly one unit so hydration, writes, pin replies, and remote
//! events interleave without starving control commands.
//!
//! Priority (matching Go):
//!
//! 1. queued pins (their hydration downloads run first),
//! 2. metadata-only `setattr` changes (row + snapshot, never a revision),
//! 3. hydration requests (download, install, then the idle eviction pass),
//! 4. bare `mkdir`s,
//! 5. delete → rename → write work.
//!
//! The delete/rename/write triple is popped atomically by
//! [`Store::next_work_request`], so an overwrite-rename cannot drain its write
//! before its delete and trash the destination node it just uploaded.
//!
//! # Integration (owned by the orchestrator)
//!
//! - Call [`StoreDrain::drain_one`] in a loop after every store wake (and once
//!   after bootstrap) until it returns `false`; it runs even while paused
//!   because hydration serves `open()` and deletes must queue durable
//!   tombstones for the guard.
//! - Route `Command::Pin` through [`StoreDrain::queue_pin`] and reply when the
//!   drain completes it; route `Command::Unpin` through
//!   [`Placeholder::unpin`].
//! - [`StoreDrain::drain_one`] uses the blocking hydration adapter; an actor
//!   that must not block should run the two-phase `prepare_hydration` /
//!   `finish_hydration` sequence instead (see `placeholder.rs`).

use std::collections::VecDeque;

use tokio::sync::oneshot;

use crate::{
    domain::path::to_abs,
    engine::{
        EngineError,
        bootstrap::{LocalEngine, LocalError, is_name_conflict, is_regular_file, now_unix},
        placeholder::Placeholder,
        trash::{self, LocalDeleteDecision, queue_tombstone},
    },
    sidecar::ERR_CODE_INTERNAL,
    state::db::like_under,
    store::{
        Store,
        hydration::HydrateRequest,
        queue::{MetadataChange, WorkRequest},
    },
};

#[cfg(test)]
use crate::engine::{
    bootstrap::log_line,
    placeholder::{HydrationTransport, download_to_backing, hydrate_one, publish_snapshot},
    write_through::WriteThrough,
};

/// One queued pin command awaiting its (recursive) hydration.
#[derive(Debug)]
pub struct PinRequest {
    /// Root-relative file or folder.
    pub rel: String,
    /// Reply resolved once every missing target hydrated.
    pub reply: oneshot::Sender<Result<(), EngineError>>,
}

/// One unit of Store work in the Go main-loop priority order.
///
/// The actor drains these one at a time so hydration, writes, pins, and
/// remote events interleave without starving control commands. Hydration is
/// deliberately returned as a request rather than performed here: the actor
/// starts the transfer and completes it from the notification stream.
#[derive(Debug)]
pub enum StoreUnit {
    /// A queued pin command (mark + hydrate).
    Pin(PinRequest),
    /// A metadata-only `setattr` change.
    Metadata(MetadataChange),
    /// An on-demand hydration request.
    Hydrate(HydrateRequest),
    /// A folder created through the mount.
    Mkdir(String),
    /// A delete/rename/write work unit.
    Work(WorkRequest),
}

/// Store-work drain policy and the pending pin command queue.
#[derive(Default)]
pub struct StoreDrain {
    pins: VecDeque<PinRequest>,
}

impl StoreDrain {
    /// Builds an empty drainer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Queues a pin command.
    ///
    /// Pin hydration can be slow, so it cannot run inline in the command
    /// handler; the reply resolves when the drain reaches the request.
    pub fn queue_pin(&mut self, rel: String, reply: oneshot::Sender<Result<(), EngineError>>) {
        self.pins.push_back(PinRequest { rel, reply });
    }

    /// Fails every command pin still queued behind an active transfer.
    ///
    /// Called from shutdown so a caller blocked in `Handle::pin` gets an
    /// immediate deterministic error instead of its 30-second reply timeout.
    pub fn fail_pending_pins(&mut self, error: EngineError) {
        for request in self.pins.drain(..) {
            let _ = request.reply.send(Err(error.clone()));
        }
    }

    /// Pops exactly one unit of store work in priority order.
    ///
    /// Hydration is returned as a request; callers that must not block start
    /// the transfer and finish it from the notification stream.
    pub fn next_unit(&mut self, store: &Store) -> Option<StoreUnit> {
        if let Some(request) = self.pins.pop_front() {
            return Some(StoreUnit::Pin(request));
        }
        if let Some(change) = store.next_metadata_request() {
            return Some(StoreUnit::Metadata(change));
        }
        if let Some(request) = store.next_hydrate_request() {
            return Some(StoreUnit::Hydrate(request));
        }
        if let Some(dir) = store.next_mkdir_request() {
            return Some(StoreUnit::Mkdir(dir));
        }
        store.next_work_request().map(StoreUnit::Work)
    }

    /// Handles exactly one unit of store work; returns `true` when it did.
    ///
    /// This blocking convenience is used by focused tests only; the actor
    /// uses [`Self::next_unit`] plus the two-phase hydration API.
    #[cfg(test)]
    pub async fn drain_one(
        &mut self,
        local: &mut LocalEngine,
        placeholder: &mut Placeholder,
        writes: &mut WriteThrough,
        transport: &mut dyn HydrationTransport,
    ) -> Result<bool, EngineError> {
        let store = placeholder.store();

        // 1. Pins queue downloads too; drain them first so a just-pinned file
        //    hydrates before unrelated requests.
        if let Some(request) = self.pins.pop_front() {
            let result = placeholder.pin(local, transport, &request.rel).await;
            let _ = request.reply.send(result);
            return Ok(true);
        }

        // 2. Metadata-only changes (setattr mtime/mode): row + snapshot, never
        //    the remote (hash unchanged).
        if let Some(change) = store.next_metadata_request() {
            placeholder.apply_metadata(local.db(), &change.rel, change.mtime, change.mode);
            return Ok(true);
        }

        // 3. Hydration: download on demand, then the idle-path eviction pass.
        //    The freshly hydrated file itself is protected from eviction.
        if let Some(request) = store.next_hydrate_request() {
            let _ = hydrate_one(local, store, transport, &request.rel, request.generation).await?;
            placeholder.maybe_evict(local.db(), &request.rel);
            // A cap change landed mid-hydration; apply it now, without the
            // just-hydrated-file protection.
            if placeholder.take_eviction_recheck() {
                placeholder.maybe_evict(local.db(), "");
            }
            return Ok(true);
        }

        // 4. Bare mkdirs have no write-queue entry to drag them out.
        if let Some(dir) = store.next_mkdir_request() {
            match local.ensure_remote_folder(&dir).await {
                Ok(_) => {
                    if let Err(error) = placeholder.publish(local.db()) {
                        log_line(&format!("post-mkdir VFS snapshot failed: {error}"));
                    }
                }
                Err(error) => {
                    log_line(&format!("{dir}: queued mkdir failed; re-queueing: {error}"));
                    store.requeue_mkdir(&dir);
                }
            }
            return Ok(true);
        }

        // 5. Deletes before renames and writes: an overwrite-rename queues the
        //    destination delete plus a rename onto the now-free path, resolved
        //    atomically by NextWorkRequest.
        if let Some(request) = store.next_work_request() {
            match request.kind {
                crate::store::WorkKind::Delete => {
                    if let Err(error) = handle_local_delete(local, placeholder, &request.rel) {
                        log_line(&format!(
                            "{}: write-through delete failed: {error}",
                            request.rel
                        ));
                    }
                    if let Err(error) = placeholder.publish(local.db()) {
                        log_line(&format!("post-delete VFS snapshot failed: {error}"));
                    }
                }
                crate::store::WorkKind::Rename => {
                    // An overwrite-rename of a never-hydrated remote
                    // placeholder over an existing destination must pull the
                    // source content to the destination path first: the
                    // rename delivers it as a revision of the destination node.
                    let source_ready = hydrate_overwrite_source(
                        local,
                        placeholder,
                        transport,
                        &request.rel,
                        &request.new_rel,
                    )
                    .await;
                    let result = match source_ready {
                        Ok(()) => {
                            local
                                .apply_local_rename(&request.rel, &request.new_rel)
                                .await
                        }
                        Err(error) => Err(LocalError::other(error.to_string())),
                    };
                    match result {
                        Ok(()) => {
                            refresh_renamed_backing(
                                local,
                                placeholder,
                                &request.rel,
                                &request.new_rel,
                            );
                            store.finish_rename(&request.rel, &request.new_rel, true, false);
                        }
                        Err(error) => {
                            log_line(&format!(
                                "{} -> {}: write-through rename failed: {error}",
                                request.rel, request.new_rel
                            ));
                            // A name conflict re-queues a few times then drops:
                            // renames drain before the upload pump, so retrying
                            // forever would starve the tombstone drain that
                            // frees the name.
                            let permanent = is_rename_name_conflict(&error);
                            if !store.finish_rename(
                                &request.rel,
                                &request.new_rel,
                                false,
                                permanent,
                            ) {
                                log_line(&format!(
                                    "{} -> {}: write-through rename dropped after repeated name conflicts; the remote keeps the source name",
                                    request.rel, request.new_rel
                                ));
                            }
                        }
                    }
                    if let Err(error) = placeholder.publish(local.db()) {
                        log_line(&format!("post-rename VFS snapshot failed: {error}"));
                    }
                }
                crate::store::WorkKind::Write => {
                    if let Err(error) = writes.process(local, store, &request.rel).await {
                        log_line(&format!("{}: write upload failed: {error}", request.rel));
                    }
                }
            }
            return Ok(true);
        }

        Ok(false)
    }
}

/// Source content an overwrite-rename must pull to the destination path first.
pub(crate) struct OverwriteSource {
    /// Remote node providing the bytes.
    pub uid: String,
    /// Source mtime applied to the installed destination.
    pub mtime: Option<i64>,
    /// Source mode applied to the installed destination.
    pub mode: Option<u32>,
}

/// Reports whether an overwrite-rename needs its source content downloaded.
///
/// The actor starts the download itself (two-phase, no blocking wait) and
/// completes the rename from the transfer notification.
pub(crate) fn overwrite_source(
    local: &LocalEngine,
    placeholder: &Placeholder,
    old_rel: &str,
    new_rel: &str,
) -> Result<Option<OverwriteSource>, EngineError> {
    let source = local
        .db()
        .node_by_path(old_rel)
        .map_err(|error| EngineError::Workflow(error.to_string()))?;
    let Some(source) = source else {
        return Ok(None);
    };
    if !source.is_file() || source.node_uid.starts_with("pending:") {
        return Ok(None);
    }
    let dest = local
        .db()
        .node_by_path(new_rel)
        .map_err(|error| EngineError::Workflow(error.to_string()))?;
    if !dest.is_some_and(|row| row.is_file()) {
        return Ok(None);
    }
    let target = to_abs(placeholder.content_root(), new_rel);
    if is_regular_file(&target) {
        return Ok(None);
    }
    Ok(Some(OverwriteSource {
        uid: source.node_uid,
        mtime: source.mtime,
        mode: source.mode,
    }))
}

/// Pulls a remote placeholder's content to the destination path when an
/// overwrite-rename would otherwise deliver no bytes (Go `downloadToBacking`).
#[cfg(test)]
async fn hydrate_overwrite_source(
    local: &mut LocalEngine,
    placeholder: &Placeholder,
    transport: &mut dyn HydrationTransport,
    old_rel: &str,
    new_rel: &str,
) -> Result<(), EngineError> {
    let source = local
        .db()
        .node_by_path(old_rel)
        .map_err(|error| EngineError::Workflow(error.to_string()))?;
    let Some(source) = source else {
        return Ok(());
    };
    if !source.is_file() || source.node_uid.starts_with("pending:") {
        return Ok(());
    }
    let dest = local
        .db()
        .node_by_path(new_rel)
        .map_err(|error| EngineError::Workflow(error.to_string()))?;
    if !dest.is_some_and(|row| row.is_file()) {
        return Ok(());
    }
    let target = to_abs(placeholder.content_root(), new_rel);
    if is_regular_file(&target) {
        return Ok(());
    }
    download_to_backing(
        local,
        transport,
        &source.node_uid,
        new_rel,
        source.mtime,
        source.mode,
    )
    .await
}

/// Re-registers backing content after a rename moved the rows (Go
/// `store.ForgetTree(old)` + `SetBacking` for the new subtree).
pub(crate) fn refresh_renamed_backing(
    local: &LocalEngine,
    placeholder: &Placeholder,
    old_rel: &str,
    new_rel: &str,
) {
    let store = placeholder.store();
    let root = placeholder.content_root();
    store.forget_backing_tree(old_rel);
    store.forget_backing_tree(new_rel);
    if let Ok(children) = local.db().nodes_under(&like_under(new_rel)) {
        for child in children {
            let abs = to_abs(root, &child.local_path);
            if is_regular_file(&abs) {
                store.set_backing(&child.local_path, &abs.to_string_lossy());
            }
        }
    }
    let own = to_abs(root, new_rel);
    if is_regular_file(&own) {
        store.set_backing(new_rel, &own.to_string_lossy());
    }
}

/// Applies the conservative local-delete policy with placeholder backing
/// cleanup.
///
/// Mirrors Go `handleLocalDelete`: unknown paths are ignored, never-synced
/// rows disappear locally only (unless an inbound overwrite-rename owns the
/// path), and synced rows get a durable tombstone. The backing file and store
/// bookkeeping are cleared only when no inbound rename is delivering content to
/// the same path.
pub(crate) fn handle_local_delete(
    local: &mut LocalEngine,
    placeholder: &Placeholder,
    rel: &str,
) -> Result<(), EngineError> {
    let store = placeholder.store();
    let rename_inbound = store.rename_inbound(rel);
    let overwrite_delete = store.take_overwrite_delete(rel);
    let row = local
        .db()
        .node_by_path(rel)
        .map_err(|error| EngineError::Workflow(error.to_string()))?;
    let Some(row) = row else {
        return Ok(());
    };
    local.file_ids_mut().remove(rel);

    match trash::decide_local_delete(Some(&row), overwrite_delete) {
        LocalDeleteDecision::Ignore => Ok(()),
        LocalDeleteDecision::RemoveLocalOnly => {
            local
                .db()
                .remove_node(rel)
                .map_err(|error| EngineError::Workflow(error.to_string()))?;
            store.forget(rel);
            let _ = std::fs::remove_file(to_abs(placeholder.content_root(), rel));
            Ok(())
        }
        LocalDeleteDecision::Tombstone => {
            queue_tombstone(local.db(), rel, &row.node_uid, now_unix())
                .map_err(|error| EngineError::Workflow(error.to_string()))?;
            if !rename_inbound {
                store.forget(rel);
                let _ = std::fs::remove_file(to_abs(placeholder.content_root(), rel));
            }
            Ok(())
        }
    }
}

/// Reports whether a rename failure is the "destination name already exists"
/// class (retrying cannot heal it alone).
pub(crate) fn is_rename_name_conflict(error: &LocalError) -> bool {
    let LocalError::Sidecar(error) = error else {
        return false;
    };
    if is_name_conflict(error) {
        return true;
    }
    error.code() == Some(ERR_CODE_INTERNAL)
        && error.to_string().to_lowercase().contains("already exists")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::{
            bootstrap::{
                LocalEngineConfig, LocalFuture, UploadFailure, UploadOutcome, UploadTransport,
                test_support::{NoopMaterializer, RecordingActions},
            },
            placeholder::Placeholder,
        },
        layout::SyncMode,
        sidecar::{
            Notification, NotificationStream, SidecarClient, UploadParams,
            mock::{Mock, MockHandle},
        },
        state::{StateDb, SyncState},
        store::Store,
    };
    use std::path::Path;
    use std::{path::PathBuf, sync::Arc, time::Duration};
    use tokio::sync::{Mutex as AsyncMutex, oneshot};

    struct BlockingTransport {
        client: SidecarClient,
        notifications: Arc<AsyncMutex<NotificationStream>>,
    }

    impl crate::engine::placeholder::HydrationStarter for BlockingTransport {
        fn start_download<'a>(
            &'a mut self,
            uid: &'a str,
            temp: &'a Path,
        ) -> LocalFuture<'a, Result<String, UploadFailure>> {
            Box::pin(async move {
                self.client
                    .download(uid, &temp.to_string_lossy())
                    .await
                    .map_err(|error| UploadFailure::from_sidecar(&error))
            })
        }
    }

    impl crate::engine::placeholder::HydrationTransport for BlockingTransport {
        fn await_download<'a>(
            &'a mut self,
            transfer_id: &'a str,
        ) -> LocalFuture<'a, Result<(), UploadFailure>> {
            Box::pin(async move {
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
                            transfer_id: id, ..
                        } if id == transfer_id => {
                            return Ok(());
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

    struct Rig {
        _dir: tempfile::TempDir,
        backing: PathBuf,
        mock: MockHandle,
        local: LocalEngine,
        db: StateDb,
        store: Arc<Store>,
        placeholder: Placeholder,
        writes: WriteThrough,
        drain: StoreDrain,
        transport: BlockingTransport,
        _client: SidecarClient,
    }

    impl Rig {
        async fn new() -> Self {
            Self::with_remote(&[]).await
        }

        async fn with_remote(extra: &[(&str, &str, &[u8])]) -> Self {
            let dir = tempfile::Builder::new()
                .prefix("pds-w4-store-drain-")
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
            let db = StateDb::open(&db_path).expect("db");
            let mut local = LocalEngine::new(
                client.clone(),
                db.clone(),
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
                    notifications: Arc::clone(&notifications),
                }),
                Box::new(RecordingActions::default()),
            );
            local.startup().await.expect("startup");
            let store = Arc::new(Store::new());
            publish_snapshot(local.db(), &store, &backing).expect("publish");
            let placeholder = Placeholder::new(Arc::clone(&store), backing.clone(), None);
            let transport = BlockingTransport {
                client: client.clone(),
                notifications,
            };
            Self {
                _dir: dir,
                backing,
                mock: handle,
                local,
                db,
                store,
                placeholder,
                writes: WriteThrough::default(),
                drain: StoreDrain::new(),
                transport,
                _client: client,
            }
        }

        async fn drain(&mut self) -> bool {
            self.drain
                .drain_one(
                    &mut self.local,
                    &mut self.placeholder,
                    &mut self.writes,
                    &mut self.transport,
                )
                .await
                .expect("drain")
        }

        async fn shutdown(mut self) {
            let _ = self.local.shutdown().await;
            let _ = self.db;
            let _ = self.mock;
        }
    }

    #[tokio::test]
    async fn drain_priority_is_pins_metadata_hydration_mkdir_then_work() {
        let mut rig = Rig::new().await;

        // Pin outranks everything else.
        let (reply, receiver) = oneshot::channel();
        rig.drain.queue_pin("hello.txt".to_owned(), reply);
        rig.store
            .record_metadata("hello.txt", Some(1_600_000_000), None);
        assert!(rig.drain().await);
        receiver.await.expect("pin reply").expect("pin ok");
        assert!(rig.store.backing_path("hello.txt").is_some());

        // The pin unit did not consume the metadata record; the next unit does
        // even though a hydrate request is queued.
        rig.store
            .record_metadata("hello.txt", Some(1_600_000_001), None);
        rig.store.begin_hydrate("Documents/other.txt");
        assert!(rig.drain().await); // metadata
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.mtime, Some(1_600_000_001));
        assert_eq!(rig.store.pending_hydrations(), 1);

        // Hydration next, then mkdir.
        rig.store.record_mkdir("NewFolder");
        assert!(rig.drain().await); // hydration (may fail: no such remote row)
        assert!(rig.drain().await); // mkdir
        assert!(
            rig.mock
                .child_names("root")
                .contains(&"NewFolder".to_owned())
        );

        // Work last: a bare delete queues a durable tombstone.
        rig.store.record_delete("Documents");
        assert!(rig.drain().await);
        let tombstones = rig.local.db().tombstones().unwrap();
        assert!(
            tombstones
                .iter()
                .any(|tombstone| tombstone.local_path == "Documents")
        );
        // The row (and therefore the snapshot entry) stays until the tombstone
        // drains; the VFS already treats the path as deleted.
        assert!(rig.store.has_pending_delete("Documents"));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn overwrite_rename_destination_is_not_tombstoned_before_its_revision_uploads() {
        let mut rig = Rig::new().await;
        std::fs::write(to_abs(&rig.backing, "hello.txt"), b"replacement bytes").expect("backing");
        // Atomic-save shape: write a temp name, then rename it over hello.txt.
        rig.store
            .record_overwrite("hello.txt", "tmp-save", "hello.txt");

        // Delete lane first: the destination is being replaced, not deleted.
        assert!(rig.drain().await);
        assert!(
            rig.local.db().tombstones().unwrap().is_empty(),
            "an inbound overwrite must not enqueue a user tombstone"
        );
        assert!(rig.drain().await); // rename
        assert!(rig.drain().await); // write preparation
        rig.local.pump_uploads().await.expect("pump upload");

        assert_eq!(
            rig.mock.file_content("node-hello").as_deref(),
            Some(&b"replacement bytes"[..])
        );
        assert!(rig.mock.trashed_uids().is_empty());
        assert_eq!(
            rig.mock.find_uid("root", "hello.txt").as_deref(),
            Some("node-hello")
        );
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn drain_rename_rekeys_without_trashing_content() {
        let mut rig = Rig::new().await;
        assert!(rig.store.backing_path("hello.txt").is_none());
        // Hydrate first so the rename also carries backing content.
        rig.store.begin_hydrate("hello.txt");
        assert!(rig.drain().await); // hydration + the idle eviction pass
        assert!(rig.store.backing_path("hello.txt").is_some());

        rig.store.record_rename("hello.txt", "hi.txt");
        assert!(rig.drain().await);
        assert!(rig.local.db().node_by_path("hello.txt").unwrap().is_none());
        let row = rig.local.db().node_by_path("hi.txt").unwrap().unwrap();
        assert_eq!(row.node_uid, "node-hello");
        assert!(rig.store.snapshot().by_path.contains_key("hi.txt"));
        assert!(!rig.store.snapshot().by_path.contains_key("hello.txt"));
        assert_eq!(
            rig.mock.file_content("node-hello").as_deref(),
            Some(&b"hello drive"[..])
        );
        assert!(rig.mock.trashed_uids().is_empty());
        assert!(rig.mock.find_uid("root", "hi.txt").is_some());
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn overwrite_rename_hydrates_the_placeholder_source_before_trashing_it() {
        let mut rig = Rig::with_remote(&[("root", "src.txt", b"source bytes")]).await;
        let src_uid = rig.mock.find_uid("root", "src.txt").expect("source node");
        // "hello.txt" is the remote destination; its backing is not hydrated.
        assert!(rig.store.backing_path("hello.txt").is_none());
        rig.store.record_rename("src.txt", "hello.txt");
        assert!(rig.drain().await);
        rig.local.pump_uploads().await.expect("pump");

        // Destination content came from the source node, uploaded as a
        // revision of the existing destination node.
        assert_eq!(
            rig.mock.file_content("node-hello").as_deref(),
            Some(&b"source bytes"[..])
        );
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.node_uid, "node-hello");
        assert_eq!(row.sync_state, SyncState::Synced);
        // The source was trashed (overwrite semantics), never left behind.
        assert!(rig.mock.trashed_uids().contains(&src_uid));
        assert!(rig.mock.find_uid("root", "src.txt").is_none());
        assert!(rig.store.snapshot().by_path.contains_key("hello.txt"));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn drain_write_prepares_a_dirty_row_then_the_pump_uploads_it() {
        let mut rig = Rig::new().await;
        let abs = to_abs(&rig.backing, "fresh.txt");
        std::fs::write(&abs, b"fresh bytes").expect("backing");
        rig.store.record_write("fresh.txt");
        assert!(rig.drain().await);
        let row = rig.local.db().node_by_path("fresh.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert!(!rig.store.is_write_pending("fresh.txt"));

        rig.local.pump_uploads().await.expect("pump");
        let uid = rig.mock.find_uid("root", "fresh.txt").expect("uploaded");
        assert_eq!(
            rig.mock.file_content(&uid).as_deref(),
            Some(&b"fresh bytes"[..])
        );
        let row = rig.local.db().node_by_path("fresh.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert!(rig.store.snapshot().by_path.contains_key("fresh.txt"));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn drain_delete_of_unsynced_row_is_local_only() {
        let mut rig = Rig::new().await;
        rig.local
            .db()
            .set_sync_state("Documents", SyncState::Dirty)
            .unwrap();
        rig.store.record_delete("Documents");
        assert!(rig.drain().await);
        assert!(rig.local.db().node_by_path("Documents").unwrap().is_none());
        assert!(rig.local.db().tombstones().unwrap().is_empty());
        assert!(!rig.store.snapshot().by_path.contains_key("Documents"));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn empty_drain_reports_no_work() {
        let mut rig = Rig::new().await;
        assert!(!rig.drain().await);
        rig.shutdown().await;
    }
}
