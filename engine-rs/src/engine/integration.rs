//! Composite mirror and placeholder workflows: the integrated engine.
//!
//! This module composes the independently implemented lanes into one actor
//! [`Workflows`] implementation:
//!
//! * [`LocalEngine`] — bootstrap/recovery, initial sync, watcher batches,
//!   hashing, folder creation, and the two-phase upload state machine.
//! * [`RemoteEvents`] — cursor park/replay, ancestor resolution, rename
//!   rekeying, remote delete safety, and keep-both conflicts.
//! * [`TransferCoordinator`] — one-at-a-time transfer correlation, backlog,
//!   pause/resume, and completion.
//! * [`crate::engine::download`] — safe temp install, metadata, retries.
//! * [`GuardState`] — durable mass-deletion guard and tombstone drain.
//! * [`Store`] — created and wired for placeholder hydration; mirror mode does
//!   not queue store work.
//!
//! # Actor safety
//!
//! Uploads and downloads are state machines. The actor owns the single sidecar
//! notification stream (through a bounded forwarder that never drops events);
//! a transfer is started, its row persisted, and the actor continues. A
//! matching `transfer.done`/`transfer.error` completes it. The blocking
//! bootstrap phase happens before the actor exists and may await transfers
//! directly.
//!
//! # Work-pump order
//!
//! Every input ends with [`MirrorWorkflows::pump`], which drains exactly:
//! tombstones → buffered remote events → download retries → uploads, matching
//! [`PUMP_ORDER`].

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokio::sync::{Mutex as AsyncMutex, Notify, oneshot};

use crate::{
    domain::{
        clock::{Clock, SystemClock},
        path::{is_internal_path, to_abs},
    },
    layout::SyncMode,
    runtime::{InboxProjection, ProjectionSource, StatusProjection},
    sidecar::{
        DriveEvent, Error as SidecarError, Node, Notification, NotificationStream, SidecarClient,
        UploadParams,
    },
    state::{StateDb, SyncState},
    store::Store,
    wire::ErroredItem,
};

use super::{
    EngineContext, EngineError, Inbox, RunState, Status, Workflows,
    bootstrap::{
        ActivityKind, ActivityRecord, DownloadRequest, LocalActions, LocalEngine,
        LocalEngineConfig, LocalError, LocalFuture, Materializer, UploadFailure, UploadOutcome,
        UploadTransport, is_regular_file, log_line, now_unix,
    },
    conflicts::{move_local_aside, parked_conflicts, sha1_file},
    download::{self, DownloadPaths},
    local_upload::ContentFingerprint,
    placeholder::{
        HydrationJob, HydrationOutcome, HydrationStarter, Placeholder, abort_hydration,
        abort_pending_hydrations, cache_used, finish_hydration, prepare_backing_download,
        prepare_hydration,
    },
    remote_events::{
        DownloadDisposition, RemoteError, RemoteEvents, RemoteGateway, RemoteInbox, RemoteObserver,
        UploadedHeads,
    },
    store_drain::{
        OverwriteSource, StoreDrain, StoreUnit, handle_local_delete, is_rename_name_conflict,
        overwrite_source, refresh_renamed_backing,
    },
    transfer::{
        Observation, TransferCompletion, TransferCoordinator, TransferFailure, TransferKind,
        TransferRecord, TransferSuccess,
    },
    trash::{self, DrainOutcome, DrainStep, GuardState, TrashEvent},
    watcher::LocalBatch,
    write_through::WriteThrough,
};

use super::watcher::EventOp;

/// Bootstrap call deadline for a sidecar request.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Completion wait for one bootstrap transfer.
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(300);
/// Bound for a best-effort `transfer.cancel` during shutdown. Shutdown must
/// finish inside the adapter's five-second window even when the sidecar is
/// already unresponsive.
const SHUTDOWN_CANCEL_TIMEOUT: Duration = Duration::from_millis(750);

/// Shared single-consumer sidecar notification stream with a replay backlog.
///
/// The bootstrap phase owns it directly; after bootstrap the session takes the
/// receiver out and forwards it to the actor over a bounded channel, so the
/// actor never lends its receiver to a blocking transfer.
#[derive(Default)]
pub struct NotificationHub {
    stream: AsyncMutex<Option<NotificationStream>>,
    backlog: AsyncMutex<Vec<Notification>>,
}

impl NotificationHub {
    /// Wraps the runtime's single notification stream.
    pub fn new(stream: NotificationStream) -> Arc<Self> {
        Arc::new(Self {
            stream: AsyncMutex::new(Some(stream)),
            backlog: AsyncMutex::new(Vec::new()),
        })
    }

    async fn recv(&self) -> Option<Notification> {
        let mut stream = self.stream.lock().await;
        match stream.as_mut() {
            Some(stream) => stream.recv().await,
            None => None,
        }
    }

    async fn keep(&self, notification: Notification) {
        self.backlog.lock().await.push(notification);
    }

    /// Removes the receiver (after bootstrap) and returns it with the backlog
    /// of notifications observed mid-transfer, oldest first.
    pub async fn take(&self) -> (Option<NotificationStream>, Vec<Notification>) {
        let stream = self.stream.lock().await.take();
        let backlog = std::mem::take(&mut *self.backlog.lock().await);
        (stream, backlog)
    }
}

/// Bootstrap-only upload seam.
struct BootstrapTransport {
    client: SidecarClient,
    hub: Arc<NotificationHub>,
    db: StateDb,
    content_root: PathBuf,
}

impl UploadTransport for BootstrapTransport {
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
            let rel = crate::domain::path::to_rel(&self.content_root, Path::new(&params.path))
                .unwrap_or_else(|| params.name.clone());
            persist_transfer(&self.db, &transfer_id, "upload", Some(&rel), "running", "");
            let result = wait_for_transfer(&self.hub, &transfer_id).await;
            match &result {
                Ok(_) => persist_transfer(&self.db, &transfer_id, "upload", Some(&rel), "done", ""),
                Err(failure) => persist_transfer(
                    &self.db,
                    &transfer_id,
                    "upload",
                    Some(&rel),
                    "error",
                    &failure.error_text(),
                ),
            }
            result.map(|success| UploadOutcome {
                node_uid: success.node_uid,
                transfer_id: Some(transfer_id),
            })
        })
    }
}

/// Bootstrap-only materializer: downloads a temp file and installs it.
struct BootstrapMaterializer {
    client: SidecarClient,
    hub: Arc<NotificationHub>,
    db: StateDb,
}

impl Materializer for BootstrapMaterializer {
    fn materialize<'a>(
        &'a mut self,
        _db: &'a StateDb,
        content_root: &'a Path,
        request: &'a DownloadRequest,
    ) -> LocalFuture<'a, Result<(), LocalError>> {
        Box::pin(async move {
            let paths = DownloadPaths::plan(content_root, &request.rel);
            download::prepare(&paths)?;
            // Match the Go bootstrap path: `drive.getNode` precedes every
            // bootstrap `drive.download` (it supplies the authoritative mtime).
            // A vanished/erroring node does not abort the transfer, exactly as
            // Go's `tryDownloadFile` keeps going with the DB metadata.
            let remote_mtime = match self.client.get_node(&request.uid).await {
                Ok(node) => node.mtime.or(request.mtime),
                Err(error) => {
                    log_line(&format!(
                        "{}: bootstrap getNode {} failed; downloading with stored metadata: {error}",
                        request.rel, request.uid
                    ));
                    request.mtime
                }
            };
            let temp = paths.temp_abs.to_string_lossy().into_owned();
            let transfer_id = self
                .client
                .download(&request.uid, &temp)
                .await
                .map_err(LocalError::Sidecar)?;
            persist_transfer(
                &self.db,
                &transfer_id,
                "download",
                Some(&request.rel),
                "running",
                "",
            );
            match wait_for_transfer(&self.hub, &transfer_id).await {
                Ok(_) => {
                    download::install(&paths, remote_mtime, request.mode)?;
                    persist_transfer(
                        &self.db,
                        &transfer_id,
                        "download",
                        Some(&request.rel),
                        "done",
                        "",
                    );
                    Ok(())
                }
                Err(failure) => {
                    download::discard(&paths);
                    persist_transfer(
                        &self.db,
                        &transfer_id,
                        "download",
                        Some(&request.rel),
                        "error",
                        &failure.error_text(),
                    );
                    Err(LocalError::other(format!(
                        "download `{}`: {}",
                        request.rel, failure.message
                    )))
                }
            }
        })
    }
}

fn persist_transfer(
    db: &StateDb,
    transfer_id: &str,
    kind: &str,
    local_path: Option<&str>,
    state: &str,
    error: &str,
) {
    let _ = db.upsert_transfer(&crate::state::db::Transfer {
        transfer_id: transfer_id.to_owned(),
        kind: kind.to_owned(),
        local_path: local_path.map(str::to_owned),
        node_uid: None,
        bytes: 0,
        total: None,
        state: state.to_owned(),
        error: Some(error.to_owned()),
        updated_at: now_unix(),
    });
}

async fn wait_for_transfer(
    hub: &Arc<NotificationHub>,
    transfer_id: &str,
) -> Result<TransferSuccess, UploadFailure> {
    loop {
        let notification = match tokio::time::timeout(TRANSFER_TIMEOUT, hub.recv()).await {
            Ok(Some(notification)) => notification,
            Ok(None) => {
                return Err(UploadFailure::aborted(
                    "sidecar notification stream closed during a transfer",
                ));
            }
            Err(_) => return Err(UploadFailure::aborted("transfer completion timed out")),
        };
        match notification {
            Notification::TransferDone {
                transfer_id: id,
                node_uid,
                node_revision_uid,
            } if id == transfer_id => {
                return Ok(TransferSuccess {
                    node_uid,
                    node_revision_uid,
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
            other => hub.keep(other).await,
        }
    }
}

/// A download started by the gateway and awaiting its completion notification.
#[derive(Debug, Clone)]
struct PendingDownload {
    uid: String,
    rel: String,
    paths: DownloadPaths,
    node: Node,
    mode: Option<u32>,
    /// Hash of the destination file when the transfer started (`None` when it
    /// did not exist or was not a regular file). The completion refuses to
    /// install over different or newly appeared content, so an OS-level local
    /// edit/delete during the transfer can never be silently replaced.
    baseline_sha1: Option<String>,
    /// Store mutation generation armed for a placeholder/direct download.
    /// Mirrors are downloaded without touching the VFS, so they use only the
    /// on-disk baseline reconciliation.
    generation: Option<u64>,
}

/// Hash of a regular file at `path`, or `None` when absent/not a file.
fn regular_sha1(path: &Path) -> Option<String> {
    if !is_regular_file(path) {
        return None;
    }
    sha1_file(path).ok().map(|(sha, _)| sha)
}

#[derive(Default)]
struct PendingDownloads {
    by_transfer: HashMap<String, PendingDownload>,
}

/// Real [`RemoteGateway`] over the sidecar client.
///
/// Downloads are started (never awaited) and tracked in [`PendingDownloads`];
/// the event pipeline buffers and replays the event until the installed file
/// makes the same call idempotently succeed.
pub struct SidecarGateway {
    client: SidecarClient,
    content_root: PathBuf,
    db: StateDb,
    pending: Mutex<PendingDownloads>,
    #[cfg(test)]
    list_children_calls: std::sync::atomic::AtomicUsize,
}

impl SidecarGateway {
    /// Builds the gateway over the signed-in sidecar client.
    pub fn new(client: SidecarClient, content_root: PathBuf, db: StateDb) -> Arc<Self> {
        Arc::new(Self {
            client,
            content_root,
            db,
            pending: Mutex::new(PendingDownloads::default()),
            #[cfg(test)]
            list_children_calls: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    #[cfg(test)]
    fn list_children_count(&self) -> usize {
        self.list_children_calls
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn pending_lock(&self) -> std::sync::MutexGuard<'_, PendingDownloads> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Removes a completed download from the registry.
    fn take_pending(&self, transfer_id: &str) -> Option<PendingDownload> {
        self.pending_lock().by_transfer.remove(transfer_id)
    }

    /// Root-relative destination for a started download, if still pending.
    fn pending_rel(&self, transfer_id: &str) -> Option<String> {
        self.pending_lock()
            .by_transfer
            .get(transfer_id)
            .map(|pending| pending.rel.clone())
    }
}

impl RemoteGateway for SidecarGateway {
    async fn get_node(&self, uid: &str) -> Result<Node, SidecarError> {
        self.client.get_node(uid).await
    }

    async fn get_root(&self) -> Result<Node, SidecarError> {
        self.client.get_root().await
    }

    async fn list_children(&self, parent_uid: &str) -> Result<Vec<Node>, SidecarError> {
        #[cfg(test)]
        self.list_children_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.client.list_children(parent_uid).await
    }

    async fn get_available_name(
        &self,
        parent_uid: &str,
        name: &str,
    ) -> Result<String, SidecarError> {
        self.client.get_available_name(parent_uid, name).await
    }

    async fn rename_node(&self, node_uid: &str, new_name: &str) -> Result<Node, SidecarError> {
        self.client.rename_node(node_uid, new_name).await
    }

    async fn download_file(
        &self,
        node_uid: &str,
        rel: &str,
    ) -> Result<DownloadDisposition, SidecarError> {
        let node = self.client.get_node(node_uid).await?;
        let abs = to_abs(&self.content_root, rel);
        // A replay after `transfer.done` finds verified content in place.
        if crate::engine::conflicts::is_regular_file(&abs) {
            let installed = crate::engine::bootstrap::sha1_file(&abs)
                .map(|(sha, _)| node.sha1.as_deref().is_none_or(|expected| expected == sha))
                .unwrap_or(false);
            if installed {
                return Ok(DownloadDisposition::Installed);
            }
        }

        let paths = DownloadPaths::plan(&self.content_root, rel);
        download::prepare(&paths).map_err(|error| SidecarError::Io(error.to_string()))?;
        let baseline_sha1 = regular_sha1(&paths.final_abs);
        let temp = paths.temp_abs.to_string_lossy().into_owned();
        let transfer_id = self.client.download(node_uid, &temp).await?;
        let mode = self
            .db
            .node_by_path(rel)
            .ok()
            .flatten()
            .and_then(|row| row.mode);
        self.pending_lock().by_transfer.insert(
            transfer_id.clone(),
            PendingDownload {
                uid: node_uid.to_owned(),
                rel: rel.to_owned(),
                paths,
                node,
                mode,
                baseline_sha1,
                generation: None,
            },
        );
        Ok(DownloadDisposition::Started { transfer_id })
    }
}

/// Observer that records conflicts/skips into the session activity feed.
struct IntegrationObserver {
    sink: Arc<Mutex<Vec<ActivityRecord>>>,
    notify: Arc<Notify>,
}

impl IntegrationObserver {
    fn record(&self, kind: ActivityKind, path: &str, detail: impl Into<String>) {
        let record = ActivityRecord {
            at_unix: now_unix(),
            kind,
            path: path.to_owned(),
            detail: detail.into(),
        };
        log_line(&format!(
            "activity {} {}: {}",
            record.kind.as_str(),
            record.path,
            record.detail
        ));
        self.sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(record);
        self.notify.notify_one();
    }
}

impl RemoteObserver for IntegrationObserver {
    fn conflict(&mut self, rel: &str, detail: &str) {
        self.record(ActivityKind::Conflict, rel, detail);
    }

    fn skipped(&mut self, rel: &str, detail: &str) {
        self.record(ActivityKind::Skipped, rel, detail);
    }

    fn note(&mut self, message: &str) {
        log_line(message);
    }
}

/// Local delete and conflict actions for [`LocalEngine`]'s synchronous seams.
///
/// A changed remote head cannot be downloaded synchronously on the actor; it
/// moves the local bytes to a keep-both name and queues the remote head for the
/// two-phase download pipeline.
pub struct MirrorActions {
    clock: SystemClock,
    manual_downloads: Arc<Mutex<VecDeque<(String, String)>>>,
}

impl MirrorActions {
    /// Builds the actions seam.
    pub fn new(manual_downloads: Arc<Mutex<VecDeque<(String, String)>>>) -> Self {
        Self {
            clock: SystemClock,
            manual_downloads,
        }
    }
}

impl super::bootstrap::LocalActions for MirrorActions {
    fn rename_for_conflict<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        rel: &'a str,
    ) -> LocalFuture<'a, Result<String, LocalError>> {
        Box::pin(async move {
            move_local_aside(db, content_root, rel, self.clock.now())
                .map_err(|error| LocalError::other(error.to_string()))
        })
    }

    fn keep_remote_head_as_conflict<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        rel: &'a str,
        remote: &'a Node,
    ) -> LocalFuture<'a, Result<(), LocalError>> {
        Box::pin(async move {
            let conflict = move_local_aside(db, content_root, rel, self.clock.now())
                .map_err(|error| LocalError::other(error.to_string()))?;
            log_line(&format!(
                "{rel}: remote head changed while local copy dirty: keeping both (renamed to {conflict})"
            ));
            self.manual_downloads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push_back((rel.to_owned(), remote.uid.clone()));
            Ok(())
        })
    }

    fn local_delete<'a>(
        &'a mut self,
        db: &'a StateDb,
        _content_root: &'a Path,
        rel: &'a str,
    ) -> LocalFuture<'a, Result<(), LocalError>> {
        Box::pin(async move {
            let row = db.node_by_path(rel)?;
            match trash::decide_local_delete(row.as_ref(), false) {
                trash::LocalDeleteDecision::Ignore => {}
                trash::LocalDeleteDecision::RemoveLocalOnly => {
                    trash::remove_node_recursive(db, rel)?;
                }
                trash::LocalDeleteDecision::Tombstone => {
                    let row = row.expect("synced row exists");
                    trash::queue_tombstone(db, rel, &row.node_uid, now_unix())?;
                }
            }
            Ok(())
        })
    }
}

/// One active or pending piece of transfer work.
#[derive(Debug, Clone)]
enum PendingWork {
    Upload {
        rel: String,
        /// The hash that was handed to the sidecar. Completion compares it
        /// with the row so newer local bytes are never marked synced.
        sha1: String,
        /// Content generation captured with `sha1`; completion re-checks it
        /// so a write that raced the transfer uploads as one follow-up
        /// revision instead of producing a self-conflict.
        fingerprint: ContentFingerprint,
    },
    Download {
        event: DriveEvent,
        rel: String,
    },
    ManualDownload {
        rel: String,
        uid: String,
    },
}

/// Why a failing download must be retried after its backoff.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DownloadOrigin {
    /// A buffered remote event owns the replay (and therefore the retry).
    Event,
    /// A manual/head-conflict or row-pump download; the uid is needed to
    /// reissue the request after a transient failure.
    Manual { uid: String },
}

/// One due manual download retry kept across actor inputs.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ManualRetry {
    uid: String,
    at: Instant,
    /// Consecutive failures for this manual download.
    ///
    /// Head-conflict downloads remove the original row and have no DB row
    /// until the head installs, so `nodes.retry_count` cannot count attempts.
    /// Keep the count here to apply the same per-attempt exponential schedule
    /// Go derives from `RecordRetryableFailure` when a row exists.
    attempts: i64,
}

/// Starts placeholder hydration downloads for the actor.
struct SidecarHydrationStarter {
    client: SidecarClient,
}

impl HydrationStarter for SidecarHydrationStarter {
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

/// Why a hydration transfer was started.
enum HydrationPurpose {
    /// A VFS open (or an evicted placeholder re-open).
    Plain,
    /// An overwrite-rename needs the source bytes at the destination first.
    Rename { old_rel: String, new_rel: String },
}

/// The single in-flight hydration transfer.
struct InFlightHydration {
    job: HydrationJob,
    purpose: HydrationPurpose,
}

/// One queued pin command waiting for its targets to hydrate.
struct PinWait {
    remaining: HashSet<String>,
    reply: oneshot::Sender<Result<(), EngineError>>,
}

/// Shared projection cache read by the runtime pumps.
#[derive(Default)]
pub struct MirrorProjection {
    status: Mutex<Option<StatusProjection>>,
    inbox: Mutex<InboxProjection>,
    initial_inbox: Mutex<Option<InboxProjection>>,
    started: std::sync::atomic::AtomicBool,
}

impl MirrorProjection {
    /// Opens the projection gate. Called after the `EngineStarted` broadcast,
    /// immediately after the session emits its own initial inbox, so no Inbox
    /// can reach a client between `AuthOk` and `EngineStarted`.
    pub fn mark_started(&self) {
        let initial = self
            .inbox
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        *self
            .initial_inbox
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(initial);
        self.started
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

impl ProjectionSource for MirrorProjection {
    fn status(&self) -> Option<StatusProjection> {
        if !self.started.load(std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        self.status
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn inbox(&self) -> InboxProjection {
        self.inbox
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn initial_inbox(&self) -> Option<InboxProjection> {
        self.initial_inbox
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// The pumps are spawned before bootstrap/mount; they must stay silent
    /// until `EngineStarted` so no Inbox can land between `AuthOk` and the
    /// started event (Go starts its pumps after the broadcast).
    fn ready(&self) -> bool {
        self.started.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// The composite mirror workflow actor payload.
pub struct MirrorWorkflows {
    local: LocalEngine,
    db: StateDb,
    store: Arc<Store>,
    clock: SystemClock,
    gateway: Arc<SidecarGateway>,
    observer: IntegrationObserver,
    guard: GuardState,
    transfers: TransferCoordinator,
    pending: Option<PendingWork>,
    /// Debounced watcher events that arrived while a transfer owned the
    /// pipeline, coalesced last-wins per path (bounded, like the watcher
    /// buffer). Replayed after the transfer completes so no local
    /// edit/delete/rename is dropped and no row is mutated while it is
    /// `Uploading`.
    deferred_events: BTreeMap<PathBuf, EventOp>,
    /// The actor-side coalescing bound overflowed; reconcile from disk.
    deferred_overflow: bool,
    buffered_events: VecDeque<DriveEvent>,
    /// Remote heads this session uploaded, so a delayed echo of an older head
    /// is not mistaken for a foreign edit after a newer revision landed.
    own_heads: UploadedHeads,
    manual_downloads: Arc<Mutex<VecDeque<(String, String)>>>,
    /// Manual/head-conflict downloads whose backoff has not matured. The DB
    /// row does not exist for these (the local copy was renamed aside), so
    /// they cannot be found by the generic Downloading-row pump.
    manual_retries: HashMap<String, ManualRetry>,
    event_retry_at: Option<Instant>,
    run_state: RunState,
    cache_cap: Option<u64>,
    pause_request: Option<RunState>,
    projection: Arc<MirrorProjection>,
    activity_sink: Arc<Mutex<Vec<ActivityRecord>>>,
    activity_notify: Arc<Notify>,
    bootstrap_done: bool,
    /// Placeholder policy; `None` in mirror mode.
    placeholder: Option<Placeholder>,
    writes: WriteThrough,
    drain: StoreDrain,
    hydrating: Option<InFlightHydration>,
    pin_waits: Vec<PinWait>,
}

impl MirrorWorkflows {
    /// Builds the composite. The caller must call [`Self::bootstrap`] before
    /// starting the actor (it may await bootstrap transfers).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        local: LocalEngine,
        db: StateDb,
        store: Arc<Store>,
        gateway: Arc<SidecarGateway>,
        projection: Arc<MirrorProjection>,
        activity_sink: Arc<Mutex<Vec<ActivityRecord>>>,
        activity_notify: Arc<Notify>,
        manual_downloads: Arc<Mutex<VecDeque<(String, String)>>>,
    ) -> Self {
        Self {
            local,
            db,
            store,
            clock: SystemClock,
            gateway,
            observer: IntegrationObserver {
                sink: Arc::clone(&activity_sink),
                notify: Arc::clone(&activity_notify),
            },
            guard: GuardState::new(),
            transfers: TransferCoordinator::new(),
            pending: None,
            deferred_events: BTreeMap::new(),
            deferred_overflow: false,
            buffered_events: VecDeque::new(),
            own_heads: UploadedHeads::default(),
            manual_downloads,
            manual_retries: HashMap::new(),
            event_retry_at: None,
            run_state: RunState::Running,
            cache_cap: None,
            pause_request: None,
            projection,
            activity_sink,
            activity_notify,
            bootstrap_done: false,
            placeholder: None,
            writes: WriteThrough::default(),
            drain: StoreDrain::new(),
            hydrating: None,
            pin_waits: Vec::new(),
        }
    }

    /// Enables placeholder mode over `content_root` (the external backing
    /// cache). The same [`Store`] must back the mounted filesystem.
    pub fn enable_placeholders(mut self, content_root: PathBuf, cap: Option<u64>) -> Self {
        self.placeholder = Some(Placeholder::new(Arc::clone(&self.store), content_root, cap));
        self.cache_cap = cap;
        self
    }

    fn publish(&self) {
        if let Some(placeholder) = &self.placeholder
            && let Err(error) = placeholder.publish(&self.db)
        {
            log_line(&format!("VFS snapshot publish failed: {error}"));
        }
    }

    /// Whether one sidecar transfer owns the pipeline.
    ///
    /// Both halves are deliberately single-slot: hydration and mirror
    /// upload/download never overlap, matching the Go engine's serialized
    /// `runTransfer` model. Store and watcher inputs are retained (not
    /// dropped) until this clears.
    fn transfer_active(&self) -> bool {
        self.pending.is_some() || self.hydrating.is_some()
    }

    #[cfg(test)]
    fn deferred_batch_count(&self) -> usize {
        self.deferred_events.len()
    }

    fn cache_used(&self) -> u64 {
        self.placeholder
            .as_ref()
            .map(|placeholder| cache_used(placeholder.content_root()))
            .unwrap_or(0)
    }

    /// Seeds the projection's cache cap before the first status.
    pub fn set_cache_cap_hint(&mut self, cap: Option<u64>) {
        self.cache_cap = cap;
    }

    /// Shared activity feed + wake signal for the session.
    pub fn activity(&self) -> (Arc<Mutex<Vec<ActivityRecord>>>, Arc<Notify>) {
        (
            Arc::clone(&self.activity_sink),
            Arc::clone(&self.activity_notify),
        )
    }

    /// Performs bootstrap (remote enumeration, initial sync, recovery,
    /// watcher attach) and restores the durable guard pause.
    ///
    /// Runs before the actor task exists so the synchronous bootstrap seams can
    /// await transfer completions on the single notification stream.
    pub async fn bootstrap(&mut self) -> Result<(), EngineError> {
        self.local
            .startup()
            .await
            .map_err(LocalError::into_engine_error)?;
        self.guard = GuardState::load(&self.db).map_err(local_error)?;
        if self.guard.is_paused() {
            self.run_state = RunState::GuardPaused;
            self.pause_request = Some(RunState::GuardPaused);
        }
        // The mounted view is served entirely from this snapshot; it must be
        // published before `EngineStarted` and before the mount goes up.
        self.publish();
        self.bootstrap_done = true;
        self.refresh_projection();
        self.pump().await?;
        Ok(())
    }

    /// Drains the shared activity feed (session projection).
    pub fn drain_activity(&self) -> Vec<ActivityRecord> {
        std::mem::take(
            &mut *self
                .activity_sink
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    /// Takes the watcher batch receiver for `engine::Inputs`.
    pub fn take_watcher_receiver(&mut self) -> Option<tokio::sync::mpsc::Receiver<LocalBatch>> {
        self.local.take_watcher_receiver()
    }

    async fn apply_event(&mut self, event: &DriveEvent) -> Result<(), RemoteError> {
        let remote = RemoteEvents::new(
            &self.db,
            self.local.root(),
            self.local.content_root(),
            self.local.mode() == SyncMode::Placeholders,
            Some(self.store.as_ref()),
            &self.clock,
        );
        remote
            .with_own_heads(&self.own_heads)
            .apply(&*self.gateway, &mut self.observer, event)
            .await
            .map(|_| ())?;
        self.publish();
        Ok(())
    }

    fn enqueue_event(&mut self, event: DriveEvent) {
        self.buffered_events.push_back(event);
    }

    /// Handles a non-transfer notification.
    async fn handle_notification(&mut self, notification: Notification) -> Result<(), EngineError> {
        match notification {
            Notification::DriveEvent(event) => self.enqueue_event(event),
            Notification::AuthSignInUrl { .. } => {
                // Login is the runtime auth gate's job, never an engine session.
                log_line("ignoring auth.signInUrl during an engine session");
            }
            Notification::TransferDone { .. }
            | Notification::TransferError { .. }
            | Notification::TransferProgress { .. } => {
                // Foreign or already-cancelled transfer: nothing to correlate.
            }
            Notification::Other { method, .. } => {
                log_line(&format!("ignoring sidecar notification {method}"));
            }
        }
        Ok(())
    }

    async fn finish_completion(
        &mut self,
        completion: TransferCompletion,
    ) -> Result<(), EngineError> {
        let TransferCompletion {
            transfer_id,
            kind,
            local_path,
            outcome,
        } = completion;
        match self.pending.take() {
            Some(PendingWork::Upload {
                rel,
                sha1,
                fingerprint,
            }) => match kind {
                TransferKind::Upload => match outcome {
                    Ok(success) => {
                        // Remember the head this engine just created/updated.
                        // A delayed `node_created`/`node_updated`/`tree_refresh`
                        // echo may only be replayed after a queued follow-up
                        // revision completed; the row baseline alone would then
                        // look like a foreign change and revert newer bytes.
                        if let Some(node_uid) = success.node_uid.as_deref() {
                            self.own_heads.record(node_uid, &sha1);
                        }
                        self.local
                            .finish_upload_success_checked(
                                &rel,
                                UploadOutcome {
                                    node_uid: success.node_uid,
                                    transfer_id: Some(transfer_id),
                                },
                                Some(&sha1),
                                Some(fingerprint),
                            )
                            .map_err(LocalError::into_engine_error)?
                    }
                    Err(failure) => self
                        .local
                        .finish_upload_failure(&rel, failure.into())
                        .map_err(LocalError::into_engine_error)?,
                },
                TransferKind::Download => {
                    // Correlation damage must not wedge the queue: the row is
                    // returned to Dirty so the upload pump retries it.
                    log_line(&format!(
                        "transfer {transfer_id}: upload {rel} finished as a download; re-queueing the upload"
                    ));
                    self.local.reset_uploading_after_abort(&rel);
                }
            },
            Some(PendingWork::Download { event, rel }) => {
                let replay = self
                    .finish_download(&transfer_id, &rel, outcome, DownloadOrigin::Event)
                    .await?;
                if replay {
                    // Replay exactly one copy now that verified content is
                    // installed (or the retry backoff matured).
                    self.buffered_events.push_front(event);
                } else {
                    log_line(&format!(
                        "{rel}: remote event not replayed; a local change won the download race"
                    ));
                }
            }
            Some(PendingWork::ManualDownload { rel, uid }) => {
                let _ = self
                    .finish_download(&transfer_id, &rel, outcome, DownloadOrigin::Manual { uid })
                    .await?;
            }
            None => {
                log_line(&format!(
                    "transfer {transfer_id} completed with no local work; ignoring"
                ));
                if let Some(rel) = local_path {
                    log_line(&format!("unowned completion path {rel}"));
                    if kind == TransferKind::Upload {
                        // A completion whose in-memory work was lost must not
                        // leave the row permanently `Uploading`.
                        self.local.reset_uploading_after_abort(&rel);
                    }
                }
            }
        }
        // An upload completion changes a row (and possibly backing state).
        self.publish();
        Ok(())
    }

    /// Completes a download. Returns whether the triggering remote event must
    /// be replayed.
    ///
    /// A local edit/delete during the transfer (possible because the OS does
    /// not serialize user writes with the actor) wins: the temp is discarded,
    /// the local content is kept, and the event is not replayed. The watcher
    /// batch/store work that observed the local change then owns the path, and
    /// the normal F7 head check preserves both sides. Replaying the remote
    /// event here would install over bytes the engine never saw.
    async fn finish_download(
        &mut self,
        transfer_id: &str,
        rel: &str,
        outcome: Result<TransferSuccess, TransferFailure>,
        origin: DownloadOrigin,
    ) -> Result<bool, EngineError> {
        let Some(pending) = self.gateway.take_pending(transfer_id) else {
            log_line(&format!(
                "download completion for {transfer_id} has no registered temp; ignoring"
            ));
            return Ok(true);
        };
        match outcome {
            Ok(_) => {
                let current = regular_sha1(&pending.paths.final_abs);
                let generation_changed = pending
                    .generation
                    .is_some_and(|generation| self.store.hydration_generation(rel) != generation);
                if generation_changed || current != pending.baseline_sha1 {
                    self.abandon_download(&pending, "local content changed during download");
                    return Ok(false);
                }
                download::install(&pending.paths, pending.node.mtime, pending.mode)
                    .map_err(|error| EngineError::Workflow(format!("install download: {error}")))?;
                download::finalize(
                    &self.db,
                    rel,
                    &pending.uid,
                    Some(&pending.node),
                    pending.node.mtime,
                    pending.mode,
                )
                .map_err(local_error)?;
                if pending.generation.is_some() {
                    self.store.finish_hydrate(rel, true);
                }
                self.clear_download_retry(rel);
                self.local.note_sidecar_ok();
                self.event_retry_at = None;
                self.observer.record(ActivityKind::Downloaded, rel, "");
            }
            Err(failure) => {
                download::discard(&pending.paths);
                if pending.generation.is_some() {
                    self.store.finish_hydrate(rel, false);
                }
                let (event_driven, manual_uid) = match origin {
                    DownloadOrigin::Event => (true, None),
                    DownloadOrigin::Manual { uid } => (false, Some(uid)),
                };
                self.record_download_failure(rel, &failure, event_driven, manual_uid.as_deref())?;
            }
        }
        self.publish();
        Ok(true)
    }

    /// Keeps local bytes that won a download race.
    ///
    /// Only the private temp is removed. Any file now at the destination is
    /// marked dirty so the normal upload/F7 machinery reconciles it; a
    /// vanished destination is left to the watcher delete/tombstone path.
    fn abandon_download(&mut self, pending: &PendingDownload, reason: &str) {
        download::discard(&pending.paths);
        self.clear_download_retry(&pending.rel);
        if pending.generation.is_some() {
            let target = pending.paths.final_abs.as_path();
            let backing = target.to_string_lossy().into_owned();
            let exists = is_regular_file(target);
            if exists {
                self.store
                    .adopt_existing_backing(&pending.rel, &backing, || exists);
            }
            self.store.finish_hydrate(&pending.rel, exists);
        }
        if is_regular_file(&pending.paths.final_abs)
            && let Ok(Some(mut row)) = self.db.node_by_path(&pending.rel)
            && row.is_file()
        {
            row.sync_state = SyncState::Dirty;
            let _ = self.db.upsert_node(&row);
            let _ = self.db.clear_upload_failures(&pending.rel);
        }
        log_line(&format!("{}: {reason}; keeping local content", pending.rel));
        self.publish();
    }

    /// Schedules a download retry after a transient failure.
    ///
    /// This is the Rust equivalent of Go `recordDownloadFailure`: the row is
    /// kept visible as `downloading`, the error is recorded, and exponential
    /// backoff is applied. Event-driven downloads additionally keep their
    /// buffered event parked; manual downloads keep a uid-keyed retry because
    /// no DB row exists for them until the head is installed.
    fn record_download_failure(
        &mut self,
        rel: &str,
        failure: &TransferFailure,
        event_driven: bool,
        manual_uid: Option<&str>,
    ) -> Result<(), EngineError> {
        let disposition = download::classify_failure(failure);
        let retry =
            download::record_failure(&self.db, rel, &failure.detail(), self.local.retry_base())
                .map_err(local_error)?;
        // Manual/head-conflict downloads may not have a DB row yet (the local
        // copy was re-keyed to the conflict path), so `record_failure` can
        // only ever report attempt 1. Keep our own count and derive the same
        // base·2^(n-1) schedule Go gets from `RecordRetryableFailure`.
        let manual_attempts = manual_uid.map(|_| {
            self.manual_retries
                .get(rel)
                .map_or(1, |prior| prior.attempts.saturating_add(1))
        });
        let backoff = match manual_attempts {
            Some(attempts) => {
                crate::domain::retry::retry_backoff(self.local.retry_base(), attempts)
            }
            None => retry.backoff,
        };
        let at = Instant::now() + backoff;
        self.local.schedule_retry(rel, backoff);
        if let (Some(uid), Some(attempts)) = (manual_uid, manual_attempts) {
            self.manual_retries.insert(
                rel.to_owned(),
                ManualRetry {
                    uid: uid.to_owned(),
                    at,
                    attempts,
                },
            );
        }
        match disposition {
            download::FailureDisposition::SignInRequired { code, message } => {
                self.local.note_auth_required(rel, code, &message);
                if event_driven {
                    self.event_retry_at =
                        Some(Instant::now() + crate::domain::retry::RETRY_BACKOFF_MAX);
                }
            }
            download::FailureDisposition::Aborted {
                message,
                connection_lost,
            } => {
                if connection_lost {
                    self.local.note_sidecar_failure(&message);
                }
                if event_driven {
                    self.event_retry_at = Some(at);
                }
            }
            download::FailureDisposition::Retry { detail } => {
                if event_driven {
                    self.event_retry_at = Some(at);
                }
                self.observer
                    .record(ActivityKind::DownloadErrored, rel, detail);
            }
        }
        Ok(())
    }

    /// Clears a path's download backoff and any manual retry entry.
    fn clear_download_retry(&mut self, rel: &str) {
        self.local.clear_retry(rel);
        self.manual_retries.remove(rel);
    }

    /// Starts the pin hydration set without waiting for any transfer.
    fn start_pin(&mut self, request: super::store_drain::PinRequest) -> Result<(), EngineError> {
        let Some(placeholder) = self.placeholder.as_mut() else {
            let _ = request.reply.send(Err(EngineError::Workflow(
                "pins apply to placeholder (mount) mode".to_owned(),
            )));
            return Ok(());
        };
        let placeholders = self.local.mode() == SyncMode::Placeholders;
        let targets = match placeholder.pin_mark(self.local.db(), &request.rel, placeholders) {
            Ok(targets) => targets,
            Err(error) => {
                let _ = request.reply.send(Err(error));
                return Ok(());
            }
        };
        let mut remaining = HashSet::new();
        for target in targets {
            let is_file = self
                .local
                .db()
                .node_by_path(&target)
                .ok()
                .flatten()
                .is_some_and(|row| row.is_file());
            if !is_file || placeholder.store().backing_path(&target).is_some() {
                continue;
            }
            // If a VFS open already queued this path the request dedupes; the
            // completion still resolves the wait through `finish_pin_waits`.
            placeholder.store().begin_hydrate(&target);
            remaining.insert(target);
        }
        placeholder.publish(self.local.db()).ok();
        if remaining.is_empty() {
            let _ = request.reply.send(Ok(()));
        } else {
            self.pin_waits.push(PinWait {
                remaining,
                reply: request.reply,
            });
        }
        Ok(())
    }

    fn finish_pin_waits(&mut self, rel: &str) {
        let mut completed = Vec::new();
        let mut index = 0;
        while index < self.pin_waits.len() {
            if self.pin_waits[index].remaining.remove(rel)
                && self.pin_waits[index].remaining.is_empty()
            {
                completed.push(self.pin_waits.remove(index));
            } else {
                index += 1;
            }
        }
        for wait in completed {
            let _ = wait.reply.send(Ok(()));
        }
    }

    async fn apply_rename(&mut self, old_rel: &str, new_rel: &str) -> Result<(), EngineError> {
        let result = self.local.apply_local_rename(old_rel, new_rel).await;
        match result {
            Ok(()) => {
                if let Some(placeholder) = self.placeholder.as_ref() {
                    refresh_renamed_backing(&self.local, placeholder, old_rel, new_rel);
                }
                self.store.finish_rename(old_rel, new_rel, true, false);
            }
            Err(error) => {
                log_line(&format!(
                    "{old_rel} -> {new_rel}: write-through rename failed: {error}"
                ));
                // A name conflict re-queues a few times then drops: renames
                // drain before the upload pump, so retrying forever would
                // starve the tombstone drain that frees the name.
                let permanent = is_rename_name_conflict(&error);
                if !self.store.finish_rename(old_rel, new_rel, false, permanent) {
                    log_line(&format!(
                        "{old_rel} -> {new_rel}: write-through rename dropped after repeated name conflicts; the remote keeps the source name"
                    ));
                }
            }
        }
        self.publish();
        Ok(())
    }

    /// Applies an overwrite-rename after its source content was pulled to the
    /// destination path, or immediately when the source is already backed.
    async fn start_rename(&mut self, old_rel: &str, new_rel: &str) -> Result<(), EngineError> {
        let source = {
            let Some(placeholder) = self.placeholder.as_ref() else {
                return Ok(());
            };
            overwrite_source(&self.local, placeholder, old_rel, new_rel)?
        };
        if let Some(OverwriteSource { uid, mtime, mode }) = source {
            let mut starter = SidecarHydrationStarter {
                client: self.local.api_clone(),
            };
            let prepared = {
                let Some(placeholder) = self.placeholder.as_ref() else {
                    return Ok(());
                };
                prepare_backing_download(
                    &mut self.local,
                    placeholder.store(),
                    &mut starter,
                    &uid,
                    new_rel,
                    mtime,
                    mode,
                )
                .await
            };
            match prepared {
                Ok(Some(job)) => {
                    persist_transfer(
                        &self.db,
                        job.transfer_id(),
                        "download",
                        Some(new_rel),
                        "running",
                        "",
                    );
                    self.hydrating = Some(InFlightHydration {
                        job,
                        purpose: HydrationPurpose::Rename {
                            old_rel: old_rel.to_owned(),
                            new_rel: new_rel.to_owned(),
                        },
                    });
                    return Ok(());
                }
                Ok(None) => {}
                Err(error) => {
                    log_line(&format!(
                        "{old_rel} -> {new_rel}: overwrite-source hydration failed: {error}"
                    ));
                    self.store.finish_rename(old_rel, new_rel, false, false);
                    return Ok(());
                }
            }
        }
        self.apply_rename(old_rel, new_rel).await
    }

    /// Completes the single in-flight hydration from its transfer notification.
    async fn finish_in_flight_hydration(
        &mut self,
        result: Result<(), UploadFailure>,
    ) -> Result<(), EngineError> {
        let Some(inflight) = self.hydrating.take() else {
            return Ok(());
        };
        let rel = inflight.job.rel().to_owned();
        let transfer_id = inflight.job.transfer_id().to_owned();
        let (state, error) = match &result {
            Ok(()) => ("done", String::new()),
            Err(failure) => ("error", failure.error_text()),
        };
        let outcome = {
            let Some(placeholder) = self.placeholder.as_ref() else {
                return Ok(());
            };
            finish_hydration(&mut self.local, placeholder.store(), inflight.job, result)
        };
        persist_transfer(
            &self.db,
            &transfer_id,
            "download",
            Some(&rel),
            state,
            &error,
        );
        if let Some(placeholder) = self.placeholder.as_mut() {
            placeholder.maybe_evict(self.local.db(), &rel);
            // A cap change landed mid-hydration; apply it now without the
            // just-hydrated-file protection.
            if placeholder.take_eviction_recheck() {
                placeholder.maybe_evict(self.local.db(), "");
            }
        }
        self.publish();
        self.finish_pin_waits(&rel);
        if let HydrationPurpose::Rename { old_rel, new_rel } = inflight.purpose {
            match outcome {
                HydrationOutcome::Installed | HydrationOutcome::Superseded => {
                    self.apply_rename(&old_rel, &new_rel).await?;
                }
                HydrationOutcome::Skipped => {
                    self.store.finish_rename(&old_rel, &new_rel, false, false);
                }
            }
        }
        Ok(())
    }

    /// Runs the post-hydration idle eviction pass for a hydration that did not
    /// start a transfer (already backed, or failed before the request).
    fn after_inline_hydration(&mut self, rel: &str) {
        if let Some(placeholder) = self.placeholder.as_mut() {
            placeholder.maybe_evict(self.local.db(), rel);
            if placeholder.take_eviction_recheck() {
                placeholder.maybe_evict(self.local.db(), "");
            }
        }
    }

    /// Drains exactly one Store unit in the Go main-loop priority order.
    ///
    /// Store work is held while any transfer is active. The Go main loop
    /// blocked inside `runTransfer`, so it could not mutate rows or start a
    /// second hydration/download mid-transfer; keeping the unit queued (never
    /// dropping it) reproduces that serialization.
    async fn pump_store_one(&mut self) -> Result<bool, EngineError> {
        if self.placeholder.is_none() || self.transfer_active() {
            return Ok(false);
        }
        let unit = {
            let placeholder = self.placeholder.as_ref().expect("checked above");
            self.drain.next_unit(placeholder.store())
        };
        let Some(unit) = unit else {
            return Ok(false);
        };
        match unit {
            StoreUnit::Pin(request) => self.start_pin(request)?,
            StoreUnit::Metadata(change) => {
                if let Some(placeholder) = self.placeholder.as_ref() {
                    placeholder.apply_metadata(
                        self.local.db(),
                        &change.rel,
                        change.mtime,
                        change.mode,
                    );
                }
            }
            StoreUnit::Hydrate(request) => {
                let mut starter = SidecarHydrationStarter {
                    client: self.local.api_clone(),
                };
                let prepared = {
                    let Some(placeholder) = self.placeholder.as_ref() else {
                        return Ok(false);
                    };
                    prepare_hydration(
                        &mut self.local,
                        placeholder.store(),
                        &mut starter,
                        &request.rel,
                        request.generation,
                    )
                    .await
                };
                match prepared {
                    Ok(Some(job)) => {
                        persist_transfer(
                            &self.db,
                            job.transfer_id(),
                            "download",
                            Some(&request.rel),
                            "running",
                            "",
                        );
                        self.hydrating = Some(InFlightHydration {
                            job,
                            purpose: HydrationPurpose::Plain,
                        });
                    }
                    Ok(None) => {
                        self.after_inline_hydration(&request.rel);
                        self.publish();
                        // A pin target satisfied without a transfer (already
                        // backed/adopted) must still resolve its reply.
                        self.finish_pin_waits(&request.rel);
                    }
                    Err(error) => {
                        log_line(&format!(
                            "{}: hydration could not start: {error}",
                            request.rel
                        ));
                        self.after_inline_hydration(&request.rel);
                        self.publish();
                        self.finish_pin_waits(&request.rel);
                    }
                }
            }
            StoreUnit::Mkdir(dir) => match self.local.ensure_remote_folder(&dir).await {
                Ok(_) => self.publish(),
                Err(error) => {
                    log_line(&format!("{dir}: queued mkdir failed; re-queueing: {error}"));
                    self.store.requeue_mkdir(&dir);
                }
            },
            StoreUnit::Work(request) => match request.kind {
                crate::store::WorkKind::Delete => {
                    if let Some(placeholder) = self.placeholder.as_ref() {
                        if let Err(error) =
                            handle_local_delete(&mut self.local, placeholder, &request.rel)
                        {
                            log_line(&format!(
                                "{}: write-through delete failed: {error}",
                                request.rel
                            ));
                        }
                        placeholder.publish(self.local.db()).ok();
                    }
                }
                crate::store::WorkKind::Rename => {
                    self.start_rename(&request.rel, &request.new_rel).await?;
                }
                crate::store::WorkKind::Write => {
                    if let Err(error) = self
                        .writes
                        .process(&mut self.local, self.store.as_ref(), &request.rel)
                        .await
                    {
                        log_line(&format!("{}: write upload failed: {error}", request.rel));
                    }
                }
            },
        }
        Ok(true)
    }

    /// The exact Go work-pump order.
    async fn pump(&mut self) -> Result<(), EngineError> {
        // Replay local watcher input retained during a transfer before doing
        // anything new. Processing is serialized against transfers and keeps
        // the on-disk truth in the DB; uploads are buffered (`begin_buffering`)
        // so this never starts a second sidecar transfer.
        while !self.transfer_active() {
            let batch = if self.deferred_overflow {
                self.deferred_overflow = false;
                self.deferred_events.clear();
                LocalBatch::overflow()
            } else if self.deferred_events.is_empty() {
                break;
            } else {
                let events = std::mem::take(&mut self.deferred_events)
                    .into_iter()
                    .map(|(path, op)| super::watcher::LocalEvent { path, op })
                    .collect();
                LocalBatch(events)
            };
            self.local.begin_buffering();
            let result = self
                .local
                .handle_batch(batch)
                .await
                .map_err(LocalError::into_engine_error);
            self.local.end_buffering();
            result?;
            self.publish();
        }
        if self.transfer_active() {
            self.refresh_projection();
            return Ok(());
        }

        // Placeholder/VFS work drains even while paused: hydration serves
        // open() and write-through deletes must queue durable tombstones for
        // the guard. It runs in the Go priority order (pin → metadata →
        // hydration → mkdir → delete/rename/write) until quiescent. The loop
        // stops the moment a unit starts a transfer, so no two sidecar
        // transfers overlap.
        loop {
            if !self.pump_store_one().await? {
                break;
            }
            if self.transfer_active() {
                break;
            }
        }
        if self.transfer_active() {
            self.refresh_projection();
            return Ok(());
        }
        // Pause and the durable guard freeze event application, tombstones,
        // retries, and uploads. Watcher batches received while paused are
        // applied above (the Go main loop keeps handling fs events too), but
        // they only record dirty rows/tombstones until resume.
        if self.run_state != RunState::Running {
            self.refresh_projection();
            return Ok(());
        }

        // 1. Tombstones (guard-checked, one at a time).
        loop {
            match self
                .guard
                .next_drain(&self.db, self.clock.now())
                .map_err(local_error)?
            {
                DrainStep::Empty => break,
                DrainStep::Paused => {
                    self.run_state = RunState::GuardPaused;
                    self.refresh_projection();
                    return Ok(());
                }
                DrainStep::Tripped {
                    tombstone,
                    synced_total,
                    window_len,
                } => {
                    let event = TrashEvent::GuardPaused {
                        rel: tombstone.local_path.clone(),
                        synced_total,
                        window_len,
                    };
                    self.record_trash_event(event);
                    self.run_state = RunState::GuardPaused;
                    self.pause_request = Some(RunState::GuardPaused);
                    break;
                }
                DrainStep::Drain { tombstone, .. } => {
                    let api = self.local.api_clone();
                    match tokio::time::timeout(
                        CALL_TIMEOUT,
                        api.trash(std::slice::from_ref(&tombstone.node_uid)),
                    )
                    .await
                    {
                        Ok(Ok(results)) => {
                            let outcome = self
                                .guard
                                .finish_trash(&self.db, &tombstone, &results)
                                .map_err(local_error)?;
                            if let DrainOutcome::Trashed { rel } = outcome {
                                self.record_trash_event(TrashEvent::Trashed { rel });
                            }
                        }
                        Ok(Err(error)) => {
                            self.guard
                                .retain(&tombstone, format!("trash failed: {error}"));
                            if error.is_connection_lost() {
                                self.local.note_sidecar_failure(&error.to_string());
                            }
                            break;
                        }
                        Err(_) => {
                            self.guard.retain(&tombstone, "trash call timed out");
                            break;
                        }
                    }
                }
            }
        }
        // A trashed tombstone removed a row; placeholder views must drop it.
        self.publish();
        if self.run_state != RunState::Running {
            self.refresh_projection();
            return Ok(());
        }

        // 2. Buffered remote events (cursor parked until fully applied).
        let retry_ready = match self.event_retry_at {
            Some(at) => Instant::now() >= at,
            None => true,
        };
        while self.pending.is_none() && retry_ready {
            let Some(event) = self.buffered_events.front().cloned() else {
                break;
            };
            match self.apply_event(&event).await {
                Ok(()) => {
                    self.buffered_events.pop_front();
                    self.event_retry_at = None;
                }
                Err(RemoteError::TransferPending {
                    transfer_id,
                    rel: _,
                }) => {
                    let rel = self.gateway.pending_rel(&transfer_id).unwrap_or_default();
                    let record = TransferRecord::running(
                        transfer_id,
                        TransferKind::Download,
                        Some(rel.clone()),
                        None,
                        now_unix(),
                    );
                    self.transfers.begin(record);
                    self.transfers
                        .persist_active(&self.db, now_unix())
                        .map_err(local_error)?;
                    // Move the single queued copy into the pending work; a
                    // second copy left at the head would replay (and for a
                    // TreeRefresh re-enumerate) twice after completion.
                    let event = self
                        .buffered_events
                        .pop_front()
                        .expect("TransferPending always comes from the buffered head");
                    self.pending = Some(PendingWork::Download { event, rel });
                    break;
                }
                Err(error) if error.is_deferred() => {
                    if let RemoteError::Auth { code, message } = &error {
                        self.local.note_auth_required("", *code, message);
                    } else if let RemoteError::Transport(message) = &error {
                        self.local.note_sidecar_failure(message);
                    }
                    self.event_retry_at =
                        Some(Instant::now() + crate::domain::retry::RETRY_BACKOFF_MAX);
                    break;
                }
                Err(error) => {
                    log_line(&format!(
                        "buffered event could not be applied; dropping: {error}"
                    ));
                    self.buffered_events.pop_front();
                }
            }
        }

        // 3. Manual downloads requested by the local head-conflict path.
        // A transient failure keeps a uid-keyed retry because no DB row
        // exists for the head until it is installed.
        self.pump_manual_download().await?;

        // 4. Failed downloads/hydrations whose backoff matured (Go
        // `pumpWork` DownloadRetries). This is what re-issues a transfer after
        // a transient failure without waiting for another open/event.
        if self.pending.is_none()
            && self.run_state == RunState::Running
            && !self.local.needs_sign_in()
            && !self.local.sidecar_down()
        {
            self.pump_download_retry().await?;
        }

        // 5. Dirty uploads (one at a time).
        if !self.transfer_active() && self.local.can_upload() {
            self.start_next_upload().await?;
        }
        // A revision upload that discovers a moved remote head queues a manual
        // keep-both download. Start it now so it does not wait for an unrelated
        // actor input (the original Go path handled it inline).
        if !self.transfer_active() {
            self.pump_manual_download().await?;
        }

        self.refresh_projection();
        Ok(())
    }

    async fn start_manual_download(&mut self, rel: &str, uid: &str) -> Result<(), EngineError> {
        debug_assert!(
            !self.transfer_active(),
            "a manual download must not start while another transfer is active"
        );
        let node = match self.gateway.client.get_node(uid).await {
            Ok(node) => node,
            Err(error) => {
                let failure = super::transfer::failure_from_start_error(&error);
                self.record_download_failure(rel, &failure, false, Some(uid))?;
                return Ok(());
            }
        };
        let abs = to_abs(self.local.content_root(), rel);
        if crate::engine::conflicts::is_regular_file(&abs) {
            self.clear_download_retry(rel);
            return Ok(());
        }
        let paths = DownloadPaths::plan(self.local.content_root(), rel);
        download::prepare(&paths).map_err(|error| EngineError::Workflow(error.to_string()))?;
        let baseline_sha1 = regular_sha1(&paths.final_abs);
        // A head-conflict replacement can race a VFS write into the backing
        // cache; arm the same generation fence hydration uses.
        let generation = self.store.begin_direct_hydration(rel);
        let temp = paths.temp_abs.to_string_lossy().into_owned();
        let transfer_id = match self.gateway.client.download(uid, &temp).await {
            Ok(transfer_id) => transfer_id,
            Err(error) => {
                self.store.finish_hydrate(rel, false);
                let failure = super::transfer::failure_from_start_error(&error);
                self.record_download_failure(rel, &failure, false, Some(uid))?;
                return Ok(());
            }
        };
        let mode = self
            .db
            .node_by_path(rel)
            .ok()
            .flatten()
            .and_then(|row| row.mode);
        self.gateway.pending_lock().by_transfer.insert(
            transfer_id.clone(),
            PendingDownload {
                uid: uid.to_owned(),
                rel: rel.to_owned(),
                paths,
                node,
                mode,
                baseline_sha1,
                generation: Some(generation),
            },
        );
        self.transfers.begin(TransferRecord::running(
            transfer_id,
            TransferKind::Download,
            Some(rel.to_owned()),
            None,
            now_unix(),
        ));
        self.transfers
            .persist_active(&self.db, now_unix())
            .map_err(local_error)?;
        self.pending = Some(PendingWork::ManualDownload {
            rel: rel.to_owned(),
            uid: uid.to_owned(),
        });
        Ok(())
    }

    /// Drains one manual/head-conflict download: a due retry first, then the
    /// queue populated by `keep_remote_head_as_conflict`.
    async fn pump_manual_download(&mut self) -> Result<bool, EngineError> {
        if self.pending.is_some()
            || self.run_state != RunState::Running
            || self.local.needs_sign_in()
            || self.local.sidecar_down()
        {
            return Ok(false);
        }
        let now = Instant::now();
        let due_manual = self
            .manual_retries
            .iter()
            .find(|(_, retry)| retry.at <= now)
            .map(|(rel, retry)| (rel.clone(), retry.clone()));
        if let Some((rel, retry)) = due_manual {
            // Keep the entry until the retry is issued: a failed attempt
            // re-arms it with an incremented count, while a started transfer
            // or inline success leaves the old deadline in place for removal.
            let old_at = retry.at;
            let result = self.start_manual_download(&rel, &retry.uid).await;
            match result {
                Ok(()) => {
                    let rearmed = self
                        .manual_retries
                        .get(&rel)
                        .is_some_and(|current| current.at != old_at);
                    if !rearmed {
                        self.manual_retries.remove(&rel);
                    }
                }
                Err(error) => {
                    log_line(&format!("{rel}: manual download retry failed: {error}"));
                    self.manual_retries.remove(&rel);
                }
            }
            return Ok(true);
        }
        let manual = self
            .manual_downloads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pop_front();
        if let Some((rel, uid)) = manual {
            match self.start_manual_download(&rel, &uid).await {
                Ok(()) => {}
                Err(error) => log_line(&format!("{rel}: manual download failed: {error}")),
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Re-issues the first due `Downloading` row (Go `pumpWork` retry branch).
    ///
    /// Mirror downloads go through the gateway into the visible root;
    /// placeholder hydration re-queues into the Store so it installs into the
    /// backing cache without another VFS open. A future backoff is skipped.
    async fn pump_download_retry(&mut self) -> Result<(), EngineError> {
        let now = Instant::now();
        let downloading = self
            .db
            .nodes_with_state(SyncState::Downloading)
            .map_err(local_error)?;
        for row in downloading {
            if self
                .local
                .retry_at(&row.local_path)
                .is_some_and(|at| at > now)
            {
                continue;
            }
            // A parked event or manual retry owns this path; replaying it is
            // the priority-ordered path and must not be duplicated here.
            if self.manual_retries.contains_key(&row.local_path) {
                continue;
            }
            if self.placeholder.is_some() {
                let rel = row.local_path.clone();
                let already_backed = {
                    let Some(placeholder) = self.placeholder.as_ref() else {
                        break;
                    };
                    placeholder.store().backing_path(&rel).is_some()
                };
                if already_backed {
                    // Content is already present; a stale Downloading row must
                    // converge instead of retrying forever.
                    self.db
                        .set_sync_state(&rel, SyncState::Synced)
                        .map_err(local_error)?;
                    self.db.clear_upload_failures(&rel).map_err(local_error)?;
                    self.db
                        .set_remote_conflicted(&rel, false)
                        .map_err(local_error)?;
                    self.clear_download_retry(&rel);
                    self.publish();
                    return Ok(());
                }
                {
                    let Some(placeholder) = self.placeholder.as_ref() else {
                        break;
                    };
                    placeholder.store().begin_hydrate(&rel);
                }
                // Start immediately when idle so this retry does not depend on
                // an external Store wake/another open.
                self.pump_store_one().await?;
                return Ok(());
            }
            let rel = row.local_path.clone();
            let uid = row.node_uid.clone();
            return self.start_row_download(&rel, &uid).await;
        }
        Ok(())
    }

    /// Starts (or verifies) one mirror download for a due `Downloading` row
    /// that was not triggered by a buffered event.
    async fn start_row_download(&mut self, rel: &str, uid: &str) -> Result<(), EngineError> {
        debug_assert!(
            !self.transfer_active(),
            "a download retry must not start while another transfer is active"
        );
        match self.gateway.download_file(uid, rel).await {
            Ok(DownloadDisposition::Installed) => {
                self.db
                    .set_sync_state(rel, SyncState::Synced)
                    .map_err(local_error)?;
                self.db.clear_upload_failures(rel).map_err(local_error)?;
                self.db
                    .set_remote_conflicted(rel, false)
                    .map_err(local_error)?;
                self.clear_download_retry(rel);
                self.local.note_sidecar_ok();
                self.observer.record(ActivityKind::Downloaded, rel, "");
                self.publish();
                Ok(())
            }
            Ok(DownloadDisposition::Started { transfer_id }) => {
                let record = TransferRecord::running(
                    transfer_id,
                    TransferKind::Download,
                    Some(rel.to_owned()),
                    None,
                    now_unix(),
                );
                self.transfers.begin(record);
                self.transfers
                    .persist_active(&self.db, now_unix())
                    .map_err(local_error)?;
                self.pending = Some(PendingWork::ManualDownload {
                    rel: rel.to_owned(),
                    uid: uid.to_owned(),
                });
                Ok(())
            }
            Err(error) => {
                let failure = super::transfer::failure_from_start_error(&error);
                self.record_download_failure(rel, &failure, false, Some(uid))?;
                Ok(())
            }
        }
    }

    async fn start_next_upload(&mut self) -> Result<(), EngineError> {
        debug_assert!(
            !self.transfer_active(),
            "a second sidecar transfer must never start while one is active"
        );
        let errored: std::collections::HashSet<String> = self
            .db
            .errored_paths()
            .map_err(local_error)?
            .into_iter()
            .collect();
        let conflicted: std::collections::HashSet<String> = self
            .db
            .remote_conflicted_paths()
            .map_err(local_error)?
            .into_iter()
            .collect();
        let now = Instant::now();
        for row in self
            .db
            .nodes_with_state(SyncState::Dirty)
            .map_err(local_error)?
        {
            if errored.contains(&row.local_path) || conflicted.contains(&row.local_path) {
                continue;
            }
            if self
                .local
                .retry_at(&row.local_path)
                .is_some_and(|at| at > now)
            {
                continue;
            }
            let rel = row.local_path.clone();
            let start = match self.local.begin_upload(rel.clone()).await {
                Ok(Some(start)) => start,
                Ok(None) => continue,
                Err(error) => {
                    log_line(&format!("{rel}: preparing upload failed: {error}"));
                    continue;
                }
            };
            let transfer_id = match self.gateway.client.upload(&start.params).await {
                Ok(transfer_id) => transfer_id,
                Err(error) => {
                    self.local
                        .finish_upload_failure(&rel, UploadFailure::from_sidecar(&error))
                        .map_err(LocalError::into_engine_error)?;
                    continue;
                }
            };
            let record = TransferRecord::running(
                transfer_id,
                TransferKind::Upload,
                Some(rel.clone()),
                None,
                now_unix(),
            );
            self.transfers.begin(record);
            self.transfers
                .persist_active(&self.db, now_unix())
                .map_err(local_error)?;
            self.pending = Some(PendingWork::Upload {
                rel,
                sha1: start.params.sha1,
                fingerprint: start.fingerprint,
            });
            return Ok(());
        }
        Ok(())
    }

    fn record_trash_event(&mut self, event: TrashEvent) {
        let kind = match event.activity_kind() {
            "guard-paused" => ActivityKind::GuardPaused,
            _ => ActivityKind::Trashed,
        };
        self.observer
            .record(kind, event.activity_path(), event.activity_detail());
    }

    /// Whether `rel` names a dirty regular file that pending-item actions may touch.
    fn dirty_file(&self, rel: &str) -> Result<bool, EngineError> {
        if rel.is_empty()
            || rel.starts_with('/')
            || is_internal_path(rel)
            || rel
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return Ok(false);
        }
        let row = self.db.node_by_path(rel).map_err(local_error)?;
        Ok(row.is_some_and(|row| row.is_file() && row.sync_state == SyncState::Dirty))
    }

    fn refresh_projection(&self) {
        let state = self.run_state.as_str().to_owned();
        let mode = self.local.mode().as_meta_value().to_owned();
        let status = StatusProjection {
            state,
            mode,
            synced_nodes: self.db.count_synced().unwrap_or(0),
            dirty_nodes: self
                .db
                .nodes_with_state(SyncState::Dirty)
                .map(|rows| rows.len() as i64)
                .unwrap_or(0),
            queued_tombstones: self
                .db
                .tombstones()
                .map(|rows| rows.len() as i64)
                .unwrap_or(0),
            errored_nodes: self.db.count_errored().unwrap_or(0),
            conflicted_nodes: self.db.count_remote_conflicted().unwrap_or(0),
            cache_cap: self.cache_cap,
            cache_used: self.cache_used(),
            needs_sign_in: self.local.needs_sign_in(),
            sidecar_unavailable: self.local.sidecar_down(),
        };
        *self
            .projection
            .status
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(status);

        let conflicts = parked_conflicts(&self.db).unwrap_or_default();
        let errored = self
            .db
            .errored_uploads()
            .unwrap_or_default()
            .into_iter()
            .map(|item| ErroredItem::new(item.local_path, item.error))
            .collect();
        let pending = self
            .db
            .nodes_with_state(SyncState::Dirty)
            .unwrap_or_default()
            .into_iter()
            .filter(|row| row.is_file())
            .map(|row| row.local_path)
            .take(crate::wire::MAX_INBOX_ITEMS)
            .collect();
        *self
            .projection
            .inbox
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = InboxProjection {
            conflicts,
            errored,
            pending,
        };
    }

    fn build_status(&self, context: EngineContext) -> Status {
        Status {
            state: context.run_state,
            mode: crate::runtime::to_wire_mode(self.local.mode()),
            synced_nodes: self.db.count_synced().unwrap_or(0),
            dirty_nodes: self
                .db
                .nodes_with_state(SyncState::Dirty)
                .map(|rows| rows.len() as i64)
                .unwrap_or(0),
            queued_tombstones: self
                .db
                .tombstones()
                .map(|rows| rows.len() as i64)
                .unwrap_or(0),
            errored_nodes: self.db.count_errored().unwrap_or(0),
            conflicted_nodes: self.db.count_remote_conflicted().unwrap_or(0),
            cache_cap: context.cache_cap,
            cache_used: self.cache_used(),
            needs_sign_in: self.local.needs_sign_in(),
            sidecar_unavailable: self.local.sidecar_down(),
        }
    }
}

impl Workflows for MirrorWorkflows {
    type WatcherBatch = LocalBatch;

    async fn startup(&mut self) -> Result<(), EngineError> {
        // Bootstrap already ran before the actor task started. Keep this
        // idempotent so a future caller can also use the plain actor path.
        if self.bootstrap_done {
            self.refresh_projection();
            return Ok(());
        }
        self.bootstrap().await
    }

    async fn notification(&mut self, notification: Notification) -> Result<(), EngineError> {
        // Hydration transfers are not registered with the upload/download
        // coordinator; complete them here so the actor never waits inline.
        if let Some(result) = self.hydrating.as_ref().and_then(|inflight| {
            hydration_transfer_result(&notification, inflight.job.transfer_id())
        }) {
            self.finish_in_flight_hydration(result).await?;
            return self.pump().await;
        }
        match self.transfers.observe(notification.clone()) {
            Observation::Ignored => self.handle_notification(notification).await?,
            Observation::Consumed => {}
            Observation::Completed(completion) => {
                self.transfers
                    .persist_completion(&self.db, &completion, now_unix())
                    .map_err(local_error)?;
                self.finish_completion(completion).await?;
                let backlog = self.transfers.take_backlog();
                for notification in backlog {
                    self.handle_notification(notification).await?;
                }
            }
        }
        self.pump().await
    }

    async fn watcher_batch(&mut self, batch: LocalBatch) -> Result<(), EngineError> {
        // While a transfer is active the actor must not mutate rows (a local
        // edit that arrived mid-upload would turn `Uploading` into `Dirty`
        // under the completion). Retain the batch, in arrival order, and
        // replay it as soon as the transfer completes. The actor keeps
        // consuming the watcher channel, so nothing is dropped into a full
        // channel.
        if self.transfer_active() {
            if batch.is_overflow() {
                self.deferred_overflow = true;
                self.deferred_events.clear();
            } else {
                for event in batch.0 {
                    if event.op == EventOp::Overflow {
                        self.deferred_overflow = true;
                        self.deferred_events.clear();
                        break;
                    }
                    self.deferred_events.insert(event.path, event.op);
                }
                if self.deferred_events.len() > super::watcher::DEFAULT_WATCHER_DEFERRED_LIMIT {
                    // Bounded-memory fallback: the pipeline is saturated behind
                    // a long transfer. Discard the path set and reconcile the
                    // live tree once the transfer clears.
                    self.deferred_events.clear();
                    self.deferred_overflow = true;
                }
            }
            self.refresh_projection();
            return Ok(());
        }
        // Buffer rows as dirty; the two-phase upload state machine owns the
        // actual transfer so the actor's notification receiver is never lent
        // to `LocalEngine::upload_one`'s blocking seam.
        self.local.begin_buffering();
        let result = self
            .local
            .handle_batch(batch)
            .await
            .map_err(LocalError::into_engine_error);
        self.local.end_buffering();
        result?;
        self.publish();
        self.pump().await
    }

    async fn store_wake(&mut self) -> Result<(), EngineError> {
        self.pump().await
    }

    async fn retry_deadline(&mut self) -> Result<(), EngineError> {
        if self.transfer_active() {
            // The completion will re-run the pump; clearing a backoff under a
            // live transfer would only make the row eligible mid-transfer.
            self.refresh_projection();
            return Ok(());
        }
        // Clear due upload/download backoffs and sidecar probes; the pump
        // re-scans Downloading rows and dirty uploads. The due list is retained
        // (not silently discarded) so the log shows what matured.
        let now = Instant::now();
        let due = self.local.take_due_retries(now);
        if !due.is_empty() {
            log_line(&format!(
                "retry deadline: {} download/upload backoff(s) matured",
                due.len()
            ));
        }
        if self.event_retry_at.is_some_and(|at| at <= now) {
            self.event_retry_at = None;
        }
        self.writes.rearm_due_retries(now);
        self.pump().await
    }

    fn next_retry_deadline(&self) -> Option<Instant> {
        if self.transfer_active() {
            // A due deadline must not busy-spin the select loop while the
            // pipeline waits on a transfer completion.
            return None;
        }
        let mut deadline = self.local.next_retry_deadline();
        for candidate in [self.event_retry_at, self.writes.next_retry_deadline()]
            .into_iter()
            .flatten()
        {
            deadline = Some(deadline.map_or(candidate, |current| current.min(candidate)));
        }
        // Manual retries are covered by the same `local` backoff, but keep
        // future entries visible in case the local map was cleared (resume).
        let now = Instant::now();
        for retry in self.manual_retries.values() {
            if retry.at > now {
                deadline = Some(deadline.map_or(retry.at, |current| current.min(retry.at)));
            }
        }
        deadline
    }

    fn run_state_request(&mut self) -> Option<RunState> {
        self.pause_request.take()
    }

    async fn status(&mut self, context: EngineContext) -> Result<Status, EngineError> {
        Ok(self.build_status(context))
    }

    async fn inbox(&mut self) -> Result<Inbox, EngineError> {
        let inbox = RemoteInbox::load(&self.db).map_err(local_error)?;
        Ok(Inbox {
            conflicts: inbox.conflicts,
            errored: inbox
                .errored
                .into_iter()
                .map(|item| super::ErroredUpload {
                    path: item.local_path,
                    error: item.error,
                })
                .collect(),
        })
    }

    async fn pin(&mut self, rel: &str, pinned: bool) -> Result<(), EngineError> {
        let Some(placeholder) = self.placeholder.as_ref() else {
            return Err(EngineError::Workflow(
                "pins apply to placeholder (mount) mode".to_owned(),
            ));
        };
        if pinned {
            // Non-command path: mark and queue hydration; command callers use
            // `request_pin` so their reply resolves after hydration.
            let targets = placeholder.pin_mark(self.local.db(), rel, true)?;
            for target in targets {
                let is_file = self
                    .local
                    .db()
                    .node_by_path(&target)
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.is_file());
                if is_file && placeholder.store().backing_path(&target).is_none() {
                    placeholder.store().begin_hydrate(&target);
                }
            }
            placeholder.publish(self.local.db()).ok();
            Ok(())
        } else {
            placeholder.unpin(self.local.db(), rel, true)
        }
    }

    async fn request_pin(
        &mut self,
        rel: String,
        reply: oneshot::Sender<Result<(), EngineError>>,
    ) -> Result<(), EngineError> {
        if self.placeholder.is_none() {
            let _ = reply.send(Err(EngineError::Workflow(
                "pins apply to placeholder (mount) mode".to_owned(),
            )));
            return Ok(());
        }
        self.drain.queue_pin(rel, reply);
        // Pin commands arrive outside the Store queues; wake the actor so the
        // drain picks the request up.
        self.store.notifier().notify_one();
        Ok(())
    }

    async fn set_cache_cap(&mut self, cap: Option<u64>) -> Result<(), EngineError> {
        // The app owns Settings persistence; the engine command mutates the
        // live cap only (matches the Go SetEvictionCap surface).
        self.cache_cap = cap;
        if let Some(placeholder) = self.placeholder.as_mut() {
            placeholder.set_cap(&self.db, cap);
        }
        self.refresh_projection();
        Ok(())
    }

    async fn pause(&mut self) -> Result<(), EngineError> {
        self.local.pause();
        self.run_state = RunState::Paused;
        if let Some(transfer_id) = self.transfers.pause() {
            let api = self.local.api_clone();
            if let Err(error) = api.transfer_pause(&transfer_id).await {
                log_line(&format!("transfer.pause {transfer_id} failed: {error}"));
            }
        }
        self.refresh_projection();
        Ok(())
    }

    async fn resume(&mut self, from: RunState) -> Result<(), EngineError> {
        if from == RunState::GuardPaused {
            self.guard.approve_pending(&self.db).map_err(local_error)?;
        }
        // Explicit resume means "try now": drop pending download backoffs and
        // put manual/head-conflict retries back on the queue.
        let manual = std::mem::take(&mut self.manual_retries);
        if !manual.is_empty() {
            let mut queue = self
                .manual_downloads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for (rel, retry) in manual {
                if !queue.iter().any(|(queued, _)| queued == &rel) {
                    queue.push_back((rel, retry.uid));
                }
            }
        }
        self.local.resume();
        self.run_state = RunState::Running;
        if let Some(transfer_id) = self.transfers.resume() {
            let api = self.local.api_clone();
            if let Err(error) = api.transfer_resume(&transfer_id).await {
                log_line(&format!("transfer.resume {transfer_id} failed: {error}"));
            }
        }
        self.event_retry_at = None;
        self.pump().await
    }

    async fn retry_upload(&mut self, rel: &str) -> Result<(), EngineError> {
        if self.transfer_active() || !self.dirty_file(rel)? {
            return Ok(());
        }
        self.local.clear_upload_blocks(rel).map_err(local_error)?;
        self.local.clear_retry(rel);
        if self.placeholder.is_some() {
            // Re-run write-through preparation as well as the normal upload
            // pump, clearing any Store-level backoff for this path.
            self.store.record_write(rel);
        }
        log_line(&format!("{rel}: manual upload retry requested"));
        self.pump().await
    }

    async fn delete_local(&mut self, rel: &str) -> Result<(), EngineError> {
        if self.transfer_active() || !self.dirty_file(rel)? {
            return Ok(());
        }
        let abs = self.local.content_path(rel);
        match std::fs::remove_file(&abs) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(EngineError::Workflow(format!(
                    "delete local file {}: {error}",
                    abs.display()
                )));
            }
        }

        if let Some(placeholder) = self.placeholder.as_ref() {
            // The DB snapshot alone cannot remove an in-memory overlay or
            // invalidate an open write handle. Queue the VFS-side cleanup;
            // release/fsync drains it before it can re-queue this upload.
            placeholder.store().discard_from_view(rel);
            handle_local_delete(&mut self.local, placeholder, rel)?;
        } else {
            // Dirty rows are always local-only deletes: no tombstone and no
            // Drive trash, including rows that already have a remote UID.
            self.local.local_delete(rel).await.map_err(local_error)?;
        }
        self.local.clear_retry(rel);
        self.publish();
        log_line(&format!("{rel}: pending local file deleted"));
        self.pump().await
    }

    async fn watcher_ready(&mut self) -> Result<(), EngineError> {
        self.refresh_projection();
        Ok(())
    }

    async fn notifications_closed(&mut self) -> Result<(), EngineError> {
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<(), EngineError> {
        // Release blocked FUSE hydration opens before the mount is torn down;
        // otherwise a SIGTERM during an in-flight hydration can hold
        // `umount_and_join` far past the adapter's window.
        crate::vfs::fs::cancel_hydration_waits(&self.store);
        for wait in self.pin_waits.drain(..) {
            let _ = wait.reply.send(Err(EngineError::Shutdown));
        }
        self.drain.fail_pending_pins(EngineError::Shutdown);

        if let Some(transfer_id) = self.transfers.active_id().map(str::to_owned) {
            let api = self.local.api_clone();
            let _ =
                tokio::time::timeout(SHUTDOWN_CANCEL_TIMEOUT, api.transfer_cancel(&transfer_id))
                    .await;
        }
        if let Some(completion) = self.transfers.cancel_active("engine shutdown") {
            if completion.kind == TransferKind::Upload {
                if let Some(rel) = completion.local_path.as_deref() {
                    self.local.reset_uploading_after_abort(rel);
                }
            } else if let Some(pending) = self.gateway.take_pending(&completion.transfer_id) {
                download::discard(&pending.paths);
                if pending.generation.is_some() {
                    self.store.finish_hydrate(&pending.rel, false);
                }
            }
            let _ = self
                .transfers
                .persist_completion(&self.db, &completion, now_unix());
        }
        if let Some(inflight) = self.hydrating.take() {
            let transfer_id = inflight.job.transfer_id().to_owned();
            let rel = inflight.job.rel().to_owned();
            let api = self.local.api_clone();
            let _ =
                tokio::time::timeout(SHUTDOWN_CANCEL_TIMEOUT, api.transfer_cancel(&transfer_id))
                    .await;
            if let Some(placeholder) = self.placeholder.as_ref() {
                abort_hydration(
                    &mut self.local,
                    placeholder.store(),
                    inflight.job,
                    "engine shutdown",
                );
            }
            persist_transfer(
                &self.db,
                &transfer_id,
                "download",
                Some(&rel),
                "error",
                "engine shutdown",
            );
        }
        if let Some(placeholder) = self.placeholder.as_ref() {
            abort_pending_hydrations(placeholder.store());
        }
        self.pending = None;
        self.local
            .shutdown()
            .await
            .map_err(LocalError::into_engine_error)?;
        Ok(())
    }
}

impl From<TransferFailure> for UploadFailure {
    fn from(failure: TransferFailure) -> Self {
        Self {
            code: failure.code.unwrap_or(0),
            message: failure.message,
            retryable: failure.retryable,
            retry_after: failure.retry_after,
            aborted: failure.aborted,
            connection_lost: failure.connection_lost,
        }
    }
}

fn local_error(error: impl std::fmt::Display) -> EngineError {
    EngineError::Workflow(error.to_string())
}

/// Matches a hydration transfer notification and maps it to its terminal
/// result. Returns `None` for any other transfer.
fn hydration_transfer_result(
    notification: &Notification,
    transfer_id: &str,
) -> Option<Result<(), UploadFailure>> {
    match notification {
        Notification::TransferDone {
            transfer_id: id, ..
        } if id == transfer_id => Some(Ok(())),
        Notification::TransferError {
            transfer_id: id,
            code,
            message,
            retryable,
            retry_after,
        } if id == transfer_id => Some(Err(UploadFailure {
            code: *code,
            message: message.clone(),
            retryable: *retryable,
            retry_after: *retry_after,
            aborted: false,
            connection_lost: *code == crate::sidecar::ERR_CODE_CONNECTION_CLOSED,
        })),
        _ => None,
    }
}

/// Bootstrap seams exposed to the session builder.
pub struct BootstrapSeams {
    /// Upload transport for first-run local-only files.
    pub transport: Box<dyn UploadTransport>,
    /// Materializer for first-run/recovery downloads.
    pub materializer: Box<dyn Materializer>,
}

impl BootstrapSeams {
    /// Builds the bootstrap seams over the shared notification hub.
    pub fn new(
        client: SidecarClient,
        hub: Arc<NotificationHub>,
        db: StateDb,
        content_root: PathBuf,
    ) -> Self {
        Self {
            transport: Box::new(BootstrapTransport {
                client: client.clone(),
                hub: Arc::clone(&hub),
                db: db.clone(),
                content_root: content_root.clone(),
            }),
            materializer: Box::new(BootstrapMaterializer { client, hub, db }),
        }
    }
}

/// Builds the local engine for a mirror session.
#[allow(clippy::too_many_arguments)]
pub fn build_local_engine(
    api: SidecarClient,
    db: StateDb,
    root: PathBuf,
    mode: SyncMode,
    backing_dir: Option<PathBuf>,
    watch_local: bool,
    watcher_gate: Option<super::WatcherGate>,
    seams: BootstrapSeams,
    actions: Box<dyn LocalActions>,
) -> LocalEngine {
    LocalEngine::new(
        api,
        db,
        LocalEngineConfig {
            root,
            backing_dir,
            mode,
            watch_local,
            retry_base: crate::domain::retry::RETRY_BASE_DEFAULT,
            watcher_gate,
        },
        seams.materializer,
        seams.transport,
        actions,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::watcher::{EventOp, LocalBatch, LocalEvent},
        sidecar::{
            Notification,
            mock::{Mock, MockHandle},
        },
    };
    use std::time::Duration;
    use tokio::sync::mpsc;

    struct Rig {
        _dir: tempfile::TempDir,
        root: PathBuf,
        db: StateDb,
        client: SidecarClient,
        mock: MockHandle,
        stream: NotificationStream,
        store: Arc<Store>,
        workflows: MirrorWorkflows,
        projection: Arc<MirrorProjection>,
    }

    impl Rig {
        async fn new() -> Self {
            let dir = tempfile::Builder::new()
                .prefix("pds-integration-")
                .tempdir()
                .expect("tempdir");
            let root = dir.path().join("root");
            std::fs::create_dir_all(&root).expect("root");
            let db_work = StateDb::open(dir.path().join("state.db")).expect("db");
            let mock = Mock::new();
            let (client, notifications, handle) = mock.connect().await;
            let hub = NotificationHub::new(notifications);
            let store = Arc::new(Store::new());
            let gateway = SidecarGateway::new(client.clone(), root.clone(), db_work.clone());
            let manual = Arc::new(Mutex::new(VecDeque::new()));
            let seams = BootstrapSeams::new(
                client.clone(),
                Arc::clone(&hub),
                db_work.clone(),
                root.clone(),
            );
            let actions = Box::new(MirrorActions::new(Arc::clone(&manual)));
            let mut local = build_local_engine(
                client.clone(),
                db_work.clone(),
                root.clone(),
                SyncMode::Mirror,
                None,
                false,
                None,
                seams,
                actions,
            );
            let projection = Arc::new(MirrorProjection::default());
            let sink = Arc::new(Mutex::new(Vec::new()));
            let notify = Arc::new(Notify::new());
            local.set_activity_sink(Arc::clone(&sink));
            let mut workflows = MirrorWorkflows::new(
                local,
                db_work.clone(),
                Arc::clone(&store),
                gateway,
                Arc::clone(&projection),
                sink,
                notify,
                manual,
            );
            workflows.bootstrap().await.expect("bootstrap");
            projection.mark_started();
            let (stream, backlog) = hub.take().await;
            let stream = stream.expect("notification stream");
            let mut rig = Self {
                _dir: dir,
                root,
                db: db_work,
                client,
                mock: handle,
                stream,
                store,
                workflows,
                projection,
            };
            for notification in backlog {
                rig.workflows
                    .notification(notification)
                    .await
                    .expect("backlog replay");
            }
            rig.drain().await;
            rig
        }

        async fn new_placeholder() -> Self {
            let dir = tempfile::Builder::new()
                .prefix("pds-integration-ph-")
                .tempdir()
                .expect("tempdir");
            let root = dir.path().join("root");
            let backing = dir.path().join("backing");
            std::fs::create_dir_all(&root).expect("root");
            std::fs::create_dir_all(&backing).expect("backing");
            let db_work = StateDb::open(dir.path().join("state.db")).expect("db");
            let mock = Mock::new();
            let (client, notifications, handle) = mock.connect().await;
            let hub = NotificationHub::new(notifications);
            let store = Arc::new(Store::new());
            let gateway = SidecarGateway::new(client.clone(), backing.clone(), db_work.clone());
            let manual = Arc::new(Mutex::new(VecDeque::new()));
            let seams = BootstrapSeams::new(
                client.clone(),
                Arc::clone(&hub),
                db_work.clone(),
                backing.clone(),
            );
            let actions = Box::new(MirrorActions::new(Arc::clone(&manual)));
            let mut local = build_local_engine(
                client.clone(),
                db_work.clone(),
                root.clone(),
                SyncMode::Placeholders,
                Some(backing.clone()),
                false,
                None,
                seams,
                actions,
            );
            let projection = Arc::new(MirrorProjection::default());
            let sink = Arc::new(Mutex::new(Vec::new()));
            let notify = Arc::new(Notify::new());
            local.set_activity_sink(Arc::clone(&sink));
            let mut workflows = MirrorWorkflows::new(
                local,
                db_work.clone(),
                Arc::clone(&store),
                gateway,
                Arc::clone(&projection),
                sink,
                notify,
                manual,
            )
            .enable_placeholders(backing, None);
            workflows.bootstrap().await.expect("bootstrap");
            projection.mark_started();
            let (stream, backlog) = hub.take().await;
            let stream = stream.expect("notification stream");
            let mut rig = Self {
                _dir: dir,
                root,
                db: db_work,
                client,
                mock: handle,
                stream,
                store,
                workflows,
                projection,
            };
            for notification in backlog {
                rig.workflows
                    .notification(notification)
                    .await
                    .expect("backlog replay");
            }
            rig.drain().await;
            rig
        }

        async fn drain(&mut self) {
            while let Ok(Some(notification)) =
                tokio::time::timeout(Duration::from_millis(100), self.stream.recv()).await
            {
                self.workflows
                    .notification(notification)
                    .await
                    .expect("notification handled");
            }
        }

        async fn batch(&mut self, rel: &str, op: EventOp) {
            self.batch_without_drain(rel, op).await;
            self.drain().await;
        }

        /// Feeds a watcher batch without consuming the sidecar stream, so the
        /// test can inspect the actor while a transfer completion is pending.
        async fn batch_without_drain(&mut self, rel: &str, op: EventOp) {
            let path = self.root.join(rel);
            self.workflows
                .watcher_batch(LocalBatch(vec![LocalEvent { path, op }]))
                .await
                .expect("watcher batch");
        }

        async fn next_notification(&mut self) -> Notification {
            tokio::time::timeout(Duration::from_secs(2), self.stream.recv())
                .await
                .expect("notification within 2s")
                .expect("notification stream open")
        }

        /// Drains until `predicate` holds, feeding notification deadlines.
        async fn drain_until(&mut self, what: &str, mut predicate: impl FnMut() -> bool) {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if predicate() {
                    return;
                }
                assert!(Instant::now() < deadline, "timed out waiting for {what}");
                self.drain().await;
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    #[tokio::test]
    async fn local_upload_completes_through_the_actor_safe_transfer_machine() {
        let mut rig = Rig::new().await;
        std::fs::write(rig.root.join("note.txt"), b"from local").unwrap();

        rig.batch("note.txt", EventOp::Create).await;

        let row = rig.db.node_by_path("note.txt").unwrap().expect("row");
        assert_eq!(row.sync_state, SyncState::Synced);
        let uid = rig.mock.find_uid("root", "note.txt").expect("remote node");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"from local");
        assert_eq!(row.node_uid, uid);
        assert!(
            rig.projection
                .status()
                .is_some_and(|status| status.synced_nodes >= 1)
        );
    }

    #[tokio::test]
    async fn manual_retry_clears_a_pending_error_and_uploads_through_the_actor() {
        let mut rig = Rig::new().await;
        rig.workflows.local.pause();
        std::fs::write(rig.root.join("retry.tmp"), b"retry me").unwrap();
        rig.batch_without_drain("retry.tmp", EventOp::Create).await;
        rig.db
            .mark_upload_errored("retry.tmp", "previous attempt failed")
            .unwrap();
        assert_eq!(rig.projection.inbox().pending, vec!["retry.tmp".to_owned()]);

        rig.workflows.local.resume();
        rig.workflows
            .retry_upload("retry.tmp")
            .await
            .expect("manual retry");
        rig.drain().await;

        let row = rig.db.node_by_path("retry.tmp").unwrap().expect("row");
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(rig.db.upload_error("retry.tmp").unwrap(), None);
        assert_eq!(
            rig.mock.file_content(&row.node_uid).unwrap(),
            b"retry me".as_slice()
        );
        assert!(rig.projection.inbox().pending.is_empty());
    }

    #[tokio::test]
    async fn delete_local_removes_a_dirty_revision_without_trashing_drive() {
        let mut rig = Rig::new().await;
        let remote_before = rig.mock.file_content("node-hello").unwrap();
        rig.workflows.local.pause();
        std::fs::write(rig.root.join("hello.txt"), b"local revision").unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Write).await;
        let row = rig
            .db
            .node_by_path("hello.txt")
            .unwrap()
            .expect("dirty row");
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert_eq!(row.node_uid, "node-hello");

        rig.workflows
            .delete_local("../hello.txt")
            .await
            .expect("unsafe path ignored");
        assert!(rig.db.node_by_path("hello.txt").unwrap().is_some());
        rig.workflows
            .delete_local("hello.txt")
            .await
            .expect("delete local pending file");

        assert!(!rig.root.join("hello.txt").exists());
        assert!(rig.db.node_by_path("hello.txt").unwrap().is_none());
        assert!(rig.db.tombstones().unwrap().is_empty());
        assert!(rig.mock.trashed_uids().is_empty());
        assert_eq!(rig.mock.file_content("node-hello").unwrap(), remote_before);
        assert!(rig.projection.inbox().pending.is_empty());
    }

    #[tokio::test]
    async fn placeholder_delete_cleans_a_stale_pending_row_and_view_state() {
        let mut rig = Rig::new_placeholder().await;
        rig.workflows.local.pause();
        let abs = rig.workflows.local.content_path("stale.tmp");
        std::fs::write(&abs, b"stale temporary file").unwrap();
        rig.store.record_write("stale.tmp");
        rig.workflows.pump().await.expect("prepare pending write");
        let row = rig
            .db
            .node_by_path("stale.tmp")
            .unwrap()
            .expect("dirty row");
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert!(row.node_uid.starts_with("pending:"));

        // Reproduce the stuck shape: the snapshot row survives but its backing
        // payload is gone, so a normal upload cannot start.
        std::fs::remove_file(&abs).unwrap();
        rig.workflows
            .delete_local("stale.tmp")
            .await
            .expect("delete stale placeholder row");

        assert!(rig.db.node_by_path("stale.tmp").unwrap().is_none());
        assert!(rig.db.tombstones().unwrap().is_empty());
        assert!(rig.mock.trashed_uids().is_empty());
        assert_eq!(rig.store.take_view_discards(), vec!["stale.tmp"]);
        assert!(rig.projection.inbox().pending.is_empty());
    }

    #[tokio::test]
    async fn remote_event_downloads_content_and_advances_the_cursor() {
        let mut rig = Rig::new().await;
        let uid = rig
            .mock
            .remote_create_file("root", "remote.txt", b"from remote");
        rig.drain().await;

        let row = rig.db.node_by_path("remote.txt").unwrap().expect("row");
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.node_uid, uid);
        assert_eq!(
            std::fs::read(rig.root.join("remote.txt")).unwrap(),
            b"from remote"
        );
        assert!(rig.db.event_cursor("scope-1").unwrap().is_some());
    }

    #[tokio::test]
    async fn guard_pause_is_durable_and_approved_by_resume() {
        let mut rig = Rig::new().await;
        // The bootstrap tree has two synced nodes (hello.txt, Documents), so
        // one delete already exceeds the strict 25% ratio limb.
        trash::queue_tombstone(&rig.db, "hello.txt", "node-hello", 1).unwrap();

        rig.workflows.pump().await.expect("pump trips the guard");
        assert_eq!(
            rig.workflows.run_state_request(),
            Some(RunState::GuardPaused)
        );
        assert_eq!(
            rig.db.meta(trash::META_GUARD_PAUSED).unwrap().as_deref(),
            Some(trash::GUARD_PAUSED_VALUE)
        );
        assert_eq!(rig.db.tombstones().unwrap().len(), 1);

        // A restart restores the durable pause and drains nothing.
        let restored = GuardState::load(&rig.db).unwrap();
        assert!(restored.is_paused());

        // An explicit resume approves the pending set and drains it.
        rig.workflows
            .resume(RunState::GuardPaused)
            .await
            .expect("resume");
        assert!(rig.db.tombstones().unwrap().is_empty());
        assert_eq!(
            rig.mock.trashed_uids(),
            vec!["node-hello".to_owned()],
            "the approved delete is trashed remotely"
        );
        assert!(rig.db.meta(trash::META_GUARD_PAUSED).unwrap().is_none());
        assert_eq!(rig.workflows.run_state_request(), None);

        // A new delete after the approved set re-trips normally.
        trash::queue_tombstone(&rig.db, "Documents", "node-docs", 2).unwrap();
        rig.workflows.pump().await.expect("re-trip");
        assert_eq!(
            rig.workflows.run_state_request(),
            Some(RunState::GuardPaused)
        );
    }

    #[tokio::test]
    async fn local_case_only_rename_reuses_the_remote_identity() {
        let mut rig = Rig::new().await;
        std::fs::rename(rig.root.join("hello.txt"), rig.root.join("HELLO.txt")).unwrap();

        rig.batch("HELLO.txt", EventOp::Create).await;

        let names = rig.mock.child_names("root");
        assert!(names.contains(&"HELLO.txt".to_owned()), "names = {names:?}");
        assert!(
            !names.contains(&"hello.txt".to_owned()),
            "remote rename missing"
        );
        let row = rig.db.node_by_path("HELLO.txt").unwrap().expect("row");
        assert_eq!(row.node_uid, "node-hello", "identity must survive a rename");
        assert!(
            rig.mock.trashed_uids().is_empty(),
            "a rename must never trash the old node"
        );
        assert!(std::fs::read(rig.root.join("HELLO.txt")).is_ok());
    }

    #[tokio::test]
    async fn local_folder_rename_rekeys_the_subtree_without_trash() {
        let mut rig = Rig::new().await;
        std::fs::rename(rig.root.join("Documents"), rig.root.join("Docs")).unwrap();

        rig.batch("Docs", EventOp::Create).await;

        let names = rig.mock.child_names("root");
        assert!(names.contains(&"Docs".to_owned()), "names = {names:?}");
        assert!(!names.contains(&"Documents".to_owned()));
        assert_eq!(
            rig.db.node_by_path("Docs").unwrap().expect("row").node_uid,
            "node-docs"
        );
        assert!(rig.mock.trashed_uids().is_empty());
    }

    #[tokio::test]
    async fn shutdown_stops_the_event_stream_and_cancels_work() {
        let mut rig = Rig::new().await;
        rig.workflows.shutdown().await.expect("shutdown");
        assert!(rig.workflows.transfers.cancel_active("x").is_none());
    }

    #[tokio::test]
    async fn restart_over_the_same_db_keeps_synced_rows_and_does_not_redownload() {
        let mut rig = Rig::new().await;
        let uid = rig
            .mock
            .remote_create_file("root", "kept.txt", b"kept remotely");
        rig.drain().await;
        let content = std::fs::read(rig.root.join("kept.txt")).unwrap();
        assert_eq!(content, b"kept remotely");
        rig.workflows.shutdown().await.expect("shutdown old");
        let starts_before = rig.mock.events_start_calls();

        let (_dummy_tx, dummy_stream) = mpsc::channel(1);
        let hub = NotificationHub::new(dummy_stream);
        let store = Arc::new(Store::new());
        let gateway = SidecarGateway::new(rig.client.clone(), rig.root.clone(), rig.db.clone());
        let manual = Arc::new(Mutex::new(VecDeque::new()));
        let seams = BootstrapSeams::new(
            rig.client.clone(),
            Arc::clone(&hub),
            rig.db.clone(),
            rig.root.clone(),
        );
        let actions = Box::new(MirrorActions::new(Arc::clone(&manual)));
        let local = build_local_engine(
            rig.client.clone(),
            rig.db.clone(),
            rig.root.clone(),
            SyncMode::Mirror,
            None,
            false,
            None,
            seams,
            actions,
        );
        let projection = Arc::new(MirrorProjection::default());
        let mut workflows = MirrorWorkflows::new(
            local,
            rig.db.clone(),
            store,
            gateway,
            projection,
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Notify::new()),
            manual,
        );
        workflows.bootstrap().await.expect("restart bootstrap");

        assert!(rig.mock.events_start_calls() > starts_before);
        let row = rig.db.node_by_path("kept.txt").unwrap().expect("row");
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.node_uid, uid);
        assert_eq!(
            std::fs::read(rig.root.join("kept.txt")).unwrap(),
            b"kept remotely",
            "restart must not destroy or replace synced content"
        );
        workflows.shutdown().await.expect("shutdown new");
    }

    /// Adds synced padding so a single conservative delete stays under the
    /// mass-deletion guard's 25% ratio.
    async fn add_padding(rig: &mut Rig) {
        for index in 0..4 {
            rig.mock.remote_create_file(
                "root",
                &format!("pad-{index}.txt"),
                format!("padding {index}").as_bytes(),
            );
        }
        let db = rig.db.clone();
        rig.drain_until("padding synced", || {
            (0..4).all(|index| {
                db.node_by_path(&format!("pad-{index}.txt"))
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
            })
        })
        .await;
    }

    #[tokio::test]
    async fn local_edit_during_upload_is_deferred_then_uploaded_as_a_revision() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("note.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch("note.txt", EventOp::Create).await;
        let uid = rig.mock.find_uid("root", "note.txt").expect("uid");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v1");

        // Start the v2 upload but do not feed its completion notification.
        std::fs::write(&path, b"v2").unwrap();
        rig.batch_without_drain("note.txt", EventOp::Write).await;
        assert_eq!(
            rig.db.node_by_path("note.txt").unwrap().unwrap().sync_state,
            SyncState::Uploading
        );

        // A newer edit arrives while the transfer owns the pipeline. It must
        // be retained, not applied to the `Uploading` row.
        std::fs::write(&path, b"v3").unwrap();
        rig.batch_without_drain("note.txt", EventOp::Write).await;
        assert_eq!(
            rig.db.node_by_path("note.txt").unwrap().unwrap().sync_state,
            SyncState::Uploading,
            "a watcher batch must not mutate a row during its upload"
        );
        assert_eq!(rig.workflows.deferred_batch_count(), 1);

        let mock = rig.mock.clone();
        let db = rig.db.clone();
        rig.drain_until("final content uploaded", || {
            mock.file_content(&uid).as_deref() == Some(&b"v3"[..])
                && db
                    .node_by_path("note.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;
        assert_eq!(rig.mock.find_uid("root", "note.txt"), Some(uid));
        assert_eq!(
            rig.db.node_by_path("note.txt").unwrap().unwrap().sha1,
            Some(sha1_file(&path).unwrap().0)
        );
    }

    #[tokio::test]
    async fn own_upload_node_updated_does_not_conflict_with_queued_revision() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("hello.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Write).await;
        assert_eq!(
            rig.db
                .node_by_path("hello.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Uploading
        );
        // The next local revision is queued while v1 is still in flight.
        std::fs::write(&path, b"v2").unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Write).await;
        assert_eq!(rig.workflows.deferred_batch_count(), 1);

        let done = rig.next_notification().await;
        assert!(matches!(done, Notification::TransferDone { .. }));
        // The Drive echo of the v1 upload arrives before the queued v2
        // revision starts.
        rig.mock.emit_event(&DriveEvent {
            scope_id: "scope-1".into(),
            event_id: "evt-self-update".into(),
            kind: crate::sidecar::EventKind::NodeUpdated,
            node_uid: Some("node-hello".into()),
            parent_node_uid: Some("root".into()),
            is_trashed: None,
        });
        let echo = rig.next_notification().await;
        assert!(matches!(
            &echo,
            Notification::DriveEvent(event) if event.event_id == "evt-self-update"
        ));
        // Queue the event while the transfer is still pending so the pump sees
        // it immediately after the deferred watcher batch and before uploads.
        rig.workflows
            .handle_notification(echo)
            .await
            .expect("enqueue self echo");
        rig.workflows
            .notification(done)
            .await
            .expect("complete first upload");

        let mock = rig.mock.clone();
        let db = rig.db.clone();
        rig.drain_until("queued revision converges", || {
            mock.file_content("node-hello").as_deref() == Some(&b"v2"[..])
                && db
                    .node_by_path("hello.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;

        assert_eq!(
            rig.mock.find_uid("root", "hello.txt"),
            Some("node-hello".to_owned()),
            "the revision must reuse the same node"
        );
        assert!(
            std::fs::read_dir(&rig.root)
                .unwrap()
                .flatten()
                .all(|entry| !entry.file_name().to_string_lossy().contains("conflict")),
            "an own-upload echo must not create a conflict copy"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"v2");
        assert_eq!(
            rig.db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-self-update")
        );
    }

    #[tokio::test]
    async fn own_upload_node_created_does_not_conflict_with_queued_revision() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("fresh.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch_without_drain("fresh.txt", EventOp::Create).await;
        let uid = rig.mock.find_uid("root", "fresh.txt").expect("remote uid");
        std::fs::write(&path, b"v2").unwrap();
        rig.batch_without_drain("fresh.txt", EventOp::Write).await;
        assert_eq!(rig.workflows.deferred_batch_count(), 1);

        let done = rig.next_notification().await;
        assert!(matches!(done, Notification::TransferDone { .. }));
        rig.mock.emit_event(&DriveEvent {
            scope_id: "scope-1".into(),
            event_id: "evt-self-create".into(),
            kind: crate::sidecar::EventKind::NodeCreated,
            node_uid: Some(uid.clone()),
            parent_node_uid: Some("root".into()),
            is_trashed: None,
        });
        let echo = rig.next_notification().await;
        assert!(matches!(
            &echo,
            Notification::DriveEvent(event) if event.event_id == "evt-self-create"
        ));
        rig.workflows
            .handle_notification(echo)
            .await
            .expect("enqueue self echo");
        rig.workflows
            .notification(done)
            .await
            .expect("complete first upload");

        let mock = rig.mock.clone();
        let db = rig.db.clone();
        rig.drain_until("queued create revision converges", || {
            mock.file_content(&uid).as_deref() == Some(&b"v2"[..])
                && db
                    .node_by_path("fresh.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;

        assert_eq!(rig.mock.find_uid("root", "fresh.txt"), Some(uid));
        assert!(
            std::fs::read_dir(&rig.root)
                .unwrap()
                .flatten()
                .all(|entry| !entry.file_name().to_string_lossy().contains("conflict"))
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"v2");
        assert_eq!(
            rig.db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-self-create")
        );
    }

    #[tokio::test]
    async fn delayed_echo_of_an_earlier_upload_does_not_revert_a_completed_revision() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("stale.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch("stale.txt", EventOp::Create).await;
        let uid = rig.mock.find_uid("root", "stale.txt").expect("remote uid");
        std::fs::write(&path, b"v2").unwrap();
        rig.batch("stale.txt", EventOp::Write).await;
        assert_eq!(rig.mock.file_content(&uid).as_deref(), Some(&b"v2"[..]));

        // The v2 revision completed before the queued v1 echo was replayed.
        // The sidecar reports the older head; the engine must recognise its
        // own earlier upload instead of reverting the newer local bytes.
        rig.mock.remote_update_file(&uid, b"v1");
        rig.drain().await;

        assert_eq!(std::fs::read(&path).unwrap(), b"v2");
        let row = rig.db.node_by_path("stale.txt").unwrap().expect("row");
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(
            row.sha1.as_deref(),
            Some(sha1_file(&path).unwrap().0.as_str())
        );
        assert_eq!(row.synced_sha1, row.sha1);
        assert!(
            std::fs::read_dir(&rig.root)
                .unwrap()
                .flatten()
                .all(|entry| !entry.file_name().to_string_lossy().contains("conflict")),
            "a delayed self echo must not create a conflict copy"
        );
    }

    #[tokio::test]
    async fn own_upload_tree_refresh_does_not_clobber_the_queued_revision() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("hello.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Write).await;
        std::fs::write(&path, b"v2").unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Write).await;

        let done = rig.next_notification().await;
        assert!(matches!(done, Notification::TransferDone { .. }));
        rig.mock.emit_event(&DriveEvent {
            scope_id: "scope-1".into(),
            event_id: "evt-self-refresh".into(),
            kind: crate::sidecar::EventKind::TreeRefresh,
            node_uid: None,
            parent_node_uid: None,
            is_trashed: None,
        });
        let echo = rig.next_notification().await;
        assert!(matches!(
            &echo,
            Notification::DriveEvent(event) if event.event_id == "evt-self-refresh"
        ));
        rig.workflows
            .handle_notification(echo)
            .await
            .expect("enqueue tree refresh");
        rig.workflows
            .notification(done)
            .await
            .expect("complete first upload");

        let mock = rig.mock.clone();
        let db = rig.db.clone();
        rig.drain_until("refresh keeps the queued revision", || {
            mock.file_content("node-hello").as_deref() == Some(&b"v2"[..])
                && db
                    .node_by_path("hello.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;

        assert_eq!(
            rig.mock.find_uid("root", "hello.txt"),
            Some("node-hello".to_owned())
        );
        assert!(
            std::fs::read_dir(&rig.root)
                .unwrap()
                .flatten()
                .all(|entry| !entry.file_name().to_string_lossy().contains("conflict")),
            "a tree refresh over the engine's own head must not keep both"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"v2");
        assert_eq!(
            rig.db.event_cursor("scope-1").unwrap().as_deref(),
            Some("evt-self-refresh")
        );
    }

    #[tokio::test]
    async fn local_delete_during_upload_is_deferred_then_tombstoned() {
        let mut rig = Rig::new().await;
        add_padding(&mut rig).await;
        let path = rig.root.join("note.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch("note.txt", EventOp::Create).await;
        let uid = rig.mock.find_uid("root", "note.txt").expect("uid");

        std::fs::write(&path, b"v2").unwrap();
        rig.batch_without_drain("note.txt", EventOp::Write).await;
        std::fs::remove_file(&path).unwrap();
        rig.batch_without_drain("note.txt", EventOp::Remove).await;
        assert_eq!(
            rig.db.node_by_path("note.txt").unwrap().unwrap().sync_state,
            SyncState::Uploading
        );

        let mock = rig.mock.clone();
        rig.drain_until("delete propagated", || mock.trashed_uids().contains(&uid))
            .await;
        assert!(
            rig.db
                .node_by_path("note.txt")
                .unwrap()
                .is_none_or(|row| row.sync_state != SyncState::Uploading),
            "the row must never remain stuck Uploading after a delete"
        );
        assert!(!path.exists(), "the local delete must not be undone");
    }

    #[tokio::test]
    async fn local_rename_during_upload_keeps_the_new_path_and_content() {
        let mut rig = Rig::new().await;
        add_padding(&mut rig).await;
        let old = rig.root.join("note.txt");
        let new = rig.root.join("renamed.txt");
        std::fs::write(&old, b"v1").unwrap();
        rig.batch("note.txt", EventOp::Create).await;
        let old_uid = rig.mock.find_uid("root", "note.txt").expect("uid");

        std::fs::write(&old, b"v2").unwrap();
        rig.batch_without_drain("note.txt", EventOp::Write).await;
        std::fs::rename(&old, &new).unwrap();
        rig.workflows
            .watcher_batch(LocalBatch(vec![
                LocalEvent {
                    path: old.clone(),
                    op: EventOp::Remove,
                },
                LocalEvent {
                    path: new.clone(),
                    op: EventOp::Create,
                },
            ]))
            .await
            .expect("rename batch");

        let mock = rig.mock.clone();
        rig.drain_until("renamed path uploaded", || {
            mock.find_uid("root", "renamed.txt")
                .and_then(|uid| mock.file_content(&uid))
                .as_deref()
                == Some(&b"v2"[..])
        })
        .await;
        assert!(
            rig.mock.trashed_uids().contains(&old_uid),
            "the replaced name must be trashed, never left as a second live node"
        );
        assert!(!old.exists());
        assert_eq!(std::fs::read(&new).unwrap(), b"v2");
        let row = rig.db.node_by_path("renamed.txt").unwrap().expect("row");
        assert_ne!(row.sync_state, SyncState::Uploading);
    }

    #[tokio::test]
    async fn local_edit_during_download_keeps_both_versions() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("hello.txt");
        assert_eq!(std::fs::read(&path).unwrap(), b"hello drive");

        rig.mock.remote_update_file("node-hello", b"remote v2");
        let event = rig.next_notification().await;
        rig.workflows
            .notification(event)
            .await
            .expect("start download");
        assert!(rig.workflows.pending.is_some(), "download must be active");

        std::fs::write(&path, b"local edit during download").unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Write).await;
        assert_eq!(rig.workflows.deferred_batch_count(), 1);

        let root = rig.root.clone();
        rig.drain_until("both versions preserved", || {
            std::fs::read(&path).ok().as_deref() == Some(&b"remote v2"[..])
                && std::fs::read_dir(&root).unwrap().flatten().any(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    name.contains("conflict")
                        && std::fs::read(entry.path()).ok().as_deref()
                            == Some(&b"local edit during download"[..])
                })
        })
        .await;
        let row = rig.db.node_by_path("hello.txt").unwrap().expect("row");
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.sha1, rig.mock.file_sha1("node-hello"));
    }

    #[tokio::test]
    async fn local_delete_during_download_is_not_resurrected() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("hello.txt");
        assert!(path.exists());

        rig.mock.remote_update_file("node-hello", b"remote v2");
        let event = rig.next_notification().await;
        rig.workflows
            .notification(event)
            .await
            .expect("start download");
        assert!(rig.workflows.pending.is_some());

        std::fs::remove_file(&path).unwrap();
        rig.batch_without_drain("hello.txt", EventOp::Remove).await;

        let db = rig.db.clone();
        let mock = rig.mock.clone();
        rig.drain_until("delete queued", || {
            db.tombstones().unwrap().iter().any(|tombstone| {
                tombstone.local_path == "hello.txt" && tombstone.node_uid == "node-hello"
            }) || mock.trashed_uids().contains(&"node-hello".to_owned())
        })
        .await;
        assert!(
            !path.exists(),
            "a download must not resurrect a deleted path"
        );
        assert!(
            rig.db
                .node_by_path("hello.txt")
                .unwrap()
                .is_none_or(|row| row.sync_state != SyncState::Uploading)
        );

        // The guard may have paused the single delete on the tiny default
        // tree; an explicit resume must complete the trash.
        if rig.workflows.run_state_request() == Some(RunState::GuardPaused)
            || rig.workflows.run_state == RunState::GuardPaused
        {
            rig.workflows
                .resume(RunState::GuardPaused)
                .await
                .expect("resume");
        }
        let mock = rig.mock.clone();
        rig.drain_until("remote trashed", || {
            mock.trashed_uids().contains(&"node-hello".to_owned())
        })
        .await;
    }

    #[tokio::test]
    async fn shutdown_resets_an_in_flight_upload_instead_of_leaving_it_stuck() {
        let mut rig = Rig::new().await;
        let path = rig.root.join("note.txt");
        std::fs::write(&path, b"v1").unwrap();
        rig.batch("note.txt", EventOp::Create).await;

        std::fs::write(&path, b"v2").unwrap();
        rig.batch_without_drain("note.txt", EventOp::Write).await;
        assert_eq!(
            rig.db.node_by_path("note.txt").unwrap().unwrap().sync_state,
            SyncState::Uploading
        );

        rig.workflows.shutdown().await.expect("shutdown");
        let row = rig.db.node_by_path("note.txt").unwrap().expect("row");
        assert_eq!(
            row.sync_state,
            SyncState::Dirty,
            "shutdown must not strand an Uploading row"
        );
    }

    /// Waits for the current transfer (if any) to settle without consuming the
    /// test's notification stream after the timeout.
    async fn settle_transfers(rig: &mut Rig) {
        for _ in 0..50 {
            rig.drain().await;
            if !rig.workflows.transfer_active() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn failed_event_download_retries_after_backoff_without_another_event() {
        let mut rig = Rig::new().await;
        rig.workflows.local.set_retry_base(Duration::from_millis(5));
        rig.mock.inject_download_failures(
            "node-hello",
            [
                (
                    crate::sidecar::ERR_CODE_RATE_LIMITED,
                    "slow down".to_owned(),
                    true,
                    None,
                ),
                (
                    crate::sidecar::ERR_CODE_RATE_LIMITED,
                    "still slow".to_owned(),
                    true,
                    None,
                ),
            ],
        );

        rig.mock.remote_update_file("node-hello", b"remote v2");
        let event = rig.next_notification().await;
        rig.workflows
            .notification(event)
            .await
            .expect("start download");
        assert!(rig.workflows.pending.is_some(), "download must be active");
        assert!(
            rig.workflows.buffered_events.is_empty(),
            "the event must live in exactly one place while the transfer runs"
        );

        rig.drain().await;
        assert!(rig.workflows.pending.is_none(), "failure completed");
        assert_eq!(
            rig.db
                .node_by_path("hello.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Downloading
        );
        assert_eq!(
            rig.workflows.buffered_events.len(),
            1,
            "exactly one copy waits for the retry"
        );
        assert!(
            rig.workflows.local.retry_at("hello.txt").is_some(),
            "a backoff must be scheduled"
        );
        assert!(
            rig.workflows.next_retry_deadline().is_some(),
            "the actor must see the download retry deadline"
        );

        tokio::time::sleep(Duration::from_millis(30)).await;
        rig.workflows.retry_deadline().await.expect("retry pump");
        // The second scripted failure must not accumulate another queued copy.
        rig.drain().await;
        assert!(rig.workflows.pending.is_none(), "second failure completed");
        assert_eq!(
            rig.workflows.buffered_events.len(),
            1,
            "retries keep exactly one queued event"
        );
        assert!(
            rig.workflows.local.retry_at("hello.txt").is_some(),
            "the second failure re-arms backoff"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
        rig.workflows
            .retry_deadline()
            .await
            .expect("second retry pump");

        let mock = rig.mock.clone();
        let db = rig.db.clone();
        let root = rig.root.clone();
        rig.drain_until("retried event download installs", || {
            std::fs::read(root.join("hello.txt")).ok().as_deref() == Some(&b"remote v2"[..])
                && db
                    .node_by_path("hello.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;
        assert!(
            rig.workflows.buffered_events.is_empty(),
            "a successful retry must consume its single parked event"
        );
        assert!(db.event_cursor("scope-1").unwrap().is_some());
        assert_eq!(mock.file_content("node-hello").unwrap(), b"remote v2");
        assert!(
            std::fs::read_dir(&rig.root)
                .unwrap()
                .flatten()
                .all(|entry| !entry.file_name().to_string_lossy().contains("conflict")),
            "an unchanged baseline retry must not manufacture a conflict copy"
        );
    }

    #[tokio::test]
    async fn manual_head_conflict_download_retries_and_installs_after_backoff() {
        let mut rig = Rig::new().await;
        // Keep the backoff long enough that the conflict-copy upload's own
        // pump cannot mature it before the assertions below.
        rig.workflows
            .local
            .set_retry_base(Duration::from_millis(800));
        let path = rig.root.join("hello.txt");
        std::fs::write(&path, b"local edit wins").unwrap();
        let node = rig.client.get_node("node-hello").await.expect("node");
        rig.workflows
            .local
            .keep_remote_head_as_conflict("hello.txt", &node)
            .await
            .expect("queue head-conflict download");
        assert!(
            !rig.workflows.manual_downloads.lock().unwrap().is_empty(),
            "manual download queued"
        );
        rig.mock.inject_download_failures(
            "node-hello",
            [(
                crate::sidecar::ERR_CODE_RATE_LIMITED,
                "slow down".to_owned(),
                true,
                None,
            )],
        );

        rig.workflows.pump().await.expect("start manual download");
        assert!(rig.workflows.pending.is_some());
        settle_transfers(&mut rig).await;
        assert!(rig.workflows.pending.is_none());
        assert!(
            rig.workflows.manual_retries.contains_key("hello.txt"),
            "the head-conflict download must keep a uid-keyed retry"
        );
        let conflict = std::fs::read_dir(&rig.root)
            .unwrap()
            .flatten()
            .find(|entry| entry.file_name().to_string_lossy().contains("conflict"))
            .expect("conflict copy");
        assert_eq!(std::fs::read(conflict.path()).unwrap(), b"local edit wins");

        tokio::time::sleep(Duration::from_millis(900)).await;
        rig.workflows.retry_deadline().await.expect("retry pump");

        let db = rig.db.clone();
        let root = rig.root.clone();
        rig.drain_until("manual retry installs the remote head", || {
            std::fs::read(root.join("hello.txt")).ok().as_deref() == Some(&b"hello drive"[..])
                && db
                    .node_by_path("hello.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;
        assert_eq!(
            std::fs::read(conflict.path()).unwrap(),
            b"local edit wins",
            "keep-both must survive the retry"
        );
    }

    #[tokio::test]
    async fn manual_retry_backoff_uses_per_attempt_exponential_steps() {
        let mut rig = Rig::new_placeholder().await;
        let base = Duration::from_millis(200);
        rig.workflows.local.set_retry_base(base);
        let failure = TransferFailure::remote(
            crate::sidecar::ERR_CODE_RATE_LIMITED,
            "slow down",
            true,
            None,
        );

        // The head-conflict path re-keys the local row to the conflict copy, so
        // the original path has no `nodes` row and `RecordRetryableFailure`
        // cannot count attempts. The manual retry must still double each time.
        for expected in 1..=3 {
            rig.workflows
                .record_download_failure("head-only.txt", &failure, false, Some("node-head"))
                .expect("record manual failure");
            let retry = rig
                .workflows
                .manual_retries
                .get("head-only.txt")
                .expect("manual retry retained");
            assert_eq!(retry.attempts, expected);
            let want = crate::domain::retry::retry_backoff(base, expected);
            let remaining = retry.at.saturating_duration_since(Instant::now());
            assert!(
                remaining <= want && remaining > want.saturating_sub(Duration::from_millis(50)),
                "attempt {expected}: remaining {remaining:?} must match {want:?}"
            );
        }
    }

    #[tokio::test]
    async fn resumed_backing_hydration_persists_mode_from_installed_content() {
        use std::os::unix::fs::PermissionsExt;

        let mut rig = Rig::new_placeholder().await;
        let backing = rig
            .workflows
            .placeholder
            .as_ref()
            .expect("placeholder")
            .content_root()
            .to_path_buf();
        // Simulate content installed by a previous process (or a converted
        // layout) that the Store has not adopted yet: bytes match the remote
        // hash and the on-disk mode differs from the row.
        let target = backing.join("hello.txt");
        std::fs::create_dir_all(target.parent().expect("parent")).unwrap();
        std::fs::write(&target, b"hello drive").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o751)).unwrap();
        assert_eq!(
            rig.db.node_by_path("hello.txt").unwrap().unwrap().mode,
            None
        );

        rig.store.begin_hydrate("hello.txt");
        rig.workflows.store_wake().await.expect("adopt backing");
        rig.drain().await;

        let db = rig.db.clone();
        rig.drain_until("hydration persists the installed mode", || {
            db.node_by_path("hello.txt")
                .ok()
                .flatten()
                .is_some_and(|row| row.mode == Some(0o751))
        })
        .await;
        assert_eq!(
            rig.store.snapshot().by_path["hello.txt"].mode,
            0o751,
            "the published snapshot must carry the persisted mode"
        );
    }

    #[tokio::test]
    async fn placeholder_hydration_retries_and_installs_without_another_open() {
        let mut rig = Rig::new_placeholder().await;
        // Keep the scheduled retry beyond any drain/vsync work under parallel
        // test load; the assertions below inspect the failed state before the
        // retry pump is allowed to run.
        rig.workflows
            .local
            .set_retry_base(Duration::from_millis(250));
        let backing = rig
            .workflows
            .placeholder
            .as_ref()
            .expect("placeholder")
            .content_root()
            .to_path_buf();
        assert!(!backing.join("hello.txt").exists());
        rig.mock.inject_download_failures(
            "node-hello",
            [(
                crate::sidecar::ERR_CODE_RATE_LIMITED,
                "slow down".to_owned(),
                true,
                None,
            )],
        );

        rig.store.begin_hydrate("hello.txt");
        rig.workflows.store_wake().await.expect("start hydration");
        assert!(rig.workflows.hydrating.is_some());
        rig.drain().await;
        assert!(rig.workflows.hydrating.is_none(), "failure completed");
        assert_eq!(
            rig.db
                .node_by_path("hello.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Downloading
        );
        assert!(!backing.join("hello.txt").exists());
        assert!(
            rig.workflows.local.retry_at("hello.txt").is_some(),
            "hydration failure must schedule a retry"
        );

        tokio::time::sleep(Duration::from_millis(300)).await;
        rig.workflows.retry_deadline().await.expect("retry pump");

        let db = rig.db.clone();
        rig.drain_until("hydration retry installs into backing", || {
            std::fs::read(backing.join("hello.txt")).ok().as_deref() == Some(&b"hello drive"[..])
                && db
                    .node_by_path("hello.txt")
                    .ok()
                    .flatten()
                    .is_some_and(|row| row.sync_state == SyncState::Synced)
        })
        .await;
        assert!(rig.store.backing_path("hello.txt").is_some());
    }

    #[tokio::test]
    async fn tree_refresh_is_enumerated_once_per_attempt_across_download_replay() {
        let mut rig = Rig::new().await;
        rig.mock
            .remote_create_file("root", "tree.txt", b"tree bytes");
        rig.drain().await;
        assert_eq!(
            std::fs::read(rig.root.join("tree.txt")).unwrap(),
            b"tree bytes"
        );
        std::fs::remove_file(rig.root.join("tree.txt")).unwrap();
        let baseline = rig.workflows.gateway.list_children_count();

        let event = DriveEvent {
            scope_id: "scope-1".to_owned(),
            event_id: "evt-tree-refresh-1".to_owned(),
            kind: crate::sidecar::EventKind::TreeRefresh,
            node_uid: None,
            parent_node_uid: None,
            is_trashed: None,
        };
        rig.workflows
            .notification(Notification::DriveEvent(event))
            .await
            .expect("tree refresh starts download");
        assert!(rig.workflows.pending.is_some());
        assert!(
            rig.workflows.buffered_events.is_empty(),
            "the TreeRefresh event must not be duplicated"
        );
        rig.drain().await;
        assert_eq!(
            std::fs::read(rig.root.join("tree.txt")).unwrap(),
            b"tree bytes"
        );
        assert!(
            rig.workflows.buffered_events.is_empty(),
            "the replay consumed the only queued copy"
        );
        // One attempt enumerates root + Documents; start + replay means two
        // attempts. The pre-fix duplicate would add a third (six calls).
        assert_eq!(
            rig.workflows.gateway.list_children_count() - baseline,
            4,
            "TreeRefresh ran exactly once per download attempt"
        );
    }
}
