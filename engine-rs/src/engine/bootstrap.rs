//! Bootstrap, crash recovery, and readiness ordering.
//!
//! This module owns the local half of the mirror engine: the shared
//! [`LocalEngine`] context, the startup sequence, crash recovery, and the
//! narrow seams to the lanes that own remote materialization, transfer
//! correlation, and destructive local actions. The Go engine
//! (`engine-go/internal/engine`) remains the behavioural reference.
//!
//! # Startup order (matches Go `Engine.Run`)
//!
//! 1. Remote bootstrap with retry: `drive.getRoot`, root UID persistence, and
//!    first-run enumeration or mirror materialization.
//! 2. Restore a durable mass-deletion guard pause from `meta.guard_paused`.
//! 3. Start the event stream from the persisted cursor with retry.
//! 4. Crash recovery: `Uploading` rows return to `Dirty` (vanished files are
//!    tombstoned), `*.pds-part` temps are swept, interrupted downloads are
//!    handed to the materializer.
//! 5. Attach the recursive local watcher and only then mark watcher readiness,
//!    which is the mount gate for the desktop layout.
//!
//! # Seams
//!
//! The actor (`engine::mod`) is intentionally unaware of these workflows. The
//! orchestrator constructs a [`LocalEngine`], moves its watcher receiver into
//! [`super::Inputs`], and implements the three traits below with the owning
//! lanes:
//!
//! - [`Materializer`] — download/install/conflict handling (remote pipeline).
//! - [`UploadTransport`] — transfer correlation and completion notifications
//!   (transfer lane). The actor's single notification stream must be available
//!   to it while an upload is in flight; see the integration note in the lane
//!   report.
//! - [`LocalActions`] — keep-both conflict renames and conservative local
//!   deletes (remote pipeline / trash lane).

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    io::Read,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    pin::Pin,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use sha1::{Digest, Sha1};

use crate::{
    domain::path::{
        self, RelCheck, classify_rel, is_engine_part_temp_name, is_internal_path, is_temp_file,
        path_limit_reason, to_abs,
    },
    engine::WatcherGate,
    layout::SyncMode,
    sidecar::{
        ERR_CODE_CONFLICT, Error as SidecarError, Node, NodeKind, SidecarClient, UploadParams,
    },
    state::{NodeKind as StoredKind, NodeRow, StateDb, StateError, SyncState},
};

/// `meta` key set once the first remote enumeration finished.
pub const META_INITIAL_SYNC_DONE: &str = "initial_sync_done";
/// `meta` key recording whether the current layout has been materialized.
pub const META_MATERIALIZED_FOR_MODE: &str = "materialized_for_mirror";
/// `meta` key recording a durable mass-deletion guard pause.
pub const META_GUARD_PAUSED: &str = "guard_paused";
/// `meta` key holding the remote root UID.
pub const META_ROOT_UID: &str = "root_uid";

/// Deadline for one bootstrap-class sidecar request (Go uses 30s).
pub const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Local watcher debounce window.
pub const WATCH_DEBOUNCE: Duration = Duration::from_millis(500);

/// Local workflow failures.
#[derive(Debug, thiserror::Error)]
pub enum LocalError {
    /// SQLite or state-layer failure.
    #[error(transparent)]
    State(#[from] StateError),
    /// Sidecar protocol/transport failure.
    #[error(transparent)]
    Sidecar(#[from] SidecarError),
    /// Local filesystem failure.
    #[error("local I/O: {0}")]
    Io(#[from] std::io::Error),
    /// Any other workflow failure.
    #[error("{0}")]
    Other(String),
}

impl LocalError {
    /// Builds an arbitrary workflow error.
    pub fn other(message: impl Into<String>) -> Self {
        Self::Other(message.into())
    }

    /// Maps into the actor boundary error.
    pub fn into_engine_error(self) -> super::EngineError {
        super::EngineError::Workflow(self.to_string())
    }
}

/// Local pipeline run state (mirror of the actor's running/paused split).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalRunState {
    /// Uploads are dispatched.
    Running,
    /// Uploads buffer as dirty rows.
    Paused,
}

/// Activity kinds emitted by the local pipeline (Go machine spellings).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    /// A file was uploaded.
    Uploaded,
    /// A remote file was installed locally.
    Downloaded,
    /// A file was trashed remotely.
    Trashed,
    /// The mass-deletion guard paused the engine.
    GuardPaused,
    /// Local and remote content diverged; both were kept.
    Conflict,
    /// A file could not be uploaded.
    UploadErrored,
    /// A remote file could not be downloaded.
    DownloadErrored,
    /// A startup/sidecar transport failure is being retried.
    ConnectionError,
    /// Re-authentication is required.
    SignInRequired,
    /// The sidecar stopped answering.
    SidecarUnavailable,
    /// A path was skipped (special, non-UTF-8, reserved, too long).
    Skipped,
}

impl ActivityKind {
    /// Machine spelling used by internal logs and persisted diagnostics.
    ///
    /// The legacy `Activity` update uses [`Self::wire_str`] instead: Go keeps
    /// these kebab-case values internally and projects PascalCase onto the
    /// shell wire in `backend.shellActivityKind`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Uploaded => "uploaded",
            Self::Downloaded => "downloaded",
            Self::Trashed => "trashed",
            Self::GuardPaused => "guard-paused",
            Self::Conflict => "conflict",
            Self::UploadErrored => "upload-errored",
            Self::DownloadErrored => "download-errored",
            Self::ConnectionError => "connection-error",
            Self::SignInRequired => "sign-in-required",
            Self::SidecarUnavailable => "sidecar-unavailable",
            Self::Skipped => "skipped",
        }
    }

    /// PascalCase vocabulary of the legacy `Activity` wire update.
    ///
    /// Exact port of Go `backend.shellActivityKind`: the shell's filters,
    /// labels, and colours match these strings, so a kebab-case projection is
    /// protocol drift (not a normalization detail).
    pub fn wire_str(self) -> &'static str {
        match self {
            Self::Uploaded => "Uploaded",
            Self::Downloaded => "Downloaded",
            Self::Trashed => "Trashed",
            Self::GuardPaused => "GuardPaused",
            Self::Conflict => "Conflict",
            Self::UploadErrored => "UploadErrored",
            Self::DownloadErrored => "DownloadErrored",
            Self::ConnectionError => "ConnectionError",
            Self::SignInRequired => "SignInRequired",
            Self::SidecarUnavailable => "SidecarUnavailable",
            Self::Skipped => "Skipped",
        }
    }
}

/// One in-memory activity entry (the runtime projects it on the wire).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityRecord {
    /// Unix seconds.
    pub at_unix: i64,
    /// Classification.
    pub kind: ActivityKind,
    /// Root-relative path, when one applies.
    pub path: String,
    /// Human-readable detail.
    pub detail: String,
}

/// A remote file the materializer should install.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadRequest {
    /// Root-relative destination.
    pub rel: String,
    /// Remote node UID.
    pub uid: String,
    /// Remote mtime (Unix seconds).
    pub mtime: Option<i64>,
    /// Persisted local mode.
    pub mode: Option<u32>,
}

/// Result of one upload transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadOutcome {
    /// Remote node UID reported by `transfer.done`.
    pub node_uid: Option<String>,
    /// Sidecar transfer id.
    pub transfer_id: Option<String>,
}

/// Failure of one upload transfer, classified for the F2/F7 policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadFailure {
    /// JSON-RPC code (0 when unknown).
    pub code: i64,
    /// Error text.
    pub message: String,
    /// Sidecar classified the failure as retryable.
    pub retryable: bool,
    /// Server `retryAfter` hint.
    pub retry_after: Option<Duration>,
    /// The request itself was interrupted (transport/process failure).
    pub aborted: bool,
    /// The transport connection was lost (not a local failure/timeout).
    pub connection_lost: bool,
}

impl UploadFailure {
    /// Builds an aborted transfer failure.
    pub fn aborted(message: impl Into<String>) -> Self {
        Self {
            code: 0,
            message: message.into(),
            retryable: false,
            retry_after: None,
            aborted: true,
            connection_lost: false,
        }
    }

    /// Builds an aborted failure caused by a lost sidecar connection.
    pub fn connection_lost(message: impl Into<String>) -> Self {
        Self {
            connection_lost: true,
            ..Self::aborted(message)
        }
    }

    /// Classifies a sidecar request failure like the Go `runTransfer` path.
    pub fn from_sidecar(error: &SidecarError) -> Self {
        if error.is_connection_lost() {
            return Self::connection_lost(error.to_string());
        }
        match error {
            SidecarError::Rpc(rpc) => Self {
                code: rpc.code,
                message: rpc.message.clone(),
                retryable: rpc.code == crate::sidecar::ERR_CODE_RATE_LIMITED,
                retry_after: error.retry_after(),
                aborted: false,
                connection_lost: false,
            },
            other => Self::aborted(other.to_string()),
        }
    }

    /// The text recorded in the transfer row / Inbox.
    pub fn error_text(&self) -> String {
        if self.aborted {
            self.message.clone()
        } else {
            format!("rpc error {}: {}", self.code, self.message)
        }
    }
}

/// Boxed send future used by the lane seams (no extra dependency).
pub type LocalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Downloads, conflict copies, and interrupted-download recovery.
pub trait Materializer: Send {
    /// Installs one remote file at its root-relative destination.
    fn materialize<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        request: &'a DownloadRequest,
    ) -> LocalFuture<'a, Result<(), LocalError>>;

    /// Retries a download that was interrupted by a previous process.
    fn recover_download<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        request: &'a DownloadRequest,
    ) -> LocalFuture<'a, Result<(), LocalError>> {
        self.materialize(db, content_root, request)
    }
}

/// Uploads one file and waits for its terminal transfer notification.
pub trait UploadTransport: Send {
    /// Runs one upload to completion.
    fn upload<'a>(
        &'a mut self,
        params: &'a UploadParams,
    ) -> LocalFuture<'a, Result<UploadOutcome, UploadFailure>>;
}

/// Cross-lane local actions that are not part of the local upload pipeline.
pub trait LocalActions: Send {
    /// Renames a locally diverged file to its keep-both conflict name and
    /// re-keys its row as a dirty pending upload.
    fn rename_for_conflict<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        rel: &'a str,
    ) -> LocalFuture<'a, Result<String, LocalError>>;

    /// Preserves a changed remote head while the local copy is dirty.
    fn keep_remote_head_as_conflict<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        rel: &'a str,
        remote: &'a Node,
    ) -> LocalFuture<'a, Result<(), LocalError>>;

    /// Applies a conservative local delete (tombstone + guard).
    fn local_delete<'a>(
        &'a mut self,
        db: &'a StateDb,
        content_root: &'a Path,
        rel: &'a str,
    ) -> LocalFuture<'a, Result<(), LocalError>>;
}

/// Construct-time configuration for the local workflows.
#[derive(Clone)]
pub struct LocalEngineConfig {
    /// Canonical sync root.
    pub root: PathBuf,
    /// Placeholder backing directory; `None` uses `<root>/.pds-vfs-backing`.
    pub backing_dir: Option<PathBuf>,
    /// Effective layout.
    pub mode: SyncMode,
    /// Whether the recursive filesystem watcher runs (false when the root is a
    /// FUSE mount).
    pub watch_local: bool,
    /// Retry base for startup/upload backoff (tests shrink it).
    pub retry_base: Duration,
    /// Narrow signal used to announce watcher attachment.
    pub watcher_gate: Option<WatcherGate>,
}

/// One row's filesystem identity, used for rename pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileId {
    /// Device id.
    pub dev: u64,
    /// Inode number.
    pub ino: u64,
}

/// Classification of one on-disk entry (never follows symlinks).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalEntry {
    /// A directory.
    Dir,
    /// A regular file.
    File,
    /// Missing, a symlink, or a special file.
    Missing,
}

/// Counts returned by crash recovery (tests and logging).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// `Uploading` rows reset to `Dirty`.
    pub reuploaded: usize,
    /// Vanished `Uploading` rows converted to tombstones.
    pub tombstoned: usize,
    /// Stale `*.pds-part` files removed.
    pub swept_temps: usize,
    /// Interrupted downloads retried.
    pub retried_downloads: usize,
}

/// Result of the startup sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupReport {
    /// Remote root node.
    pub root: Node,
    /// Whether a durable guard pause was restored.
    pub guard_paused: bool,
    /// Persisted event cursor used to resume the stream.
    pub event_cursor: Option<String>,
    /// Crash-recovery counters.
    pub recovery: RecoveryReport,
}

/// The local mirror workflows (bootstrap, initial sync, watcher, uploads).
pub struct LocalEngine {
    api: SidecarClient,
    db: StateDb,
    root: PathBuf,
    mode: SyncMode,
    content_root: PathBuf,
    watch_local: bool,
    retry_base: Duration,
    run_state: LocalRunState,
    buffering: bool,
    needs_sign_in: bool,
    sidecar_down: bool,
    shutting_down: bool,
    scope_id: Option<String>,
    guard_paused: bool,
    retry_at: HashMap<String, Instant>,
    sidecar_probe_at: Option<Instant>,
    activity: Vec<ActivityRecord>,
    activity_sink: Option<std::sync::Arc<std::sync::Mutex<Vec<ActivityRecord>>>>,
    activity_notify: Option<std::sync::Arc<tokio::sync::Notify>>,
    non_utf8_reported: HashSet<Vec<u8>>,
    special_reported: HashSet<String>,
    reserved_reported: HashSet<String>,
    unmaterializable_reported: HashSet<String>,
    dir_ids: HashMap<String, FileId>,
    file_ids: HashMap<String, FileId>,
    watcher_tx: Option<tokio::sync::mpsc::Sender<super::watcher::LocalBatch>>,
    watcher_rx: Option<tokio::sync::mpsc::Receiver<super::watcher::LocalBatch>>,
    watcher_gate: Option<WatcherGate>,
    watcher: Option<super::watcher::WatcherHandle>,
    materializer: Box<dyn Materializer>,
    transport: Box<dyn UploadTransport>,
    actions: Box<dyn LocalActions>,
}

impl std::fmt::Debug for LocalEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalEngine")
            .field("root", &self.root)
            .field("mode", &self.mode)
            .field("run_state", &self.run_state)
            .field("scope_id", &self.scope_id)
            .finish_non_exhaustive()
    }
}

#[allow(dead_code)]
impl LocalEngine {
    /// Builds the local workflows. The watcher channel is created here so the
    /// orchestrator can take its receiver before starting the actor.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        api: SidecarClient,
        db: StateDb,
        config: LocalEngineConfig,
        materializer: Box<dyn Materializer>,
        transport: Box<dyn UploadTransport>,
        actions: Box<dyn LocalActions>,
    ) -> Self {
        let content_root = match config.mode {
            SyncMode::Mirror => config.root.clone(),
            SyncMode::Placeholders => config
                .backing_dir
                .clone()
                .unwrap_or_else(|| config.root.join(path::VFS_BACKING_DIR)),
        };
        let (watcher_tx, watcher_rx) = tokio::sync::mpsc::channel(256);
        Self {
            api,
            db,
            root: config.root,
            mode: config.mode,
            content_root,
            watch_local: config.watch_local,
            retry_base: config.retry_base,
            run_state: LocalRunState::Running,
            buffering: false,
            needs_sign_in: false,
            sidecar_down: false,
            shutting_down: false,
            scope_id: None,
            guard_paused: false,
            retry_at: HashMap::new(),
            sidecar_probe_at: None,
            activity: Vec::new(),
            activity_sink: None,
            activity_notify: None,
            non_utf8_reported: HashSet::new(),
            special_reported: HashSet::new(),
            reserved_reported: HashSet::new(),
            unmaterializable_reported: HashSet::new(),
            dir_ids: HashMap::new(),
            file_ids: HashMap::new(),
            watcher_tx: Some(watcher_tx),
            watcher_rx: Some(watcher_rx),
            watcher_gate: config.watcher_gate,
            watcher: None,
            materializer,
            transport,
            actions,
        }
    }

    /// Takes the watcher batch receiver for `engine::Inputs`. Call once,
    /// before the actor starts.
    pub fn take_watcher_receiver(
        &mut self,
    ) -> Option<tokio::sync::mpsc::Receiver<super::watcher::LocalBatch>> {
        self.watcher_rx.take()
    }

    /// Sync root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Directory where local content lives (root in mirror mode).
    pub fn content_root(&self) -> &Path {
        &self.content_root
    }

    /// Effective layout.
    pub fn mode(&self) -> SyncMode {
        self.mode
    }

    /// State database handle.
    pub fn db(&self) -> &StateDb {
        &self.db
    }

    /// Remote event scope from the last successful root fetch.
    pub fn scope_id(&self) -> Option<&str> {
        self.scope_id.as_deref()
    }

    /// Whether a durable guard pause was restored at startup.
    pub fn guard_paused(&self) -> bool {
        self.guard_paused
    }

    /// Emitted activity, oldest first.
    pub fn activity(&self) -> &[ActivityRecord] {
        &self.activity
    }

    /// Current run state.
    pub fn run_state(&self) -> LocalRunState {
        self.run_state
    }

    /// Buffers uploads without changing the explicit run state. Used by the
    /// actor while a watcher batch is being applied.
    pub fn begin_buffering(&mut self) {
        self.buffering = true;
    }

    /// Ends watcher-batch buffering.
    pub fn end_buffering(&mut self) {
        self.buffering = false;
    }

    /// Pauses upload dispatch (rows stay dirty).
    pub fn pause(&mut self) {
        self.run_state = LocalRunState::Paused;
    }

    /// Resumes upload dispatch and drops pending retry backoffs (explicit
    /// resume means "try now", matching the Go engine).
    pub fn resume(&mut self) {
        self.run_state = LocalRunState::Running;
        self.retry_at.clear();
        if self.needs_sign_in {
            self.needs_sign_in = false;
        }
        if self.sidecar_down {
            self.sidecar_down = false;
            self.sidecar_probe_at = None;
        }
    }

    /// Absolute content path for a root-relative entry.
    pub fn content_path(&self, rel: &str) -> PathBuf {
        to_abs(&self.content_root, rel)
    }

    /// Runs the ordered startup sequence.
    pub async fn startup(&mut self) -> Result<StartupReport, LocalError> {
        let root = self.bootstrap_with_retry().await?;
        self.guard_paused = self.db.meta(META_GUARD_PAUSED)?.as_deref() == Some("1");
        if self.guard_paused {
            log_line("restored mass-deletion guard pause from previous run");
            self.emit_activity(
                ActivityKind::Skipped,
                "",
                "guard pause restored after restart; explicit resume required",
            );
        }
        self.start_event_stream_with_retry(&root).await?;
        let recovery = self.recover_interrupted_transfers().await?;
        if self.watch_local {
            self.start_watcher()?;
        }
        if let Some(gate) = &self.watcher_gate {
            // The mount gate opens only after bootstrap + recovery + watcher
            // attachment, exactly like the Go `watcherReady.Store(true)`.
            gate.mark_ready();
        }
        let event_cursor = match self.scope_id.as_deref() {
            Some(scope) => self.db.event_cursor(scope)?,
            None => None,
        };
        Ok(StartupReport {
            root,
            guard_paused: self.guard_paused,
            event_cursor,
            recovery,
        })
    }

    /// Stops the watcher and the remote event stream.
    pub async fn shutdown(&mut self) -> Result<(), LocalError> {
        self.shutting_down = true;
        self.watcher = None;
        if let Some(scope) = self.scope_id.clone() {
            match tokio::time::timeout(CALL_TIMEOUT, self.api.events_stop(&scope)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => log_line(&format!(
                    "drive.events.stop failed during shutdown: {error}"
                )),
                Err(_) => log_line("drive.events.stop timed out during shutdown"),
            }
        }
        Ok(())
    }

    /// Fetches the root and finishes first-run setup, retrying transient
    /// failures with exponential backoff until it succeeds.
    pub async fn bootstrap_with_retry(&mut self) -> Result<Node, LocalError> {
        let mut attempt = 0i64;
        loop {
            match self.bootstrap_once().await {
                Ok(root) => {
                    if attempt > 0 {
                        log_line("sidecar reachable again; continuing startup");
                    }
                    return Ok(root);
                }
                Err(error) => {
                    attempt += 1;
                    let backoff = crate::domain::retry::retry_backoff(self.retry_base, attempt);
                    log_line(&format!(
                        "startup/initial sync failed (attempt {attempt}): {error}; retrying in {}ms",
                        backoff.as_millis()
                    ));
                    self.emit_activity(
                        ActivityKind::ConnectionError,
                        "",
                        format!("{error}; retrying in {}ms", backoff.as_millis()),
                    );
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }

    /// One bootstrap attempt: root fetch, root UID, initial sync/materialize.
    pub async fn bootstrap_once(&mut self) -> Result<Node, LocalError> {
        let api = self.api.clone();
        let root = self.call(api.get_root()).await?;
        self.scope_id = Some(root.tree_event_scope_id.clone());
        self.db.set_meta(META_ROOT_UID, &root.uid)?;
        if self.db.meta(META_INITIAL_SYNC_DONE)?.as_deref() != Some("1") {
            log_line(&format!(
                "initial sync: enumerating remote tree (root {})",
                self.root.display()
            ));
            self.initial_sync(&root).await?;
            self.db.set_meta(META_INITIAL_SYNC_DONE, "1")?;
            log_line("initial sync complete");
        } else if self.mode == SyncMode::Mirror
            && self.db.meta(META_MATERIALIZED_FOR_MODE)?.as_deref() != Some("1")
        {
            log_line("mirror mode: materializing files not yet on disk");
            let requests = self.remote_files_needing_download().await?;
            self.materialize_download_requests(requests).await?;
        }
        let materialized = if self.mode == SyncMode::Mirror {
            "1"
        } else {
            "0"
        };
        self.db.set_meta(META_MATERIALIZED_FOR_MODE, materialized)?;
        if self.mode == SyncMode::Mirror {
            self.index_local_inodes();
        }
        self.sidecar_down = false;
        self.sidecar_probe_at = None;
        Ok(root)
    }

    /// Starts the event stream at the persisted cursor, retrying with backoff.
    pub async fn start_event_stream_with_retry(&mut self, root: &Node) -> Result<(), LocalError> {
        let scope = root.tree_event_scope_id.clone();
        let cursor = self.db.event_cursor(&scope)?;
        let mut attempt = 0i64;
        loop {
            let api = self.api.clone();
            match self.call(api.events_start(&scope, cursor.as_deref())).await {
                Ok(()) => {
                    if attempt > 0 {
                        log_line("event stream started after retry");
                    }
                    return Ok(());
                }
                Err(error) => {
                    attempt += 1;
                    let backoff = crate::domain::retry::retry_backoff(self.retry_base, attempt);
                    log_line(&format!(
                        "drive.events.start failed (attempt {attempt}): {error}; retrying in {}ms",
                        backoff.as_millis()
                    ));
                    self.emit_activity(
                        ActivityKind::ConnectionError,
                        "",
                        format!(
                            "drive.events.start failed: {error}; retrying in {}ms",
                            backoff.as_millis()
                        ),
                    );
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }

    /// Crash recovery (M4): uploads return to Dirty, vanished uploads become
    /// pre-approved tombstones, stale temps are swept, interrupted downloads
    /// are retried.
    pub async fn recover_interrupted_transfers(&mut self) -> Result<RecoveryReport, LocalError> {
        let mut report = RecoveryReport::default();
        let mut recovery_approved: Vec<String> = Vec::new();
        let stuck = self.db.nodes_with_state(SyncState::Uploading)?;
        for row in stuck {
            let abs = self.content_path(&row.local_path);
            if probe_local_entry(&abs) == LocalProbe::Missing {
                log_line(&format!(
                    "recovering upload whose file vanished; queuing delete: {}",
                    row.local_path
                ));
                self.db.add_tombstone(&crate::state::db::Tombstone {
                    local_path: row.local_path.clone(),
                    node_uid: row.node_uid,
                    deleted_at: now_unix(),
                })?;
                self.db.remove_node(&row.local_path)?;
                recovery_approved.push(row.local_path);
                report.tombstoned += 1;
                continue;
            }
            // Only ENOENT proves a user deletion. EACCES/EIO/ENOTCONN, a
            // directory, a symlink, or another replacement leaves the remote
            // node alone and returns the interrupted upload to Dirty.
            log_line(&format!(
                "recovering upload interrupted by a previous run: {}",
                row.local_path
            ));
            self.db.set_sync_state(&row.local_path, SyncState::Dirty)?;
            report.reuploaded += 1;
        }
        // The guard is owned by the session workflow, loaded after startup.
        // Hand the crash-recovery approvals across so a restart with more than
        // 20 vanished uploads drains its own tombstones without tripping the
        // durable guard (Go keeps both in the same `Engine` value).
        super::trash::persist_recovery_approvals(&self.db, recovery_approved)?;

        let mut roots = vec![self.root.clone()];
        if self.content_root != self.root {
            roots.push(self.content_root.clone());
        }
        for root in roots {
            report.swept_temps += sweep_temps(&root);
        }

        let interrupted = self.db.nodes_with_state(SyncState::Downloading)?;
        for row in interrupted {
            log_line(&format!(
                "recovering download interrupted by a previous run: {}",
                row.local_path
            ));
            let request = DownloadRequest {
                rel: row.local_path.clone(),
                uid: row.node_uid.clone(),
                mtime: row.mtime,
                mode: row.mode,
            };
            match self
                .materializer
                .recover_download(&self.db, &self.content_root, &request)
                .await
            {
                Ok(()) => {
                    // Go's recovery calls `downloadFile`, which finalizes the
                    // row; leaving it `Downloading` would make the actor pump
                    // download it again (and the Status projection never reach
                    // `synced`).
                    self.db.set_sync_state(&row.local_path, SyncState::Synced)?;
                    self.db.clear_upload_failures(&row.local_path)?;
                    self.db.set_remote_conflicted(&row.local_path, false)?;
                    self.clear_retry(&row.local_path);
                    self.emit_activity(ActivityKind::Downloaded, &row.local_path, "");
                    report.retried_downloads += 1;
                }
                Err(error) => log_line(&format!(
                    "interrupted download recovery failed ({}): {error}; a later event will retry",
                    row.local_path
                )),
            }
        }
        Ok(report)
    }

    /// Builds a [`DownloadRequest`] from a row.
    pub fn download_request(row: &NodeRow) -> DownloadRequest {
        DownloadRequest {
            rel: row.local_path.clone(),
            uid: row.node_uid.clone(),
            mtime: row.mtime,
            mode: row.mode,
        }
    }

    /// Indexes every tracked on-disk directory/file identity for rename
    /// pairing. Reserved paths are never indexed.
    pub fn index_local_inodes(&mut self) {
        self.dir_ids.clear();
        self.file_ids.clear();
        let mut stack = vec![String::new()];
        while let Some(rel) = stack.pop() {
            let abs = if rel.is_empty() {
                self.root.clone()
            } else {
                to_abs(&self.root, &rel)
            };
            let Ok(entries) = std::fs::read_dir(&abs) else {
                continue;
            };
            for entry in entries.flatten() {
                let Some(child) = path::to_rel(&self.root, &entry.path()) else {
                    continue;
                };
                if is_internal_path(&child) {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if meta.is_dir() {
                    if let Some(id) = file_identity(&meta) {
                        self.dir_ids.insert(child.clone(), id);
                    }
                    stack.push(child);
                } else if meta.is_file()
                    && let Some(id) = file_identity(&meta)
                {
                    self.file_ids.insert(child, id);
                }
            }
        }
    }

    /// Remembered directory identities (rename pairing).
    pub fn dir_ids(&self) -> &HashMap<String, FileId> {
        &self.dir_ids
    }

    /// Remembered file identities (rename pairing).
    pub fn file_ids(&self) -> &HashMap<String, FileId> {
        &self.file_ids
    }

    /// Mutable directory identities (rename pairing).
    pub fn dir_ids_mut(&mut self) -> &mut HashMap<String, FileId> {
        &mut self.dir_ids
    }

    /// Mutable file identities (rename pairing).
    pub fn file_ids_mut(&mut self) -> &mut HashMap<String, FileId> {
        &mut self.file_ids
    }

    /// Records a directory's identity.
    pub fn remember_dir_inode(&mut self, rel: &str) {
        if let Ok(meta) = std::fs::metadata(to_abs(&self.root, rel))
            && meta.is_dir()
            && let Some(id) = file_identity(&meta)
        {
            self.dir_ids.insert(rel.to_owned(), id);
        }
    }

    /// Records a file's identity.
    pub fn remember_file_inode(&mut self, rel: &str) {
        if let Ok(meta) = std::fs::metadata(to_abs(&self.root, rel))
            && meta.is_file()
            && let Some(id) = file_identity(&meta)
        {
            self.file_ids.insert(rel.to_owned(), id);
        }
    }

    /// Indexes every ancestor directory of `rel` (a folder created together
    /// with its contents can miss its own watcher event).
    pub fn remember_ancestor_dir_inodes(&mut self, rel: &str) {
        let Some(i) = rel.rfind('/') else {
            return;
        };
        let parent = &rel[..i];
        let mut prefix = String::new();
        for part in parent.split('/') {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(part);
            if !self.dir_ids.contains_key(&prefix) {
                self.remember_dir_inode(&prefix);
            }
        }
    }

    /// Whether an upload is allowed to run now.
    pub fn can_upload(&self) -> bool {
        self.run_state == LocalRunState::Running
            && !self.buffering
            && !self.needs_sign_in
            && !self.sidecar_down
            && !self.shutting_down
    }

    /// Whether a sign-in is required before remote work can continue.
    pub fn needs_sign_in(&self) -> bool {
        self.needs_sign_in
    }

    /// Whether the sidecar is currently degraded.
    pub fn sidecar_down(&self) -> bool {
        self.sidecar_down
    }

    /// Marks a missing/expired session (F4).
    pub fn note_auth_required(&mut self, rel: &str, code: i64, message: &str) {
        if !rel.is_empty() {
            self.retry_at.insert(
                rel.to_owned(),
                Instant::now() + crate::domain::retry::RETRY_BACKOFF_MAX,
            );
        }
        if !self.needs_sign_in {
            log_line(&format!(
                "sidecar session expired (code {code}: {message}); parking sync until re-authentication"
            ));
            self.emit_activity(
                ActivityKind::SignInRequired,
                rel,
                format!("sign in again to resume syncing: {message}"),
            );
            self.needs_sign_in = true;
        }
    }

    /// Marks transport unavailability and schedules a probe.
    pub fn note_sidecar_failure(&mut self, message: &str) {
        if !self.sidecar_down {
            log_line(&format!(
                "sidecar unavailable: {message}; pausing sync until it answers again"
            ));
            self.emit_activity(ActivityKind::SidecarUnavailable, "", message);
        }
        self.sidecar_down = true;
        self.sidecar_probe_at = Some(Instant::now() + Duration::from_secs(1));
    }

    /// Leaves degraded mode after a successful call.
    pub fn note_sidecar_ok(&mut self) {
        self.sidecar_down = false;
        self.sidecar_probe_at = None;
    }

    /// Reports a non-UTF-8 filename once.
    pub fn report_non_utf8(&mut self, raw: &[u8]) {
        if !self.non_utf8_reported.insert(raw.to_vec()) {
            return;
        }
        let hex = raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let lossy = String::from_utf8_lossy(raw).into_owned();
        log_line(&format!("{lossy}: skipping non-UTF-8 filename (hex {hex})"));
        self.emit_activity(
            ActivityKind::Skipped,
            &lossy,
            format!("non-UTF-8 filename (hex {hex}); left untouched, not uploaded or deleted"),
        );
    }

    /// Reports a symlink/FIFO/socket/device once.
    pub fn report_special(&mut self, rel: &str, kind: &str) {
        if !self.special_reported.insert(rel.to_owned()) {
            return;
        }
        log_line(&format!("{rel}: skipping special file ({kind})"));
        self.emit_activity(
            ActivityKind::Skipped,
            rel,
            format!("{kind}; not followed, not uploaded or deleted"),
        );
    }

    /// Reports a reserved engine-internal top-level name once.
    pub fn report_reserved(&mut self, rel: &str) {
        let Some(reserved) = path::reserved_name(rel) else {
            return;
        };
        if !self.reserved_reported.insert(reserved.to_owned()) {
            return;
        }
        log_line(&format!(
            "{reserved}: skipping reserved engine-internal path"
        ));
        self.emit_activity(
            ActivityKind::Skipped,
            reserved,
            "reserved engine-internal name; left untouched, not uploaded or deleted",
        );
    }

    /// Reports a path that cannot be materialized under the root.
    pub fn unmaterializable_reason(&self, rel: &str) -> Option<String> {
        path_limit_reason(&self.root, rel)
    }

    /// Stops a permanent path rejection from becoming retry-pump work.
    ///
    /// A row this attempt left `Downloading` converges to `Synced` (the Go
    /// pre-transfer skip leaves the enumerated row alone); dirty local work is
    /// never clobbered.
    fn converge_unmaterializable(&mut self, rel: &str) -> Result<(), LocalError> {
        if self
            .db()
            .node_by_path(rel)?
            .is_some_and(|row| row.sync_state == SyncState::Downloading)
        {
            self.db().set_sync_state(rel, SyncState::Synced)?;
            self.db().clear_upload_failures(rel)?;
        }
        self.clear_retry(rel);
        Ok(())
    }

    /// Reports an unmaterializable remote path once.
    ///
    /// The path can be revisited by a later bootstrap attempt (for example
    /// after an unrelated transient failure); a permanent NAME_MAX/PATH_MAX
    /// rejection must not spam Activity or imply a retry loop.
    pub fn report_unmaterializable(&mut self, rel: &str, reason: &str) {
        if !self.unmaterializable_reported.insert(rel.to_owned()) {
            return;
        }
        log_line(&format!(
            "{rel}: remote path cannot be materialized; skipped: {reason}"
        ));
        self.emit_activity(ActivityKind::Skipped, rel, reason.to_owned());
    }

    /// Root UID persisted by bootstrap or an earlier run.
    pub fn root_uid(&self) -> Result<String, LocalError> {
        self.db
            .meta(META_ROOT_UID)?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| LocalError::other("root uid unknown before initial sync"))
    }

    /// Records an activity entry.
    pub fn emit_activity(&mut self, kind: ActivityKind, path: &str, detail: impl Into<String>) {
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
        if let Some(sink) = &self.activity_sink {
            sink.lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(record.clone());
        }
        if let Some(notify) = &self.activity_notify {
            notify.notify_one();
        }
        self.activity.push(record);
    }

    /// Mirrors every activity entry into a shared sink (the session projects
    /// it as legacy `Activity` updates).
    pub fn set_activity_sink(
        &mut self,
        sink: std::sync::Arc<std::sync::Mutex<Vec<ActivityRecord>>>,
    ) {
        if let Some(previous) = self.activity_sink.replace(sink.clone()) {
            let existing = previous
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            sink.lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .extend(existing);
        }
    }

    /// Wakes the session's activity projection when a new record is emitted.
    pub fn set_activity_notify(&mut self, notify: std::sync::Arc<tokio::sync::Notify>) {
        self.activity_notify = Some(notify);
    }

    /// Runs a sidecar call under the bootstrap deadline.
    pub async fn call<T>(
        &mut self,
        future: impl Future<Output = Result<T, SidecarError>>,
    ) -> Result<T, LocalError> {
        match tokio::time::timeout(CALL_TIMEOUT, future).await {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(LocalError::Sidecar(error)),
            Err(_) => Err(LocalError::other("sidecar call timed out")),
        }
    }

    /// Clones the sidecar client for a call whose future must not borrow the
    /// whole engine.
    pub fn api_clone(&self) -> SidecarClient {
        self.api.clone()
    }

    /// Delegates one materialization to the remote pipeline.
    pub async fn materialize(&mut self, request: &DownloadRequest) -> Result<(), LocalError> {
        self.materializer
            .materialize(&self.db, &self.content_root, request)
            .await
    }

    /// Materializes a bootstrap/download batch with the Go `downloadFile`
    /// policy: permanent path failures are reported once and skipped, while
    /// transient download failures are recorded for the actor retry pump.
    ///
    /// One failure never aborts bootstrap. Aborting here would re-enter
    /// `bootstrap_with_retry`, re-run `getRoot`/`listChildren`, and push
    /// `events.start`/`EngineStarted` behind an unbounded re-enumeration loop.
    pub async fn materialize_download_requests(
        &mut self,
        requests: Vec<DownloadRequest>,
    ) -> Result<(), LocalError> {
        for request in requests {
            if let Some(reason) = self.unmaterializable_reason(&request.rel) {
                self.converge_unmaterializable(&request.rel)?;
                self.report_unmaterializable(&request.rel, &reason);
                continue;
            }
            match self.materialize(&request).await {
                Ok(()) => {}
                Err(error) => {
                    if let Some(reason) = permanent_path_error(&error) {
                        // The OS rejected the name/path after the transfer;
                        // retrying can never succeed.
                        self.converge_unmaterializable(&request.rel)?;
                        self.report_unmaterializable(&request.rel, &reason);
                        continue;
                    }
                    let detail = error.to_string();
                    let retry = crate::engine::download::record_failure(
                        self.db(),
                        &request.rel,
                        &detail,
                        self.retry_base(),
                    )?;
                    self.schedule_retry(&request.rel, retry.backoff);
                    self.emit_activity(ActivityKind::DownloadErrored, &request.rel, detail);
                }
            }
        }
        Ok(())
    }

    /// Delegates one interrupted-download recovery to the remote pipeline.
    pub async fn recover_materialize(
        &mut self,
        request: &DownloadRequest,
    ) -> Result<(), LocalError> {
        self.materializer
            .recover_download(&self.db, &self.content_root, request)
            .await
    }

    /// Delegates a keep-both conflict rename to the remote pipeline.
    pub async fn rename_for_conflict(&mut self, rel: &str) -> Result<String, LocalError> {
        self.actions
            .rename_for_conflict(&self.db, &self.content_root, rel)
            .await
    }

    /// Delegates a changed-remote-head keep-both to the remote pipeline.
    pub async fn keep_remote_head_as_conflict(
        &mut self,
        rel: &str,
        remote: &Node,
    ) -> Result<(), LocalError> {
        self.actions
            .keep_remote_head_as_conflict(&self.db, &self.content_root, rel, remote)
            .await
    }

    /// Delegates a conservative local delete to the trash lane.
    pub async fn local_delete(&mut self, rel: &str) -> Result<(), LocalError> {
        self.actions
            .local_delete(&self.db, &self.content_root, rel)
            .await
    }

    /// Clears everything that parks a node's upload queue.
    pub fn clear_upload_blocks(&mut self, rel: &str) -> Result<(), LocalError> {
        self.db.clear_upload_failures(rel)?;
        self.db.set_remote_conflicted(rel, false)?;
        Ok(())
    }

    /// Runs one upload through the transfer-lane seam.
    pub async fn upload_transfer(
        &mut self,
        params: &UploadParams,
    ) -> Result<UploadOutcome, UploadFailure> {
        self.transport.upload(params).await
    }

    /// Pending upload backoff for `rel`, if any.
    pub fn retry_at(&self, rel: &str) -> Option<Instant> {
        self.retry_at.get(rel).copied()
    }

    /// Schedules an upload retry for `rel`.
    pub fn schedule_retry(&mut self, rel: &str, delay: Duration) {
        self.retry_at.insert(rel.to_owned(), Instant::now() + delay);
    }

    /// Clears an upload retry for `rel`.
    pub fn clear_retry(&mut self, rel: &str) {
        self.retry_at.remove(rel);
    }

    /// Earliest pending deadline (upload backoff or sidecar probe).
    pub fn next_retry_deadline(&self) -> Option<Instant> {
        let upload = self.retry_at.values().copied().min();
        match (upload, self.sidecar_probe_at) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (Some(value), None) | (None, Some(value)) => Some(value),
            (None, None) => None,
        }
    }

    /// Removes and returns every backoff that is due now. A due sidecar probe
    /// leaves degraded mode so the next call can discover recovery.
    pub fn take_due_retries(&mut self, now: Instant) -> Vec<String> {
        if let Some(probe) = self.sidecar_probe_at
            && probe <= now
        {
            self.sidecar_down = false;
            self.sidecar_probe_at = None;
        }
        let due: Vec<String> = self
            .retry_at
            .iter()
            .filter(|(_, deadline)| **deadline <= now)
            .map(|(rel, _)| rel.clone())
            .collect();
        for rel in &due {
            self.retry_at.remove(rel);
        }
        due
    }

    /// Whether the process is currently shutting down.
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down
    }

    /// Exponential-backoff base for startup and upload retries.
    pub fn retry_base(&self) -> Duration {
        self.retry_base
    }

    /// Overrides the retry backoff base (tests use a tiny value).
    pub fn set_retry_base(&mut self, base: Duration) {
        self.retry_base = base;
    }

    fn start_watcher(&mut self) -> Result<(), LocalError> {
        let Some(sender) = self.watcher_tx.take() else {
            return Ok(());
        };
        let watcher = super::watcher::start(
            &self.root,
            sender,
            self.watcher_gate.clone(),
            WATCH_DEBOUNCE,
        )?;
        self.watcher = Some(watcher);
        Ok(())
    }
}

/// A symlink-free probe of one path.
///
/// The delete/reconcile paths must distinguish a genuine `ENOENT` from every
/// other failure. `EACCES`, `EIO`, `ENOTCONN`, `ENOTDIR`, and transient network
/// or FUSE failures mean "the local state is unknown", never "the user deleted
/// this". Treating them as missing would tombstone healthy remote content
/// (F3 conservative deletes).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalProbe {
    /// A directory.
    Dir,
    /// A regular file.
    File,
    /// The path genuinely does not exist (`ENOENT`).
    Missing,
    /// A symlink, FIFO, socket, or device node.
    Special(&'static str),
    /// The probe failed for a reason other than `ENOENT`; state is unknown.
    Unknown,
}

/// Probes one path without following symlinks, preserving non-`ENOENT` errors.
pub fn probe_local_entry(path: &Path) -> LocalProbe {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return LocalProbe::Missing;
        }
        Err(_) => return LocalProbe::Unknown,
    };
    let file_type = meta.file_type();
    if file_type.is_symlink() {
        return LocalProbe::Special("symbolic link");
    }
    if file_type.is_dir() {
        return LocalProbe::Dir;
    }
    if file_type.is_file() {
        return LocalProbe::File;
    }
    if file_type.is_block_device() {
        return LocalProbe::Special("block device");
    }
    if file_type.is_char_device() {
        return LocalProbe::Special("character device");
    }
    if file_type.is_fifo() {
        return LocalProbe::Special("FIFO");
    }
    if file_type.is_socket() {
        return LocalProbe::Special("socket");
    }
    LocalProbe::Special("special file")
}

/// Runs one filesystem event classification (no symlink following).
///
/// Unknown probe failures are reported as [`LocalEntry::Missing`] for the
/// non-destructive scan callers; deletion paths must use
/// [`probe_local_entry`] so they can require a genuine `ENOENT`.
pub fn classify_local_entry(path: &Path) -> (LocalEntry, Option<&'static str>) {
    match probe_local_entry(path) {
        LocalProbe::Dir => (LocalEntry::Dir, None),
        LocalProbe::File => (LocalEntry::File, None),
        LocalProbe::Special(kind) => (LocalEntry::Missing, Some(kind)),
        LocalProbe::Missing | LocalProbe::Unknown => (LocalEntry::Missing, None),
    }
}

/// Classifies a local materialization failure that can never succeed.
///
/// Path limits are checked before the transfer, but the OS can still reject a
/// name (`ENAMETOOLONG`) during temp creation or the final rename. Those are
/// permanent: skip them once instead of parking the row in a retry loop.
fn permanent_path_error(error: &LocalError) -> Option<String> {
    let LocalError::Io(io) = error else {
        return None;
    };
    if io.raw_os_error() == Some(libc::ENAMETOOLONG) {
        return Some("path is too long (ENAMETOOLONG); skipped".to_owned());
    }
    None
}

/// Whether `path` is a regular file (follows symlinks, like the Go helper).
pub fn is_regular_file(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|meta| meta.is_file())
}

/// Streams a file and returns its lower-case hex SHA-1 and size.
pub fn sha1_file(path: &Path) -> std::io::Result<(String, u64)> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha1::new();
    let mut size = 0u64;
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
    Ok((hex_lower(&hasher.finalize()), size))
}

/// Whether on-disk content differs from the row's recorded hash.
pub fn local_content_diverged(row: &NodeRow, abs: &Path) -> bool {
    match sha1_file(abs) {
        Ok((sha, _)) => row.sha1.as_deref() != Some(sha.as_str()),
        Err(_) => false,
    }
}

/// Filesystem identity of a metadata value.
pub fn file_identity(meta: &std::fs::Metadata) -> Option<FileId> {
    use std::os::unix::fs::MetadataExt;
    Some(FileId {
        dev: meta.dev(),
        ino: meta.ino(),
    })
}

/// Classifies a path against the root, reporting non-UTF-8 values through the
/// caller.
pub fn classify_event_rel(root: &Path, path: &Path) -> Result<String, RelCheck> {
    match classify_rel(root, path) {
        RelCheck::Valid(rel) => Ok(rel),
        other => Err(other),
    }
}

/// Current Unix time in seconds.
pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_secs() as i64)
        .unwrap_or(0)
}

/// Removes stale engine transfer temps below `dir` (recursively).
///
/// Only the exact hashed sibling shape (`.pds-<40 lowercase hex>.pds-part`)
/// is removed. A user file that merely ends in `.pds-part` — or has a
/// similarly named but non-exact name — is never deleted.
fn sweep_temps(root: &Path) -> usize {
    let mut removed = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                stack.push(path);
                continue;
            }
            let name = entry.file_name();
            if is_engine_part_temp_name(&name.to_string_lossy())
                && std::fs::remove_file(&path).is_ok()
            {
                removed += 1;
            }
        }
    }
    removed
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

/// Plain stderr log line (stdout is protocol-only).
pub fn log_line(message: &str) {
    eprintln!("pds-engine: {message}");
}

/// Converts a sidecar node kind into the stored row kind.
pub fn stored_kind(kind: NodeKind) -> StoredKind {
    if kind == NodeKind::Folder {
        StoredKind::Folder
    } else {
        StoredKind::File
    }
}

/// Reports whether a sidecar error is a folder-name conflict (1005).
pub fn is_name_conflict(error: &SidecarError) -> bool {
    error.code() == Some(ERR_CODE_CONFLICT)
}

/// Whether a temp path should be ignored by the local pipeline.
#[allow(dead_code)]
pub fn is_local_temp(rel: &str) -> bool {
    is_temp_file(rel)
}

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::{
        engine::{
            Engine, EngineConfig, EngineContext, EngineError, Inbox, Inputs, RunState, Status,
            Workflows,
            watcher::{LocalBatch, LocalEvent},
        },
        sidecar::{
            Notification, NotificationStream, UploadParams,
            mock::{Mock, MockHandle},
        },
    };
    use std::sync::{Arc, Mutex};

    struct Host;

    impl Workflows for Host {
        type WatcherBatch = LocalBatch;

        async fn startup(&mut self) -> Result<(), EngineError> {
            Ok(())
        }

        async fn notification(&mut self, _notification: Notification) -> Result<(), EngineError> {
            Ok(())
        }

        async fn watcher_batch(&mut self, _batch: LocalBatch) -> Result<(), EngineError> {
            Ok(())
        }

        async fn status(&mut self, _context: EngineContext) -> Result<Status, EngineError> {
            Ok(Status::default())
        }

        async fn inbox(&mut self) -> Result<Inbox, EngineError> {
            Ok(Inbox::default())
        }

        async fn pin(&mut self, _rel: &str, _pinned: bool) -> Result<(), EngineError> {
            Ok(())
        }

        async fn set_cache_cap(&mut self, _cap: Option<u64>) -> Result<(), EngineError> {
            Ok(())
        }

        async fn pause(&mut self) -> Result<(), EngineError> {
            Ok(())
        }

        async fn resume(&mut self, _from: RunState) -> Result<(), EngineError> {
            Ok(())
        }

        async fn retry_upload(&mut self, _rel: &str) -> Result<(), EngineError> {
            Ok(())
        }

        async fn delete_local(&mut self, _rel: &str) -> Result<(), EngineError> {
            Ok(())
        }

        async fn shutdown(&mut self) -> Result<(), EngineError> {
            Ok(())
        }
    }

    /// Builds a real `WatcherGate` without running the actor.
    pub fn test_gate() -> WatcherGate {
        let (_engine, _handle, gate) = Engine::new(
            Host,
            Inputs::<LocalBatch>::silent(),
            EngineConfig::default(),
        );
        // `watch::Sender::send` is a no-op without receivers. Production keeps
        // the actor's receiver alive; tests leak the idle actor shell so the
        // readiness write is observable.
        std::mem::forget(_engine);
        std::mem::forget(_handle);
        gate
    }

    pub struct TestRig {
        pub _dir: tempfile::TempDir,
        pub root: PathBuf,
        pub db_path: PathBuf,
        pub client: SidecarClient,
        pub notifications: Option<NotificationStream>,
        pub mock: MockHandle,
    }

    impl TestRig {
        pub async fn new() -> Self {
            let base = std::env::var_os("PDS_TEST_TMP")
                .map(PathBuf::from)
                .filter(|path| path.is_dir())
                .unwrap_or_else(std::env::temp_dir);
            let dir = tempfile::Builder::new()
                .prefix("pds-w3-local-")
                .tempdir_in(base)
                .expect("temp dir");
            let root = dir.path().join("sync");
            std::fs::create_dir_all(&root).expect("sync root");
            let db_path = dir.path().join("state.db");
            let mock = Mock::new();
            let (client, notifications, handle) = mock.connect().await;
            Self {
                _dir: dir,
                root,
                db_path,
                client,
                notifications: Some(notifications),
                mock: handle,
            }
        }

        pub fn open_db(&self) -> StateDb {
            StateDb::open(&self.db_path).expect("open state db")
        }

        pub fn take_transport(&mut self) -> Box<dyn UploadTransport> {
            match self.notifications.take() {
                Some(notifications) => Box::new(MockUploader {
                    client: self.client.clone(),
                    notifications,
                }),
                None => Box::new(FailingTransport),
            }
        }

        pub fn engine(&mut self) -> LocalEngine {
            let transport = self.take_transport();
            self.engine_with(
                transport,
                Box::new(NoopMaterializer),
                Box::new(RecordingActions::default()),
            )
        }

        pub fn engine_with(
            &mut self,
            transport: Box<dyn UploadTransport>,
            materializer: Box<dyn Materializer>,
            actions: Box<dyn LocalActions>,
        ) -> LocalEngine {
            self.build(transport, materializer, actions, false, None)
        }

        pub fn engine_with_gate(&mut self, gate: WatcherGate) -> LocalEngine {
            let transport = self.take_transport();
            self.build(
                transport,
                Box::new(NoopMaterializer),
                Box::new(RecordingActions::default()),
                true,
                Some(gate),
            )
        }

        fn build(
            &mut self,
            transport: Box<dyn UploadTransport>,
            materializer: Box<dyn Materializer>,
            actions: Box<dyn LocalActions>,
            watch_local: bool,
            watcher_gate: Option<WatcherGate>,
        ) -> LocalEngine {
            let db = self.open_db();
            LocalEngine::new(
                self.client.clone(),
                db,
                LocalEngineConfig {
                    root: self.root.clone(),
                    backing_dir: None,
                    mode: SyncMode::Mirror,
                    watch_local,
                    retry_base: Duration::from_millis(1),
                    watcher_gate,
                },
                materializer,
                transport,
                actions,
            )
        }

        pub fn write(&self, rel: &str, content: &[u8]) {
            write_file(&self.root, rel, content);
        }
    }

    pub fn write_file(root: &Path, rel: &str, content: &[u8]) {
        let abs = to_abs(root, rel);
        if let Some(parent) = abs.parent() {
            std::fs::create_dir_all(parent).expect("parent dirs");
        }
        std::fs::write(abs, content).expect("write file");
    }

    pub struct MockUploader {
        client: SidecarClient,
        notifications: NotificationStream,
    }

    impl UploadTransport for MockUploader {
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
                        self.notifications.recv(),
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

    pub struct FailingTransport;

    impl UploadTransport for FailingTransport {
        fn upload<'a>(
            &'a mut self,
            _params: &'a UploadParams,
        ) -> LocalFuture<'a, Result<UploadOutcome, UploadFailure>> {
            Box::pin(async { Err(UploadFailure::aborted("no transport configured")) })
        }
    }

    #[derive(Default)]
    pub struct NoopMaterializer;

    impl Materializer for NoopMaterializer {
        fn materialize<'a>(
            &'a mut self,
            _db: &'a StateDb,
            _content_root: &'a Path,
            _request: &'a DownloadRequest,
        ) -> LocalFuture<'a, Result<(), LocalError>> {
            Box::pin(async { Ok(()) })
        }
    }

    #[derive(Default)]
    pub struct RecordingMaterializer {
        pub requests: Arc<Mutex<Vec<DownloadRequest>>>,
        pub write_content: bool,
        pub fail_next: usize,
    }

    impl RecordingMaterializer {
        pub fn shared(&self) -> Arc<Mutex<Vec<DownloadRequest>>> {
            Arc::clone(&self.requests)
        }
    }

    impl Materializer for RecordingMaterializer {
        fn materialize<'a>(
            &'a mut self,
            _db: &'a StateDb,
            content_root: &'a Path,
            request: &'a DownloadRequest,
        ) -> LocalFuture<'a, Result<(), LocalError>> {
            self.requests.lock().unwrap().push(request.clone());
            let fail = self.fail_next > 0;
            if fail {
                self.fail_next -= 1;
            }
            let write = self.write_content;
            let request = request.clone();
            let content_root = content_root.to_path_buf();
            Box::pin(async move {
                if fail {
                    return Err(LocalError::other("scripted materialize failure"));
                }
                if write {
                    write_file(&content_root, &request.rel, b"remote content");
                }
                Ok(())
            })
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum ActionCall {
        Rename(String),
        RemoteHead(String),
        Delete(String),
    }

    #[derive(Default)]
    pub struct RecordingActions {
        pub calls: Arc<Mutex<Vec<ActionCall>>>,
        pub conflict_name: Option<String>,
    }

    impl RecordingActions {
        pub fn shared(&self) -> Arc<Mutex<Vec<ActionCall>>> {
            Arc::clone(&self.calls)
        }
    }

    impl LocalActions for RecordingActions {
        fn rename_for_conflict<'a>(
            &'a mut self,
            _db: &'a StateDb,
            _content_root: &'a Path,
            rel: &'a str,
        ) -> LocalFuture<'a, Result<String, LocalError>> {
            self.calls
                .lock()
                .unwrap()
                .push(ActionCall::Rename(rel.to_owned()));
            let name = self
                .conflict_name
                .clone()
                .unwrap_or_else(|| format!("{rel} (conflict)"));
            Box::pin(async move { Ok(name) })
        }

        fn keep_remote_head_as_conflict<'a>(
            &'a mut self,
            _db: &'a StateDb,
            _content_root: &'a Path,
            rel: &'a str,
            _remote: &'a Node,
        ) -> LocalFuture<'a, Result<(), LocalError>> {
            self.calls
                .lock()
                .unwrap()
                .push(ActionCall::RemoteHead(rel.to_owned()));
            Box::pin(async { Ok(()) })
        }

        fn local_delete<'a>(
            &'a mut self,
            _db: &'a StateDb,
            _content_root: &'a Path,
            rel: &'a str,
        ) -> LocalFuture<'a, Result<(), LocalError>> {
            self.calls
                .lock()
                .unwrap()
                .push(ActionCall::Delete(rel.to_owned()));
            Box::pin(async { Ok(()) })
        }
    }

    pub fn batch(paths: &[(&Path, super::super::watcher::EventOp)]) -> LocalBatch {
        LocalBatch(
            paths
                .iter()
                .map(|(path, op)| LocalEvent {
                    path: (*path).to_path_buf(),
                    op: *op,
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::{
            bootstrap::test_support::{RecordingMaterializer, TestRig, test_gate},
            trash::{DrainStep, GuardState, META_RECOVERY_APPROVED},
        },
        sidecar::TrashResult,
        state::NodeKind as StoredNodeKind,
    };
    use chrono::{TimeZone, Utc};

    fn row(rel: &str, uid: &str, state: SyncState) -> NodeRow {
        NodeRow {
            local_path: rel.to_owned(),
            node_uid: uid.to_owned(),
            parent_uid: Some("root".to_owned()),
            name: rel.rsplit('/').next().unwrap_or(rel).to_owned(),
            kind: StoredNodeKind::File,
            size: Some(1),
            sha1: Some("abc".to_owned()),
            mtime: Some(1_700_000_000),
            mode: Some(0o644),
            sync_state: state,
            pinned: false,
            synced_sha1: Some("abc".to_owned()),
        }
    }

    #[test]
    fn activity_wire_vocabulary_matches_go_shell_projection() {
        // Go keeps the kebab-case ActivityKind internally and maps it onto the
        // shell vocabulary in backend.shellActivityKind; a mismatch is wire
        // protocol drift that the shell filters cannot interpret.
        let cases = [
            (ActivityKind::Uploaded, "uploaded", "Uploaded"),
            (ActivityKind::Downloaded, "downloaded", "Downloaded"),
            (ActivityKind::Trashed, "trashed", "Trashed"),
            (ActivityKind::GuardPaused, "guard-paused", "GuardPaused"),
            (ActivityKind::Conflict, "conflict", "Conflict"),
            (
                ActivityKind::UploadErrored,
                "upload-errored",
                "UploadErrored",
            ),
            (
                ActivityKind::DownloadErrored,
                "download-errored",
                "DownloadErrored",
            ),
            (
                ActivityKind::ConnectionError,
                "connection-error",
                "ConnectionError",
            ),
            (
                ActivityKind::SignInRequired,
                "sign-in-required",
                "SignInRequired",
            ),
            (
                ActivityKind::SidecarUnavailable,
                "sidecar-unavailable",
                "SidecarUnavailable",
            ),
            (ActivityKind::Skipped, "skipped", "Skipped"),
        ];
        for (kind, internal, wire) in cases {
            assert_eq!(kind.as_str(), internal);
            assert_eq!(kind.wire_str(), wire);
        }
    }

    #[tokio::test]
    async fn startup_sets_root_uid_first_run_metadata_and_scope() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();

        let report = engine.startup().await.expect("startup");

        assert_eq!(report.root.uid, "root");
        assert!(!report.guard_paused);
        assert_eq!(report.event_cursor, None);
        assert_eq!(engine.scope_id(), Some("scope-1"));
        assert_eq!(
            engine.db().meta(META_ROOT_UID).unwrap().as_deref(),
            Some("root")
        );
        assert_eq!(
            engine.db().meta(META_INITIAL_SYNC_DONE).unwrap().as_deref(),
            Some("1")
        );
        assert_eq!(
            engine
                .db()
                .meta(META_MATERIALIZED_FOR_MODE)
                .unwrap()
                .as_deref(),
            Some("1")
        );
        assert_eq!(rig.mock.events_start_calls(), 1);
        assert!(engine.db().node_by_path("hello.txt").unwrap().is_some());
        assert!(engine.db().node_by_path("Documents").unwrap().is_some());
        engine.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn startup_restores_guard_pause_and_resumes_from_persisted_cursor() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();
        engine.db().set_meta(META_GUARD_PAUSED, "1").unwrap();
        engine.db().set_event_cursor("scope-1", "evt-7").unwrap();

        let report = engine.startup().await.expect("startup");

        assert!(report.guard_paused);
        assert!(engine.guard_paused());
        assert_eq!(report.event_cursor.as_deref(), Some("evt-7"));
        assert_eq!(rig.mock.events_start_calls(), 1);
        engine.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn bootstrap_retries_transient_root_and_listing_failures() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();
        rig.mock.fail_get_root(1);
        rig.mock.fail_list_children(1);

        let root = engine
            .bootstrap_with_retry()
            .await
            .expect("bootstrap retries");
        assert_eq!(root.uid, "root");
        assert!(engine.db().node_by_path("hello.txt").unwrap().is_some());
        assert!(
            engine
                .activity()
                .iter()
                .any(|entry| entry.kind == ActivityKind::ConnectionError)
        );
    }

    #[tokio::test]
    async fn recovery_resets_uploads_tombstones_vanished_and_sweeps_temps() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();
        engine
            .db()
            .upsert_node(&row("hello.txt", "node-hello", SyncState::Uploading))
            .unwrap();
        engine
            .db()
            .upsert_node(&row("ghost.txt", "node-ghost", SyncState::Uploading))
            .unwrap();
        rig.write("hello.txt", b"hello drive");
        let temp_root = crate::domain::path::transfer_temp_rel("hello.txt");
        let temp_nested = crate::domain::path::transfer_temp_rel("nested/ghost.txt");
        rig.write(&temp_root, b"stale");
        rig.write(&temp_nested, b"stale");
        // User files that merely end in (or contain) `.pds-part` must survive.
        rig.write("user.pds-part", b"keep");
        rig.write("nested/.pds-notes.pds-part", b"keep");
        rig.write("nested/.pds-abc123.pds-part", b"keep");

        let report = engine
            .recover_interrupted_transfers()
            .await
            .expect("recover");

        assert_eq!(report.reuploaded, 1);
        assert_eq!(report.tombstoned, 1);
        assert_eq!(report.swept_temps, 2);
        let hello = engine.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(hello.sync_state, SyncState::Dirty);
        assert!(engine.db().node_by_path("ghost.txt").unwrap().is_none());
        let tombstones = engine.db().tombstones().unwrap();
        assert_eq!(tombstones.len(), 1);
        assert_eq!(tombstones[0].local_path, "ghost.txt");
        assert_eq!(tombstones[0].node_uid, "node-ghost");
        assert!(!rig.root.join(&temp_root).exists());
        assert!(!rig.root.join(&temp_nested).exists());
        assert!(rig.root.join("user.pds-part").exists());
        assert!(rig.root.join("nested/.pds-notes.pds-part").exists());
        assert!(rig.root.join("nested/.pds-abc123.pds-part").exists());
    }

    #[tokio::test]
    async fn recovery_tombstones_only_genuine_enoent() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();
        for rel in ["ghost.txt", "opaque/child.txt", "directory.txt", "link.txt"] {
            engine
                .db()
                .upsert_node(&row(rel, &format!("node-{rel}"), SyncState::Uploading))
                .unwrap();
        }
        // A regular file where a parent directory should be makes the child's
        // lstat fail with ENOTDIR, deterministically exercising Unknown even
        // when tests run as root.
        rig.write("opaque", b"not a directory");
        std::fs::create_dir(rig.root.join("directory.txt")).unwrap();
        std::os::unix::fs::symlink("missing-target", rig.root.join("link.txt")).unwrap();

        let report = engine
            .recover_interrupted_transfers()
            .await
            .expect("recover");

        assert_eq!(report.tombstoned, 1);
        assert_eq!(report.reuploaded, 3);
        let tombstones = engine.db().tombstones().unwrap();
        assert_eq!(tombstones.len(), 1);
        assert_eq!(tombstones[0].local_path, "ghost.txt");
        for rel in ["opaque/child.txt", "directory.txt", "link.txt"] {
            let row = engine.db().node_by_path(rel).unwrap().unwrap();
            assert_eq!(row.sync_state, SyncState::Dirty, "{rel} must be retried");
        }
    }

    fn trash_ok(uid: &str) -> Vec<TrashResult> {
        vec![TrashResult {
            uid: uid.to_owned(),
            ok: true,
            error: None,
        }]
    }

    #[tokio::test]
    async fn restart_with_21_vanished_uploads_drains_without_tripping_the_guard() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();
        // A previous process crashed mid-upload; every local file is gone, so
        // startup crash recovery tombstones all 21. This must behave like the
        // Go engine, where recovery approvals and the guard share an owner.
        for index in 0..21 {
            engine
                .db()
                .upsert_node(&row(
                    &format!("vanished/{index:02}.txt"),
                    &format!("node-vanished-{index:02}"),
                    SyncState::Uploading,
                ))
                .unwrap();
        }

        let report = engine.startup().await.expect("restart startup");

        assert_eq!(report.recovery.tombstoned, 21);
        assert!(!report.guard_paused);
        assert_eq!(engine.db().tombstones().unwrap().len(), 21);
        assert!(
            engine.db().meta(META_RECOVERY_APPROVED).unwrap().is_some(),
            "recovery approval handoff must survive until the guard loads"
        );

        let mut guard = GuardState::load(engine.db()).expect("guard load");
        assert_eq!(guard.approved_len(), 21);
        assert!(!guard.is_paused());
        assert_eq!(
            engine.db().meta(META_RECOVERY_APPROVED).unwrap(),
            None,
            "the handoff marker is consumed once"
        );

        let mut trashed = 0;
        let now = Utc.with_ymd_and_hms(2026, 12, 5, 12, 0, 0).unwrap();
        loop {
            match guard.next_drain(engine.db(), now).unwrap() {
                DrainStep::Drain {
                    tombstone,
                    approved,
                } => {
                    assert!(approved, "recovery tombstones are pre-approved");
                    guard
                        .finish_trash(engine.db(), &tombstone, &trash_ok(&tombstone.node_uid))
                        .unwrap();
                    trashed += 1;
                }
                DrainStep::Empty => break,
                other => panic!("guard must not trip on recovery tombstones: {other:?}"),
            }
        }

        assert_eq!(trashed, 21, "every vanished upload is trashed");
        assert!(engine.db().tombstones().unwrap().is_empty());
        assert!(!guard.is_paused());
        assert_eq!(guard.approved_len(), 0);
        assert!(
            engine
                .db()
                .meta(crate::engine::trash::META_GUARD_PAUSED)
                .unwrap()
                .is_none(),
            "recovery must never persist a guard pause"
        );
        engine.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn recovery_retries_interrupted_downloads_through_the_materializer() {
        let mut rig = TestRig::new().await;
        let materializer = RecordingMaterializer::default();
        let requests = materializer.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(
            transport,
            Box::new(materializer),
            Box::new(super::test_support::RecordingActions::default()),
        );
        engine
            .db()
            .upsert_node(&row("remote.txt", "node-remote", SyncState::Downloading))
            .unwrap();

        let report = engine
            .recover_interrupted_transfers()
            .await
            .expect("recover");

        assert_eq!(report.retried_downloads, 1);
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].rel, "remote.txt");
        assert_eq!(requests[0].uid, "node-remote");
    }

    #[tokio::test]
    async fn initial_sync_records_a_failed_materialization_for_retry() {
        let mut rig = TestRig::new().await;
        let uid = rig
            .mock
            .remote_create_file("root", "flaky.txt", b"eventual");
        let materializer = RecordingMaterializer {
            fail_next: 1,
            ..RecordingMaterializer::default()
        };
        let requests = materializer.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(
            transport,
            Box::new(materializer),
            Box::new(super::test_support::RecordingActions::default()),
        );
        let root = engine
            .api_clone()
            .get_root()
            .await
            .expect("remote root fixture");

        // Go records the failure and continues bootstrap; it does not abort
        // and re-run getRoot/listChildren before events.start.
        engine
            .initial_sync(&root)
            .await
            .expect("initial sync keeps going after one download failure");

        assert_eq!(
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.rel == "flaky.txt")
                .count(),
            1
        );
        let row = engine
            .db()
            .node_by_path("flaky.txt")
            .unwrap()
            .expect("row stays visible");
        assert_eq!(row.node_uid, uid);
        assert_eq!(row.sync_state, SyncState::Downloading);
        assert!(
            engine.retry_at("flaky.txt").is_some(),
            "the retry must be scheduled for the actor pump"
        );
        assert!(engine.activity().iter().any(|entry| {
            entry.kind == ActivityKind::DownloadErrored && entry.path == "flaky.txt"
        }));
    }

    #[tokio::test]
    async fn post_initial_mirror_materialization_records_failure_and_continues() {
        let mut rig = TestRig::new().await;
        let materializer = RecordingMaterializer {
            fail_next: 1,
            ..RecordingMaterializer::default()
        };
        let requests = materializer.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(
            transport,
            Box::new(materializer),
            Box::new(super::test_support::RecordingActions::default()),
        );
        // A later session (mode switch or restart) with a materialized-for-
        // mirror marker that was never completed.
        engine.db().set_meta(META_INITIAL_SYNC_DONE, "1").unwrap();
        engine
            .db()
            .set_meta(META_MATERIALIZED_FOR_MODE, "0")
            .unwrap();
        engine
            .db()
            .upsert_node(&row("flaky.txt", "node-flaky", SyncState::Synced))
            .unwrap();

        // Go's downloadFile records the failure and returns nil, so bootstrap
        // must finish instead of re-entering getRoot/listChildren and leaving
        // events.start/EngineStarted blocked behind a retry loop.
        let root = engine
            .bootstrap_once()
            .await
            .expect("bootstrap continues after a failed materialization");
        assert_eq!(root.uid, "root");
        assert_eq!(
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.rel == "flaky.txt")
                .count(),
            1
        );
        let failed = engine.db().node_by_path("flaky.txt").unwrap().unwrap();
        assert_eq!(failed.sync_state, SyncState::Downloading);
        assert!(
            engine.retry_at("flaky.txt").is_some(),
            "the actor retry pump must own the backoff"
        );
        assert!(engine.activity().iter().any(|entry| {
            entry.kind == ActivityKind::DownloadErrored && entry.path == "flaky.txt"
        }));
        assert_eq!(
            engine
                .db()
                .meta(META_MATERIALIZED_FOR_MODE)
                .unwrap()
                .as_deref(),
            Some("1"),
            "the pass must complete so a later startup does not latch"
        );
        assert_eq!(
            rig.mock.events_start_calls(),
            0,
            "a failed materialization must not drive a startup retry loop"
        );
    }

    #[tokio::test]
    async fn post_initial_mirror_skips_overlong_paths_once_without_a_transfer() {
        let mut rig = TestRig::new().await;
        let long = "x".repeat(crate::domain::path::NAME_MAX_BYTES + 1);
        let materializer = RecordingMaterializer {
            write_content: true,
            ..RecordingMaterializer::default()
        };
        let requests = materializer.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(
            transport,
            Box::new(materializer),
            Box::new(super::test_support::RecordingActions::default()),
        );
        engine.db().set_meta(META_INITIAL_SYNC_DONE, "1").unwrap();
        engine
            .db()
            .upsert_node(&row(&long, "node-long", SyncState::Synced))
            .unwrap();
        engine
            .db()
            .set_meta(META_MATERIALIZED_FOR_MODE, "0")
            .unwrap();

        engine.bootstrap_once().await.expect("post-initial pass");
        // Re-running the pass must not repeat the permanent skip in Activity.
        engine
            .db()
            .set_meta(META_MATERIALIZED_FOR_MODE, "0")
            .unwrap();
        engine
            .bootstrap_once()
            .await
            .expect("repeat post-initial pass");

        assert!(
            requests.lock().unwrap().is_empty(),
            "an overlong remote path must never start a transfer"
        );
        let row = engine.db().node_by_path(&long).unwrap().unwrap();
        assert_eq!(
            row.sync_state,
            SyncState::Synced,
            "a permanent path rejection is not a retryable download"
        );
        assert!(
            engine.retry_at(&long).is_none(),
            "no retry pump work for a permanent path failure"
        );
        assert_eq!(
            engine
                .activity()
                .iter()
                .filter(|entry| entry.kind == ActivityKind::Skipped && entry.path == long)
                .count(),
            1,
            "Skipped is emitted exactly once per path"
        );
    }

    #[tokio::test]
    async fn first_run_mirror_skips_overlong_paths_once_without_a_transfer() {
        let mut rig = TestRig::new().await;
        let long = "y".repeat(crate::domain::path::NAME_MAX_BYTES + 1);
        rig.mock.remote_create_file("root", &long, b"unreachable");
        let materializer = RecordingMaterializer {
            write_content: true,
            ..RecordingMaterializer::default()
        };
        let requests = materializer.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(
            transport,
            Box::new(materializer),
            Box::new(super::test_support::RecordingActions::default()),
        );
        let root = engine
            .api_clone()
            .get_root()
            .await
            .expect("remote root fixture");

        engine.initial_sync(&root).await.expect("initial sync");

        assert!(
            !requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request.rel == long),
            "the overlong first-run path must not start a transfer"
        );
        assert_eq!(
            engine
                .db()
                .node_by_path(&long)
                .unwrap()
                .expect("row stays visible")
                .sync_state,
            SyncState::Synced
        );
        assert!(
            engine.retry_at(&long).is_none(),
            "the first-run pass must not schedule a permanent path for retry"
        );
        assert_eq!(
            engine
                .activity()
                .iter()
                .filter(|entry| entry.kind == ActivityKind::Skipped && entry.path == long)
                .count(),
            1
        );
    }

    #[test]
    fn only_enametoolong_is_a_permanent_path_error() {
        let too_long = LocalError::Io(std::io::Error::from_raw_os_error(libc::ENAMETOOLONG));
        assert!(permanent_path_error(&too_long).is_some());
        let denied = LocalError::Io(std::io::Error::from_raw_os_error(libc::EACCES));
        assert!(
            permanent_path_error(&denied).is_none(),
            "permission failures are transient/unknown, not permanent path limits"
        );
        assert!(permanent_path_error(&LocalError::other("boom")).is_none());
    }

    #[tokio::test]
    async fn watcher_readiness_is_the_mount_gate_after_startup() {
        let mut rig = TestRig::new().await;
        let gate = test_gate();
        let mut engine = rig.engine_with_gate(gate.clone());
        assert!(!gate.is_ready());

        engine.startup().await.expect("startup");
        assert!(
            gate.is_ready(),
            "mount gate opens only after startup + watcher"
        );
        engine.shutdown().await.expect("shutdown");
    }

    #[tokio::test]
    async fn classify_local_entry_never_follows_symlinks() {
        let rig = TestRig::new().await;
        let target = rig.root.join("target.txt");
        std::fs::write(&target, b"payload").unwrap();
        let link = rig.root.join("link.txt");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let (kind, special) = classify_local_entry(&link);
        assert_eq!(kind, LocalEntry::Missing);
        assert_eq!(special, Some("symbolic link"));
        assert!(is_regular_file(&target));
    }

    #[tokio::test]
    async fn local_only_scan_is_recursive_and_filters_reserved_paths() {
        let mut rig = TestRig::new().await;
        let mut engine = rig.engine();
        engine.bootstrap_once().await.expect("bootstrap");
        rig.write("mine.txt", b"local");
        rig.write("docs/readme.md", b"nested");
        rig.write(".pds/ignored.txt", b"reserved");
        rig.write(".pds-vfs-backing/ignored.txt", b"reserved");

        let rels = engine.scan_local_only().await.expect("scan");

        assert_eq!(
            rels,
            vec!["mine.txt".to_owned(), "docs/readme.md".to_owned()]
        );
        assert!(
            engine
                .activity()
                .iter()
                .any(|entry| entry.path == ".pds" && entry.kind == ActivityKind::Skipped)
        );
        // The scan never deletes and never trashes remote content.
        assert!(engine.db().tombstones().unwrap().is_empty());
        assert!(rig.mock.trashed_uids().is_empty());
    }
}
