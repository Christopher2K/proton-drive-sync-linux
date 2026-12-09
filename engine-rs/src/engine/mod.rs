//! Engine actor: the single owner of synchronization state.
//!
//! The engine is a single task that multiplexes bounded control commands,
//! sidecar notifications, debounced watcher batches, Store wake-ups, retry
//! deadlines, cancellation, and watcher readiness. Everything that mutates
//! sync state or writes to the state DB runs on this task, in order. Handles
//! communicate through the bounded [`Command`] channel and receive results
//! over `oneshot` replies.
//!
//! # Ownership
//!
//! [`Engine`] owns [`ActorState`] outright; there is no shared mutable state
//! and no mutex on the actor task, so no lock can cross an `.await`. The
//! [`Workflows`] value owns the state DB and the workflow modules. Blocking
//! SQLite calls must be offloaded by that implementation (dedicated blocking
//! thread or bounded blocking task); the actor only awaits the result.
//!
//! [`Handle`] is cloneable and contains no sync state: it can enqueue
//! commands, request cancellation, and wait for watcher readiness. The
//! [`WatcherGate`] is the narrow seam the watcher module uses to announce
//! attachment without being able to mutate engine state.
//!
//! # Shutdown
//!
//! Two inputs converge on the same deterministic path: [`Handle::shutdown`]
//! (the control `Shutdown` command) and [`Handle::cancel`] (SIGINT/SIGTERM or
//! a supervisor stop). The loop stops accepting inputs, fails queued command
//! replies with [`EngineError::Shutdown`], runs the workflow shutdown hook
//! once, and returns an [`Exit`]. The runtime broadcasts `Exited` and shuts
//! down the control socket after the actor task finishes.
//!
//! # Workflow seam
//!
//! Later workflow modules implement [`Workflows`]. The actor deliberately
//! knows nothing about bootstrap, initial sync, uploads, downloads, events,
//! trash, placeholders, or FUSE; those modules own their own internals and
//! receive inputs through this trait. The Store is reached only through the
//! [`StoreWake`] notification, never through a Store type.

pub mod bootstrap;
pub mod conflicts;
pub mod download;
pub mod initial_sync;
pub mod integration;
pub mod local_upload;
pub mod placeholder;
pub mod remote_events;
pub mod store_drain;
pub mod transfer;
pub mod trash;
pub mod watcher;
pub mod write_through;

use std::{
    future::Future,
    time::{Duration, Instant},
};

use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::{sidecar::Notification, wire::SyncMode};

/// Default bound for the control-command queue (matches the Go engine).
pub const DEFAULT_COMMAND_CAPACITY: usize = 64;

/// Default time a handle waits for an actor reply.
pub const DEFAULT_REPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// Default reply deadline for pin/unpin, which may hydrate a large subtree
/// (matches the Go engine's 30-second pin timeout).
#[allow(dead_code)]
pub const DEFAULT_PIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Engine run state (F4).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum RunState {
    /// Queues drain and events apply.
    #[default]
    Running,
    /// Uploads, downloads, and event application are frozen.
    Paused,
    /// The durable mass-deletion guard paused the engine; only an explicit
    /// resume drains the pending tombstones.
    GuardPaused,
}

impl RunState {
    /// The machine spelling used by the legacy Status projection.
    #[allow(dead_code)]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
            Self::GuardPaused => "guard-paused",
        }
    }
}

/// A point-in-time engine status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// Run state.
    pub state: RunState,
    /// Effective sync mode.
    pub mode: SyncMode,
    /// Count of synced nodes.
    pub synced_nodes: i64,
    /// Count of dirty nodes.
    pub dirty_nodes: i64,
    /// Count of queued tombstones.
    pub queued_tombstones: i64,
    /// Count of terminally errored nodes.
    pub errored_nodes: i64,
    /// Count of parked remote conflicts.
    pub conflicted_nodes: i64,
    /// Backing-cache cap in bytes; `None` means unlimited.
    pub cache_cap: Option<u64>,
    /// Backing-cache usage in bytes (zero in mirror mode).
    pub cache_used: u64,
    /// Whether a sign-in is required before sync can continue.
    pub needs_sign_in: bool,
    /// Whether the Node sidecar is unavailable.
    pub sidecar_unavailable: bool,
}

impl Default for Status {
    fn default() -> Self {
        Self {
            state: RunState::Running,
            mode: SyncMode::Mirror,
            synced_nodes: 0,
            dirty_nodes: 0,
            queued_tombstones: 0,
            errored_nodes: 0,
            conflicted_nodes: 0,
            cache_cap: None,
            cache_used: 0,
            needs_sign_in: false,
            sidecar_unavailable: false,
        }
    }
}

/// One terminally errored upload shown in the Inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErroredUpload {
    /// Root-relative path.
    pub path: String,
    /// Recorded error text.
    pub error: String,
}

/// The DB-backed conflicts/errored-upload surface.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Inbox {
    /// Parked remote-conflict paths.
    pub conflicts: Vec<String>,
    /// Terminally errored uploads.
    pub errored: Vec<ErroredUpload>,
}

/// Engine boundary errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EngineError {
    /// The bounded command queue is full; the caller should retry.
    #[allow(dead_code)]
    #[error("engine command queue is full")]
    Busy,
    /// The actor is no longer running or the command channel closed.
    #[error("engine is not running")]
    Unavailable,
    /// The actor did not answer before the caller's deadline.
    #[error("engine reply timed out")]
    Timeout,
    /// The engine stopped before the command could be applied.
    #[error("engine is shut down")]
    Shutdown,
    /// The sidecar notification stream ended; the process must be restarted.
    #[error("sidecar notification stream closed")]
    SidecarClosed,
    /// A workflow module failed fatally.
    #[error("workflow failed: {0}")]
    #[allow(dead_code)]
    Workflow(String),
}

/// Why the actor stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShutdownReason {
    /// A control `Shutdown` command arrived.
    ShutdownCommand,
    /// The cancellation handle fired (signal or supervisor stop).
    Cancelled,
    /// Every command handle was dropped.
    HandlesDropped,
    /// The sidecar notification stream closed.
    SidecarClosed,
    /// A workflow module returned a fatal error.
    Fatal,
}

/// The actor's final report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exit {
    /// Why the loop stopped.
    pub reason: ShutdownReason,
    /// The fatal error, when one stopped the engine.
    pub error: Option<EngineError>,
}

/// Actor-owned state passed to query workflows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineContext {
    /// Current run state.
    pub run_state: RunState,
    /// Current backing-cache cap; `None` means unlimited.
    pub cache_cap: Option<u64>,
    /// Whether the filesystem watcher has attached.
    pub watcher_ready: bool,
}

/// Bounded control commands.
///
/// Every query carries a `oneshot` reply. A caller that times out or drops the
/// receiver leaves a stale reply behind; the actor ignores the send failure
/// and continues serving the queue.
pub enum Command {
    /// Reads a status snapshot.
    #[allow(dead_code)]
    Status {
        /// Reply channel.
        reply: oneshot::Sender<Result<Status, EngineError>>,
    },
    /// Reads the conflicts/errored-upload Inbox.
    #[allow(dead_code)]
    Inbox {
        /// Reply channel.
        reply: oneshot::Sender<Result<Inbox, EngineError>>,
    },
    /// Pins a file or a folder subtree and hydrates it.
    Pin {
        /// Root-relative path.
        rel: String,
        /// Reply channel.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Unpins a file or a folder subtree.
    Unpin {
        /// Root-relative path.
        rel: String,
        /// Reply channel.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Applies a live cache cap; `None` means unlimited.
    SetCacheCap {
        /// Effective cap in bytes.
        cap: Option<u64>,
        /// Reply channel.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Freezes queues and event application.
    Pause {
        /// Reply channel; resolves after the pause hook ran.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Resumes queues and event application; also confirms a guard pause.
    Resume {
        /// Reply channel; resolves after the resume hook ran.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Retries one dirty upload.
    RetryUpload {
        /// Root-relative file path.
        rel: String,
        /// Reply channel.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Deletes one dirty local file without touching Drive.
    DeleteLocal {
        /// Root-relative file path.
        rel: String,
        /// Reply channel.
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    /// Stops the engine. The default runtime path uses [`Handle::shutdown`].
    Shutdown,
}

/// Construct-time actor configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// Bound for the command queue.
    pub command_capacity: usize,
    /// Default reply deadline for handle helpers.
    pub reply_timeout: Duration,
    /// Initial cache cap; `None` means unlimited.
    pub cache_cap: Option<u64>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            command_capacity: DEFAULT_COMMAND_CAPACITY,
            reply_timeout: DEFAULT_REPLY_TIMEOUT,
            cache_cap: None,
        }
    }
}

/// The workflow seam implemented by bootstrap, sync, transfer, and
/// placeholder modules once they land.
///
/// The actor calls these methods one at a time on its own task. Implementations
/// must not spawn long-lived tasks that mutate sync state; they may use
/// bounded blocking tasks for filesystem/SQLite work and must release every
/// lock before awaiting.
pub trait Workflows: Send + 'static {
    /// The debounced watcher batch type; the watcher module owns its shape.
    type WatcherBatch: Send + 'static;

    /// Runs once before the event loop (bootstrap/recovery/readiness
    /// ordering). A fatal error stops the actor.
    fn startup(&mut self) -> impl Future<Output = Result<(), EngineError>> + Send + '_;

    /// Handles one sidecar notification.
    fn notification(
        &mut self,
        notification: Notification,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + '_;

    /// Handles one debounced watcher batch.
    fn watcher_batch(
        &mut self,
        batch: Self::WatcherBatch,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + '_;

    /// Handles a Store wake-up (drain hydrate/mkdir/write queues).
    fn store_wake(&mut self) -> impl Future<Output = Result<(), EngineError>> + Send + '_ {
        async { Ok(()) }
    }

    /// Handles the earliest retry deadline firing.
    fn retry_deadline(&mut self) -> impl Future<Output = Result<(), EngineError>> + Send + '_ {
        async { Ok(()) }
    }

    /// The next retry deadline, if any. The actor sleeps until it fires; it
    /// recomputes this after every input so no polling loop is needed.
    fn next_retry_deadline(&self) -> Option<Instant> {
        None
    }

    /// Run-state transition requested by the input just handled.
    ///
    /// The mass-deletion guard returns [`RunState::GuardPaused`] here when a
    /// wave trips; the actor applies it before servicing the next input so
    /// Status and the pause/resume commands observe one consistent state.
    /// Returning `None` leaves the state unchanged.
    fn run_state_request(&mut self) -> Option<RunState> {
        None
    }

    /// Builds a status snapshot from the actor context and the state DB.
    fn status(
        &mut self,
        context: EngineContext,
    ) -> impl Future<Output = Result<Status, EngineError>> + Send + '_;

    /// Reads the DB-backed Inbox.
    fn inbox(&mut self) -> impl Future<Output = Result<Inbox, EngineError>> + Send + '_;

    /// Pins (`pinned = true`) or unpins a file/folder subtree.
    fn pin<'a>(
        &'a mut self,
        rel: &'a str,
        pinned: bool,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + 'a;

    /// Queues a pin command and takes ownership of its reply.
    ///
    /// Pins may hydrate a large subtree; implementations that cannot wait for
    /// transfers inside the actor override this to reply from a later store
    /// drain. The default preserves the simple immediate-reply behavior.
    fn request_pin(
        &mut self,
        rel: String,
        reply: oneshot::Sender<Result<(), EngineError>>,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + '_ {
        async move {
            let result = self.pin(&rel, true).await;
            let _ = reply.send(result);
            Ok(())
        }
    }

    /// Persists and applies a live cache cap.
    fn set_cache_cap(
        &mut self,
        cap: Option<u64>,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + '_;

    /// Applies a pause (in-flight transfer pause and queue freeze).
    fn pause(&mut self) -> impl Future<Output = Result<(), EngineError>> + Send + '_;

    /// Applies a resume. `from` lets the implementation approve guard-paused
    /// tombstones only when resuming from [`RunState::GuardPaused`].
    fn resume(
        &mut self,
        from: RunState,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + '_;

    /// Clears one dirty upload's blocks and makes it eligible immediately.
    fn retry_upload<'a>(
        &'a mut self,
        rel: &'a str,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + 'a;

    /// Deletes one dirty local file without touching its Drive copy.
    fn delete_local<'a>(
        &'a mut self,
        rel: &'a str,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + 'a;

    /// Records watcher attachment and publishes the first snapshot if needed.
    fn watcher_ready(&mut self) -> impl Future<Output = Result<(), EngineError>> + Send + '_ {
        async { Ok(()) }
    }

    /// Observes sidecar notification EOF before shutdown. Default is a no-op.
    fn notifications_closed(
        &mut self,
    ) -> impl Future<Output = Result<(), EngineError>> + Send + '_ {
        async { Ok(()) }
    }

    /// Final cleanup: stop events, unmount, flush pending bookkeeping. Runs
    /// exactly once on every exit path.
    fn shutdown(&mut self) -> impl Future<Output = Result<(), EngineError>> + Send + '_;
}

/// Actor inputs other than commands.
///
/// `notifications` is the sidecar's single notification stream; `None` is only
/// for tests that do not exercise the sidecar. `watcher_batches` is `None`
/// when local watching is disabled (placeholder mode serves through the
/// Store). `store_wake` is the one Store coupling: the store only pokes this
/// handle, never the actor directly.
pub struct Inputs<B> {
    notifications: Option<mpsc::Receiver<Notification>>,
    watcher_batches: Option<mpsc::Receiver<B>>,
    store_wake: StoreWake,
}

impl<B> Inputs<B> {
    /// Builds inputs with both event sources enabled.
    #[allow(dead_code)]
    pub fn new(
        notifications: impl Into<Option<mpsc::Receiver<Notification>>>,
        watcher_batches: impl Into<Option<mpsc::Receiver<B>>>,
    ) -> Self {
        Self {
            notifications: notifications.into(),
            watcher_batches: watcher_batches.into(),
            store_wake: StoreWake::new(),
        }
    }

    /// Builds inputs with no sidecar or watcher source (shutdown tests).
    #[allow(dead_code)]
    pub fn silent() -> Self {
        Self {
            notifications: None,
            watcher_batches: None,
            store_wake: StoreWake::new(),
        }
    }

    /// Uses a shared Store wake handle.
    #[allow(dead_code)]
    pub fn with_store_wake(mut self, store_wake: StoreWake) -> Self {
        self.store_wake = store_wake;
        self
    }
}

/// A shared Store wake-up signal.
///
/// The Store calls [`StoreWake::notify`] after queueing hydration, mkdir, or
/// write work. The actor awaits `Notify` permits; no polling or forwarder task
/// is required. Cloning shares one signal.
#[derive(Debug, Clone, Default)]
pub struct StoreWake {
    notify: std::sync::Arc<Notify>,
}

impl StoreWake {
    /// Creates an unused wake handle.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wraps the shared Store's own notifier so VFS work wakes the actor.
    pub fn from_notifier(notify: std::sync::Arc<Notify>) -> Self {
        Self { notify }
    }

    /// Wakes the actor so it drains Store queues.
    #[allow(dead_code)]
    pub fn notify(&self) {
        self.notify.notify_one();
    }

    async fn notified(&self) {
        self.notify.notified().await;
    }
}

/// Watcher attachment signal.
///
/// The watcher module holds this and calls [`WatcherGate::mark_ready`] only
/// after the real watcher attached. It cannot enqueue engine work, so watcher
/// readiness cannot reorder or bypass the command actor.
#[derive(Clone)]
pub struct WatcherGate {
    ready: watch::Sender<bool>,
}

impl WatcherGate {
    /// Marks the watcher attached (idempotent).
    pub fn mark_ready(&self) {
        let _ = self.ready.send(true);
    }

    /// Whether attachment was announced.
    #[allow(dead_code)]
    pub fn is_ready(&self) -> bool {
        *self.ready.borrow()
    }
}

/// Cloneable command handle. Contains no sync state.
#[derive(Clone)]
pub struct Handle {
    commands: mpsc::Sender<Command>,
    #[allow(dead_code)]
    watcher_ready: watch::Receiver<bool>,
    cancel: watch::Sender<Option<ShutdownReason>>,
    reply_timeout: Duration,
}

impl Handle {
    /// Enqueues a command, applying backpressure when the queue is full.
    pub async fn submit(&self, command: Command) -> Result<(), EngineError> {
        self.commands
            .send(command)
            .await
            .map_err(|_| EngineError::Unavailable)
    }

    /// Enqueues a command without waiting. Returns [`EngineError::Busy`] when
    /// the bounded queue is full.
    #[allow(dead_code)]
    pub fn try_submit(&self, command: Command) -> Result<(), EngineError> {
        self.commands
            .try_send(command)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => EngineError::Busy,
                mpsc::error::TrySendError::Closed(_) => EngineError::Unavailable,
            })
    }

    /// Reads a status snapshot.
    #[allow(dead_code)]
    pub async fn status(&self) -> Result<Status, EngineError> {
        self.status_with_timeout(self.reply_timeout).await
    }

    /// Reads a status snapshot with an explicit reply deadline.
    ///
    /// On timeout the receiver is dropped; the actor's eventual reply is
    /// stale and ignored, and the queue keeps moving.
    #[allow(dead_code)]
    pub async fn status_with_timeout(&self, timeout: Duration) -> Result<Status, EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::Status { reply }).await?;
        await_reply(receiver, timeout).await
    }

    /// Reads the conflicts/errored-upload Inbox.
    #[allow(dead_code)]
    pub async fn inbox(&self) -> Result<Inbox, EngineError> {
        self.inbox_with_timeout(self.reply_timeout).await
    }

    /// Reads the Inbox with an explicit reply deadline.
    #[allow(dead_code)]
    pub async fn inbox_with_timeout(&self, timeout: Duration) -> Result<Inbox, EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::Inbox { reply }).await?;
        await_reply(receiver, timeout).await
    }

    /// Pins a file or folder subtree.
    #[allow(dead_code)]
    pub async fn pin(&self, rel: impl Into<String>) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::Pin {
            rel: rel.into(),
            reply,
        })
        .await?;
        await_reply(receiver, DEFAULT_PIN_TIMEOUT).await
    }

    /// Unpins a file or folder subtree.
    #[allow(dead_code)]
    pub async fn unpin(&self, rel: impl Into<String>) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::Unpin {
            rel: rel.into(),
            reply,
        })
        .await?;
        await_reply(receiver, DEFAULT_PIN_TIMEOUT).await
    }

    /// Changes the cache cap live; `None` means unlimited.
    #[allow(dead_code)]
    pub async fn set_cache_cap(&self, cap: Option<u64>) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::SetCacheCap { cap, reply }).await?;
        await_reply(receiver, self.reply_timeout).await
    }

    /// Pauses the engine.
    #[allow(dead_code)]
    pub async fn pause(&self) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::Pause { reply }).await?;
        await_reply(receiver, self.reply_timeout).await
    }

    /// Resumes the engine (and confirms a guard pause).
    pub async fn resume(&self) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::Resume { reply }).await?;
        await_reply(receiver, self.reply_timeout).await
    }

    /// Retries one dirty upload by root-relative path.
    pub async fn retry_upload(&self, rel: impl Into<String>) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::RetryUpload {
            rel: rel.into(),
            reply,
        })
        .await?;
        await_reply(receiver, self.reply_timeout).await
    }

    /// Deletes one dirty local file without touching Drive.
    pub async fn delete_local(&self, rel: impl Into<String>) -> Result<(), EngineError> {
        let (reply, receiver) = oneshot::channel();
        self.submit(Command::DeleteLocal {
            rel: rel.into(),
            reply,
        })
        .await?;
        await_reply(receiver, self.reply_timeout).await
    }

    /// Enqueues the control `Shutdown` command.
    #[allow(dead_code)]
    pub async fn shutdown(&self) -> Result<(), EngineError> {
        self.submit(Command::Shutdown).await
    }

    /// Requests cancellation (SIGINT/SIGTERM or supervisor stop).
    ///
    /// Idempotent and never blocks. The first reason wins; later calls are
    /// ignored.
    pub fn cancel(&self) {
        self.cancel.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(ShutdownReason::Cancelled);
                true
            } else {
                false
            }
        });
    }

    /// Whether cancellation was requested.
    #[allow(dead_code)]
    pub fn is_cancelled(&self) -> bool {
        self.cancel.borrow().is_some()
    }

    /// Waits (bounded) until the watcher attaches. Returns `false` on timeout
    /// or when readiness was never announced.
    #[allow(dead_code)]
    pub async fn wait_for_watcher(&self, timeout: Duration) -> bool {
        let mut ready = self.watcher_ready.clone();
        if *ready.borrow_and_update() {
            return true;
        }
        let wait = async {
            while ready.changed().await.is_ok() {
                if *ready.borrow_and_update() {
                    return true;
                }
            }
            false
        };
        tokio::time::timeout(timeout, wait).await.unwrap_or(false)
    }

    /// Whether watcher attachment was announced.
    #[allow(dead_code)]
    pub fn is_watcher_ready(&self) -> bool {
        *self.watcher_ready.borrow()
    }
}

/// The engine actor.
pub struct Engine<W: Workflows> {
    workflows: W,
    commands: mpsc::Receiver<Command>,
    notifications: Option<mpsc::Receiver<Notification>>,
    watcher_batches: Option<mpsc::Receiver<W::WatcherBatch>>,
    store_wake: StoreWake,
    watcher_ready: Option<watch::Receiver<bool>>,
    cancel: Option<watch::Receiver<Option<ShutdownReason>>>,
    state: ActorState,
}

/// State owned exclusively by the actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ActorState {
    run_state: RunState,
    cache_cap: Option<u64>,
    watcher_ready: bool,
}

impl<W: Workflows> Engine<W> {
    /// Builds the actor, its command handle, and the watcher gate.
    pub fn new(
        workflows: W,
        inputs: Inputs<W::WatcherBatch>,
        config: EngineConfig,
    ) -> (Self, Handle, WatcherGate) {
        let (commands, command_rx) = mpsc::channel(config.command_capacity.max(1));
        let (ready_tx, ready_rx) = watch::channel(false);
        let (cancel_tx, cancel_rx) = watch::channel(None);

        let handle = Handle {
            commands,
            watcher_ready: ready_rx.clone(),
            cancel: cancel_tx,
            reply_timeout: config.reply_timeout,
        };
        let gate = WatcherGate { ready: ready_tx };
        let engine = Self {
            workflows,
            commands: command_rx,
            notifications: inputs.notifications,
            watcher_batches: inputs.watcher_batches,
            store_wake: inputs.store_wake,
            watcher_ready: Some(ready_rx),
            cancel: Some(cancel_rx),
            state: ActorState {
                run_state: RunState::Running,
                cache_cap: config.cache_cap,
                watcher_ready: false,
            },
        };
        (engine, handle, gate)
    }

    /// Runs until shutdown and returns the final report.
    ///
    /// The caller owns the task (`tokio::spawn`), not the actor: `Engine`
    /// itself spawns nothing, so task lifetime and abort behavior stay
    /// explicit at the runtime boundary.
    pub async fn run(mut self) -> Exit {
        let mut reason = None;
        let mut error = None;

        match self.run_startup().await {
            StartupOutcome::Ready => {}
            StartupOutcome::Failed(failure) => {
                reason = Some(ShutdownReason::Fatal);
                error = Some(failure);
            }
            StartupOutcome::Stopped(stopped) => reason = Some(stopped),
        }
        if reason.is_none()
            && let Some(cancelled) = self
                .cancel
                .as_mut()
                .and_then(|cancel| *cancel.borrow_and_update())
        {
            reason = Some(cancelled);
        }

        // Startup restored a durable guard pause (or otherwise requested a run
        // state); apply it before the first Status so no client ever observes a
        // misleading `running`. Watcher readiness is also latched here because
        // it may have been announced during a pre-actor bootstrap phase.
        if reason.is_none() {
            if let Some(requested) = self.workflows.run_state_request() {
                self.state.run_state = requested;
            }
            if self
                .watcher_ready
                .as_ref()
                .is_some_and(|ready| *ready.borrow())
                && !self.state.watcher_ready
            {
                self.state.watcher_ready = true;
                if let Err(failure) = self.workflows.watcher_ready().await {
                    reason = Some(ShutdownReason::Fatal);
                    error = Some(failure);
                }
            }
        }

        while reason.is_none() {
            if let Some(cancelled) = self
                .cancel
                .as_mut()
                .and_then(|cancel| *cancel.borrow_and_update())
            {
                reason = Some(cancelled);
                break;
            }

            let retry = self.workflows.next_retry_deadline();

            tokio::select! {
                biased;
                changed = next_cancel(&mut self.cancel) => {
                    match changed {
                        CancelUpdate::Value(Some(cancelled)) => reason = Some(cancelled),
                        CancelUpdate::Value(None) => {}
                        CancelUpdate::Closed => self.cancel = None,
                    }
                }
                command = self.commands.recv() => {
                    match command {
                        Some(Command::Shutdown) => {
                            reason = Some(ShutdownReason::ShutdownCommand);
                        }
                        Some(command) => self.handle_command(command).await,
                        None => reason = Some(ShutdownReason::HandlesDropped),
                    }
                }
                notification = next_input(&mut self.notifications) => {
                    match notification {
                        Input::Item(notification) => {
                            if let Err(failure) = self.workflows.notification(notification).await {
                                reason = Some(ShutdownReason::Fatal);
                                error = Some(failure);
                            }
                        }
                        Input::Closed => {
                            self.notifications = None;
                            if let Err(failure) = self.workflows.notifications_closed().await {
                                error = Some(failure);
                            }
                            reason = Some(ShutdownReason::SidecarClosed);
                            error.get_or_insert(EngineError::SidecarClosed);
                        }
                        Input::Disabled => {}
                    }
                }
                batch = next_input(&mut self.watcher_batches) => {
                    match batch {
                        Input::Item(batch) => {
                            if let Err(failure) = self.workflows.watcher_batch(batch).await {
                                reason = Some(ShutdownReason::Fatal);
                                error = Some(failure);
                            }
                        }
                        Input::Closed => self.watcher_batches = None,
                        Input::Disabled => {}
                    }
                }
                _ = self.store_wake.notified() => {
                    if let Err(failure) = self.workflows.store_wake().await {
                        reason = Some(ShutdownReason::Fatal);
                        error = Some(failure);
                    }
                }
                _ = wait_retry(retry) => {
                    if let Err(failure) = self.workflows.retry_deadline().await {
                        reason = Some(ShutdownReason::Fatal);
                        error = Some(failure);
                    }
                }
                changed = next_ready(&mut self.watcher_ready) => {
                    match changed {
                        ReadyUpdate::Value(true) => {
                            if !self.state.watcher_ready {
                                self.state.watcher_ready = true;
                                if let Err(failure) = self.workflows.watcher_ready().await {
                                    reason = Some(ShutdownReason::Fatal);
                                    error = Some(failure);
                                }
                            }
                        }
                        ReadyUpdate::Value(false) => {
                            self.state.watcher_ready = false;
                        }
                        ReadyUpdate::Closed => self.watcher_ready = None,
                    }
                }
            }

            if let Some(requested) = self.workflows.run_state_request() {
                self.state.run_state = requested;
            }
        }

        let reason = reason.unwrap_or(ShutdownReason::HandlesDropped);
        self.reject_queued(EngineError::Shutdown);
        let shutdown_error = self.workflows.shutdown().await.err();
        Exit {
            reason,
            error: error.or(shutdown_error),
        }
    }

    /// Runs the workflow startup hook while honoring cancellation.
    async fn run_startup(&mut self) -> StartupOutcome {
        let startup = self.workflows.startup();
        tokio::pin!(startup);
        loop {
            tokio::select! {
                biased;
                changed = next_cancel(&mut self.cancel) => match changed {
                    CancelUpdate::Value(Some(reason)) => {
                        return StartupOutcome::Stopped(reason);
                    }
                    CancelUpdate::Value(None) => {}
                    CancelUpdate::Closed => {
                        return StartupOutcome::Stopped(ShutdownReason::HandlesDropped);
                    }
                },
                result = &mut startup => {
                    return match result {
                        Ok(()) => StartupOutcome::Ready,
                        Err(error) => StartupOutcome::Failed(error),
                    };
                }
            }
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Status { reply } => {
                let result = self.workflows.status(self.context()).await;
                let _ = reply.send(result);
            }
            Command::Inbox { reply } => {
                let result = self.workflows.inbox().await;
                let _ = reply.send(result);
            }
            Command::Pin { rel, reply } => {
                // The workflow owns the reply: a placeholder pin resolves only
                // after its hydrations finish, so the actor must not wait.
                if let Err(error) = self.workflows.request_pin(rel, reply).await {
                    eprintln!("pds-engine: pin request failed: {error}");
                }
            }
            Command::Unpin { rel, reply } => {
                let result = self.workflows.pin(&rel, false).await;
                let _ = reply.send(result);
            }
            Command::SetCacheCap { cap, reply } => {
                // The workflow persists the cap and evicts; the actor state
                // changes only after it accepts, so Status never reports a
                // cap that was not applied.
                let result = self.workflows.set_cache_cap(cap).await;
                if result.is_ok() {
                    self.state.cache_cap = cap;
                }
                let _ = reply.send(result);
            }
            Command::Pause { reply } => {
                if self.state.run_state == RunState::Running {
                    self.state.run_state = RunState::Paused;
                }
                let result = self.workflows.pause().await;
                let _ = reply.send(result);
            }
            Command::Resume { reply } => {
                let from = self.state.run_state;
                self.state.run_state = RunState::Running;
                let result = self.workflows.resume(from).await;
                let _ = reply.send(result);
            }
            Command::RetryUpload { rel, reply } => {
                let result = self.workflows.retry_upload(&rel).await;
                let _ = reply.send(result);
            }
            Command::DeleteLocal { rel, reply } => {
                let result = self.workflows.delete_local(&rel).await;
                let _ = reply.send(result);
            }
            // Handled by the select loop so it can break immediately.
            Command::Shutdown => {}
        }
    }

    fn context(&self) -> EngineContext {
        EngineContext {
            run_state: self.state.run_state,
            cache_cap: self.state.cache_cap,
            watcher_ready: self.state.watcher_ready,
        }
    }

    /// Fails every command still queued when the loop stops. This keeps
    /// shutdown deterministic: callers get an immediate answer instead of
    /// waiting for the reply timeout.
    fn reject_queued(&mut self, error: EngineError) {
        while let Ok(command) = self.commands.try_recv() {
            match command {
                Command::Status { reply } => {
                    let _ = reply.send(Err(error.clone()));
                }
                Command::Inbox { reply } => {
                    let _ = reply.send(Err(error.clone()));
                }
                Command::Pin { reply, .. }
                | Command::Unpin { reply, .. }
                | Command::SetCacheCap { reply, .. }
                | Command::Pause { reply }
                | Command::Resume { reply }
                | Command::RetryUpload { reply, .. }
                | Command::DeleteLocal { reply, .. } => {
                    let _ = reply.send(Err(error.clone()));
                }
                Command::Shutdown => {}
            }
        }
    }
}

enum StartupOutcome {
    Ready,
    Failed(EngineError),
    Stopped(ShutdownReason),
}

async fn await_reply<T>(
    receiver: oneshot::Receiver<Result<T, EngineError>>,
    timeout: Duration,
) -> Result<T, EngineError> {
    match tokio::time::timeout(timeout, receiver).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err(EngineError::Unavailable),
        Err(_) => Err(EngineError::Timeout),
    }
}

enum Input<T> {
    Item(T),
    Closed,
    #[allow(dead_code)]
    Disabled,
}

async fn next_input<T>(receiver: &mut Option<mpsc::Receiver<T>>) -> Input<T> {
    match receiver {
        Some(receiver) => match receiver.recv().await {
            Some(item) => Input::Item(item),
            None => Input::Closed,
        },
        None => std::future::pending().await,
    }
}

enum CancelUpdate {
    Value(Option<ShutdownReason>),
    Closed,
}

async fn next_cancel(
    receiver: &mut Option<watch::Receiver<Option<ShutdownReason>>>,
) -> CancelUpdate {
    match receiver {
        Some(receiver) => match receiver.changed().await {
            Ok(()) => CancelUpdate::Value(*receiver.borrow_and_update()),
            Err(_) => CancelUpdate::Closed,
        },
        None => std::future::pending().await,
    }
}

enum ReadyUpdate {
    Value(bool),
    Closed,
}

async fn next_ready(receiver: &mut Option<watch::Receiver<bool>>) -> ReadyUpdate {
    match receiver {
        Some(receiver) => match receiver.changed().await {
            Ok(()) => ReadyUpdate::Value(*receiver.borrow_and_update()),
            Err(_) => ReadyUpdate::Closed,
        },
        None => std::future::pending().await,
    }
}

async fn wait_retry(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => {
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
        }
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod kernel_tests;
#[cfg(test)]
mod tests;
