//! The explicit engine-session boundary.
//!
//! The runtime owns process lifecycle: the auth gate, sign-out, mode switches,
//! control-socket continuity, and the sidecar's single notification stream
//! through a runtime-owned relay. A session owns one signed-in engine lifetime.
//! It receives the control command receiver for that lifetime, a session-scoped
//! notification lease, and a [`SessionControl`] for emitting updates and
//! observing process shutdown.
//!
//! Sessions return a [`SessionExit`] that tells the runtime what to do next:
//! stop the process, log out and return to the auth gate, restart into a new
//! mode, or report a terminal failure. The runtime never restarts the control
//! server or the sidecar for an internal session change, so the native adapter
//! observes one stable socket and one process instance/sequence.

use std::{future::Future, path::PathBuf};

use tokio::sync::mpsc;

use crate::{
    control::{ControlHandle, EngineCommand},
    layout::SyncMode,
    sidecar::{Cancellation, NotificationStream},
    wire::{LegacyUpdate, SyncMode as WireMode, Update},
};

use super::pumps::ProjectionSource;

/// Everything a session needs to know about the signed-in lifetime it owns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRequest {
    /// Canonical sync root.
    pub root: PathBuf,
    /// Effective sync mode for this session.
    pub mode: SyncMode,
    /// Effective backing-cache cap; `None` means unlimited.
    pub cache_cap: Option<u64>,
    /// Signed-in account email (`unknown account` when the sidecar omitted it).
    pub email: String,
}

/// Why one engine session stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionExit {
    /// The process should stop (Shutdown command or SIGINT/SIGTERM).
    Quit,
    /// The user signed out; log out and return to the auth gate.
    SignOut,
    /// The user changed sync mode; persist it and rebuild the session.
    ModeSwitch(SyncMode),
    /// A terminal engine error; the runtime emits `Failed` and stops.
    Failed(String),
}

/// A session's runtime handle.
///
/// Cloning shares the same control hub and process-shutdown token. Sessions may
/// emit updates at any time and should select on [`shutdown_token`] so a
/// signal-driven shutdown does not wait for an idle engine loop.
#[derive(Clone)]
pub struct SessionControl {
    handle: ControlHandle,
    shutdown: Cancellation,
}

impl SessionControl {
    pub(crate) fn new(handle: ControlHandle, shutdown: Cancellation) -> Self {
        Self { handle, shutdown }
    }

    /// Broadcasts an update through the authoritative Snapshot hub.
    pub fn emit(&self, update: Update) {
        self.handle.broadcast(update);
    }

    /// Broadcasts a legacy update.
    pub fn emit_legacy(&self, update: LegacyUpdate) {
        self.emit(Update::legacy(update));
    }

    /// A token that fires on process shutdown (command or signal).
    pub fn shutdown_token(&self) -> Cancellation {
        self.shutdown.clone()
    }
}

/// One signed-in engine lifetime.
pub trait EngineSession: Send {
    /// The status/inbox projection source for this session, if it has one.
    ///
    /// The runtime starts the pumps before calling [`EngineSession::run`] and
    /// stops them after it returns. Returning `None` means the session does not
    /// project status (for example, a deliberately non-syncing test session).
    fn projections(&self) -> Option<std::sync::Arc<dyn ProjectionSource>> {
        None
    }

    /// Runs the session until it stops.
    ///
    /// The session owns `commands` for its lifetime and must handle
    /// `Shutdown`, `SignOut`, and `SetMode` itself (plus Pause/Resume/
    /// SetCacheCap). It must also select on `control.shutdown_token()` and on
    /// `notifications`; dropping the notification stream or leaving it
    /// unread can backpressure the sidecar's single consumer.
    ///
    /// `notifications` is this session's lease from the runtime-owned relay,
    /// not the process's real stream. Taking it by value makes the hand-off
    /// explicit; the runtime keeps the real stream and opens a fresh lease for
    /// the auth gate or next session when this one returns.
    fn run<'a>(
        &'a mut self,
        commands: &'a mut mpsc::Receiver<EngineCommand>,
        notifications: NotificationStream,
        control: &'a SessionControl,
    ) -> impl Future<Output = SessionExit> + Send + 'a;

    /// Unmounts and releases everything this session owns.
    ///
    /// Called exactly once after [`EngineSession::run`] returns and before the
    /// runtime restarts a session, logs out, or exits. Must be idempotent.
    ///
    /// A normal teardown failure (for example a busy placeholder mount) returns
    /// `Err` even when a bounded lazy detach recovered the mountpoint. The
    /// runtime must emit `Failed` and stop the session loop: restarting a
    /// session or signing out over an old mount is never safe.
    fn teardown<'a>(
        &'a mut self,
        control: &'a SessionControl,
    ) -> impl Future<Output = Result<(), String>> + Send + 'a;
}

/// Creates sessions for the runtime loop.
pub trait SessionFactory: Send {
    /// The session implementation.
    type Session: EngineSession;

    /// Creates one session for `request`.
    fn create(&mut self, request: SessionRequest) -> Self::Session;
}

/// A test-only session that deliberately does not synchronize.
///
/// It keeps the auth/process lifecycle real while proving the runtime never
/// mistakes a non-syncing session for a running engine: after a successful
/// sign-in it emits an honest `Failed` diagnostic and stays alive to answer
/// Pause/Resume/SetCacheCap, mode switches, sign-out, and shutdown. It never
/// emits `EngineStarted` or a `Status`. Production sessions are
/// [`crate::runtime::mirror::MirrorSession`].
#[cfg(test)]
pub struct UnimplementedSession {
    request: SessionRequest,
}

#[cfg(test)]
impl UnimplementedSession {
    /// Builds the unimplemented session for `request`.
    pub fn new(request: SessionRequest) -> Self {
        Self { request }
    }
}

#[cfg(test)]
impl EngineSession for UnimplementedSession {
    async fn run(
        &mut self,
        commands: &mut mpsc::Receiver<EngineCommand>,
        mut notifications: NotificationStream,
        control: &SessionControl,
    ) -> SessionExit {
        // Test-only diagnostic: production sessions are
        // `runtime::mirror::MirrorSession` and never take this path.
        control.emit_legacy(LegacyUpdate::failed(format!(
            "the Rust sync engine is not implemented yet; signed in as {} but no files will sync",
            self.request.email
        )));
        let shutdown = control.shutdown_token();

        loop {
            enum Event {
                Command(Option<EngineCommand>),
                Notification(Option<crate::sidecar::Notification>),
                Shutdown,
            }

            let event = tokio::select! {
                biased;
                _ = shutdown.cancelled() => Event::Shutdown,
                command = commands.recv() => Event::Command(command),
                notification = notifications.recv() => Event::Notification(notification),
            };

            match event {
                Event::Shutdown => return SessionExit::Quit,
                Event::Command(None) => return SessionExit::Quit,
                Event::Command(Some(EngineCommand::Shutdown)) => return SessionExit::Quit,
                Event::Command(Some(EngineCommand::SignOut)) => return SessionExit::SignOut,
                Event::Command(Some(EngineCommand::SetMode(mode))) => {
                    return SessionExit::ModeSwitch(to_layout_mode(mode));
                }
                Event::Command(Some(command)) => {
                    eprintln!(
                        "pds-engine: ignoring {} while the sync engine is unimplemented",
                        command_name(&command)
                    );
                }
                Event::Notification(Some(_notification)) => {
                    // Drain the single notification stream so the sidecar's
                    // reader is never backpressured while no engine exists.
                }
                Event::Notification(None) => {
                    return SessionExit::Failed("sidecar connection lost".to_owned());
                }
            }
        }
    }

    async fn teardown(&mut self, _control: &SessionControl) -> Result<(), String> {
        Ok(())
    }
}

/// Production factory stub used by focused lifecycle tests.
#[cfg(test)]
pub struct UnimplementedFactory;

#[cfg(test)]
impl SessionFactory for UnimplementedFactory {
    type Session = UnimplementedSession;

    fn create(&mut self, request: SessionRequest) -> Self::Session {
        UnimplementedSession::new(request)
    }
}

/// Converts a wire mode into the layout mode used by persistence and sessions.
pub fn to_layout_mode(mode: WireMode) -> SyncMode {
    match mode {
        WireMode::Mirror => SyncMode::Mirror,
        WireMode::Placeholders => SyncMode::Placeholders,
    }
}

/// The wire spelling for a layout mode.
pub fn to_wire_mode(mode: SyncMode) -> WireMode {
    match mode {
        SyncMode::Mirror => WireMode::Mirror,
        SyncMode::Placeholders => WireMode::Placeholders,
    }
}

#[cfg(test)]
fn command_name(command: &EngineCommand) -> &'static str {
    match command {
        EngineCommand::StartLogin => "StartLogin",
        EngineCommand::Pause => "Pause",
        EngineCommand::Resume => "Resume",
        EngineCommand::SignOut => "SignOut",
        EngineCommand::SetCacheCap(_) => "SetCacheCap",
        EngineCommand::RetryUpload(_) => "RetryUpload",
        EngineCommand::DeleteLocal(_) => "DeleteLocal",
        EngineCommand::SetMode(_) => "SetMode",
        EngineCommand::Shutdown => "Shutdown",
    }
}
