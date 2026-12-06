//! Top-level engine process runtime.
//!
//! This module is the process coordinator the native adapter sees. It owns the
//! control server's serve task, the runtime-owned sidecar notification relay,
//! the auth gate, the sign-out/mode-switch session loop, signal handling, and
//! orderly teardown. It deliberately contains no sync workflow: a session
//! implements that behind [`session::EngineSession`].
//!
//! Startup order (also encoded in `main`):
//!
//! 1. Acquire the per-root advisory lock.
//! 2. Bind the control socket (before the sidecar; the adapter allows three
//!    seconds and discovery/`npx tsx` can be slow).
//! 3. Spawn the single sidecar child.
//! 4. Enter this runtime.
//!
//! Shutdown order on `Shutdown`, SIGINT, or SIGTERM:
//!
//! 1. Cancel a pending browser login.
//! 2. Let the session tear down (including any unmount) through its abstraction.
//! 3. Broadcast the final `Exited` line and stop the control server.
//! 4. Close stdin, wait briefly, then kill and reap the sidecar child.
//! 5. Release the root lock.

mod auth;
mod mirror;
mod notifications;
mod pumps;
mod session;

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

pub use mirror::MirrorFactory;
pub use pumps::{
    DEFAULT_PROJECTION_INTERVAL, InboxProjection, ProjectionEmitter, ProjectionSource,
    StatusProjection, join_projections, spawn_projections,
};
pub use session::{
    EngineSession, SessionControl, SessionExit, SessionFactory, SessionRequest, to_wire_mode,
};
#[cfg(test)]
pub use session::{UnimplementedFactory, to_layout_mode};

use std::{future::Future, path::PathBuf, pin::Pin, sync::Arc, time::Duration};

use tokio::{sync::mpsc, task::JoinHandle};

use crate::{
    control::{ControlError, ControlServer, EngineCommand},
    layout::{self, SyncMode},
    sidecar::{Cancellation, NotificationStream, SidecarApi},
    state::RootLock,
    wire::{LegacyUpdate, Update},
};

use auth::{AuthGate, GateOutcome};
use notifications::NotificationRelay;

/// Last-resort bound between a shutdown request and the session returning.
///
/// A well-behaved session observes the shutdown token and returns promptly.
/// If it is wedged in a long sidecar RPC (notably `drive.events.stop`, which
/// the Go engine bounds at two seconds), the runtime drops the session future
/// and still runs teardown so the mount, socket, and child process go away.
const SESSION_SHUTDOWN_GRACE: Duration = Duration::from_millis(1000);
/// Bound for session teardown (unmount) before the runtime's own fallback.
///
/// A mirror session's normal unmount (750 ms) plus its lazy detach (750 ms)
/// both run inside teardown. Keep this above their sum so a genuine unmount
/// failure is reported by the session instead of being replaced by the
/// runtime's generic timeout.
const SESSION_TEARDOWN_GRACE: Duration = Duration::from_millis(2000);
/// Bound for control-server drain and sidecar reaping, run concurrently.
const RUNTIME_CLEANUP_GRACE: Duration = Duration::from_millis(1000);

/// Runtime configuration handed over by `main`.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    /// Canonical sync root.
    pub root: PathBuf,
    /// Initial effective sync mode (resolved from env/persisted/default).
    pub mode: SyncMode,
    /// Effective backing-cache cap; `None` means unlimited.
    pub cache_cap: Option<u64>,
    /// Whether to install SIGINT/SIGTERM handlers (production; disabled in
    /// unit tests because signal handlers are process-global).
    pub install_signal_handlers: bool,
    /// Status/inbox projection cadence for sessions that provide a source.
    pub projection_interval: Duration,
}

impl RuntimeConfig {
    /// Builds a production-like configuration with signal handling enabled.
    #[cfg(test)]
    pub fn new(root: impl Into<PathBuf>, mode: SyncMode) -> Self {
        Self {
            root: root.into(),
            mode,
            cache_cap: None,
            install_signal_handlers: true,
            projection_interval: DEFAULT_PROJECTION_INTERVAL,
        }
    }
}

/// A one-shot sidecar cleanup action.
///
/// Production wraps [`crate::sidecar::spawn::SpawnedSidecar`] to close stdin, wait
/// briefly, then kill and reap the child. Unit tests use a recording closure.
type ShutdownFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type ShutdownAction = Box<dyn FnOnce() -> ShutdownFuture + Send>;

pub struct SidecarShutdown {
    action: Option<ShutdownAction>,
}

impl SidecarShutdown {
    /// Wraps an async cleanup action.
    pub fn new(action: impl FnOnce() -> ShutdownFuture + Send + 'static) -> Self {
        Self {
            action: Some(Box::new(action)),
        }
    }

    /// A no-op cleanup action (tests and explicit stubs).
    #[cfg(test)]
    pub fn none() -> Self {
        Self { action: None }
    }

    /// Runs the cleanup action.
    pub async fn shutdown(self) {
        if let Some(action) = self.action {
            action().await;
        }
    }
}

/// Runtime start/serve failure.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    /// The control server stopped with an error.
    #[error(transparent)]
    Control(#[from] ControlError),
}

/// Reports an early startup refusal (for example a stale placeholder mount)
/// through the already-bound control socket.
///
/// `main` binds the socket before inspecting the mountpoint so the native
/// adapter can always observe a `MountUnavailable` (and the matching
/// `Failed`) instead of an opaque stderr exit. The socket is held briefly so
/// a client that is still polling for it can connect and receive the
/// authoritative Snapshot.
pub async fn report_startup_failure(control: ControlServer, message: String) {
    let handle = control.handle();
    // The receiver is intentionally dropped: no command is accepted during
    // this terminal startup path.
    let (commands, _commands_rx) = mpsc::channel(1);
    let serve = tokio::spawn(control.serve(commands));
    handle.broadcast(Update::legacy(LegacyUpdate::mount_unavailable(
        message.clone(),
    )));
    handle.broadcast(Update::legacy(LegacyUpdate::failed(message)));
    handle.broadcast(Update::legacy(LegacyUpdate::exited("shutdown")));
    // Mirror the Go session's short flush window before closing the socket.
    tokio::time::sleep(Duration::from_millis(250)).await;
    handle.shutdown();
    let _ = wait_task(serve, RUNTIME_CLEANUP_GRACE).await;
}

/// Runs the engine runtime until shutdown.
///
/// The control socket is already bound by the caller; this spawns its accept
/// loop and keeps it alive across auth and session restarts. `root_lock` is
/// released last, after the sidecar is reaped.
pub async fn run<A, F>(
    config: RuntimeConfig,
    control: ControlServer,
    api: Arc<A>,
    notifications: NotificationStream,
    sidecar: SidecarShutdown,
    root_lock: Option<RootLock>,
    mut factory: F,
) -> Result<(), RuntimeError>
where
    A: SidecarApi + 'static,
    F: SessionFactory,
{
    let handle = control.handle();
    let (command_tx, mut commands) = mpsc::channel(64);
    let serve = tokio::spawn(control.serve(command_tx.clone()));
    let shutdown = Cancellation::new();
    let signals = if config.install_signal_handlers {
        Some(spawn_signal_task(command_tx.clone(), shutdown.clone()))
    } else {
        None
    };

    let control = SessionControl::new(handle.clone(), shutdown.clone());
    let relay = NotificationRelay::start(notifications);
    let mut mode = config.mode;

    let loop_result = runtime_loop(
        &config,
        api.as_ref(),
        &relay,
        &mut commands,
        &control,
        &shutdown,
        &mut mode,
        &mut factory,
    )
    .await;

    // One cancellation path for every exit: command, SIGINT/SIGTERM, fatal
    // error, or a loop-level failure. The token also stops pump tasks.
    shutdown.cancel();
    handle.broadcast(Update::legacy(LegacyUpdate::exited("shutdown")));
    handle.shutdown();
    if let Some(signals) = signals {
        signals.abort();
        let _ = signals.await;
    }
    relay.shutdown().await;

    // The adapter kills the process five seconds after `Shutdown`; drain the
    // control server and reap the sidecar concurrently so a stuck client or
    // child cannot push teardown past that window.
    let sidecar = tokio::spawn(async move {
        sidecar.shutdown().await;
    });
    let (serve_result, _) = tokio::join!(
        wait_task(serve, RUNTIME_CLEANUP_GRACE),
        wait_task(sidecar, RUNTIME_CLEANUP_GRACE),
    );
    let serve_result = match serve_result {
        Some(Ok(result)) => result,
        Some(Err(error)) => {
            eprintln!("pds-engine: control server task failed: {error}");
            Ok(())
        }
        None => {
            eprintln!("pds-engine: control server did not stop within the shutdown window");
            Ok(())
        }
    };
    if let Some(lock) = root_lock
        && let Err(error) = lock.close()
    {
        eprintln!("pds-engine: release root lock: {error}");
    }

    loop_result?;
    serve_result?;
    Ok(())
}

/// Awaits a task with a hard bound; aborts it if it overruns.
async fn wait_task<T>(
    mut task: JoinHandle<T>,
    grace: Duration,
) -> Option<Result<T, tokio::task::JoinError>> {
    match tokio::time::timeout(grace, &mut task).await {
        Ok(result) => Some(result),
        Err(_) => {
            task.abort();
            let _ = task.await;
            None
        }
    }
}

/// Runs one session, but abandons it shortly after process shutdown starts.
///
/// The session normally returns quickly once it observes `shutdown`. If it is
/// stuck in a workflow RPC, dropping the future returns control to the runtime
/// so teardown (unmount) and process cleanup still fit in the adapter window.
async fn run_session_bounded<'a, S>(
    session: &'a mut S,
    commands: &'a mut mpsc::Receiver<EngineCommand>,
    notifications: NotificationStream,
    control: &'a SessionControl,
    shutdown: &Cancellation,
) -> SessionExit
where
    S: EngineSession,
{
    let run = session.run(commands, notifications, control);
    tokio::pin!(run);
    let mut deadline: Option<tokio::time::Instant> = None;

    loop {
        let token = shutdown.clone();
        tokio::select! {
            biased;
            exit = &mut run => return exit,
            _ = token.cancelled(), if deadline.is_none() => {
                deadline = Some(tokio::time::Instant::now() + SESSION_SHUTDOWN_GRACE);
            }
            _ = wait_optional_deadline(deadline), if deadline.is_some() => {
                eprintln!(
                    "pds-engine: session did not stop within {SESSION_SHUTDOWN_GRACE:?}; forcing teardown"
                );
                return SessionExit::Quit;
            }
        }
    }
}

async fn wait_optional_deadline(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending::<()>().await,
    }
}

#[allow(clippy::too_many_arguments)]
async fn runtime_loop<A, F>(
    config: &RuntimeConfig,
    api: &A,
    relay: &NotificationRelay,
    commands: &mut mpsc::Receiver<EngineCommand>,
    control: &SessionControl,
    shutdown: &Cancellation,
    mode: &mut SyncMode,
    factory: &mut F,
) -> Result<(), RuntimeError>
where
    A: SidecarApi,
    F: SessionFactory,
{
    loop {
        if shutdown.is_cancelled() {
            return Ok(());
        }

        let mut gate_notifications = relay.lease().await;
        let gate = AuthGate {
            api,
            notifications: &mut gate_notifications,
            control,
            shutdown: shutdown.clone(),
            root: config.root.clone(),
        };
        let gate_outcome = gate.authenticate(commands, mode).await;
        let email = match gate_outcome {
            GateOutcome::SignedIn(email) => email,
            GateOutcome::SignOut => {
                logout(api, control, shutdown).await;
                continue;
            }
            GateOutcome::Shutdown => return Ok(()),
            GateOutcome::Fatal(message) => {
                control.emit_legacy(LegacyUpdate::failed(message));
                return Ok(());
            }
        };

        if shutdown.is_cancelled() {
            return Ok(());
        }

        let request = SessionRequest {
            root: config.root.clone(),
            mode: *mode,
            cache_cap: config.cache_cap,
            email,
        };
        let placeholder_session = request.mode == SyncMode::Placeholders;
        let mut engine_session = factory.create(request);

        let pump_cancel = Cancellation::new();
        let pumps = engine_session.projections().map(|source| {
            let emitter: Arc<dyn ProjectionEmitter> = Arc::new(control.clone());
            spawn_projections(
                source,
                emitter,
                pump_cancel.clone(),
                config.projection_interval,
            )
        });

        // Reuse the gate's lease: notifications that arrived after `auth.status`
        // (for example an early Drive event) stay queued for this session
        // instead of being discarded at the auth/session boundary.
        let session_notifications = gate_notifications;
        let exit = run_session_bounded(
            &mut engine_session,
            commands,
            session_notifications,
            control,
            shutdown,
        )
        .await;
        pump_cancel.cancel();
        if let Some(pumps) = pumps {
            join_projections(pumps).await;
        }
        let teardown =
            tokio::time::timeout(SESSION_TEARDOWN_GRACE, engine_session.teardown(control)).await;
        match teardown {
            Ok(Ok(())) => {}
            Ok(Err(failure)) => {
                // A busy normal unmount is fatal for this process even when a
                // lazy detach succeeded: never sign out or switch mode over an
                // old mount.
                control.emit_legacy(LegacyUpdate::failed(failure));
                return Ok(());
            }
            Err(_) => {
                eprintln!(
                    "pds-engine: session teardown exceeded {SESSION_TEARDOWN_GRACE:?}; forcing mount cleanup"
                );
                if placeholder_session
                    && let Err(error) =
                        crate::vfs::lazy_unmount(&config.root, Duration::from_millis(750))
                {
                    eprintln!(
                        "pds-engine: lazy unmount {} after teardown timeout: {error}",
                        config.root.display()
                    );
                }
                // The mount is in an unknown state; do not risk a follow-on
                // session or sign-out over it.
                control.emit_legacy(LegacyUpdate::failed(format!(
                    "session teardown exceeded {SESSION_TEARDOWN_GRACE:?}; mount may still be attached"
                )));
                return Ok(());
            }
        }

        if shutdown.is_cancelled() {
            return Ok(());
        }

        match exit {
            SessionExit::Quit => return Ok(()),
            SessionExit::SignOut => {
                logout(api, control, shutdown).await;
            }
            SessionExit::ModeSwitch(requested) => {
                match persist_mode(config.root.clone(), requested).await {
                    Ok(effective) => {
                        *mode = effective;
                        control.emit_legacy(LegacyUpdate::mode_switched(
                            to_wire_mode(requested).as_str(),
                        ));
                    }
                    Err(error) => {
                        eprintln!("pds-engine: persist sync mode: {error}");
                    }
                }
            }
            SessionExit::Failed(message) => {
                control.emit_legacy(LegacyUpdate::failed(message));
                return Ok(());
            }
        }
    }
}

async fn logout<A: SidecarApi>(api: &A, control: &SessionControl, shutdown: &Cancellation) {
    tokio::select! {
        biased;
        // A shutdown should not wait for a server-side logout that the process
        // is about to abandon. The sidecar clears its in-memory session anyway.
        _ = shutdown.cancelled() => {}
        result = tokio::time::timeout(Duration::from_secs(30), api.logout()) => {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => eprintln!("pds-engine: sign out: {error}"),
                Err(_) => eprintln!("pds-engine: sign out timed out"),
            }
        }
    }
    control.emit_legacy(LegacyUpdate::signed_out());
}

/// Persists a mode switch and returns the effective mode for the next session.
///
/// `$PDS_SYNC_MODE` remains a session-only override, so a persisted switch can
/// be overridden by the environment exactly as the Go engine re-resolves it on
/// every restart. The blocking SQLite work runs off the async worker.
pub(crate) async fn persist_mode(root: PathBuf, requested: SyncMode) -> Result<SyncMode, String> {
    tokio::task::spawn_blocking(move || {
        let layout = layout::resolve_session_layout(&root).map_err(|error| error.to_string())?;
        let db = crate::state::StateDb::open(&layout.db_path).map_err(|error| error.to_string())?;
        layout::set_sync_mode(&db, requested).map_err(|error| error.to_string())?;
        Ok(layout::resolve_session_mode(&layout.root))
    })
    .await
    .map_err(|error| format!("mode persist task: {error}"))?
}

fn spawn_signal_task(
    commands: mpsc::Sender<EngineCommand>,
    shutdown: Cancellation,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let (Ok(mut interrupt), Ok(mut terminate)) = (
                signal(SignalKind::interrupt()),
                signal(SignalKind::terminate()),
            ) else {
                return;
            };
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        // The token is the authoritative path. The command is a courtesy for
        // sessions that only watch the command channel; drop it if the channel
        // is momentarily full rather than blocking the signal task.
        shutdown.cancel();
        let _ = commands.try_send(EngineCommand::Shutdown);
    })
}
