//! The real mirror session and its factory.
//!
//! [`MirrorFactory`] is wired into the production runtime. It creates a
//! [`MirrorSession`], which resolves the per-root layout, bootstraps the
//! composite [`MirrorWorkflows`] before spawning the actor, and then forwards
//! the session's runtime-owned notification lease into the actor over a bounded
//! channel while translating runtime commands into actor commands.
//!
//! Both mirror and placeholder (FUSE) sessions are implemented here. A
//! placeholder session mounts the real view after probe/preflight and watcher
//! readiness; an unavailable mount fails loudly instead of pretending to sync.

use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{Notify, mpsc};

use crate::{
    control::EngineCommand,
    engine::{
        Engine, EngineConfig, Exit, Inputs, ShutdownReason, StoreWake, Workflows,
        bootstrap::ActivityRecord,
        integration::{
            BootstrapSeams, MirrorActions, MirrorProjection, MirrorWorkflows, NotificationHub,
            SidecarGateway, build_local_engine,
        },
        watcher::LocalBatch,
    },
    layout::{self, SyncMode},
    sidecar::{Cancellation, Notification, NotificationStream, SidecarClient},
    state::StateDb,
    store::Store,
    vfs::{self, MountHandle, MountOptions, PdsFs},
    wire::LegacyUpdate,
};

use super::pumps::{ProjectionSource, inbox_update, status_update};

use super::session::{
    EngineSession, SessionControl, SessionExit, SessionFactory, SessionRequest, to_layout_mode,
};

/// How long a stopping session waits for the actor to finish its shutdown hook.
///
/// The Go engine stops `drive.events.stop` after two seconds; waiting for a
/// full 30-second sidecar RPC would blow the native adapter's five-second
/// shutdown window.
const ACTOR_SHUTDOWN_GRACE: Duration = Duration::from_millis(1000);
/// Bound for an early/bootstrap shutdown hook.
const WORKFLOWS_SHUTDOWN_GRACE: Duration = Duration::from_millis(1000);
/// Normal unmount budget before the lazy fallback.
const UNMOUNT_GRACE: Duration = Duration::from_millis(750);
/// Lazy detach budget after a normal unmount fails or times out.
const LAZY_UNMOUNT_GRACE: Duration = Duration::from_millis(750);

/// A mounted placeholder view: the production FUSE handle or a deterministic
/// test double that can fail the normal unmount without a real kernel mount.
pub(crate) enum SessionMount {
    Real(MountHandle),
    #[cfg(test)]
    Fake {
        mountpoint: std::path::PathBuf,
        unmount: Arc<dyn Fn() -> std::io::Result<()> + Send + Sync>,
    },
}

impl SessionMount {
    fn mountpoint(&self) -> &Path {
        match self {
            Self::Real(handle) => handle.mountpoint(),
            #[cfg(test)]
            Self::Fake { mountpoint, .. } => mountpoint,
        }
    }

    fn unmount_within(self, timeout: Duration) -> std::io::Result<()> {
        match self {
            Self::Real(handle) => handle.unmount_within(timeout),
            #[cfg(test)]
            Self::Fake { unmount, .. } => unmount(),
        }
    }
}

#[cfg(test)]
type PreflightHook =
    Arc<dyn Fn(&Path, Duration) -> Result<(), crate::vfs::mount::MountpointError> + Send + Sync>;
#[cfg(test)]
type MountHook = Arc<dyn Fn(&Path) -> std::io::Result<SessionMount> + Send + Sync>;
#[cfg(test)]
type LazyUnmountHook = Arc<dyn Fn(&Path) -> std::io::Result<()> + Send + Sync>;

/// Test-only seams for the FUSE probe/preflight/mount/unmount ordering.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct MirrorHooks {
    pub preflight: Option<PreflightHook>,
    pub probe: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    pub mount_error: Option<Arc<dyn Fn() -> std::io::Error + Send + Sync>>,
    pub mount: Option<MountHook>,
    pub lazy_unmount: Option<LazyUnmountHook>,
}

/// Production mirror factory: one sidecar client shared across sessions.
pub struct MirrorFactory {
    client: SidecarClient,
    /// Layout resolved once by process startup for the first session.
    ///
    /// Startup must resolve/prepare exactly once: the session's own
    /// resolution would see the in-root mirror DB startup just created and
    /// adopt it into the external state dir, changing the physical layout in
    /// the same launch. Later sessions (sign-out, mode switch) still
    /// re-resolve because their mode/layout may have changed.
    initial_layout: Option<layout::SessionLayout>,
    #[cfg(test)]
    hooks: MirrorHooks,
}

impl MirrorFactory {
    /// Builds the factory over the process-wide sidecar client.
    pub fn new(client: SidecarClient) -> Self {
        Self {
            client,
            initial_layout: None,
            #[cfg(test)]
            hooks: MirrorHooks::default(),
        }
    }

    /// Supplies the layout process startup already resolved and prepared.
    ///
    /// Only the first session consumes it; every later session re-resolves
    /// so internal restarts keep their per-session layout ownership.
    pub fn with_initial_layout(mut self, layout: layout::SessionLayout) -> Self {
        self.initial_layout = Some(layout);
        self
    }

    /// Overrides the FUSE preflight/probe/mount seams for deterministic tests.
    #[cfg(test)]
    pub(crate) fn with_hooks(mut self, hooks: MirrorHooks) -> Self {
        self.hooks = hooks;
        self
    }
}

impl SessionFactory for MirrorFactory {
    type Session = MirrorSession;

    fn create(&mut self, request: SessionRequest) -> Self::Session {
        MirrorSession::new(
            request,
            self.client.clone(),
            self.initial_layout.take(),
            #[cfg(test)]
            self.hooks.clone(),
        )
    }
}

/// One signed-in mirror session.
pub struct MirrorSession {
    request: SessionRequest,
    client: SidecarClient,
    initial_layout: Option<layout::SessionLayout>,
    projection: Arc<MirrorProjection>,
    activity_sink: Arc<Mutex<Vec<ActivityRecord>>>,
    activity_notify: Arc<Notify>,
    mount: Option<SessionMount>,
    #[cfg(test)]
    hooks: MirrorHooks,
}

impl MirrorSession {
    /// Builds the session shell. Layout/DB open happens in [`Self::run`].
    pub fn new(
        request: SessionRequest,
        client: SidecarClient,
        initial_layout: Option<layout::SessionLayout>,
        #[cfg(test)] hooks: MirrorHooks,
    ) -> Self {
        Self {
            request,
            client,
            initial_layout,
            projection: Arc::new(MirrorProjection::default()),
            activity_sink: Arc::new(Mutex::new(Vec::new())),
            activity_notify: Arc::new(Notify::new()),
            mount: None,
            #[cfg(test)]
            hooks,
        }
    }

    fn check_mountpoint(&self, root: &Path) -> Result<(), crate::vfs::mount::MountpointError> {
        #[cfg(test)]
        if let Some(hook) = &self.hooks.preflight {
            return hook(root, Duration::from_secs(2));
        }
        vfs::ensure_placeholder_mountpoint(root, Duration::from_secs(2))
    }

    fn fuse_available(&self) -> bool {
        #[cfg(test)]
        if let Some(hook) = &self.hooks.probe {
            return hook();
        }
        vfs::mount::probe_fuse_available()
    }

    fn emit_activity(&self, control: &SessionControl, records: Vec<ActivityRecord>) {
        for record in records {
            // Go's backend projects the internal kebab-case kind onto the
            // PascalCase shell vocabulary before broadcasting; the legacy
            // update must not leak `skipped`/`guard-paused`.
            let mut update =
                LegacyUpdate::activity(record.at_unix, record.kind.wire_str(), record.path);
            if !record.detail.is_empty() {
                update.detail = Some(record.detail);
            }
            control.emit_legacy(update);
        }
    }
}

impl EngineSession for MirrorSession {
    fn projections(&self) -> Option<Arc<dyn crate::runtime::ProjectionSource>> {
        Some(self.projection.clone())
    }

    async fn run<'a>(
        &'a mut self,
        commands: &'a mut mpsc::Receiver<EngineCommand>,
        notifications: NotificationStream,
        control: &'a SessionControl,
    ) -> SessionExit {
        let mut placeholders = self.request.mode == SyncMode::Placeholders;

        // A FUSE mount outlives its server: refuse to sync into a stale mount
        // or over another live session before touching the root or its state.
        // This is the Go preflight contract: the refusal must be a
        // `MountUnavailable` notice on the control socket (the runtime then
        // emits `Failed`), never an opaque pre-bind stderr exit.
        if placeholders && let Err(error) = self.check_mountpoint(&self.request.root) {
            let message = error.to_string();
            eprintln!("pds-engine: placeholder mountpoint unusable: {message}");
            control.emit_legacy(LegacyUpdate::mount_unavailable(message.clone()));
            return SessionExit::Failed(message);
        }

        // The first session consumes the layout process startup resolved and
        // prepared (and adopted a legacy DB, if any). Re-resolving here would
        // adopt the in-root DB startup just created for a fresh mirror root
        // and silently relocate it to external state. Internal restarts have
        // no startup layout and re-resolve per session.
        let resolved = match self.initial_layout.take() {
            Some(layout) => Ok(layout),
            None => layout::resolve_session_layout(&self.request.root),
        };
        let mut layout = match resolved {
            Ok(mut layout) => {
                // The runtime already resolved this session's mode (including
                // the persisted switch); the layout resolver only defaults a
                // brand-new root. Keep the session request authoritative.
                layout.effective_mode = self.request.mode;
                layout
            }
            Err(error) => {
                let message = format!(
                    "resolve layout for {}: {error}",
                    self.request.root.display()
                );
                control.emit_legacy(LegacyUpdate::failed(message.clone()));
                return SessionExit::Failed(message);
            }
        };

        // Match the Go backend: report a just-adopted legacy state DB as soon
        // as the session's layout is known, before the FUSE probe/mount and
        // before `EngineStarted`. The flag is only true for the resolution
        // that actually adopted; later sessions open the external DB and never
        // repeat this notice.
        if layout.adopted_legacy_db {
            control.emit_legacy(LegacyUpdate::layout_migrated());
        }

        // Probe FUSE BEFORE building the engine: the session consumes the
        // sidecar's single notification stream, so a post-hoc fallback would
        // be deaf to remote events. Probe failure downgrades THIS session to
        // mirror; the persisted mode stays placeholders. This is the same
        // throwaway served-mount probe the Go backend performs (M3.4).
        if placeholders && !self.fuse_available() {
            eprintln!("pds-engine: FUSE unavailable; running mirror mode for this session");
            control.emit_legacy(LegacyUpdate::mount_unavailable(
                "FUSE is not available on this system",
            ));
            placeholders = false;
            // The persisted setting stays placeholders; only this session
            // runs as a real mirror. Conversion below therefore moves any
            // existing backing content back into the sync root.
            layout.effective_mode = SyncMode::Mirror;
        }

        let db = match StateDb::open(&layout.db_path) {
            Ok(db) => db,
            Err(error) => {
                let message = format!("open state db: {error}");
                control.emit_legacy(LegacyUpdate::failed(message.clone()));
                return SessionExit::Failed(message);
            }
        };

        // Move existing content between the mirror layout and the external
        // backing cache before the session scans/mounts. Direction-aware and
        // idempotent; a failure leaves content for the normal sync machinery.
        if let Err(error) = layout::convert_layout_for_session(&db, &layout) {
            eprintln!("pds-engine: layout conversion: {error}");
        }

        // The runtime owns the process's real notification stream; this value
        // is a session lease. Move it into the hub for the blocking bootstrap
        // phase and later hand it to the actor. Dropping the lease at teardown
        // cannot close or replace the sidecar's reader.
        let hub = NotificationHub::new(notifications);

        let content_root = if placeholders {
            layout.backing_dir.clone()
        } else {
            layout.root.clone()
        };
        let store = Arc::new(Store::new());
        let gateway = SidecarGateway::new(self.client.clone(), content_root.clone(), db.clone());
        let manual_downloads = Arc::new(Mutex::new(std::collections::VecDeque::new()));
        let actions = Box::new(MirrorActions::new(Arc::clone(&manual_downloads)));
        let seams = BootstrapSeams::new(
            self.client.clone(),
            Arc::clone(&hub),
            db.clone(),
            content_root,
        );
        let mut local = build_local_engine(
            self.client.clone(),
            db.clone(),
            layout.root.clone(),
            layout.effective_mode,
            Some(layout.backing_dir.clone()),
            // The mounted root is served through the Store; watching it would
            // re-ingest every placeholder event as a local upload.
            !placeholders,
            None,
            seams,
            actions,
        );
        local.set_activity_sink(Arc::clone(&self.activity_sink));
        local.set_activity_notify(Arc::clone(&self.activity_notify));
        let mut workflows = MirrorWorkflows::new(
            local,
            db,
            Arc::clone(&store),
            gateway,
            Arc::clone(&self.projection),
            Arc::clone(&self.activity_sink),
            Arc::clone(&self.activity_notify),
            Arc::clone(&manual_downloads),
        );
        workflows.set_cache_cap_hint(self.request.cache_cap);
        if placeholders {
            workflows =
                workflows.enable_placeholders(layout.backing_dir.clone(), self.request.cache_cap);
        }

        let shutdown = control.shutdown_token();
        let mut request_exit: Option<SessionExit> = None;
        let bootstrap = {
            let bootstrap = workflows.bootstrap();
            tokio::pin!(bootstrap);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {
                        request_exit = Some(SessionExit::Quit);
                        break None;
                    }
                    command = commands.recv() => match command {
                        None | Some(EngineCommand::Shutdown) => {
                            request_exit = Some(SessionExit::Quit);
                            break None;
                        }
                        Some(EngineCommand::SignOut) => {
                            request_exit = Some(SessionExit::SignOut);
                            break None;
                        }
                        Some(EngineCommand::SetMode(mode)) => {
                            request_exit = Some(SessionExit::ModeSwitch(to_layout_mode(mode)));
                            break None;
                        }
                        Some(_) => {}
                    },
                    result = &mut bootstrap => break Some(result),
                }
            }
        };
        if let Some(exit) = request_exit {
            let _ = tokio::time::timeout(WORKFLOWS_SHUTDOWN_GRACE, workflows.shutdown()).await;
            return exit;
        }
        let bootstrap = bootstrap.expect("bootstrap produced an outcome");
        if let Err(error) = bootstrap {
            let message = format!("engine bootstrap failed: {error}");
            control.emit_legacy(LegacyUpdate::failed(message.clone()));
            return SessionExit::Failed(message);
        }

        // The snapshot was published by bootstrap. Only now may the real view
        // go up and the engine claim `EngineStarted`.
        if placeholders {
            let proxy_dir = layout.state_dir.join("mount");
            if let Err(error) = std::fs::create_dir_all(&proxy_dir) {
                let message = format!("prepare mount state proxy {}: {error}", proxy_dir.display());
                control.emit_legacy(LegacyUpdate::failed(message.clone()));
                let _ = tokio::time::timeout(WORKFLOWS_SHUTDOWN_GRACE, workflows.shutdown()).await;
                return SessionExit::Failed(message);
            }
            let filesystem = PdsFs::new(Arc::clone(&store), proxy_dir, layout.backing_dir.clone());
            #[cfg(test)]
            let mounted = if let Some(hook) = &self.hooks.mount {
                hook(&layout.root)
            } else if let Some(hook) = &self.hooks.mount_error {
                Err(hook())
            } else {
                vfs::mount(filesystem, &layout.root, &MountOptions::default())
                    .map(SessionMount::Real)
            };
            #[cfg(not(test))]
            let mounted = vfs::mount(filesystem, &layout.root, &MountOptions::default())
                .map(SessionMount::Real);
            match mounted {
                Ok(handle) => self.mount = Some(handle),
                Err(error) => {
                    // The probe already passed, so the mount itself failed
                    // (for example a concurrent mount appeared in between).
                    // Match the Go backend: refine the notice with a fresh
                    // preflight and tear down without claiming success.
                    let failure = match vfs::ensure_placeholder_mountpoint(
                        &layout.root,
                        Duration::from_secs(1),
                    ) {
                        Err(perr) => perr.to_string(),
                        Ok(()) => error.to_string(),
                    };
                    eprintln!(
                        "pds-engine: placeholder mount failed after the FUSE probe: {failure}"
                    );
                    control.emit_legacy(LegacyUpdate::mount_unavailable(failure));
                    let _ =
                        tokio::time::timeout(WORKFLOWS_SHUTDOWN_GRACE, workflows.shutdown()).await;
                    return SessionExit::Quit;
                }
            }
        }
        control.emit_legacy(LegacyUpdate::engine_started());
        // Match the Go backend's startup projection: the activity pump is
        // started first and drains bootstrap records (for example the reserved
        // `.pds`/`.pds-vfs-backing` skips) before the inbox and status pumps
        // publish their initial frames. The readiness gate is opened only
        // after those records and the initial inbox are on the wire, so a
        // pre-start projection can never race ahead of `EngineStarted`.
        let (watcher_rx, activity_sink) = (workflows.take_watcher_receiver(), workflows.activity());
        self.emit_activity(control, workflows.drain_activity());
        control.emit_legacy(inbox_update(&self.projection.inbox()));
        self.projection.mark_started();
        if let Some(status) = self.projection.status() {
            control.emit_legacy(status_update(&status));
        }

        // Forward the stream to the actor over a bounded, lossless channel.
        let (notification_tx, notification_rx) = mpsc::channel::<Notification>(64);
        let (stream, backlog) = hub.take().await;
        let forward_cancel = Cancellation::new();
        let forwarder = stream.map(|mut stream| {
            let forward_cancel = forward_cancel.clone();
            tokio::spawn(async move {
                for notification in backlog {
                    if notification_tx.send(notification).await.is_err() {
                        return;
                    }
                }
                loop {
                    tokio::select! {
                        biased;
                        _ = forward_cancel.cancelled() => return,
                        notification = stream.recv() => match notification {
                            Some(notification) => {
                                if notification_tx.send(notification).await.is_err() {
                                    return;
                                }
                            }
                            None => return,
                        }
                    }
                }
            })
        });

        let config = EngineConfig {
            command_capacity: crate::engine::DEFAULT_COMMAND_CAPACITY,
            reply_timeout: Duration::from_secs(30),
            cache_cap: self.request.cache_cap,
        };
        let (engine, handle, gate) = Engine::new(
            workflows,
            Inputs::<LocalBatch>::new(notification_rx, watcher_rx)
                .with_store_wake(StoreWake::from_notifier(store.notifier())),
            config,
        );
        // Bootstrap (and the optional mount) completed; latch readiness now
        // that the actor exists.
        gate.mark_ready();

        let mut actor = tokio::spawn(engine.run());
        let (activity_sink, activity_notify) = activity_sink;
        let mut decided: Option<SessionExit> = None;

        while decided.is_none() {
            tokio::select! {
                biased;
                _ = shutdown.cancelled() => {
                    // Cancellation is non-blocking: the actor may be wedged
                    // in a long sidecar RPC, and shutdown must not queue
                    // behind a bounded command channel. Release any FUSE
                    // hydration wait before waiting on / unmounting.
                    crate::vfs::fs::cancel_hydration_waits(&store);
                    handle.cancel();
                    decided = Some(SessionExit::Quit);
                }
                command = commands.recv() => match command {
                    None | Some(EngineCommand::Shutdown) => {
                        crate::vfs::fs::cancel_hydration_waits(&store);
                        handle.cancel();
                        decided = Some(SessionExit::Quit);
                    }
                    Some(EngineCommand::SignOut) => {
                        crate::vfs::fs::cancel_hydration_waits(&store);
                        handle.cancel();
                        decided = Some(SessionExit::SignOut);
                    }
                    Some(EngineCommand::SetMode(mode)) => {
                        crate::vfs::fs::cancel_hydration_waits(&store);
                        handle.cancel();
                        decided = Some(SessionExit::ModeSwitch(to_layout_mode(mode)));
                    }
                    Some(EngineCommand::Pause) => {
                        if let Err(error) = handle.pause().await {
                            eprintln!("pds-engine: pause: {error}");
                        }
                    }
                    Some(EngineCommand::Resume) => {
                        if let Err(error) = handle.resume().await {
                            eprintln!("pds-engine: resume: {error}");
                        }
                    }
                    Some(EngineCommand::SetCacheCap(cap)) => {
                        if let Err(error) = handle.set_cache_cap(cap).await {
                            eprintln!("pds-engine: set cache cap: {error}");
                        }
                    }
                    Some(EngineCommand::RetryUpload(path)) => {
                        if let Err(error) = handle.retry_upload(path).await {
                            eprintln!("pds-engine: retry upload: {error}");
                        }
                    }
                    Some(EngineCommand::DeleteLocal(path)) => {
                        if let Err(error) = handle.delete_local(path).await {
                            eprintln!("pds-engine: delete local file: {error}");
                        }
                    }
                    Some(EngineCommand::StartLogin) => {}
                },
                _ = activity_notify.notified() => {
                    let records = std::mem::take(
                        &mut *activity_sink
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()),
                    );
                    self.emit_activity(control, records);
                }
                result = &mut actor => {
                    decided = Some(match result {
                        Ok(exit) => map_exit(exit),
                        Err(error) => SessionExit::Failed(format!("engine actor failed: {error}")),
                    });
                }
            }
        }

        let decided = decided.unwrap_or(SessionExit::Quit);
        forward_cancel.cancel();
        if let Some(forwarder) = forwarder {
            // A forwarder blocked on a full channel whose actor is wedged
            // must not extend shutdown. Nothing it could deliver after this
            // point is useful: the session is stopping.
            forwarder.abort();
            let _ = forwarder.await;
        }
        // Make sure the actor observed the stop and flushed its shutdown hook.
        // The actor may be inside `drive.events.stop` (30-second RPC) or a long
        // workflow, so wait briefly and then abandon it; teardown below owns
        // the mount and the process-level cleanup still runs.
        if !actor.is_finished() {
            match tokio::time::timeout(ACTOR_SHUTDOWN_GRACE, &mut actor).await {
                Ok(_) => {}
                Err(_) => {
                    eprintln!(
                        "pds-engine: actor did not stop within {ACTOR_SHUTDOWN_GRACE:?}; aborting"
                    );
                    actor.abort();
                    let _ = actor.await;
                }
            }
        }
        let records = std::mem::take(
            &mut *activity_sink
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        self.emit_activity(control, records);
        decided
    }

    async fn teardown(&mut self, _control: &SessionControl) -> Result<(), String> {
        // The actor's shutdown hook already stopped the event stream and
        // watcher; the mount is still held here so sign-out, mode switch, and
        // quit all unmount before the runtime logs out or exits.
        let Some(handle) = self.mount.take() else {
            return Ok(());
        };
        let mountpoint = handle.mountpoint().to_path_buf();
        match handle.unmount_within(UNMOUNT_GRACE) {
            Ok(()) => Ok(()),
            Err(error) => {
                // Match the Go backend: ANY normal unmount failure terminates
                // the session loop, even when the bounded lazy detach succeeds.
                // Continuing would let sign-out or a mode switch proceed over
                // an old live mount.
                let mut failure = format!(
                    "unmount placeholder view at {}: {error}",
                    mountpoint.display()
                );
                eprintln!("pds-engine: {failure}");
                // A busy mount must never outlive the engine/sidecar. The
                // lazy detach is the same fallback the app surfaces to users
                // and is bounded so shutdown stays inside the adapter's
                // five-second window.
                #[cfg(test)]
                let lazy = if let Some(hook) = &self.hooks.lazy_unmount {
                    hook(&mountpoint)
                } else {
                    vfs::lazy_unmount(&mountpoint, LAZY_UNMOUNT_GRACE)
                };
                #[cfg(not(test))]
                let lazy = vfs::lazy_unmount(&mountpoint, LAZY_UNMOUNT_GRACE);
                match lazy {
                    Ok(()) => eprintln!(
                        "pds-engine: normal unmount failed; lazy unmount {} succeeded",
                        mountpoint.display()
                    ),
                    Err(fallback) => {
                        eprintln!(
                            "pds-engine: lazy unmount {} failed: {fallback}",
                            mountpoint.display()
                        );
                        failure = format!("{failure}; lazy unmount failed: {fallback}");
                    }
                }
                Err(failure)
            }
        }
    }
}

fn map_exit(exit: Exit) -> SessionExit {
    match exit.reason {
        ShutdownReason::ShutdownCommand
        | ShutdownReason::Cancelled
        | ShutdownReason::HandlesDropped => SessionExit::Quit,
        ShutdownReason::SidecarClosed => SessionExit::Failed("sidecar connection lost".to_owned()),
        ShutdownReason::Fatal => SessionExit::Failed(
            exit.error
                .map(|error| error.to_string())
                .unwrap_or_else(|| "engine failed".to_owned()),
        ),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        control::{ControlConfig, ControlServer},
        domain::test_support::EnvScope,
        runtime::test_support::ControlClient,
        runtime::{RuntimeConfig, SidecarShutdown},
        sidecar::mock::Mock,
    };
    use std::{
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::{Duration, Instant},
    };

    const WAIT: Duration = Duration::from_secs(15);

    fn count(value: &serde_json::Value) -> i64 {
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|raw| raw.parse().ok()))
            .unwrap_or(0)
    }

    async fn wait_status(
        client: &mut ControlClient,
        predicate: impl Fn(serde_json::Value) -> bool,
    ) {
        let deadline = Instant::now() + WAIT;
        loop {
            let snapshot = client.hello().await;
            if snapshot["status"]
                .as_object()
                .is_some_and(|status| predicate(serde_json::Value::Object(status.clone())))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for status: {snapshot}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_snapshot(
        client: &mut ControlClient,
        what: &str,
        mut predicate: impl FnMut(&serde_json::Value) -> bool,
    ) -> serde_json::Value {
        let deadline = Instant::now() + WAIT;
        loop {
            let snapshot = client.hello().await;
            if predicate(&snapshot) {
                return snapshot;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {what}: {snapshot}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn seq(snapshot: &serde_json::Value) -> u64 {
        snapshot["seq"]
            .as_str()
            .unwrap_or_default()
            .parse()
            .unwrap_or(0)
    }

    fn write_script(dir: &std::path::Path, script: &str) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("fake-sidecar.js");
        std::fs::write(&path, script).expect("write fake sidecar");
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&path, permissions).unwrap();
        path
    }

    async fn spawn_node_sidecar(
        script: &std::path::Path,
        pid_file: &std::path::Path,
    ) -> (
        crate::sidecar::SidecarClient,
        crate::sidecar::NotificationStream,
        SidecarShutdown,
    ) {
        let args = vec![
            script.to_string_lossy().into_owned(),
            pid_file.to_string_lossy().into_owned(),
        ];
        let spawned =
            crate::sidecar::spawn::spawn_sidecar_process(std::ffi::OsStr::new("node"), &args, None)
                .await
                .expect("spawn fake sidecar");
        let crate::sidecar::spawn::SpawnedSidecar {
            client,
            notifications,
            child,
        } = spawned;
        let (dummy_tx, dummy_rx) = mpsc::channel(1);
        let owned = crate::sidecar::spawn::SpawnedSidecar {
            client: client.clone(),
            notifications: dummy_rx,
            child,
        };
        let shutdown = SidecarShutdown::new(move || {
            drop(dummy_tx);
            Box::pin(async move {
                owned.shutdown().await;
            })
        });
        (client, notifications, shutdown)
    }

    async fn wait_for_pid(path: &std::path::Path) -> u32 {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Ok(raw) = std::fs::read_to_string(path)
                && let Ok(pid) = raw.trim().parse::<u32>()
            {
                return pid;
            }
            assert!(Instant::now() < deadline, "sidecar pid file never appeared");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn assert_pid_gone(pid: u32) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::path::Path::new(&format!("/proc/{pid}")).exists() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}")).exists(),
            "sidecar process {pid} survived engine shutdown"
        );
    }

    const RESTART_SIDECAR: &str = r#"#!/usr/bin/env node
const fs = require('fs');
const readline = require('readline');
const crypto = require('crypto');

const pidFile = process.argv[2];
fs.writeFileSync(pidFile, String(process.pid));
const logoutMarker = pidFile + '.logout';

const send = (object) => process.stdout.write(JSON.stringify(object) + '\n');
const ok = (id, result = {}) => send({ jsonrpc: '2.0', id, result });
const notify = (method, params) => send({ jsonrpc: '2.0', method, params });
const sha1 = (text) => crypto.createHash('sha1').update(text).digest('hex');

let loggedIn = true;
let nextNode = 500;
let eventsStarts = 0;
const nodes = {
  root: { uid: 'root', parentUid: null, name: '', type: 'folder', size: null, mtime: 1700000000, sha1: null },
  hello: { uid: 'node-hello', parentUid: 'root', name: 'hello.txt', type: 'file', size: 11, mtime: 1700000000, sha1: sha1('hello drive'), content: 'hello drive' },
};

const publicNode = (node) => ({
  uid: node.uid, parentUid: node.parentUid, name: node.name, type: node.type,
  size: node.size, mtime: node.mtime, sha1: node.sha1, treeEventScopeId: 'scope-restart',
});
const findUid = (uid) => Object.values(nodes).find((node) => node.uid === uid);
const children = (parentUid) => Object.values(nodes).filter((node) => node.parentUid === parentUid);

function handle(line) {
  let request;
  try { request = JSON.parse(line); } catch { return; }
  if (request.id === undefined) return;
  const id = request.id;
  const params = request.params || {};
  switch (request.method) {
    case 'auth.status':
      ok(id, { loggedIn, email: loggedIn ? 'restart@example.invalid' : null });
      break;
    case 'auth.logout':
      loggedIn = false;
      fs.appendFileSync(logoutMarker, 'logout\n');
      setTimeout(() => ok(id, {}), 25);
      break;
    case 'auth.loginFork':
      loggedIn = true;
      notify('auth.signInUrl', { url: 'https://account.example/login', userCode: 'RESTART' });
      setTimeout(() => ok(id, { email: 'restart@example.invalid' }), 100);
      break;
    case 'drive.getRoot':
      ok(id, publicNode(nodes.root));
      break;
    case 'drive.listChildren':
      ok(id, { nodes: children(params.parentUid).map(publicNode) });
      break;
    case 'drive.getNode': {
      const node = findUid(params.uid);
      if (!node) send({ jsonrpc: '2.0', id, error: { code: -32602, message: 'no such node' } });
      else ok(id, publicNode(node));
      break;
    }
    case 'drive.getAvailableName':
      ok(id, { name: params.name });
      break;
    case 'drive.download': {
      const node = findUid(params.nodeUid);
      fs.mkdirSync(require('path').dirname(params.path), { recursive: true });
      fs.writeFileSync(params.path, node && node.content || '');
      ok(id, { transferId: 'download-' + id });
      notify('transfer.done', { transferId: 'download-' + id });
      break;
    }
    case 'drive.events.start':
      eventsStarts += 1;
      ok(id, {});
      notify('drive.event', { scopeId: 'scope-restart', eventId: 'fast-' + eventsStarts, type: 'fast_forward' });
      if (eventsStarts === 2) {
        setTimeout(() => {
          const node = { uid: 'node-after-restart', parentUid: 'root', name: 'after-restart.txt', type: 'file', size: 16, mtime: 1700000000, sha1: sha1('after the restart'), content: 'after the restart' };
          nodes[node.uid] = node;
          notify('drive.event', { scopeId: 'scope-restart', eventId: 'evt-after-restart', type: 'node_created', nodeUid: node.uid, parentNodeUid: 'root' });
        }, 150);
      }
      break;
    case 'drive.events.stop':
    case 'transfer.pause':
    case 'transfer.resume':
    case 'transfer.cancel':
      ok(id, {});
      break;
    default:
      send({ jsonrpc: '2.0', id, error: { code: -32601, message: 'method not found' } });
  }
}

const lines = readline.createInterface({ input: process.stdin });
lines.on('line', handle);
lines.on('close', () => process.exit(0));
"#;

    const LOGIN_HANG_SIDECAR: &str = r#"#!/usr/bin/env node
const fs = require('fs');
const readline = require('readline');

fs.writeFileSync(process.argv[2], String(process.pid));
const send = (object) => process.stdout.write(JSON.stringify(object) + '\n');

function handle(line) {
  let request;
  try { request = JSON.parse(line); } catch { return; }
  if (request.id === undefined) return;
  switch (request.method) {
    case 'auth.status':
      send({ jsonrpc: '2.0', id: request.id, result: { loggedIn: false, email: null } });
      break;
    case 'auth.loginFork':
      send({
        jsonrpc: '2.0',
        method: 'auth.signInUrl',
        params: { url: 'https://account.example/login', userCode: 'HANG' },
      });
      // Deliberately never answer: shutdown must cancel this login.
      break;
    default:
      send({ jsonrpc: '2.0', id: request.id, result: {} });
  }
}

const lines = readline.createInterface({ input: process.stdin });
lines.on('line', handle);
lines.on('close', () => process.exit(0));
"#;

    const EOF_SIDECAR: &str = r#"#!/usr/bin/env node
const fs = require('fs');
const readline = require('readline');
const crypto = require('crypto');

fs.writeFileSync(process.argv[2], String(process.pid));
const send = (object) => process.stdout.write(JSON.stringify(object) + '\n');
const ok = (id, result = {}) => send({ jsonrpc: '2.0', id, result });
const sha1 = (text) => crypto.createHash('sha1').update(text).digest('hex');

const nodes = {
  root: { uid: 'root', parentUid: null, name: '', type: 'folder', size: null, mtime: 1700000000, sha1: null },
  hello: { uid: 'node-hello', parentUid: 'root', name: 'hello.txt', type: 'file', size: 11, mtime: 1700000000, sha1: sha1('hello drive'), content: 'hello drive' },
};
const publicNode = (node) => ({
  uid: node.uid, parentUid: node.parentUid, name: node.name, type: node.type,
  size: node.size, mtime: node.mtime, sha1: node.sha1, treeEventScopeId: 'scope-eof',
});

function handle(line) {
  let request;
  try { request = JSON.parse(line); } catch { return; }
  if (request.id === undefined) return;
  const params = request.params || {};
  switch (request.method) {
    case 'auth.status':
      ok(request.id, { loggedIn: true, email: 'eof@example.invalid' });
      break;
    case 'drive.getRoot':
      ok(request.id, publicNode(nodes.root));
      break;
    case 'drive.listChildren':
      ok(request.id, { nodes: Object.values(nodes).filter((node) => node.parentUid === params.parentUid).map(publicNode) });
      break;
    case 'drive.getNode':
      ok(request.id, publicNode(nodes.hello));
      break;
    case 'drive.download':
      fs.mkdirSync(require('path').dirname(params.path), { recursive: true });
      fs.writeFileSync(params.path, 'hello drive');
      ok(request.id, { transferId: 'download-' + request.id });
      send({ jsonrpc: '2.0', method: 'transfer.done', params: { transferId: 'download-' + request.id } });
      break;
    case 'drive.events.start':
      ok(request.id, {});
      setTimeout(() => process.exit(0), 50);
      break;
    default:
      ok(request.id, {});
  }
}

const lines = readline.createInterface({ input: process.stdin });
lines.on('line', handle);
lines.on('close', () => process.exit(0));
"#;

    async fn normal_unmount_failure_stops_the_session(lazy_error: Option<&'static str>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let lazy_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&lazy_calls);
        let lazy_message = lazy_error.map(str::to_owned);
        let hooks = MirrorHooks {
            preflight: Some(Arc::new(|_, _| Ok(()))),
            probe: Some(Arc::new(|| true)),
            mount: Some(Arc::new(|mountpoint: &Path| {
                Ok(SessionMount::Fake {
                    mountpoint: mountpoint.to_path_buf(),
                    unmount: Arc::new(|| Err(std::io::Error::other("normal unmount busy"))),
                })
            })),
            lazy_unmount: Some(Arc::new(move |_mountpoint| {
                calls.fetch_add(1, Ordering::SeqCst);
                match &lazy_message {
                    Some(message) => Err(std::io::Error::other(message.clone())),
                    None => Ok(()),
                }
            })),
            ..MirrorHooks::default()
        };
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Placeholders,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            MirrorFactory::new(client).with_hooks(hooks),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        wait_snapshot(&mut control_client, "placeholder engine", |snapshot| {
            snapshot["lifecycle"]["engine_started"].as_bool() == Some(true)
        })
        .await;
        // Drain the startup broadcasts so a later EngineStarted can only come
        // from an illegal restart. Status pumps keep broadcasting, so bound
        // the drain by time rather than waiting for an empty stream.
        let drain_until = Instant::now() + Duration::from_millis(200);
        while Instant::now() < drain_until {
            let _ = control_client.next(Duration::from_millis(25)).await;
        }

        control_client
            .send(r#"{"cmd":"SetMode","mode":"mirror"}"#)
            .await;

        let deadline = Instant::now() + WAIT;
        let mut restarts = 0;
        let mut mode_switched = false;
        let mut failure: Option<String> = None;
        let mut exited = false;
        while Instant::now() < deadline {
            let Some(update) = control_client.next(Duration::from_secs(1)).await else {
                continue;
            };
            match update["update"].as_str() {
                Some("EngineStarted") => restarts += 1,
                Some("ModeSwitched") => mode_switched = true,
                Some("Failed") => {
                    failure = update["error"].as_str().map(str::to_owned);
                }
                Some("Exited") => {
                    exited = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(exited, "unmount failure did not stop the engine");
        assert_eq!(restarts, 0, "the session restarted over a failed unmount");
        assert!(
            !mode_switched,
            "the runtime reported a mode switch despite the failed unmount"
        );
        let failure = failure.expect("no Failed update after the failed unmount");
        assert!(
            failure.contains("normal unmount busy"),
            "Failed did not carry the normal unmount error: {failure}"
        );
        if let Some(lazy) = lazy_error {
            assert!(
                failure.contains(lazy),
                "Failed did not carry the lazy fallback error: {failure}"
            );
        }
        assert_eq!(
            lazy_calls.load(Ordering::SeqCst),
            1,
            "the bounded lazy detach fallback was not attempted exactly once"
        );

        let result = tokio::time::timeout(Duration::from_secs(5), runtime).await;
        assert!(matches!(result, Ok(Ok(Ok(())))), "runtime join: {result:?}");
        assert!(!socket.exists(), "control socket must be removed");
    }

    #[tokio::test]
    async fn normal_unmount_failure_with_lazy_success_stops_the_session() {
        normal_unmount_failure_stops_the_session(None).await;
    }

    #[tokio::test]
    async fn normal_unmount_failure_with_lazy_failure_stops_the_session() {
        normal_unmount_failure_stops_the_session(Some("lazy helper denied")).await;
    }

    #[tokio::test]
    async fn mirror_session_bootstraps_uploads_syncs_remote_and_shuts_down() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let mock = Mock::new();
        let (client, notifications, handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let shutdowns = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&shutdowns);
        let sidecar = SidecarShutdown::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        });
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            sidecar,
            Some(root_lock),
            MirrorFactory::new(client),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let deadline = Instant::now() + WAIT;
        loop {
            let snapshot = control_client.hello().await;
            if snapshot["lifecycle"]["engine_started"].as_bool() == Some(true) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "engine never started: {snapshot}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        wait_status(&mut control_client, |status| {
            count(&status["synced_nodes"]) >= 2
        })
        .await;

        // Local write -> two-phase upload through the actor.
        std::fs::write(root.join("local.txt"), b"from the session").unwrap();
        let deadline = Instant::now() + WAIT;
        loop {
            if handle.find_uid("root", "local.txt").is_some() {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "local upload never reached the sidecar"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        wait_status(&mut control_client, |status| {
            count(&status["dirty_nodes"]) == 0 && count(&status["synced_nodes"]) >= 3
        })
        .await;

        // Remote event -> download through the actor's transfer state machine.
        handle.remote_create_file("root", "remote.txt", b"from the sidecar");
        let deadline = Instant::now() + WAIT;
        while !root.join("remote.txt").exists() {
            assert!(Instant::now() < deadline, "remote event never downloaded");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            std::fs::read(root.join("remote.txt")).unwrap(),
            b"from the sidecar"
        );

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), runtime).await;
        assert_eq!(shutdowns.load(Ordering::SeqCst), 1);
        assert!(!socket.exists(), "control socket must be removed");
    }

    #[tokio::test]
    async fn startup_pre_resolved_layout_keeps_fresh_mirror_state_in_root() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.set("PDS_SYNC_MODE", "mirror");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        // This is what main does before spawning the sidecar: resolve and
        // prepare exactly once, then hand the layout to the first session.
        let initial = layout::resolve_session_layout(&root).expect("startup layout");
        assert!(
            !initial.use_external,
            "a fresh mirror root must select the in-root layout"
        );
        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            MirrorFactory::new(client).with_initial_layout(initial),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        wait_snapshot(&mut control_client, "mirror engine", |snapshot| {
            snapshot["lifecycle"]["engine_started"].as_bool() == Some(true)
        })
        .await;

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), runtime).await;

        let canonical = std::fs::canonicalize(&root).expect("canonical root");
        let in_root_db = canonical.join(".pds").join("state.db");
        let external_db = layout::engine_state_dir(&canonical).join("state.db");
        assert!(
            in_root_db.is_file(),
            "fresh mirror startup must keep its DB at {}",
            in_root_db.display()
        );
        assert!(
            !external_db.exists(),
            "startup re-resolved/adopted the DB into external state {}",
            external_db.display()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placeholder_session_mounts_hydrates_and_unmounts() {
        if let Some(reason) = crate::vfs::mount::fuse_environment_reason() {
            eprintln!("SKIP placeholder_session_mounts_hydrates_and_unmounts: {reason}");
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Placeholders,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            MirrorFactory::new(client),
        ));
        let mut control_client = ControlClient::connect(&socket).await;
        let deadline = Instant::now() + WAIT;
        loop {
            let snapshot = control_client.hello().await;
            if snapshot["lifecycle"]["engine_started"].as_bool() == Some(true) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "engine never started: {snapshot}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            crate::vfs::mount::mountpoint_state(&root, Duration::from_millis(200)).is_mounted(),
            "placeholder root must be a live FUSE mount"
        );

        // A read through the real mount hydrates the placeholder.
        assert_eq!(
            std::fs::read(root.join("hello.txt")).expect("read through mount"),
            b"hello drive"
        );

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let _ = tokio::time::timeout(Duration::from_secs(10), runtime).await;
        assert_eq!(
            crate::vfs::mount::mountpoint_state(&root, Duration::from_millis(200)),
            crate::vfs::MountState::Free,
            "teardown must unmount before the process exits"
        );
        assert!(!socket.exists(), "control socket must be removed");
    }

    #[tokio::test]
    async fn mirror_sign_out_and_re_login_keep_one_process_and_stream() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let pid_file = dir.path().join("fake-sidecar.pid");
        let logout_marker = dir.path().join("fake-sidecar.pid.logout");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let script = write_script(dir.path(), RESTART_SIDECAR);
        let (client, notifications, sidecar) = spawn_node_sidecar(&script, &pid_file).await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let mut runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            sidecar,
            Some(root_lock),
            MirrorFactory::new(client),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let first = wait_snapshot(&mut control_client, "first engine", |snapshot| {
            snapshot["lifecycle"]["engine_started"].as_bool() == Some(true)
        })
        .await;
        let instance = first["instance"].as_str().unwrap().to_owned();
        let seq_before = seq(&first);
        let pid = wait_for_pid(&pid_file).await;

        control_client.send(r#"{"cmd":"SignOut"}"#).await;
        control_client.wait_for("SignedOut", WAIT).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !runtime.is_finished(),
            "sign-out must not terminate the engine process"
        );
        assert!(socket.exists(), "sign-out must keep the control socket");
        assert!(
            logout_marker.exists(),
            "auth.logout must complete before SignedOut is emitted"
        );
        wait_snapshot(&mut control_client, "signed-out gate", |snapshot| {
            snapshot["auth"]["state"] == "signed_out"
        })
        .await;

        control_client.send(r#"{"cmd":"StartLogin"}"#).await;
        control_client.wait_for("LoginStarted", WAIT).await;
        let url = control_client.wait_for("LoginUrl", WAIT).await;
        assert_eq!(url["user_code"], "RESTART");
        control_client.wait_for("AuthOk", WAIT).await;
        control_client.wait_for("EngineStarted", WAIT).await;
        wait_snapshot(&mut control_client, "re-login engine", |snapshot| {
            snapshot["lifecycle"]["engine_started"].as_bool() == Some(true)
                && snapshot["auth"]["state"] == "signed_in"
        })
        .await;

        // The restarted session must still consume Drive events from the same
        // process-owned stream. The fake sidecar emits this node on its second
        // `drive.events.start` call.
        let deadline = Instant::now() + WAIT;
        while !root.join("after-restart.txt").exists() {
            assert!(
                Instant::now() < deadline,
                "Drive event after re-login was never applied"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            std::fs::read_to_string(root.join("after-restart.txt")).unwrap(),
            "after the restart"
        );

        let after = control_client.hello().await;
        assert_eq!(
            after["instance"], instance,
            "internal restarts must keep the process instance"
        );
        assert!(
            seq(&after) > seq_before,
            "sequence must advance monotonically across sign-out and re-login"
        );

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let result = tokio::time::timeout(Duration::from_secs(10), &mut runtime).await;
        assert!(matches!(result, Ok(Ok(Ok(())))), "runtime join: {result:?}");
        assert!(!socket.exists(), "control socket must be removed");
        assert_pid_gone(pid).await;
    }

    #[tokio::test]
    async fn mirror_mode_switch_restarts_without_exiting_or_losing_notifications() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let pid_file = dir.path().join("fake-sidecar.pid");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let script = write_script(dir.path(), RESTART_SIDECAR);
        let (client, notifications, sidecar) = spawn_node_sidecar(&script, &pid_file).await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let mut runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            sidecar,
            Some(root_lock),
            MirrorFactory::new(client),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let first = wait_snapshot(&mut control_client, "first engine", |snapshot| {
            snapshot["lifecycle"]["engine_started"].as_bool() == Some(true)
        })
        .await;
        let instance = first["instance"].as_str().unwrap().to_owned();
        let seq_before = seq(&first);
        let pid = wait_for_pid(&pid_file).await;

        control_client
            .send(r#"{"cmd":"SetMode","mode":"mirror"}"#)
            .await;
        let switched = control_client.wait_for("ModeSwitched", WAIT).await;
        assert_eq!(switched["mode"], "mirror");
        control_client.wait_for("AuthOk", WAIT).await;
        control_client.wait_for("EngineStarted", WAIT).await;
        wait_snapshot(&mut control_client, "restarted engine", |snapshot| {
            snapshot["lifecycle"]["engine_started"].as_bool() == Some(true)
        })
        .await;
        assert!(
            !runtime.is_finished(),
            "mode switch must not terminate the engine process"
        );

        // Notifications after the restart still reach the new actor. The fake
        // sidecar emits this node on its second `drive.events.start` call.
        let deadline = Instant::now() + WAIT;
        while !root.join("after-restart.txt").exists() {
            assert!(
                Instant::now() < deadline,
                "Drive event after mode switch was never applied"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let after = control_client.hello().await;
        assert_eq!(
            after["instance"], instance,
            "mode switch must keep the process instance"
        );
        assert!(
            seq(&after) > seq_before,
            "sequence must advance monotonically across mode switch"
        );

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let result = tokio::time::timeout(Duration::from_secs(10), &mut runtime).await;
        assert!(matches!(result, Ok(Ok(Ok(())))), "runtime join: {result:?}");
        assert!(!socket.exists(), "control socket must be removed");
        assert_pid_gone(pid).await;
    }

    #[tokio::test]
    async fn mirror_shutdown_during_login_cancels_and_reaps_the_sidecar() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let pid_file = dir.path().join("fake-sidecar.pid");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let script = write_script(dir.path(), LOGIN_HANG_SIDECAR);
        let (client, notifications, sidecar) = spawn_node_sidecar(&script, &pid_file).await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            sidecar,
            Some(root_lock),
            MirrorFactory::new(client),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        wait_snapshot(&mut control_client, "login gate", |snapshot| {
            snapshot["auth"]["state"] == "signed_out"
        })
        .await;
        let pid = wait_for_pid(&pid_file).await;

        control_client.send(r#"{"cmd":"StartLogin"}"#).await;
        control_client.wait_for("LoginStarted", WAIT).await;
        let url = control_client.wait_for("LoginUrl", WAIT).await;
        assert_eq!(url["user_code"], "HANG");

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let result = tokio::time::timeout(Duration::from_secs(10), runtime).await;
        assert!(matches!(result, Ok(Ok(Ok(())))), "runtime join: {result:?}");
        assert!(!socket.exists(), "control socket must be removed");
        assert_pid_gone(pid).await;
    }

    #[tokio::test]
    async fn mirror_sidecar_eof_is_terminal_and_leaves_no_process() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.remove("PDS_SYNC_MODE");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let pid_file = dir.path().join("fake-sidecar.pid");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let script = write_script(dir.path(), EOF_SIDECAR);
        let (client, notifications, sidecar) = spawn_node_sidecar(&script, &pid_file).await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            sidecar,
            Some(root_lock),
            MirrorFactory::new(client),
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let pid = wait_for_pid(&pid_file).await;
        let failed = control_client.wait_for("Failed", WAIT).await;
        assert!(
            failed["error"]
                .as_str()
                .unwrap_or_default()
                .contains("sidecar connection lost"),
            "unexpected failure: {failed}"
        );
        control_client.wait_for("Exited", WAIT).await;

        let result = tokio::time::timeout(Duration::from_secs(10), runtime).await;
        assert!(matches!(result, Ok(Ok(Ok(())))), "runtime join: {result:?}");
        assert!(!socket.exists(), "control socket must be removed");
        assert_pid_gone(pid).await;
    }

    /// A blocking gate so a test can connect and see the ordered updates
    /// before the hook under test continues.
    #[derive(Clone)]
    struct Gate {
        inner: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
    }

    impl Gate {
        fn new() -> Self {
            Self {
                inner: Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new())),
            }
        }

        fn release(&self) {
            let (lock, condvar) = &*self.inner;
            *lock.lock().unwrap() = true;
            condvar.notify_all();
        }

        fn wait(&self) {
            let (lock, condvar) = &*self.inner;
            let mut open = lock.lock().unwrap();
            let deadline = Instant::now() + WAIT;
            while !*open {
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(!remaining.is_zero(), "test gate was never released");
                let (guard, timeout) = condvar.wait_timeout(open, remaining).unwrap();
                open = guard;
                assert!(!timeout.timed_out(), "test gate was never released");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn probe_failure_downgrades_placeholders_session_to_mirror() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.set("PDS_SYNC_MODE", "placeholders");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let initial = layout::resolve_session_layout(&root).expect("startup layout");
        assert_eq!(initial.effective_mode, SyncMode::Placeholders);

        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let gate = Gate::new();
        let probe_gate = gate.clone();
        let factory = MirrorFactory::new(client.clone())
            .with_initial_layout(initial)
            .with_hooks(MirrorHooks {
                probe: Some(Arc::new(move || {
                    probe_gate.wait();
                    false
                })),
                ..MirrorHooks::default()
            });
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Placeholders,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            factory,
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let _ = control_client.hello().await;
        gate.release();

        let unavailable = control_client.wait_for("MountUnavailable", WAIT).await;
        assert!(
            unavailable["error"]
                .as_str()
                .unwrap_or_default()
                .contains("FUSE is not available"),
            "unexpected notice: {unavailable}"
        );
        control_client.wait_for("EngineStarted", WAIT).await;

        // A real mirror session materializes content in the sync root; there
        // is no placeholder mount to serve it.
        let deadline = Instant::now() + WAIT;
        while !root.join("hello.txt").is_file() {
            assert!(
                Instant::now() < deadline,
                "mirror fallback never materialized hello.txt"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            std::fs::read(root.join("hello.txt")).unwrap(),
            b"hello drive"
        );
        assert_eq!(
            crate::vfs::mount::mountpoint_state(&root, Duration::from_millis(200)),
            crate::vfs::MountState::Free,
            "a fallback session must not mount the placeholder view"
        );

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), runtime).await;
        assert!(!socket.exists(), "control socket must be removed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn preflight_refusal_is_a_mount_unavailable_then_failed_notice() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.set("PDS_SYNC_MODE", "placeholders");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let gate = Gate::new();
        let preflight_gate = gate.clone();
        let factory = MirrorFactory::new(client.clone()).with_hooks(MirrorHooks {
            preflight: Some(Arc::new(move |_root, _duration| {
                preflight_gate.wait();
                Err(crate::vfs::mount::MountpointError::Stale {
                    mountpoint: PathBuf::from("/mnt/stale-pds"),
                    fstype: "fuse.pds".to_owned(),
                    reason: "no response".to_owned(),
                })
            })),
            ..MirrorHooks::default()
        });
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Placeholders,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            factory,
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let _ = control_client.hello().await;
        gate.release();

        let unavailable = control_client.wait_for("MountUnavailable", WAIT).await;
        assert!(
            unavailable["error"]
                .as_str()
                .unwrap_or_default()
                .contains("stale"),
            "unexpected notice: {unavailable}"
        );
        let failed = control_client.wait_for("Failed", WAIT).await;
        assert!(
            failed["error"]
                .as_str()
                .unwrap_or_default()
                .contains("stale"),
            "unexpected failure: {failed}"
        );
        control_client.wait_for("Exited", WAIT).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), runtime).await;
        assert!(!socket.exists(), "control socket must be removed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn post_probe_mount_failure_emits_mount_unavailable_and_stops_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.set("PDS_SYNC_MODE", "placeholders");

        let root = dir.path().join("root");
        std::fs::create_dir_all(&root).expect("root");
        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");
        let gate = Gate::new();
        let mount_gate = gate.clone();
        let factory = MirrorFactory::new(client.clone()).with_hooks(MirrorHooks {
            probe: Some(Arc::new(|| true)),
            mount_error: Some(Arc::new(move || {
                mount_gate.wait();
                std::io::Error::other("mount raced with another session")
            })),
            ..MirrorHooks::default()
        });
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Placeholders,
            cache_cap: None,
            install_signal_handlers: false,
            projection_interval: Duration::from_millis(20),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            factory,
        ));

        let mut control_client = ControlClient::connect(&socket).await;
        let _ = control_client.hello().await;
        gate.release();

        let unavailable = control_client.wait_for("MountUnavailable", WAIT).await;
        assert!(
            unavailable["error"]
                .as_str()
                .unwrap_or_default()
                .contains("mount raced"),
            "unexpected notice: {unavailable}"
        );

        let mut saw_started = false;
        let mut saw_failed = false;
        loop {
            let update = control_client
                .next(WAIT)
                .await
                .expect("engine update after mount failure");
            match update["update"].as_str() {
                Some("EngineStarted") => saw_started = true,
                Some("Failed") => saw_failed = true,
                Some("Exited") => break,
                _ => {}
            }
        }
        assert!(
            !saw_started,
            "a failed post-probe mount must never claim EngineStarted"
        );
        assert!(
            !saw_failed,
            "mount failure is a MountUnavailable notice, not a fatal failure"
        );
        let _ = tokio::time::timeout(Duration::from_secs(5), runtime).await;
        assert!(!socket.exists(), "control socket must be removed");
    }

    #[tokio::test]
    async fn mirror_startup_projects_reserved_skips_before_inbox_and_status() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut env = EnvScope::new();
        env.set("XDG_DATA_HOME", dir.path().join("data"));
        env.set("HOME", dir.path().join("home"));
        env.set("PDS_SYNC_MODE", "mirror");
        env.remove("PDS_CACHE_CAP");

        let root = dir.path().join("root");
        std::fs::create_dir_all(root.join(".pds")).expect("state dir");
        std::fs::write(root.join(".pds").join("ignored.txt"), b"reserved").expect("state file");
        std::fs::create_dir_all(root.join(".pds-vfs-backing")).expect("backing dir");
        std::fs::write(
            root.join(".pds-vfs-backing").join("ignored.txt"),
            b"reserved",
        )
        .expect("backing file");

        let socket = dir.path().join("engine.sock");
        let root_lock = crate::state::acquire_root_lock(&root).expect("root lock");
        let mock = Mock::new();
        let (client, notifications, _handle) = mock.connect().await;
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("control bind");

        // Connect before the runtime starts broadcasting so the exact startup
        // wire order is observable.
        let mut control_client = ControlClient::connect(&socket).await;
        let config = RuntimeConfig {
            root: root.clone(),
            mode: SyncMode::Mirror,
            cache_cap: None,
            install_signal_handlers: false,
            // Keep the periodic pumps out of the startup window; the initial
            // activity/inbox/status frames are session emissions.
            projection_interval: Duration::from_secs(60),
        };
        let runtime = tokio::spawn(super::super::run(
            config,
            control,
            Arc::new(client.clone()),
            notifications,
            SidecarShutdown::none(),
            Some(root_lock),
            MirrorFactory::new(client),
        ));

        // Wait for the lifecycle boundary, then capture the startup frames
        // through both the first Status and first Inbox.
        let mut started = false;
        let mut after_started = Vec::new();
        loop {
            let update = control_client.next(WAIT).await.expect("startup update");
            match update["update"].as_str() {
                Some("EngineStarted") => {
                    started = true;
                    continue;
                }
                _ if !started => continue, // AuthOk and other pre-start frames
                _ => {}
            }
            after_started.push(update);
            let has_status = after_started
                .iter()
                .any(|update| update["update"].as_str() == Some("Status"));
            let has_inbox = after_started
                .iter()
                .any(|update| update["update"].as_str() == Some("Inbox"));
            if has_status && has_inbox {
                break;
            }
        }

        // Go starts the activity pump first, so the reserved-name skips reach
        // the wire before the initial Status/Inbox. The relative order of
        // Status and Inbox is scheduler-dependent in Go and is not asserted.
        assert!(
            after_started.len() >= 4,
            "expected two skips plus status and inbox: {after_started:?}"
        );
        assert_eq!(after_started[0]["update"], "Activity");
        assert_eq!(after_started[0]["kind"], "Skipped");
        assert_eq!(after_started[0]["path"], ".pds");
        assert_eq!(after_started[1]["update"], "Activity");
        assert_eq!(after_started[1]["kind"], "Skipped");
        assert_eq!(after_started[1]["path"], ".pds-vfs-backing");
        assert!(
            after_started[2..]
                .iter()
                .any(|update| update["update"].as_str() == Some("Status")),
            "initial status missing: {after_started:?}"
        );
        assert!(
            after_started[2..]
                .iter()
                .any(|update| update["update"].as_str() == Some("Inbox")),
            "initial inbox missing: {after_started:?}"
        );

        control_client.send(r#"{"cmd":"Shutdown"}"#).await;
        control_client.wait_for("Exited", WAIT).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), runtime).await;
        assert!(!socket.exists(), "control socket must be removed");
    }
}
