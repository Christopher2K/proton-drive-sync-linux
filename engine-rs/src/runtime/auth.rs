//! Auth gate and browser fork-login flow.
//!
//! The gate mirrors `engine-go/internal/backend`:
//!
//! 1. Ask `auth.status` (bounded to ten seconds).
//! 2. A restored session emits `AuthOk` and proceeds straight to an engine
//!    session; a logged-out sidecar emits `AuthRequired` and waits.
//! 3. `StartLogin` starts exactly one browser fork flow. The sidecar's
//!    `auth.signInUrl` notification is forwarded as `LoginUrl` while the
//!    `auth.loginFork` RPC is still pending. Other notifications are drained.
//! 4. Login completion emits `AuthOk`; failure emits `LoginFailed` and keeps
//!    the gate open so the user can retry (no duplicate login runs).
//! 5. Shutdown cancels the pending login through the sidecar's cooperative
//!    [`Cancellation`] token. Sign-out cancels it and lets the runtime perform
//!    `auth.logout` at the next safe boundary.
//!
//! Commands are handled while the gate is open so a `SetMode`, `SignOut`, or
//! `Shutdown` never waits for a browser login that may never complete.

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use tokio::sync::mpsc;

use crate::{
    control::EngineCommand,
    layout::SyncMode,
    sidecar::{AuthStatus, Cancellation, Notification, NotificationStream, SidecarApi},
    wire::{LegacyUpdate, SyncMode as WireMode},
};

use super::session::SessionControl;

/// How one auth-gate evaluation ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateOutcome {
    /// A session may start for this account.
    SignedIn(String),
    /// The user signed out while the gate was open.
    SignOut,
    /// The process should stop.
    Shutdown,
    /// A terminal auth transport failure; the runtime emits `Failed`.
    Fatal(String),
}

/// The auth gate for one runtime iteration.
pub struct AuthGate<'a, A: SidecarApi> {
    pub api: &'a A,
    pub notifications: &'a mut NotificationStream,
    pub control: &'a SessionControl,
    pub shutdown: Cancellation,
    pub root: PathBuf,
}

impl<'a, A: SidecarApi> AuthGate<'a, A> {
    /// Runs the gate until a session may start, the user signs out, or the
    /// process stops.
    pub async fn authenticate(
        self,
        commands: &mut mpsc::Receiver<EngineCommand>,
        mode: &mut SyncMode,
    ) -> GateOutcome {
        let Self {
            api,
            notifications,
            control,
            shutdown,
            root,
        } = self;

        let status = match load_auth_status(
            api,
            notifications,
            commands,
            control,
            &shutdown,
            &root,
            mode,
        )
        .await
        {
            StatusOutcome::Status(status) => status,
            StatusOutcome::Gate(outcome) => return outcome,
        };

        match status {
            Ok(status) if status.logged_in => {
                let email = normalize_email(status.email);
                control.emit_legacy(LegacyUpdate::auth_ok(email.clone()));
                GateOutcome::SignedIn(email)
            }
            Ok(_) => {
                control.emit_legacy(LegacyUpdate::auth_required());
                wait_for_login(
                    api,
                    notifications,
                    commands,
                    control,
                    &shutdown,
                    &root,
                    mode,
                )
                .await
            }
            Err(error) => {
                if shutdown.is_cancelled() {
                    return GateOutcome::Shutdown;
                }
                let message = format!("auth.status: {error}");
                eprintln!("pds-engine: {message}");
                GateOutcome::Fatal(message)
            }
        }
    }
}

enum StatusOutcome {
    Status(Result<AuthStatus, crate::sidecar::Error>),
    Gate(GateOutcome),
}

async fn load_auth_status<A: SidecarApi>(
    api: &A,
    notifications: &mut NotificationStream,
    commands: &mut mpsc::Receiver<EngineCommand>,
    control: &SessionControl,
    shutdown: &Cancellation,
    root: &Path,
    mode: &mut SyncMode,
) -> StatusOutcome {
    let status = api.auth_status();
    tokio::pin!(status);
    let deadline = tokio::time::sleep(Duration::from_secs(10));
    tokio::pin!(deadline);

    loop {
        enum Event {
            Result(Result<AuthStatus, crate::sidecar::Error>),
            Timeout,
            Notification(Option<Notification>),
            Command(Option<EngineCommand>),
            Shutdown,
        }

        let event = tokio::select! {
            biased;
            _ = shutdown.cancelled() => Event::Shutdown,
            result = &mut status => Event::Result(result),
            _ = &mut deadline => Event::Timeout,
            notification = notifications.recv() => Event::Notification(notification),
            command = commands.recv() => Event::Command(command),
        };

        match event {
            Event::Result(result) => return StatusOutcome::Status(result),
            Event::Timeout => {
                return StatusOutcome::Gate(GateOutcome::Fatal("auth.status timed out".to_owned()));
            }
            Event::Shutdown => return StatusOutcome::Gate(GateOutcome::Shutdown),
            Event::Notification(Some(notification)) => log_drained_notification(notification),
            Event::Notification(None) => {
                return StatusOutcome::Gate(GateOutcome::Fatal(
                    "sidecar connection lost while checking auth.status".to_owned(),
                ));
            }
            Event::Command(None) => {
                shutdown.cancel();
                return StatusOutcome::Gate(GateOutcome::Shutdown);
            }
            Event::Command(Some(EngineCommand::Shutdown)) => {
                shutdown.cancel();
                return StatusOutcome::Gate(GateOutcome::Shutdown);
            }
            Event::Command(Some(EngineCommand::SignOut)) => {
                return StatusOutcome::Gate(GateOutcome::SignOut);
            }
            Event::Command(Some(EngineCommand::SetMode(wire_mode))) => {
                apply_mode(root, wire_mode, mode, control).await;
            }
            Event::Command(Some(command)) => log_ignored_command(&command),
        }
    }
}

async fn wait_for_login<A: SidecarApi>(
    api: &A,
    notifications: &mut NotificationStream,
    commands: &mut mpsc::Receiver<EngineCommand>,
    control: &SessionControl,
    shutdown: &Cancellation,
    root: &Path,
    mode: &mut SyncMode,
) -> GateOutcome {
    loop {
        enum Event {
            Command(Option<EngineCommand>),
            Notification(Option<Notification>),
            Shutdown,
        }

        let event = tokio::select! {
            biased;
            _ = shutdown.cancelled() => Event::Shutdown,
            command = commands.recv() => Event::Command(command),
            notification = notifications.recv() => Event::Notification(notification),
        };

        match event {
            Event::Shutdown => return GateOutcome::Shutdown,
            Event::Command(None) => {
                shutdown.cancel();
                return GateOutcome::Shutdown;
            }
            Event::Command(Some(EngineCommand::Shutdown)) => {
                shutdown.cancel();
                return GateOutcome::Shutdown;
            }
            Event::Command(Some(EngineCommand::SignOut)) => return GateOutcome::SignOut,
            Event::Command(Some(EngineCommand::StartLogin)) => {
                match run_login(api, notifications, commands, control, shutdown, root, mode).await {
                    LoginOutcome::SignedIn(email) => return GateOutcome::SignedIn(email),
                    LoginOutcome::SignOut => return GateOutcome::SignOut,
                    LoginOutcome::Shutdown => return GateOutcome::Shutdown,
                    LoginOutcome::Failed => {}
                }
            }
            Event::Command(Some(EngineCommand::SetMode(wire_mode))) => {
                apply_mode(root, wire_mode, mode, control).await;
            }
            Event::Command(Some(command)) => log_ignored_command(&command),
            Event::Notification(Some(notification)) => log_drained_notification(notification),
            Event::Notification(None) => {
                return GateOutcome::Fatal(
                    "sidecar connection lost while waiting for sign-in".to_owned(),
                );
            }
        }
    }
}

enum LoginOutcome {
    SignedIn(String),
    SignOut,
    Shutdown,
    Failed,
}

async fn run_login<A: SidecarApi>(
    api: &A,
    notifications: &mut NotificationStream,
    commands: &mut mpsc::Receiver<EngineCommand>,
    control: &SessionControl,
    shutdown: &Cancellation,
    root: &Path,
    mode: &mut SyncMode,
) -> LoginOutcome {
    let cancel = Cancellation::new();
    let login = api.login_fork(&cancel);
    tokio::pin!(login);

    control.emit_legacy(LegacyUpdate::login_started());

    loop {
        enum Event {
            Result(Result<String, crate::sidecar::Error>),
            Notification(Option<Notification>),
            Command(Option<EngineCommand>),
            Shutdown,
        }

        let event = tokio::select! {
            biased;
            _ = shutdown.cancelled() => Event::Shutdown,
            result = &mut login => Event::Result(result),
            notification = notifications.recv() => Event::Notification(notification),
            command = commands.recv() => Event::Command(command),
        };

        match event {
            Event::Shutdown => {
                cancel.cancel();
                let _ = login.await;
                return LoginOutcome::Shutdown;
            }
            Event::Result(Ok(email)) => {
                let email = normalize_email(Some(email));
                control.emit_legacy(LegacyUpdate::auth_ok(email.clone()));
                return LoginOutcome::SignedIn(email);
            }
            Event::Result(Err(error)) => {
                control.emit_legacy(LegacyUpdate::login_failed(error.to_string()));
                return LoginOutcome::Failed;
            }
            Event::Notification(Some(Notification::AuthSignInUrl { url, user_code })) => {
                control.emit_legacy(LegacyUpdate::login_url(url, user_code));
            }
            Event::Notification(Some(notification)) => log_drained_notification(notification),
            Event::Notification(None) => {
                cancel.cancel();
                let _ = login.await;
                control.emit_legacy(LegacyUpdate::login_failed(
                    "sidecar connection lost during sign-in".to_owned(),
                ));
                return LoginOutcome::Failed;
            }
            // A second StartLogin while one is pending is deliberately ignored:
            // two fork flows would compete for the single notification stream
            // and could sign in twice.
            Event::Command(Some(EngineCommand::StartLogin)) => {}
            Event::Command(None) => {
                cancel.cancel();
                let _ = login.await;
                return LoginOutcome::Shutdown;
            }
            Event::Command(Some(EngineCommand::Shutdown)) => {
                cancel.cancel();
                let _ = login.await;
                return LoginOutcome::Shutdown;
            }
            Event::Command(Some(EngineCommand::SignOut)) => {
                cancel.cancel();
                let _ = login.await;
                return LoginOutcome::SignOut;
            }
            Event::Command(Some(EngineCommand::SetMode(wire_mode))) => {
                apply_mode(root, wire_mode, mode, control).await;
            }
            Event::Command(Some(command)) => log_ignored_command(&command),
        }
    }
}

async fn apply_mode(
    root: &Path,
    wire_mode: WireMode,
    mode: &mut SyncMode,
    control: &SessionControl,
) {
    let requested = super::session::to_layout_mode(wire_mode);
    match super::persist_mode(root.to_path_buf(), requested).await {
        Ok(effective) => {
            *mode = effective;
            control.emit_legacy(LegacyUpdate::mode_switched(wire_mode.as_str()));
        }
        Err(error) => {
            eprintln!("pds-engine: persist sync mode: {error}");
        }
    }
}

fn normalize_email(email: Option<String>) -> String {
    match email {
        Some(email) if !email.is_empty() => email,
        _ => "unknown account".to_owned(),
    }
}

fn log_drained_notification(notification: Notification) {
    if !matches!(notification, Notification::AuthSignInUrl { .. }) {
        eprintln!("pds-engine: draining notification while awaiting auth: {notification:?}");
    }
}

fn log_ignored_command(command: &EngineCommand) {
    eprintln!(
        "pds-engine: ignoring {} while waiting for sign-in",
        command_name(command)
    );
}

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
