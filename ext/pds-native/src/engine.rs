//! The public `Engine` native module.
//!
//! TSX only imports this module through `app/native.ts`. It exposes process
//! supervision, the event subscription, and typed engine commands. Wire
//! decoding lives in [`crate::protocol`]; nothing here interprets sync state.

use std::{
    cell::{Cell, OnceCell, RefCell},
    rc::{Rc, Weak},
    sync::Arc,
};

use nsh_core::{
    element::Local,
    prelude::{CallCx, Callback, JsError, PropEnum, Stop, System, module},
};
use tokio::sync::broadcast;

use crate::{
    protocol::{EngineEvent, SyncMode, WireCommand},
    supervisor::{EngineCore, EngineError, StartResult, SupervisorSnapshot},
};

/// Engine process supervision and the engine's typed command surface.
#[module]
pub struct Engine;

/// The only subscription name: `Engine.on("event", listener)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PropEnum)]
pub enum EngineEventName {
    /// Supervisor and wire events.
    Event,
}

#[module]
impl Engine {
    /// Starts the sync engine for `root` and `socket`, replacing nothing.
    ///
    /// The engine executable is resolved from `PDS_ENGINE_BIN` or next to the
    /// app. `root` defaults to `$PDS_SYNC_ROOT` or `~/ProtonDrive`; `socket`
    /// defaults to `$PDS_ENGINE_GO_SOCK`, a `pds-engine-go.sock` file in
    /// `$XDG_RUNTIME_DIR`, or the system temporary directory (the legacy names
    /// are kept for protocol compatibility). The child inherits the full
    /// environment. Failures after a generation is allocated arrive as
    /// `starting` + `stopped` events.
    pub fn start(
        root: Option<String>,
        socket: Option<String>,
        sys: System,
    ) -> Result<StartResult, JsError> {
        host(&sys).start(root, socket).map_err(to_js_error)
    }

    /// Stops the engine intentionally: sends `Shutdown`, waits five seconds,
    /// then kills and reaps the process. Cancels any pending retry. Safe to
    /// call when no engine is running.
    pub async fn stop(sys: System) -> Result<(), JsError> {
        let core = host(&sys);
        drop(sys);
        nsh_core::prelude::blocking(move || core.stop_blocking())
            .await
            .map_err(|error| JsError::Error(format!("engine stop task failed: {error}")))?
            .map_err(to_js_error)
    }

    /// The native supervisor state: generation, phase, binary, root, socket,
    /// retry attempt, and the bounded stderr tail. Live state arrives through
    /// `on("event")`; this is only the initial read.
    pub fn supervisor_snapshot(sys: System) -> SupervisorSnapshot {
        host(&sys).snapshot()
    }

    /// Starts the fork-login flow for `generation`.
    pub fn start_login(generation: u64, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::StartLogin)
    }

    /// Pauses queues and event application for `generation`.
    pub fn pause(generation: u64, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::Pause)
    }

    /// Resumes queues and event application for `generation`.
    pub fn resume(generation: u64, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::Resume)
    }

    /// Signs out and clears the session for `generation`.
    pub fn sign_out(generation: u64, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::SignOut)
    }

    /// Applies a live backing-cache cap for `generation`.
    ///
    /// `cap` is a decimal byte count string (strings keep values above
    /// `2^53-1` exact); `null`, `undefined`, or `"unlimited"` means no cap.
    pub fn set_cache_cap(generation: u64, cap: Option<String>, sys: System) -> Result<(), JsError> {
        let cap = match cap {
            None => None,
            Some(text) if text.eq_ignore_ascii_case("unlimited") => None,
            Some(text) => Some(text.trim().parse::<u64>().map_err(|_| {
                JsError::Type(format!(
                    "cache cap must be a decimal byte count or null: `{text}`"
                ))
                .with_code("ERR_ENGINE_INVALID_CACHE_CAP")
            })?),
        };
        send(&sys, generation, WireCommand::SetCacheCap(cap))
    }

    /// Retries one dirty upload by root-relative path.
    pub fn retry_upload(generation: u64, path: String, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::RetryUpload(path))
    }

    /// Deletes one dirty local file without touching its Drive copy.
    pub fn delete_local(generation: u64, path: String, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::DeleteLocal(path))
    }

    /// Requests the sync-mode switch for `generation`.
    pub fn set_mode(generation: u64, mode: SyncMode, sys: System) -> Result<(), JsError> {
        send(&sys, generation, WireCommand::SetMode(mode))
    }

    /// Subscribes to native engine events. The returned function stops this
    /// listener; NSH also calls it when the owning reactive scope goes.
    pub fn on(
        event: EngineEventName,
        #[args(payload)] listener: Callback<EngineEvent>,
        sys: System,
        cx: CallCx<'_>,
    ) -> Stop {
        let EngineEventName::Event = event;
        let core = host(&sys);
        let listeners = sys.locals.get::<EngineListeners>();
        let id = listeners.next.get();
        listeners.next.set(id.wrapping_add(1));
        listeners.callbacks.borrow_mut().push((id, listener));
        listeners.start(&core, &cx);
        let listeners = Rc::downgrade(&listeners);
        Stop::new(move || {
            if let Some(listeners) = listeners.upgrade() {
                listeners
                    .callbacks
                    .borrow_mut()
                    .retain(|(existing, _)| *existing != id);
            }
        })
    }
}

fn send(sys: &System, generation: u64, command: WireCommand) -> Result<(), JsError> {
    host(sys).command(generation, command).map_err(to_js_error)
}

fn host(sys: &System) -> Arc<EngineCore> {
    sys.locals.get::<EngineHost>().core()
}

fn to_js_error(error: EngineError) -> JsError {
    let code = error.code();
    let message = error.message();
    JsError::Error(message).with_code(code)
}

/// The VM's engine core. Closing the VM stops the child and cancels retries.
#[derive(Default)]
struct EngineHost {
    core: OnceCell<Arc<EngineCore>>,
}

impl EngineHost {
    fn core(&self) -> Arc<EngineCore> {
        self.core
            .get_or_init(|| Arc::new(EngineCore::default()))
            .clone()
    }
}

impl Local for EngineHost {
    fn close(&self) {
        if let Some(core) = self.core.get() {
            let _ = core.stop_blocking();
        }
    }
}

/// Listeners are VM-local (NSH callbacks are not `Send`).
#[derive(Default)]
struct EngineListeners {
    next: Cell<u64>,
    callbacks: RefCell<Vec<(u64, Callback<EngineEvent>)>>,
    started: Cell<bool>,
}

impl EngineListeners {
    fn start(self: &Rc<Self>, core: &Arc<EngineCore>, cx: &CallCx<'_>) {
        if self.started.replace(true) {
            return;
        }
        // Register synchronously so `Engine.start` cannot beat the scheduled
        // delivery task and hide the initial generation from this listener.
        let events = core.subscribe();
        cx.start(deliver(events, core.clone(), Rc::downgrade(self)));
    }
}

impl Local for EngineListeners {}

async fn deliver(
    mut events: broadcast::Receiver<EngineEvent>,
    core: Arc<EngineCore>,
    listeners: Weak<EngineListeners>,
) {
    loop {
        match events.recv().await {
            Ok(event) => {
                let Some(listeners) = listeners.upgrade() else {
                    return;
                };
                for (_, listener) in listeners.callbacks.borrow().iter() {
                    listener.post(event.clone());
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {
                // A slow UI missed native events; ask for an authoritative
                // Snapshot rather than letting critical lifecycle updates
                // stay silently lost.
                let _ = core.request_snapshot();
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}
