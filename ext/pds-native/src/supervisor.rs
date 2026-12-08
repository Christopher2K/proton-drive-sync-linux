//! Process supervision, generation fencing, reconnects, and retries.
//!
//! One [`EngineCore`] owns at most one engine process. Standard threads do
//! the waiting, stderr draining, and socket I/O; events are broadcast to the
//! NSH delivery task. Nothing here makes sync decisions: supervisor events
//! describe processes and connections, and wire updates are forwarded as the
//! engine sent them.

use std::{
    env, fs,
    io::{self, BufReader, Read, Write},
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    process::{Command, ExitStatus, Stdio},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

#[cfg(unix)]
use std::os::unix::fs::FileTypeExt;
#[cfg(unix)]
use std::os::unix::process::CommandExt;

use tokio::sync::broadcast;

use crate::{
    connection::{ReadLine, read_line_bounded},
    discovery::{self, EngineBinary},
    protocol::{
        EngineEvent, EngineEventKind, Incoming, RetryInfo, Snapshot, StartingInfo, StopInfo,
        UpdatePayload, WireCommand,
    },
};

/// The supervision policy. Defaults are the production values; tests use
/// shorter timings.
#[derive(Debug, Clone)]
pub(crate) struct SupervisorConfig {
    /// Bypasses discovery (tests and explicit callers).
    pub binary_override: Option<PathBuf>,
    /// Environment added to the inherited environment (tests only).
    pub extra_env: Vec<(String, String)>,
    /// Initial socket-connect window per connection cycle.
    pub connect_timeout: Duration,
    /// Delay between connect attempts.
    pub connect_poll: Duration,
    /// Delay before reconnecting after a socket EOF while the child lives.
    pub reconnect_interval: Duration,
    /// How long `Shutdown` has to end the process before SIGKILL.
    pub shutdown_timeout: Duration,
    /// How long a SIGKILLed process has to be reaped.
    pub kill_timeout: Duration,
    /// Delays for the five unexpected-exit retries.
    pub retry_delays: Vec<Duration>,
    /// How long a process must stay alive before the retry budget resets.
    pub stability_window: Duration,
    /// Maximum bytes in one JSON line (Snapshots raised this past 64 KiB).
    pub max_line_bytes: usize,
    /// Bounded stderr tail retained per generation.
    pub stderr_tail_bytes: usize,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            binary_override: None,
            extra_env: Vec::new(),
            connect_timeout: Duration::from_secs(3),
            connect_poll: Duration::from_millis(100),
            reconnect_interval: Duration::from_millis(200),
            shutdown_timeout: Duration::from_secs(5),
            kill_timeout: Duration::from_secs(2),
            retry_delays: vec![
                Duration::from_secs(1),
                Duration::from_secs(2),
                Duration::from_secs(4),
                Duration::from_secs(8),
                Duration::from_secs(16),
            ],
            stability_window: Duration::from_secs(30),
            max_line_bytes: 8 * 1024 * 1024,
            stderr_tail_bytes: 16 * 1024,
        }
    }
}

/// JS-facing supervisor failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EngineError {
    /// A process is already running or starting.
    AlreadyRunning,
    /// No engine process is running.
    NotRunning,
    /// A process is running but its control socket is not connected yet.
    NotConnected,
    /// A command named a generation that is not current.
    StaleGeneration { current: u64, requested: u64 },
    /// Local I/O or supervision failure.
    Io(String),
}

impl EngineError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            EngineError::AlreadyRunning => "ERR_ENGINE_ALREADY_RUNNING",
            EngineError::NotRunning => "ERR_ENGINE_NOT_RUNNING",
            EngineError::NotConnected => "ERR_ENGINE_NOT_CONNECTED",
            EngineError::StaleGeneration { .. } => "ERR_ENGINE_STALE_GENERATION",
            EngineError::Io(_) => "ERR_ENGINE_IO",
        }
    }

    pub(crate) fn message(&self) -> String {
        match self {
            EngineError::AlreadyRunning => "the sync engine is already running".to_owned(),
            EngineError::NotRunning => "the sync engine is not running".to_owned(),
            EngineError::NotConnected => {
                "the sync engine control socket is not connected".to_owned()
            }
            EngineError::StaleGeneration { current, requested } => format!(
                "command targets engine generation {requested}, but the current generation is {current}"
            ),
            EngineError::Io(message) => message.clone(),
        }
    }
}

/// Result of a manual start.
#[derive(Debug, Clone, Default, nsh_core::prelude::JsObject)]
pub struct StartResult {
    /// Generation allocated for this start.
    pub generation: u64,
    /// Resolved engine executable, when one was found.
    pub binary: Option<String>,
    /// Explicit `--root` argument used.
    pub root: String,
    /// Explicit `--socket` argument used.
    pub socket: String,
    /// Process id once the engine spawned.
    pub pid: Option<u32>,
}

/// Native supervisor state, for initial UI reads. Live updates arrive
/// through [`EngineEvent`]s, not polling.
#[derive(Debug, Clone, Default, nsh_core::prelude::JsObject)]
pub struct SupervisorSnapshot {
    /// Current process generation.
    pub generation: u64,
    /// `idle`, `starting`, `running`, `stopping`, or `failed`.
    pub phase: String,
    /// Resolved engine executable.
    pub binary: Option<String>,
    /// Explicit root used for this session.
    pub root: Option<String>,
    /// Explicit socket used for this session.
    pub socket: Option<String>,
    /// Current process id.
    pub pid: Option<u32>,
    /// One-based retry attempt used so far.
    pub retry_attempt: u32,
    /// Maximum retries before exhaustion.
    pub retry_max: u32,
    /// Bounded stderr tail.
    pub stderr_tail: String,
    /// Last supervisor diagnostic.
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Idle,
    Starting,
    Running,
    Stopping,
    Failed,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Phase::Idle => "idle",
            Phase::Starting => "starting",
            Phase::Running => "running",
            Phase::Stopping => "stopping",
            Phase::Failed => "failed",
        }
    }
}

#[derive(Default)]
struct State {
    generation: u64,
    seq: u64,
    phase: Phase,
    session: Option<Arc<LiveSession>>,
    retry_attempt: u32,
    retry_pending: bool,
    retry_epoch: u64,
    binary: Option<EngineBinary>,
    root: Option<String>,
    socket: Option<PathBuf>,
    failure: Option<String>,
    last_error: Option<String>,
    stderr_tail: String,
}

/// The process owner. One per app VM.
pub(crate) struct EngineCore {
    config: SupervisorConfig,
    state: Mutex<State>,
    events: broadcast::Sender<EngineEvent>,
    start_lock: Mutex<()>,
}

impl Default for EngineCore {
    fn default() -> Self {
        Self::new(SupervisorConfig::default())
    }
}

impl EngineCore {
    pub(crate) fn new(config: SupervisorConfig) -> Self {
        let (events, _) = broadcast::channel(512);
        Self {
            config,
            state: Mutex::new(State::default()),
            events,
            start_lock: Mutex::new(()),
        }
    }

    /// Subscribes to native engine events. Used by the NSH delivery task and
    /// by tests.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<EngineEvent> {
        self.events.subscribe()
    }

    /// Starts supervision. Fails immediately if a process is already
    /// running or starting; supervisor problems after that are events.
    pub(crate) fn start(
        self: &Arc<Self>,
        root: Option<String>,
        socket: Option<String>,
    ) -> Result<StartResult, EngineError> {
        let _guard = self.lock(&self.start_lock);
        let root = resolve_root(root);
        let socket = resolve_socket(socket);
        let binary = match self.config.binary_override.clone() {
            Some(path) => Some(EngineBinary {
                path: absolute_path(path),
                source: "override",
            }),
            None => discovery::discover(),
        };
        let generation = {
            let mut state = self.lock(&self.state);
            if state.session.is_some()
                || matches!(
                    state.phase,
                    Phase::Starting | Phase::Running | Phase::Stopping
                )
            {
                return Err(EngineError::AlreadyRunning);
            }
            state.retry_epoch = state.retry_epoch.wrapping_add(1);
            state.retry_pending = false;
            state.retry_attempt = 0;
            state.generation = state.generation.wrapping_add(1);
            state.seq = 0;
            state.phase = Phase::Starting;
            state.failure = None;
            state.last_error = None;
            state.binary = binary.clone();
            state.root = Some(root.clone());
            state.socket = Some(socket.clone());
            state.stderr_tail.clear();
            state.generation
        };
        self.spawn_process(generation, root.clone(), socket.clone(), binary.clone());
        Ok(StartResult {
            generation,
            binary: binary.map(|binary| binary.path.display().to_string()),
            root,
            socket: socket.display().to_string(),
            pid: self.pid_for(generation),
        })
    }

    /// Intentional stop: `Shutdown`, then SIGKILL after the grace period.
    /// Waits for reaping. Cancels a pending retry.
    pub(crate) fn stop_blocking(self: &Arc<Self>) -> Result<(), EngineError> {
        let _guard = self.lock(&self.start_lock);
        let session = {
            let mut state = self.lock(&self.state);
            state.retry_epoch = state.retry_epoch.wrapping_add(1);
            state.retry_pending = false;
            state.retry_attempt = 0;
            let session = state.session.clone();
            if let Some(session) = &session {
                session.intentional.store(true, Ordering::Release);
                state.phase = Phase::Stopping;
            } else if state.phase != Phase::Failed {
                state.phase = Phase::Idle;
            }
            session
        };
        let Some(session) = session else {
            return Ok(());
        };

        let sent = self
            .send_to_session(&session, &WireCommand::Shutdown)
            .is_ok();
        if !sent {
            let _ = self.signal_group(&session, libc::SIGTERM);
        }
        if !session.latch.wait_timeout(self.config.shutdown_timeout) {
            let _ = self.signal_group(&session, libc::SIGKILL);
            if !session.latch.wait_timeout(self.config.kill_timeout) {
                return Err(EngineError::Io(format!(
                    "engine process {} did not exit after SIGKILL",
                    session.pid
                )));
            }
        }
        self.remove_stale_socket(&session.socket);
        Ok(())
    }

    /// Requests a fresh per-client Snapshot on the current connection. Used
    /// when the native event broadcast reports a lag, so a slow UI recovers
    /// authoritative state instead of silently missing a lifecycle update.
    pub(crate) fn request_snapshot(&self) -> Result<(), EngineError> {
        let session = {
            let state = self.lock(&self.state);
            state.session.clone().ok_or(EngineError::NotRunning)?
        };
        self.send_to_session(&session, &WireCommand::Hello)
    }

    /// Sends a generation-checked command over the current connection.
    pub(crate) fn command(&self, generation: u64, command: WireCommand) -> Result<(), EngineError> {
        let session = {
            let state = self.lock(&self.state);
            if state.generation != generation {
                return Err(EngineError::StaleGeneration {
                    current: state.generation,
                    requested: generation,
                });
            }
            state.session.clone().ok_or(EngineError::NotRunning)?
        };
        if session.generation != generation {
            return Err(EngineError::StaleGeneration {
                current: session.generation,
                requested: generation,
            });
        }
        self.send_to_session(&session, &command)
    }

    /// Native supervisor state for the initial UI read.
    pub(crate) fn snapshot(&self) -> SupervisorSnapshot {
        let state = self.lock(&self.state);
        let stderr_tail = state
            .session
            .as_ref()
            .map(|session| session.stderr.snapshot())
            .unwrap_or_else(|| state.stderr_tail.clone());
        SupervisorSnapshot {
            generation: state.generation,
            phase: state.phase.as_str().to_owned(),
            binary: state
                .binary
                .as_ref()
                .map(|binary| binary.path.display().to_string()),
            root: state.root.clone(),
            socket: state
                .socket
                .as_ref()
                .map(|socket| socket.display().to_string()),
            pid: state.session.as_ref().map(|session| session.pid),
            retry_attempt: state.retry_attempt,
            retry_max: self.config.retry_delays.len() as u32,
            stderr_tail,
            last_error: state.last_error.clone(),
        }
    }

    fn pid_for(&self, generation: u64) -> Option<u32> {
        let state = self.lock(&self.state);
        state
            .session
            .as_ref()
            .filter(|session| session.generation == generation)
            .map(|session| session.pid)
    }

    fn spawn_process(
        self: &Arc<Self>,
        generation: u64,
        root: String,
        socket: PathBuf,
        binary: Option<EngineBinary>,
    ) {
        let starting = StartingInfo {
            binary: binary
                .as_ref()
                .map(|binary| binary.path.display().to_string())
                .unwrap_or_default(),
            source: binary
                .as_ref()
                .map(|binary| binary.source.to_owned())
                .unwrap_or_else(|| "missing".to_owned()),
            root: root.clone(),
            socket: socket.display().to_string(),
        };
        self.emit(generation, None, |generation, seq| EngineEvent {
            generation,
            seq,
            kind: EngineEventKind::Starting,
            starting: Some(starting),
            ..EngineEvent::default()
        });

        let Some(binary) = binary else {
            self.fail_start(
                generation,
                "Could not find the sync engine binary. Set PDS_ENGINE_BIN or install pds-engine next to the app."
                    .to_owned(),
            );
            return;
        };
        if !binary.path.is_file() {
            self.fail_start(
                generation,
                format!(
                    "Sync engine binary was not found: {}",
                    binary.path.display()
                ),
            );
            return;
        }

        match probe_socket(&socket) {
            SocketProbe::Absent => {}
            SocketProbe::Live => {
                self.fail_start(
                    generation,
                    format!(
                        "Another engine is already listening on {}",
                        socket.display()
                    ),
                );
                return;
            }
            SocketProbe::Stale => {
                if let Err(error) = fs::remove_file(&socket) {
                    self.fail_start(
                        generation,
                        format!(
                            "Could not remove stale engine socket {}: {error}",
                            socket.display()
                        ),
                    );
                    return;
                }
            }
            SocketProbe::Error(error) => {
                self.fail_start(
                    generation,
                    format!(
                        "Could not probe the engine control socket {}: {error}",
                        socket.display()
                    ),
                );
                return;
            }
        }

        // The process supervisor thread both spawns the child and waits for
        // it. Keeping spawn and wait on one long-lived thread is what makes
        // PR_SET_PDEATHSIG mean "the app died", not "a short retry thread
        // finished".
        let (ready_tx, ready_rx) = mpsc::channel();
        let (proceed_tx, proceed_rx) = mpsc::channel();
        let process_core = self.clone();
        let process_socket = socket.clone();
        let process = thread::Builder::new()
            .name(format!("pds-engine-process-{generation}"))
            .spawn(move || {
                process_core.run_process(
                    generation,
                    root,
                    process_socket,
                    binary,
                    ready_tx,
                    proceed_rx,
                )
            });
        if let Err(error) = process {
            self.fail_start(
                generation,
                format!("Could not start the engine process supervisor: {error}"),
            );
            return;
        }

        let session = match ready_rx.recv() {
            Ok(Ok(session)) => session,
            Ok(Err(error)) => {
                self.fail_start(generation, error);
                return;
            }
            Err(_) => {
                self.fail_start(
                    generation,
                    "The engine process supervisor stopped before reporting a process".to_owned(),
                );
                return;
            }
        };
        {
            let mut state = self.lock(&self.state);
            if state.generation != generation {
                drop(state);
                let _ = self.signal_group(&session, libc::SIGKILL);
                let _ = proceed_tx.send(());
                return;
            }
            state.session = Some(session.clone());
        }
        // The process may exit immediately; its Stopped event must come after
        // the Starting event already emitted above.
        let _ = proceed_tx.send(());

        let connection_core = self.clone();
        let connection_session = session.clone();
        if let Err(error) = thread::Builder::new()
            .name(format!("pds-engine-connection-{generation}"))
            .spawn(move || connection_core.run_connection(connection_session))
        {
            self.note_failure(
                generation,
                format!("Could not start the engine connection thread: {error}"),
            );
            let _ = self.signal_group(&session, libc::SIGKILL);
            return;
        }

        self.schedule_stability_check(generation);
    }

    fn run_process(
        self: &Arc<Self>,
        generation: u64,
        root: String,
        socket: PathBuf,
        binary: EngineBinary,
        ready: mpsc::Sender<Result<Arc<LiveSession>, String>>,
        proceed: mpsc::Receiver<()>,
    ) {
        let mut command = Command::new(&binary.path);
        command
            .arg("--root")
            .arg(&root)
            .arg("--socket")
            .arg(&socket)
            .current_dir(
                binary
                    .path
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("/")),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::piped());
        for (name, value) in &self.config.extra_env {
            command.env(name, value);
        }
        configure_child(&mut command);

        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(error) => {
                let _ = ready.send(Err(format!(
                    "Failed to start sync engine {}: {error}",
                    binary.path.display()
                )));
                return;
            }
        };
        let pid = child.id();
        let stderr_pipe = child.stderr.take();
        let stderr = Arc::new(StderrTail::new(self.config.stderr_tail_bytes));
        let stderr_handle = stderr_pipe.and_then(|pipe| {
            let tail = stderr.clone();
            thread::Builder::new()
                .name(format!("pds-engine-stderr-{generation}"))
                .spawn(move || pump_stderr(pipe, tail))
                .ok()
        });
        let session = Arc::new(LiveSession {
            generation,
            pid,
            alive: AtomicBool::new(true),
            intentional: AtomicBool::new(false),
            connection: Mutex::new(None),
            next_connection: AtomicU64::new(0),
            stderr,
            latch: ExitLatch::default(),
            socket,
        });
        if ready.send(Ok(session.clone())).is_err() {
            let _ = self.signal_group(&session, libc::SIGKILL);
            let _ = child.wait();
            return;
        }
        if proceed.recv().is_err() {
            let _ = self.signal_group(&session, libc::SIGKILL);
        }
        let status = child.wait();
        session.alive.store(false, Ordering::Release);
        if let Some(handle) = stderr_handle {
            let _ = handle.join();
        }
        match status {
            Ok(status) => self.on_process_exit(&session, status),
            Err(error) => self.on_process_wait_error(&session, error),
        }
        session.latch.finish();
    }

    fn fail_start(&self, generation: u64, error: String) {
        {
            let mut state = self.lock(&self.state);
            if state.generation != generation {
                return;
            }
            state.phase = Phase::Failed;
            state.session = None;
            state.last_error = Some(error.clone());
        }
        self.emit(generation, None, |generation, seq| EngineEvent {
            generation,
            seq,
            kind: EngineEventKind::Stopped,
            stop: Some(StopInfo {
                reason: "start failed".to_owned(),
                intentional: false,
                code: None,
                signal: None,
                stderr: String::new(),
                error: Some(error),
            }),
            ..EngineEvent::default()
        });
    }

    fn on_process_exit(self: &Arc<Self>, session: &Arc<LiveSession>, status: ExitStatus) {
        let (code, signal) = exit_parts(&status);
        self.finish_session(
            session,
            code,
            signal,
            format!("sync engine exited unexpectedly ({status})"),
        );
    }

    fn on_process_wait_error(self: &Arc<Self>, session: &Arc<LiveSession>, error: io::Error) {
        self.finish_session(
            session,
            None,
            None,
            format!("could not wait for the sync engine: {error}"),
        );
    }

    fn finish_session(
        self: &Arc<Self>,
        session: &Arc<LiveSession>,
        code: Option<i32>,
        signal: Option<String>,
        mut generic_error: String,
    ) {
        let intentional = session.intentional.load(Ordering::Acquire);
        let stderr = session.stderr.snapshot();
        let (error, retry_epoch) = {
            let mut state = self.lock(&self.state);
            if state.generation != session.generation {
                return;
            }
            state.session = None;
            state.stderr_tail = stderr.clone();
            let retry_epoch = state.retry_epoch;
            let failure = state.failure.take();
            if intentional {
                state.phase = Phase::Idle;
                state.last_error = None;
                (None, retry_epoch)
            } else {
                state.phase = Phase::Failed;
                let error = match failure {
                    Some(failure) => failure,
                    None => {
                        if !stderr.is_empty() {
                            generic_error.push_str("\nEngine stderr:\n");
                            generic_error.push_str(&stderr);
                        }
                        generic_error
                    }
                };
                state.last_error = Some(error.clone());
                (Some(error), retry_epoch)
            }
        };

        let stop = StopInfo {
            reason: if intentional { "shutdown" } else { "exited" }.to_owned(),
            intentional,
            code,
            signal,
            stderr,
            error: error.clone(),
        };
        self.emit(session.generation, None, |generation, seq| EngineEvent {
            generation,
            seq,
            kind: EngineEventKind::Stopped,
            stop: Some(stop),
            ..EngineEvent::default()
        });
        if !intentional {
            self.schedule_retry(session.generation, error, retry_epoch);
        }
    }

    fn schedule_retry(
        self: &Arc<Self>,
        generation: u64,
        error: Option<String>,
        expected_epoch: u64,
    ) {
        let max = self.config.retry_delays.len() as u32;
        let (attempt, delay, epoch) = {
            let mut state = self.lock(&self.state);
            if state.generation != generation || state.retry_epoch != expected_epoch {
                return;
            }
            let next = state.retry_attempt + 1;
            if next > max {
                state.retry_pending = false;
                (0, None, state.retry_epoch)
            } else {
                state.retry_attempt = next;
                state.retry_pending = true;
                let delay = self.config.retry_delays[(next - 1) as usize];
                (next, Some(delay), state.retry_epoch)
            }
        };
        let Some(delay) = delay else {
            self.emit(generation, None, |generation, seq| EngineEvent {
                generation,
                seq,
                kind: EngineEventKind::RetryExhausted,
                error: Some(format!(
                    "Sync engine stopped after {max} automatic restart attempts"
                )),
                ..EngineEvent::default()
            });
            return;
        };

        self.emit(generation, None, |generation, seq| EngineEvent {
            generation,
            seq,
            kind: EngineEventKind::Retry,
            retry: Some(RetryInfo {
                attempt,
                max_attempts: max,
                delay_ms: delay.as_millis() as u64,
                error: error.clone(),
            }),
            ..EngineEvent::default()
        });

        let core = self.clone();
        let spawned = thread::Builder::new()
            .name(format!("pds-engine-retry-{generation}-{attempt}"))
            .spawn(move || {
                thread::sleep(delay);
                core.retry_due(epoch, generation);
            });
        if let Err(spawn_error) = spawned {
            {
                let mut state = self.lock(&self.state);
                state.retry_pending = false;
            }
            self.emit(generation, None, |generation, seq| EngineEvent {
                generation,
                seq,
                kind: EngineEventKind::RetryExhausted,
                error: Some(format!("Could not schedule an engine retry: {spawn_error}")),
                ..EngineEvent::default()
            });
        }
    }

    fn retry_due(self: &Arc<Self>, epoch: u64, parent: u64) {
        let _guard = self.lock(&self.start_lock);
        let (generation, root, socket, binary) = {
            let mut state = self.lock(&self.state);
            if state.retry_epoch != epoch
                || !state.retry_pending
                || state.generation != parent
                || state.session.is_some()
            {
                return;
            }
            state.retry_pending = false;
            state.generation = state.generation.wrapping_add(1);
            state.seq = 0;
            state.phase = Phase::Starting;
            state.failure = None;
            state.last_error = None;
            state.stderr_tail.clear();
            (
                state.generation,
                state.root.clone(),
                state.socket.clone(),
                state.binary.clone(),
            )
        };
        let (Some(root), Some(socket)) = (root, socket) else {
            self.fail_start(
                generation,
                "The engine session lost its root or socket path".to_owned(),
            );
            return;
        };
        self.spawn_process(generation, root, socket, binary);
    }

    fn schedule_stability_check(self: &Arc<Self>, generation: u64) {
        let window = self.config.stability_window;
        if window.is_zero() {
            return;
        }
        let core = self.clone();
        let _ = thread::Builder::new()
            .name(format!("pds-engine-stability-{generation}"))
            .spawn(move || {
                thread::sleep(window);
                let mut state = core.lock(&core.state);
                if state.generation == generation && state.session.is_some() {
                    state.retry_attempt = 0;
                    state.retry_pending = false;
                }
            });
    }

    fn run_connection(self: &Arc<Self>, session: Arc<LiveSession>) {
        loop {
            if !session.alive.load(Ordering::Acquire) || session.intentional.load(Ordering::Acquire)
            {
                return;
            }
            {
                let state = self.lock(&self.state);
                if state.generation != session.generation {
                    return;
                }
            }

            let deadline = Instant::now() + self.config.connect_timeout;
            let stream = loop {
                if !session.alive.load(Ordering::Acquire)
                    || session.intentional.load(Ordering::Acquire)
                {
                    return;
                }
                match UnixStream::connect(&session.socket) {
                    Ok(stream) => break stream,
                    Err(error) => {
                        if Instant::now() >= deadline {
                            self.connection_failed(
                                &session,
                                format!("Could not connect to engine control socket: {error}"),
                            );
                            return;
                        }
                    }
                }
                thread::sleep(self.config.connect_poll);
            };

            let reader_stream = match stream.try_clone() {
                Ok(stream) => stream,
                Err(error) => {
                    self.connection_failed(
                        &session,
                        format!("Could not clone the engine control socket: {error}"),
                    );
                    return;
                }
            };
            let id = session.next_connection.fetch_add(1, Ordering::AcqRel) + 1;
            let connection = Arc::new(Connection {
                id,
                writer: Mutex::new(stream),
            });
            *session
                .connection
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(connection.clone());

            // Every connection is handshaken: both current engines answer
            // with a Snapshot; an engine that ignores Hello still works
            // through the legacy update stream.
            let _ = write_connection(&connection, &WireCommand::Hello);
            self.mark_connected(session.generation);
            let mut tracker = SequenceTracker {
                awaiting_since: Some(Instant::now()),
                ..SequenceTracker::default()
            };

            let mut reader = BufReader::new(reader_stream);
            let mut buffer = Vec::new();
            loop {
                if !session.alive.load(Ordering::Acquire)
                    || session.intentional.load(Ordering::Acquire)
                {
                    break;
                }
                match read_line_bounded(&mut reader, self.config.max_line_bytes, &mut buffer) {
                    Ok(ReadLine::Line(bytes)) => {
                        if bytes.is_empty() {
                            continue;
                        }
                        let line = String::from_utf8_lossy(&bytes);
                        self.handle_line(session.generation, &connection, &line, &mut tracker);
                    }
                    Ok(ReadLine::Eof) => break,
                    Ok(ReadLine::TooLong) => {
                        self.note_failure(
                            session.generation,
                            format!(
                                "Engine update exceeded {} bytes on one line",
                                self.config.max_line_bytes
                            ),
                        );
                        break;
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => {
                        self.note_failure(
                            session.generation,
                            format!("Engine control socket read failed: {error}"),
                        );
                        break;
                    }
                }
            }

            {
                let mut slot = session
                    .connection
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if slot.as_ref().map(|connection| connection.id) == Some(id) {
                    *slot = None;
                }
            }

            if !session.alive.load(Ordering::Acquire) || session.intentional.load(Ordering::Acquire)
            {
                return;
            }
            thread::sleep(self.config.reconnect_interval);
        }
    }

    fn handle_line(
        &self,
        generation: u64,
        connection: &Connection,
        line: &str,
        tracker: &mut SequenceTracker,
    ) {
        let decoded = match crate::protocol::decode_line(line) {
            Ok(decoded) => decoded,
            Err(error) => {
                eprintln!("pds-native: invalid engine update: {error}");
                return;
            }
        };
        match decoded {
            Incoming::Snapshot(snapshot) => {
                tracker.observe_snapshot(&snapshot);
                self.emit(generation, Some(connection.id), |generation, seq| {
                    EngineEvent {
                        generation,
                        seq,
                        kind: EngineEventKind::Snapshot,
                        snapshot: Some(snapshot),
                        ..EngineEvent::default()
                    }
                });
            }
            Incoming::Update(update) => {
                tracker.observe_update(&update, connection);
                match update.update.as_str() {
                    "Failed" => self.note_failure(
                        generation,
                        update
                            .error
                            .clone()
                            .unwrap_or_else(|| "engine reported Failed".to_owned()),
                    ),
                    "EngineStarted" | "AuthRequired" | "SignedOut" => {
                        self.clear_failure(generation);
                    }
                    _ => {}
                }
                self.emit(generation, Some(connection.id), |generation, seq| {
                    EngineEvent {
                        generation,
                        seq,
                        kind: EngineEventKind::Update,
                        update: Some(update),
                        ..EngineEvent::default()
                    }
                });
            }
        }
    }

    fn connection_failed(&self, session: &Arc<LiveSession>, message: String) {
        if session.intentional.load(Ordering::Acquire) || !session.alive.load(Ordering::Acquire) {
            return;
        }
        self.note_failure(session.generation, message);
        let _ = self.signal_group(session, libc::SIGKILL);
    }

    fn mark_connected(&self, generation: u64) {
        let mut state = self.lock(&self.state);
        if state.generation == generation && state.session.is_some() {
            state.phase = Phase::Running;
        }
    }

    fn note_failure(&self, generation: u64, message: String) {
        let mut state = self.lock(&self.state);
        if state.generation != generation {
            return;
        }
        if state.failure.is_none() {
            state.failure = Some(message.clone());
        }
        state.last_error = Some(message);
    }

    fn clear_failure(&self, generation: u64) {
        let mut state = self.lock(&self.state);
        if state.generation == generation {
            state.failure = None;
            state.last_error = None;
        }
    }

    fn send_to_session(
        &self,
        session: &Arc<LiveSession>,
        command: &WireCommand,
    ) -> Result<(), EngineError> {
        let connection = session
            .connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .ok_or(EngineError::NotConnected)?;
        write_connection(&connection, command)
    }

    fn remove_stale_socket(&self, socket: &Path) {
        if matches!(probe_socket(socket), SocketProbe::Stale) {
            let _ = fs::remove_file(socket);
        }
    }

    fn signal_group(&self, session: &LiveSession, signal: i32) -> Result<(), EngineError> {
        let pid = session.pid as i32;
        // The engine is the leader of its own process group; the sidecar
        // inherits it, so signalling the group also covers an engine that
        // stopped before its cleanup ran.
        let result = unsafe { libc::kill(-pid, signal) };
        if result == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ESRCH) {
            Ok(())
        } else {
            Err(EngineError::Io(format!(
                "Could not signal the engine process group: {error}"
            )))
        }
    }

    fn emit(
        &self,
        generation: u64,
        connection: Option<u64>,
        build: impl FnOnce(u64, u64) -> EngineEvent,
    ) {
        let event = {
            let mut state = self.lock(&self.state);
            if state.generation != generation {
                return;
            }
            if let Some(connection_id) = connection {
                let Some(session) = state.session.as_ref() else {
                    return;
                };
                let current = session
                    .connection
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .as_ref()
                    .map(|connection| connection.id);
                if current != Some(connection_id) {
                    return;
                }
            }
            state.seq = state.seq.wrapping_add(1);
            let seq = state.seq;
            build(generation, seq)
        };
        let _ = self.events.send(event);
    }

    fn lock<'a, T>(&self, mutex: &'a Mutex<T>) -> std::sync::MutexGuard<'a, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

struct LiveSession {
    generation: u64,
    pid: u32,
    alive: AtomicBool,
    intentional: AtomicBool,
    connection: Mutex<Option<Arc<Connection>>>,
    next_connection: AtomicU64,
    stderr: Arc<StderrTail>,
    latch: ExitLatch,
    socket: PathBuf,
}

struct Connection {
    id: u64,
    writer: Mutex<UnixStream>,
}

/// How long the bridge waits for a requested Snapshot before asking again.
const SNAPSHOT_RETRY: Duration = Duration::from_secs(2);

/// Tracks the engine's own instance/sequence. Every broadcast update carries
/// them; a gap asks for a fresh Snapshot instead of inferring the missed state.
#[derive(Default)]
struct SequenceTracker {
    instance: Option<String>,
    last_seq: Option<u64>,
    awaiting_since: Option<Instant>,
}

impl SequenceTracker {
    fn observe_snapshot(&mut self, snapshot: &Snapshot) {
        self.instance = Some(snapshot.instance.clone());
        self.last_seq = snapshot.seq.parse().ok();
        self.awaiting_since = None;
    }

    fn observe_update(&mut self, update: &UpdatePayload, connection: &Connection) {
        let instance_changed = match (&update.instance, &self.instance) {
            (Some(next), Some(current)) => next != current,
            (Some(_), None) => true,
            _ => false,
        };
        if instance_changed {
            self.instance = update.instance.clone();
            self.last_seq = update.seq.as_deref().and_then(|seq| seq.parse().ok());
            self.awaiting_since = None;
            return;
        }
        if self.instance.is_none() {
            self.instance = update.instance.clone();
        }
        let Some(seq) = update.seq.as_deref().and_then(|seq| seq.parse().ok()) else {
            return;
        };
        let Some(last) = self.last_seq else {
            self.last_seq = Some(seq);
            return;
        };
        if seq > last.saturating_add(1) {
            let request = self
                .awaiting_since
                .is_none_or(|since| since.elapsed() >= SNAPSHOT_RETRY);
            if request {
                let _ = write_connection(connection, &WireCommand::Hello);
                self.awaiting_since = Some(Instant::now());
            }
        }
        if seq > last {
            self.last_seq = Some(seq);
        }
    }
}

#[derive(Default)]
struct ExitLatch {
    done: Mutex<bool>,
    ready: Condvar,
}

impl ExitLatch {
    fn finish(&self) {
        *self
            .done
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
        self.ready.notify_all();
    }

    fn wait_timeout(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut done = self
            .done
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while !*done {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (next, _) = self
                .ready
                .wait_timeout(done, deadline - now)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            done = next;
        }
        true
    }
}

struct StderrTail {
    data: Mutex<Vec<u8>>,
    limit: usize,
}

impl StderrTail {
    fn new(limit: usize) -> Self {
        Self {
            data: Mutex::new(Vec::new()),
            limit,
        }
    }

    fn push(&self, chunk: &[u8]) {
        if self.limit == 0 || chunk.is_empty() {
            return;
        }
        let mut data = self
            .data
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if chunk.len() >= self.limit {
            data.clear();
            data.extend_from_slice(&chunk[chunk.len() - self.limit..]);
            return;
        }
        let excess = (data.len() + chunk.len()).saturating_sub(self.limit);
        if excess > 0 {
            data.drain(..excess);
        }
        data.extend_from_slice(chunk);
    }

    fn snapshot(&self) -> String {
        let data = self
            .data
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        String::from_utf8_lossy(&data).trim().to_owned()
    }
}

enum SocketProbe {
    Absent,
    Live,
    Stale,
    Error(io::Error),
}

fn probe_socket(path: &Path) -> SocketProbe {
    match fs::symlink_metadata(path) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return SocketProbe::Absent,
        Err(error) => return SocketProbe::Error(error),
    }
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            // A dangling symlink cannot be a live engine, but it still owns
            // the path and must be removed before the engine can bind.
            return SocketProbe::Stale;
        }
        Err(error) => return SocketProbe::Error(error),
    };
    if !metadata.file_type().is_socket() {
        // A leftover regular file cannot be a live engine.
        return SocketProbe::Stale;
    }
    match UnixStream::connect(path) {
        Ok(_) => SocketProbe::Live,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::NotFound
                    | io::ErrorKind::ConnectionReset
            ) =>
        {
            SocketProbe::Stale
        }
        Err(error) => SocketProbe::Error(error),
    }
}

fn write_connection(connection: &Connection, command: &WireCommand) -> Result<(), EngineError> {
    let line = command.line();
    let mut writer = connection
        .writer
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    writer
        .write_all(line.as_bytes())
        .and_then(|_| writer.flush())
        .map_err(|error| EngineError::Io(format!("Engine control write failed: {error}")))
}

fn pump_stderr(mut pipe: impl Read, tail: Arc<StderrTail>) {
    let mut buffer = [0u8; 4096];
    loop {
        match pipe.read(&mut buffer) {
            Ok(0) => return,
            Ok(read) => {
                tail.push(&buffer[..read]);
                let _ = io::stderr().write_all(&buffer[..read]);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return,
        }
    }
}

fn exit_parts(status: &ExitStatus) -> (Option<i32>, Option<String>) {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        (status.code(), status.signal().map(signal_name))
    }
    #[cfg(not(unix))]
    {
        (status.code(), None)
    }
}

#[cfg(unix)]
fn signal_name(signal: i32) -> String {
    match signal {
        libc::SIGKILL => "SIGKILL",
        libc::SIGTERM => "SIGTERM",
        libc::SIGINT => "SIGINT",
        libc::SIGHUP => "SIGHUP",
        libc::SIGQUIT => "SIGQUIT",
        libc::SIGABRT => "SIGABRT",
        libc::SIGSEGV => "SIGSEGV",
        libc::SIGPIPE => "SIGPIPE",
        _ => return format!("signal {signal}"),
    }
    .to_owned()
}

fn configure_child(command: &mut Command) {
    #[cfg(unix)]
    {
        command.process_group(0);
        #[cfg(target_os = "linux")]
        unsafe {
            command.pre_exec(|| {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::getppid() == 1 {
                    return Err(io::Error::other(
                        "the parent exited before the sync engine started",
                    ));
                }
                Ok(())
            });
        }
    }
}

fn absolute_path(path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        env::current_dir()
            .map(|current| current.join(&path))
            .unwrap_or(path)
    }
}

fn resolve_root(root: Option<String>) -> String {
    root.filter(|root| !root.trim().is_empty())
        .or_else(|| {
            env::var("PDS_SYNC_ROOT")
                .ok()
                .filter(|root| !root.trim().is_empty())
        })
        .or_else(|| {
            env::var_os("HOME").map(|home| {
                PathBuf::from(home)
                    .join("ProtonDrive")
                    .display()
                    .to_string()
            })
        })
        .unwrap_or_else(|| "/tmp/ProtonDrive".to_owned())
}

fn resolve_socket(socket: Option<String>) -> PathBuf {
    if let Some(socket) = socket.filter(|socket| !socket.trim().is_empty()) {
        return PathBuf::from(socket);
    }
    // `PDS_ENGINE_GO_SOCK` and `pds-engine-go.sock` are the legacy socket
    // names. They are intentionally kept so an app upgrade resumes on the same
    // protocol endpoint.
    if let Some(socket) = env::var_os("PDS_ENGINE_GO_SOCK").filter(|value| !value.is_empty()) {
        return PathBuf::from(socket);
    }
    if let Some(runtime) = env::var_os("XDG_RUNTIME_DIR").filter(|value| !value.is_empty()) {
        return PathBuf::from(runtime).join("pds-engine-go.sock");
    }
    env::temp_dir().join("pds-engine-go.sock")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{fake_engine, wait_for};

    struct Harness {
        core: Arc<EngineCore>,
        receiver: broadcast::Receiver<EngineEvent>,
        root: tempfile::TempDir,
        marker: PathBuf,
        socket: PathBuf,
    }

    impl Harness {
        fn new(mode: &str) -> Self {
            Self::tuned(mode, |_| {})
        }

        fn tuned(mode: &str, tune: impl FnOnce(&mut SupervisorConfig)) -> Self {
            let root = tempfile::tempdir().expect("temp dir");
            let socket = root.path().join("engine.sock");
            let marker = root.path().join("spawns");
            let mut config = SupervisorConfig {
                binary_override: Some(fake_engine().to_path_buf()),
                extra_env: vec![
                    ("FAKE_ENGINE_MODE".to_owned(), mode.to_owned()),
                    (
                        "FAKE_ENGINE_MARKER".to_owned(),
                        marker.display().to_string(),
                    ),
                ],
                connect_timeout: Duration::from_millis(800),
                connect_poll: Duration::from_millis(5),
                reconnect_interval: Duration::from_millis(20),
                shutdown_timeout: Duration::from_millis(250),
                kill_timeout: Duration::from_millis(500),
                retry_delays: vec![Duration::from_millis(20); 5],
                stability_window: Duration::from_secs(30),
                max_line_bytes: 1024 * 1024,
                stderr_tail_bytes: 16 * 1024,
            };
            tune(&mut config);
            let core = Arc::new(EngineCore::new(config));
            let receiver = core.subscribe();
            Self {
                core,
                receiver,
                root,
                marker,
                socket,
            }
        }

        fn start(&self) -> StartResult {
            self.core
                .start(
                    Some(self.root.path().display().to_string()),
                    Some(self.socket.display().to_string()),
                )
                .expect("start")
        }

        fn spawn_count(&self) -> usize {
            fs::read_to_string(&self.marker)
                .map(|contents| contents.lines().filter(|line| !line.is_empty()).count())
                .unwrap_or(0)
        }
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            let _ = self.core.stop_blocking();
        }
    }

    fn events_until(
        receiver: &mut broadcast::Receiver<EngineEvent>,
        mut predicate: impl FnMut(&EngineEvent) -> bool,
    ) -> Vec<EngineEvent> {
        let mut events = Vec::new();
        wait_for(Duration::from_secs(5), || {
            loop {
                match receiver.try_recv() {
                    Ok(event) => {
                        let matched = predicate(&event);
                        events.push(event);
                        if matched {
                            return true;
                        }
                    }
                    Err(broadcast::error::TryRecvError::Empty) => return false,
                    Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                    Err(broadcast::error::TryRecvError::Closed) => {
                        panic!("event stream closed before the expected event")
                    }
                }
            }
        });
        events
    }

    #[test]
    fn stderr_tail_keeps_only_the_most_recent_bytes() {
        let tail = StderrTail::new(8);
        tail.push(b"0123456789");
        assert_eq!(tail.snapshot(), "23456789");
        tail.push(b"abc");
        assert_eq!(tail.snapshot(), "56789abc");
    }

    #[test]
    fn normal_engine_frames_snapshot_and_updates() {
        let mut harness = Harness::new("normal");
        let start = harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event
                .update
                .as_ref()
                .is_some_and(|update| update.update == "Activity")
        });
        assert!(
            events
                .iter()
                .all(|event| event.generation == start.generation)
        );
        assert!(
            events
                .iter()
                .any(|event| event.kind == EngineEventKind::Starting)
        );
        let snapshot = events
            .iter()
            .find_map(|event| event.snapshot.as_ref())
            .expect("snapshot event");
        assert_eq!(snapshot.instance, "inst-1");
        assert_eq!(snapshot.seq, "10");
        let status_snapshot = snapshot.status.as_ref().expect("status section");
        assert_eq!(status_snapshot.cache_used, "10737418240");
        assert_eq!(status_snapshot.cache_cap, None);
        assert_eq!(status_snapshot.synced_nodes, "3");
        let status = events
            .iter()
            .filter_map(|event| event.update.as_ref())
            .find(|update| update.update == "Status")
            .expect("status update");
        assert_eq!(status.cache_used.as_deref(), Some("9007199254740993"));
        assert_eq!(status.cache_cap.as_deref(), Some("18446744073709551615"));
        assert_eq!(status.instance.as_deref(), Some("inst-1"));
        assert_eq!(status.seq.as_deref(), Some("11"));
        let activity = events
            .iter()
            .filter_map(|event| event.update.as_ref())
            .find(|update| update.update == "Activity")
            .expect("activity after invalid JSON");
        assert_eq!(activity.kind.as_deref(), Some("normal-activity"));
    }

    #[test]
    fn engine_sequence_gap_requests_a_fresh_snapshot() {
        let mut harness = Harness::new("normal");
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event
                .update
                .as_ref()
                .is_some_and(|update| update.kind.as_deref() == Some("after-gap"))
        });
        let snapshots: Vec<_> = events
            .iter()
            .filter_map(|event| event.snapshot.as_ref())
            .collect();
        assert_eq!(snapshots.len(), 2, "expected a gap-triggered Snapshot");
        assert_eq!(snapshots[0].seq, "10");
        assert_eq!(snapshots[1].seq, "14");
        let after_gap = events
            .iter()
            .filter_map(|event| event.update.as_ref())
            .find(|update| update.kind.as_deref() == Some("after-gap"))
            .expect("after-gap activity");
        assert_eq!(after_gap.seq.as_deref(), Some("15"));
    }

    #[test]
    fn early_exit_preserves_stderr_and_schedules_retry() {
        let mut harness = Harness::tuned("early-exit", |config| {
            config.retry_delays = vec![Duration::from_secs(5); 5];
        });
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::Retry
        });
        let stopped = events
            .iter()
            .find_map(|event| event.stop.as_ref())
            .expect("stopped event");
        assert_eq!(stopped.code, Some(2));
        assert!(stopped.stderr.contains("fake-engine: boom"));
        assert!(!stopped.intentional);
        assert!(
            stopped
                .error
                .as_deref()
                .is_some_and(|error| error.contains("fake-engine: boom"))
        );
        let retry = events
            .iter()
            .find_map(|event| event.retry.as_ref())
            .expect("retry event");
        assert_eq!(retry.attempt, 1);
        assert_eq!(retry.max_attempts, 5);
        harness.core.stop_blocking().unwrap();
        thread::sleep(Duration::from_millis(80));
        assert_eq!(harness.spawn_count(), 1, "stop must cancel the retry");
    }

    #[test]
    fn failed_diagnostic_takes_precedence_over_generic_exit() {
        let mut harness = Harness::new("fail-then-exit");
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::Retry
        });
        let stopped = events
            .iter()
            .find_map(|event| event.stop.as_ref())
            .expect("stopped event");
        assert_eq!(stopped.error.as_deref(), Some("policy denied by test"));
        let retry = events
            .iter()
            .find_map(|event| event.retry.as_ref())
            .expect("retry event");
        assert_eq!(retry.error.as_deref(), Some("policy denied by test"));
    }

    #[test]
    fn stale_generation_commands_are_rejected() {
        let mut harness = Harness::new("normal");
        let start = harness.start();
        let _ = events_until(&mut harness.receiver, |event| event.snapshot.is_some());
        harness.core.stop_blocking().unwrap();
        let next = harness.start();
        assert!(next.generation > start.generation);
        let error = harness
            .core
            .command(
                start.generation,
                WireCommand::DeleteLocal("Docs/report.txt".to_owned()),
            )
            .expect_err("stale command");
        assert_eq!(error.code(), "ERR_ENGINE_STALE_GENERATION");
    }

    #[test]
    fn reconnect_reuses_the_same_process_and_handshake() {
        let mut harness = Harness::new("reconnect");
        let start = harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event
                .update
                .as_ref()
                .is_some_and(|update| update.kind.as_deref() == Some("second"))
        });
        let kinds: Vec<_> = events
            .iter()
            .filter_map(|event| event.update.as_ref())
            .filter_map(|update| update.kind.clone())
            .collect();
        assert!(kinds.iter().any(|kind| kind == "first"));
        assert!(kinds.iter().any(|kind| kind == "second"));
        assert_eq!(
            events
                .iter()
                .filter(|event| event.kind == EngineEventKind::Starting)
                .count(),
            1
        );
        assert!(
            events
                .iter()
                .all(|event| event.generation == start.generation)
        );
        assert_eq!(harness.spawn_count(), 1);
    }

    #[test]
    fn retry_budget_is_five_and_then_exhausted() {
        let mut harness = Harness::new("early-exit");
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::RetryExhausted
        });
        let retries: Vec<_> = events
            .iter()
            .filter_map(|event| event.retry.as_ref())
            .collect();
        assert_eq!(retries.len(), 5);
        assert_eq!(
            retries
                .iter()
                .map(|retry| retry.attempt)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5]
        );
        let exhausted = events.last().expect("exhausted event");
        assert_eq!(exhausted.kind, EngineEventKind::RetryExhausted);
        assert!(exhausted.error.is_some());
        assert_eq!(harness.spawn_count(), 6);
    }

    #[test]
    fn stability_window_resets_the_retry_budget() {
        let mut harness = Harness::tuned("exit-after", |config| {
            config.retry_delays = vec![Duration::from_millis(30); 5];
            config.stability_window = Duration::from_millis(40);
            config
                .extra_env
                .push(("FAKE_ENGINE_LIFETIME_MS".to_owned(), "120".to_owned()));
        });
        harness.start();
        let mut retry_ones = 0;
        let events = events_until(&mut harness.receiver, |event| {
            if event.kind == EngineEventKind::Retry
                && event.retry.as_ref().is_some_and(|retry| retry.attempt == 1)
            {
                retry_ones += 1;
            }
            retry_ones >= 2
        });
        let retries: Vec<_> = events
            .iter()
            .filter_map(|event| event.retry.as_ref())
            .collect();
        assert!(retries.len() >= 2);
        assert!(retries.iter().all(|retry| retry.attempt == 1));
        assert!(
            !events
                .iter()
                .any(|event| event.kind == EngineEventKind::RetryExhausted)
        );
    }

    #[test]
    fn intentional_shutdown_kills_and_reaps() {
        let mut harness = Harness::new("ignore-shutdown");
        let start = harness.start();
        let _ = events_until(&mut harness.receiver, |event| event.snapshot.is_some());
        let pid = start.pid.expect("pid");
        harness.core.stop_blocking().unwrap();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::Stopped
        });
        let stopped = events
            .iter()
            .find_map(|event| event.stop.as_ref())
            .expect("stopped");
        assert!(stopped.intentional);
        assert_eq!(stopped.reason, "shutdown");
        assert_process_gone(pid);
        thread::sleep(Duration::from_millis(80));
        assert!(
            !events
                .iter()
                .any(|event| event.kind == EngineEventKind::Retry)
        );
    }

    #[test]
    fn live_socket_is_not_removed_or_duplicated() {
        let mut harness = Harness::new("normal");
        let listener = std::os::unix::net::UnixListener::bind(&harness.socket).unwrap();
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::Stopped
        });
        let stopped = events
            .iter()
            .find_map(|event| event.stop.as_ref())
            .expect("stopped");
        assert!(
            stopped
                .error
                .as_deref()
                .is_some_and(|error| error.contains("already listening"))
        );
        let connection = UnixStream::connect(&harness.socket);
        assert!(connection.is_ok(), "live socket was removed");
        drop(listener);
        assert_eq!(harness.spawn_count(), 0);
    }

    #[test]
    fn connect_timeout_reports_the_socket_error() {
        let mut harness = Harness::tuned("no-bind", |config| {
            config.connect_timeout = Duration::from_millis(150);
            config.retry_delays = vec![Duration::from_secs(5); 5];
        });
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::Stopped
        });
        let stopped = events
            .iter()
            .find_map(|event| event.stop.as_ref())
            .expect("stopped");
        assert!(
            stopped
                .error
                .as_deref()
                .is_some_and(|error| error.contains("control socket"))
        );
        assert_eq!(harness.spawn_count(), 1);
    }

    #[test]
    fn missing_executable_does_not_retry() {
        let mut harness = Harness::tuned("normal", |config| {
            config.binary_override = Some(PathBuf::from("/definitely/not/pds-engine"));
        });
        harness.start();
        let events = events_until(&mut harness.receiver, |event| {
            event.kind == EngineEventKind::Stopped
        });
        let stopped = events
            .iter()
            .find_map(|event| event.stop.as_ref())
            .expect("stopped");
        assert!(
            stopped
                .error
                .as_deref()
                .is_some_and(|error| error.contains("not found"))
        );
        thread::sleep(Duration::from_millis(60));
        assert_eq!(harness.spawn_count(), 0);
        assert!(
            !events
                .iter()
                .any(|event| event.kind == EngineEventKind::Retry)
        );
    }

    #[test]
    fn stale_regular_file_at_socket_path_is_replaced() {
        let mut harness = Harness::new("normal");
        fs::write(&harness.socket, b"stale").unwrap();
        harness.start();
        let events = events_until(&mut harness.receiver, |event| event.snapshot.is_some());
        assert!(!events.is_empty());
    }

    #[test]
    fn duplicate_start_is_rejected() {
        let harness = Harness::new("normal");
        harness.start();
        let error = harness.core.start(None, None).expect_err("duplicate");
        assert_eq!(error.code(), "ERR_ENGINE_ALREADY_RUNNING");
    }

    /// Optional real-engine smoke. Build the engine first and run with
    /// `PDS_REAL_ENGINE_BIN=/path/to/pds-engine cargo test --lib
    /// real_engine_smoke -- --ignored --nocapture`.
    ///
    /// The engine is pointed at an isolated root/socket/XDG tree. It
    /// deliberately fails loudly when its sidecar is missing, so this test
    /// supplies an isolated scripted sidecar. No real Proton/SDK process or
    /// production state is used.
    #[test]
    #[ignore = "requires PDS_REAL_ENGINE_BIN and an isolated root"]
    fn real_engine_smoke() {
        let binary = env::var_os("PDS_REAL_ENGINE_BIN").expect("PDS_REAL_ENGINE_BIN");
        let isolated = tempfile::tempdir().expect("isolated state dir");
        let sidecar = write_scripted_sidecar(isolated.path());
        let mut harness = Harness::tuned("ignored", |config| {
            config.binary_override = Some(PathBuf::from(binary));
            config.extra_env.extend([
                ("PDS_SIDECAR_CMD".to_owned(), sidecar.display().to_string()),
                // Keep this smoke on the mirror path: it exercises the engine
                // process/wire boundary, not the host's FUSE availability.
                ("PDS_SYNC_MODE".to_owned(), "mirror".to_owned()),
                (
                    "XDG_DATA_HOME".to_owned(),
                    isolated.path().join("data").display().to_string(),
                ),
                (
                    "HOME".to_owned(),
                    isolated.path().join("home").display().to_string(),
                ),
            ]);
        });
        let start = harness.start();
        let mut saw_snapshot = false;
        let mut saw_signed_out = false;
        let events = events_until(&mut harness.receiver, |event| {
            saw_snapshot |= event.snapshot.is_some();
            // The auth gate may finish before the adapter connects, in which
            // case the first Snapshot already carries the signed-out state.
            saw_signed_out |= event
                .snapshot
                .as_ref()
                .is_some_and(|snapshot| snapshot.auth.state == "signed_out")
                || event
                    .update
                    .as_ref()
                    .is_some_and(|update| update.update == "AuthRequired");
            saw_snapshot && saw_signed_out
        });
        let snapshot = events
            .iter()
            .find_map(|event| event.snapshot.as_ref())
            .expect("real engine Snapshot");
        assert_eq!(snapshot.protocol, 1);
        assert!(!snapshot.instance.is_empty());
        assert!(snapshot.seq.parse::<u64>().is_ok());
        assert!(
            saw_signed_out,
            "the isolated sidecar must answer auth.status as signed out"
        );
        assert!(
            events
                .iter()
                .any(|event| event.generation == start.generation)
        );
        harness.core.stop_blocking().unwrap();
        assert_process_gone(start.pid.expect("pid"));
    }

    /// A std-only stand-in for the Node SDK sidecar. It answers the runtime's
    /// startup `auth.status` RPC as signed out and keeps its stdin open until
    /// the engine shuts it down.
    fn write_scripted_sidecar(directory: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let path = directory.join("scripted-sidecar.sh");
        let script = r#"#!/bin/sh
while IFS= read -r line; do
    id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
    case "$line" in
        *'"method":"auth.status"'*)
            printf '{"jsonrpc":"2.0","id":%s,"result":{"loggedIn":false,"email":null}}\n' "$id"
            ;;
        *)
            printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
            ;;
    esac
done
"#;
        fs::write(&path, script).expect("write scripted sidecar");
        let mut permissions = fs::metadata(&path)
            .expect("scripted sidecar metadata")
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod scripted sidecar");
        path
    }

    fn assert_process_gone(pid: u32) {
        let result = unsafe { libc::kill(pid as i32, 0) };
        if result == 0 {
            panic!("process {pid} is still alive");
        }
        let error = io::Error::last_os_error();
        assert_eq!(error.raw_os_error(), Some(libc::ESRCH));
    }
}
