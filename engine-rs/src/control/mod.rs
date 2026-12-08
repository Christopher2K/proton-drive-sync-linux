//! Unix-socket control server and authoritative Snapshot hub.
//!
//! The server owns the control socket boundary only. It decodes JSON-line
//! commands, answers `Hello` from the Snapshot hub per client, forwards
//! lifecycle commands to the runtime actor over a bounded channel, and
//! broadcasts runtime updates with instance/sequence fencing. It deliberately
//! contains no sync, auth, store, or sidecar logic.
//!
//! Process startup should bind early (before the sidecar) so the native
//! adapter's connection window is satisfied:
//!
//! ```ignore
//! let server = ControlServer::bind(ControlConfig::new(socket_path)).await?;
//! let handle = server.handle();
//! let (commands_tx, commands_rx) = tokio::sync::mpsc::channel(64);
//! tokio::spawn(server.serve(commands_tx));
//! // ...start the sidecar and runtime, then use handle.broadcast(...)
//! ```
//!
//! # Shutdown
//!
//! `Shutdown` is forwarded to the runtime actor like any other command; the
//! runtime should broadcast the final `Exited` update and then call
//! [`ControlHandle::shutdown`]. That cancels the accept loop, drains bounded
//! per-client writers, joins client tasks, and removes the socket file. The
//! same handle is also the single cancellation path for SIGINT/SIGTERM.

mod client;
mod snapshot_hub;
#[cfg(test)]
mod tests;

pub use snapshot_hub::SnapshotHub;

use client::{LineStatus, read_line_bounded, wait_cancelled, writer_loop};

use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::BufReader,
    net::{UnixListener, UnixStream, unix::OwnedReadHalf},
    sync::{mpsc, watch},
    task::JoinSet,
};

use crate::wire::{Command, Snapshot, SyncMode, Update};

use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};

/// Default bound for one client's outbound queue (matches the Go engine's
/// per-client channel).
pub const DEFAULT_CLIENT_QUEUE_CAPACITY: usize = 64;
/// Default maximum command-line size accepted from a client (1 MiB).
pub const DEFAULT_MAX_COMMAND_LINE: usize = 1024 * 1024;
/// Default per-write timeout before a client is considered dead.
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// Default grace period for client tasks to drain during shutdown.
pub const DEFAULT_CLIENT_SHUTDOWN_GRACE: Duration = Duration::from_secs(1);

/// Control server configuration.
#[derive(Debug, Clone)]
pub struct ControlConfig {
    /// Unix-socket path to bind.
    pub socket_path: PathBuf,
    /// Bounded outbound queue size per client. Slow clients drop updates.
    pub client_queue_capacity: usize,
    /// Maximum bytes in one inbound command line.
    pub max_command_line: usize,
    /// Per-write timeout.
    pub write_timeout: Duration,
    /// Grace period for client tasks during shutdown.
    pub client_shutdown_grace: Duration,
}

// Builder overrides and handle introspection are exercised by tests and the
// packaged adapter smoke; the runtime uses the production defaults.
#[allow(dead_code)]
impl ControlConfig {
    /// Creates a configuration with the production defaults.
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            client_queue_capacity: DEFAULT_CLIENT_QUEUE_CAPACITY,
            max_command_line: DEFAULT_MAX_COMMAND_LINE,
            write_timeout: DEFAULT_WRITE_TIMEOUT,
            client_shutdown_grace: DEFAULT_CLIENT_SHUTDOWN_GRACE,
        }
    }

    /// Overrides the per-client outbound queue bound.
    pub fn with_client_queue_capacity(mut self, capacity: usize) -> Self {
        self.client_queue_capacity = capacity;
        self
    }

    /// Overrides the maximum inbound command-line size.
    pub fn with_max_command_line(mut self, max: usize) -> Self {
        self.max_command_line = max;
        self
    }

    /// Overrides the per-write timeout.
    pub fn with_write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = timeout;
        self
    }

    /// Overrides the client shutdown grace period.
    pub fn with_client_shutdown_grace(mut self, grace: Duration) -> Self {
        self.client_shutdown_grace = grace;
        self
    }

    fn normalized(mut self) -> Self {
        self.client_queue_capacity = self.client_queue_capacity.max(1);
        self.max_command_line = self.max_command_line.max(1);
        self
    }
}

/// A lifecycle command forwarded from a control client to the runtime actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineCommand {
    /// Begins the browser fork-login flow.
    StartLogin,
    /// Freezes queues and event application.
    Pause,
    /// Resumes queues and event application.
    Resume,
    /// Signs out and clears the session.
    SignOut,
    /// Applies a live cache cap; `None` means unlimited.
    SetCacheCap(Option<u64>),
    /// Retries one dirty upload by root-relative path.
    RetryUpload(String),
    /// Deletes one dirty local file by root-relative path.
    DeleteLocal(String),
    /// Switches sync mode after the session restarts.
    SetMode(SyncMode),
    /// Intentional engine shutdown. The runtime must broadcast `Exited` and
    /// then call [`ControlHandle::shutdown`].
    Shutdown,
}

/// Control server setup errors.
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// A live engine already answers on the socket.
    #[error("another engine is already listening on {0}")]
    AlreadyRunning(PathBuf),
    /// The socket parent directory could not be created.
    #[error("create control socket directory {path}: {source}")]
    CreateDir {
        /// Directory path.
        path: PathBuf,
        /// Underlying error.
        source: io::Error,
    },
    /// The existing socket/file could not be inspected safely.
    #[error("probe control socket {path}: {source}")]
    Probe {
        /// Socket path.
        path: PathBuf,
        /// Underlying error.
        source: io::Error,
    },
    /// A stale socket could not be removed.
    #[error("remove stale control socket {path}: {source}")]
    RemoveStale {
        /// Socket path.
        path: PathBuf,
        /// Underlying error.
        source: io::Error,
    },
    /// Binding the socket failed.
    #[error("bind control socket {path}: {source}")]
    Bind {
        /// Socket path.
        path: PathBuf,
        /// Underlying error.
        source: io::Error,
    },
    /// Reading socket metadata after bind failed.
    #[error("control socket metadata {path}: {source}")]
    Metadata {
        /// Socket path.
        path: PathBuf,
        /// Underlying error.
        source: io::Error,
    },
    /// Other control-server I/O failed.
    #[error("control server I/O: {0}")]
    Io(#[from] io::Error),
}

/// A bound control socket.
///
/// Bind succeeds before the sidecar starts. Dropping the server without
/// serving still removes the socket file.
pub struct ControlServer {
    inner: Arc<ServerInner>,
    config: ControlConfig,
    listener: UnixListener,
    guard: SocketGuard,
}

impl ControlServer {
    /// Binds the control socket.
    ///
    /// If the path already exists, a live listener wins (returns
    /// [`ControlError::AlreadyRunning`]); only a stale socket or non-socket file
    /// is unlinked. New parent directories are created with mode `0700`,
    /// matching the Go engine's `MkdirAll(0o700)` behavior.
    pub async fn bind(config: ControlConfig) -> Result<Self, ControlError> {
        let config = config.normalized();
        let path = config.socket_path.clone();

        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(parent)
                .map_err(|source| ControlError::CreateDir {
                    path: parent.to_path_buf(),
                    source,
                })?;
        }

        probe_before_unlink(&path).await?;

        let listener = UnixListener::bind(&path).map_err(|source| ControlError::Bind {
            path: path.clone(),
            source,
        })?;
        let metadata = std::fs::metadata(&path).map_err(|source| ControlError::Metadata {
            path: path.clone(),
            source,
        })?;
        let guard = SocketGuard {
            path: path.clone(),
            dev: metadata.dev(),
            ino: metadata.ino(),
        };
        let (cancel_tx, _) = watch::channel(false);
        let inner = Arc::new(ServerInner {
            state: Mutex::new(State {
                hub: SnapshotHub::new(),
                clients: HashMap::new(),
            }),
            cancel_tx,
            stopped: AtomicBool::new(false),
            next_client_id: AtomicU64::new(1),
            socket_path: path,
        });
        Ok(Self {
            inner,
            config,
            listener,
            guard,
        })
    }

    #[allow(dead_code)]
    /// The bound socket path.
    pub fn socket_path(&self) -> &Path {
        &self.guard.path
    }

    /// Returns a cloneable handle for broadcasting and shutdown.
    pub fn handle(&self) -> ControlHandle {
        ControlHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Serves clients until cancellation.
    ///
    /// `commands` receives every lifecycle command except `Hello`. The channel
    /// is intentionally bounded so a stalled runtime applies backpressure to
    /// command readers rather than growing without limit.
    pub async fn serve(self, commands: mpsc::Sender<EngineCommand>) -> Result<(), ControlError> {
        let Self {
            inner,
            config,
            listener,
            guard,
        } = self;
        let mut cancel = inner.cancel_tx.subscribe();
        let mut tasks = JoinSet::new();

        loop {
            tokio::select! {
                biased;
                () = wait_cancelled(&mut cancel) => break,
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _address)) => {
                            let inner = Arc::clone(&inner);
                            let commands = commands.clone();
                            let config = config.clone();
                            tasks.spawn(async move {
                                serve_client(inner, stream, config, commands).await;
                            });
                        }
                        Err(error) => {
                            if inner.stopped.load(Ordering::Acquire) {
                                break;
                            }
                            eprintln!("pds-engine: control accept failed: {error}");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            }
        }

        drop(listener);

        // Let client readers/writers notice cancellation and drain a final
        // Exited notice. A stuck client is aborted when the grace expires.
        let grace = tokio::time::sleep(config.client_shutdown_grace);
        tokio::pin!(grace);
        loop {
            tokio::select! {
                biased;
                () = &mut grace => {
                    tasks.shutdown().await;
                    break;
                }
                joined = tasks.join_next() => {
                    if joined.is_none() {
                        break;
                    }
                }
            }
        }

        {
            let mut state = inner.lock();
            state.clients.clear();
        }
        drop(guard);
        Ok(())
    }
}

/// A cloneable control-server handle.
///
/// Broadcasts are stamped and folded by the shared Snapshot hub before they
/// reach any client. The handle is safe to call from the runtime actor or a
/// signal task.
#[derive(Clone)]
pub struct ControlHandle {
    inner: Arc<ServerInner>,
}

// Detached Snapshot/sequence accessors are consumed by tests and the packaged
// adapter smoke; broadcast and shutdown are the production paths.
#[allow(dead_code)]
impl ControlHandle {
    /// Broadcasts one update to every connected client and returns the stamped
    /// line.
    ///
    /// Slow clients whose bounded queue is full drop the update; the sequence
    /// still advances, so a Snapshot-capable client can detect the gap.
    pub fn broadcast(&self, update: Update) -> Update {
        self.inner.broadcast(update)
    }

    /// Returns a detached authoritative Snapshot stamped with the current
    /// instance and sequence. Does not advance the sequence and does not send
    /// to any client.
    pub fn snapshot(&self) -> Snapshot {
        self.inner.lock().hub.snapshot()
    }

    /// The process-scoped instance id.
    pub fn instance(&self) -> String {
        self.inner.lock().hub.instance().to_owned()
    }

    /// The last broadcast sequence.
    pub fn seq(&self) -> u64 {
        self.inner.lock().hub.seq()
    }

    /// The number of currently registered clients.
    pub fn client_count(&self) -> usize {
        self.inner.lock().clients.len()
    }

    /// Whether shutdown has been requested.
    pub fn is_shutdown(&self) -> bool {
        self.inner.stopped.load(Ordering::Acquire)
    }

    /// The bound socket path.
    pub fn socket_path(&self) -> &Path {
        &self.inner.socket_path
    }

    /// Requests clean shutdown: stops accepting, closes clients, and removes
    /// the socket. Idempotent.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }
}

struct ServerInner {
    state: Mutex<State>,
    cancel_tx: watch::Sender<bool>,
    stopped: AtomicBool,
    next_client_id: AtomicU64,
    #[allow(dead_code)]
    socket_path: PathBuf,
}

struct State {
    hub: SnapshotHub,
    clients: HashMap<u64, mpsc::Sender<Arc<str>>>,
}

impl ServerInner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn register(&self, id: u64, sink: mpsc::Sender<Arc<str>>) {
        let mut state = self.lock();
        if let Some(failure) = state.hub.replay_failure() {
            send_update(&sink, &failure);
        }
        state.clients.insert(id, sink);
    }

    fn remove_client(&self, id: u64) {
        self.lock().clients.remove(&id);
    }

    fn hello(&self, id: u64) {
        let state = self.lock();
        if let Some(sink) = state.clients.get(&id) {
            let snapshot = state.hub.snapshot();
            send_update(sink, &Update::Snapshot(Box::new(snapshot)));
        }
    }

    fn broadcast(&self, update: Update) -> Update {
        let mut state = self.lock();
        let stamped = state.hub.broadcast(update);
        match serde_json::to_string(&stamped) {
            Ok(json) => {
                let mut line = String::with_capacity(json.len() + 1);
                line.push_str(&json);
                line.push('\n');
                let line: Arc<str> = Arc::from(line);
                for (id, sink) in &state.clients {
                    if sink.try_send(Arc::clone(&line)).is_err() {
                        eprintln!("pds-engine: control dropping update for slow client {id}");
                    }
                }
            }
            Err(error) => {
                eprintln!("pds-engine: control failed to serialize update: {error}");
            }
        }
        stamped
    }

    fn shutdown(&self) {
        if !self.stopped.swap(true, Ordering::AcqRel) {
            self.cancel_tx.send_replace(true);
        }
    }
}

fn send_update(sink: &mpsc::Sender<Arc<str>>, update: &Update) {
    match serde_json::to_string(update) {
        Ok(json) => {
            let mut line = String::with_capacity(json.len() + 1);
            line.push_str(&json);
            line.push('\n');
            let _ = sink.try_send(Arc::from(line));
        }
        Err(error) => {
            eprintln!("pds-engine: control failed to serialize update: {error}");
        }
    }
}

async fn serve_client(
    inner: Arc<ServerInner>,
    stream: UnixStream,
    config: ControlConfig,
    commands: mpsc::Sender<EngineCommand>,
) {
    let id = inner.next_client_id.fetch_add(1, Ordering::Relaxed);
    let (read_half, write_half) = stream.into_split();
    let (sink, queue) = mpsc::channel(config.client_queue_capacity);
    inner.register(id, sink);

    let mut writer = tokio::spawn(writer_loop(
        write_half,
        queue,
        inner.cancel_tx.subscribe(),
        config.write_timeout,
    ));

    let reader_cancel = inner.cancel_tx.subscribe();
    let exit = {
        let reader = reader_loop(
            &inner,
            BufReader::new(read_half),
            id,
            &config,
            &commands,
            reader_cancel,
        );
        tokio::pin!(reader);
        tokio::select! {
            exit = &mut reader => exit,
            _ = &mut writer => ClientExit::Disconnected,
        }
    };

    // A client that asked for Shutdown stays registered until the writer
    // drains the runtime's final `Exited` broadcast. Every other exit removes
    // the client immediately.
    if exit != ClientExit::Shutdown {
        inner.remove_client(id);
    }
    if !writer.is_finished() {
        let wait = if exit == ClientExit::Shutdown {
            config.write_timeout.max(config.client_shutdown_grace)
        } else {
            config.client_shutdown_grace
        };
        match tokio::time::timeout(wait, &mut writer).await {
            Ok(_) => {}
            Err(_) => writer.abort(),
        }
    }
    inner.remove_client(id);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClientExit {
    Disconnected,
    Cancelled,
    Shutdown,
}

async fn reader_loop(
    inner: &Arc<ServerInner>,
    mut reader: BufReader<OwnedReadHalf>,
    id: u64,
    config: &ControlConfig,
    commands: &mpsc::Sender<EngineCommand>,
    mut cancel: watch::Receiver<bool>,
) -> ClientExit {
    let mut buffer = Vec::with_capacity(1024);
    loop {
        let status = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel) => return ClientExit::Cancelled,
            result = read_line_bounded(&mut reader, config.max_command_line, &mut buffer) => {
                match result {
                    Ok(status) => status,
                    Err(error) => {
                        eprintln!("pds-engine: control client {id} read failed: {error}");
                        return ClientExit::Disconnected;
                    }
                }
            }
        };

        match status {
            LineStatus::Eof => return ClientExit::Disconnected,
            LineStatus::Oversize => {
                eprintln!(
                    "pds-engine: control client {id} sent a command line over {} bytes",
                    config.max_command_line
                );
                continue;
            }
            LineStatus::Line => {}
        }

        if buffer.iter().all(|byte| byte.is_ascii_whitespace()) {
            continue;
        }

        let command: Command = match serde_json::from_slice(&buffer) {
            Ok(command) => command,
            Err(error) => {
                eprintln!("pds-engine: invalid command from client {id}: {error}");
                continue;
            }
        };

        match command {
            Command::Hello { .. } => inner.hello(id),
            Command::Unknown { cmd } => {
                eprintln!("pds-engine: unknown command {cmd:?} from client {id}");
            }
            command => {
                let Some(engine_command) = engine_command(command, id) else {
                    continue;
                };
                let shutdown = matches!(engine_command, EngineCommand::Shutdown);
                let sent = tokio::select! {
                    biased;
                    () = wait_cancelled(&mut cancel) => return ClientExit::Cancelled,
                    result = commands.send(engine_command) => result,
                };
                if sent.is_err() {
                    return ClientExit::Disconnected;
                }
                if shutdown {
                    return ClientExit::Shutdown;
                }
            }
        }
    }
}

fn engine_command(command: Command, client_id: u64) -> Option<EngineCommand> {
    match command {
        Command::Hello { .. } | Command::Unknown { .. } => None,
        Command::StartLogin => Some(EngineCommand::StartLogin),
        Command::Pause => Some(EngineCommand::Pause),
        Command::Resume => Some(EngineCommand::Resume),
        Command::SignOut => Some(EngineCommand::SignOut),
        Command::SetCacheCap { cap } => Some(EngineCommand::SetCacheCap(cap)),
        Command::RetryUpload { path } => Some(EngineCommand::RetryUpload(path)),
        Command::DeleteLocal { path } => Some(EngineCommand::DeleteLocal(path)),
        Command::SetMode { mode } => match SyncMode::parse(&mode) {
            Some(mode) => Some(EngineCommand::SetMode(mode)),
            None => {
                eprintln!(
                    "pds-engine: ignoring invalid SetMode value {mode:?} from client {client_id}"
                );
                None
            }
        },
        Command::Shutdown => Some(EngineCommand::Shutdown),
    }
}

/// Refuses to unlink a live socket; removes only a stale socket or file.
async fn probe_before_unlink(path: &Path) -> Result<(), ControlError> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(ControlError::Probe {
                path: path.to_path_buf(),
                source,
            });
        }
    };

    let is_socket = metadata.file_type().is_socket();
    let is_symlink = metadata.file_type().is_symlink();
    if !is_socket && !is_symlink {
        return remove_stale(path);
    }

    match UnixStream::connect(path).await {
        Ok(stream) => {
            drop(stream);
            Err(ControlError::AlreadyRunning(path.to_path_buf()))
        }
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            remove_stale(path)
        }
        Err(error) => {
            if is_socket {
                // Do not unlink a socket we could not prove is dead.
                Err(ControlError::Probe {
                    path: path.to_path_buf(),
                    source: error,
                })
            } else {
                remove_stale(path)
            }
        }
    }
}

fn remove_stale(path: &Path) -> Result<(), ControlError> {
    std::fs::remove_file(path).map_err(|source| ControlError::RemoveStale {
        path: path.to_path_buf(),
        source,
    })
}

struct SocketGuard {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        if let Ok(metadata) = std::fs::metadata(&self.path)
            && metadata.dev() == self.dev
            && metadata.ino() == self.ino
        {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}
