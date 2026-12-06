//! Shared fakes and a real-socket harness for runtime tests.

use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixStream, unix::OwnedWriteHalf},
    sync::mpsc,
    task::JoinHandle,
    time::timeout,
};

use crate::{
    control::{ControlConfig, ControlServer, EngineCommand},
    domain::test_support::EnvScope,
    layout::SyncMode,
    sidecar::{
        AuthStatus, Cancellation, Error, Node, Notification, NotificationStream, RpcError,
        SidecarApi, TrashResult, UploadParams,
    },
};

use super::{
    EngineSession, RuntimeConfig, RuntimeError, SessionControl, SessionExit, SessionFactory,
    SessionRequest, SidecarShutdown, to_layout_mode,
};

pub struct LoginScript {
    pub release: Arc<tokio::sync::Notify>,
    pub outcome: Result<String, String>,
}

pub struct FakeState {
    pub logged_in: bool,
    pub email: Option<String>,
    pub logins: VecDeque<LoginScript>,
    pub login_calls: usize,
    pub logout_calls: usize,
    pub cancellations: usize,
    pub auth_status_error: Option<String>,
    pub auth_status_delay_ms: u64,
}

/// A minimal sidecar that implements only the auth surface.
///
/// Drive calls are unreachable in runtime tests; they panic instead of
/// pretending to sync.
pub struct FakeSidecar {
    state: Mutex<FakeState>,
    notification_tx: mpsc::Sender<Notification>,
    login_started: mpsc::UnboundedSender<()>,
    login_started_rx: Mutex<Option<mpsc::UnboundedReceiver<()>>>,
}

impl FakeSidecar {
    pub fn new(notification_tx: mpsc::Sender<Notification>) -> Arc<Self> {
        let (login_started, login_started_rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            state: Mutex::new(FakeState {
                logged_in: false,
                email: None,
                logins: VecDeque::new(),
                login_calls: 0,
                logout_calls: 0,
                cancellations: 0,
                auth_status_error: None,
                auth_status_delay_ms: 0,
            }),
            notification_tx,
            login_started,
            login_started_rx: Mutex::new(Some(login_started_rx)),
        })
    }

    /// Takes the one-shot "login fork started" signal receiver.
    pub fn take_login_started(&self) -> mpsc::UnboundedReceiver<()> {
        lock(&self.login_started_rx)
            .take()
            .expect("login started signal already taken")
    }

    pub fn set_logged_in(&self, email: &str) {
        let mut state = lock(&self.state);
        state.logged_in = true;
        state.email = Some(email.to_owned());
    }

    pub fn set_auth_status_error(&self, error: &str) {
        lock(&self.state).auth_status_error = Some(error.to_owned());
    }

    pub fn set_auth_status_delay(&self, delay: Duration) {
        lock(&self.state).auth_status_delay_ms = delay.as_millis() as u64;
    }

    pub fn queue_login(&self, outcome: Result<&str, &str>) -> Arc<tokio::sync::Notify> {
        let release = Arc::new(tokio::sync::Notify::new());
        let mut state = lock(&self.state);
        state.logins.push_back(LoginScript {
            release: release.clone(),
            outcome: outcome.map(str::to_owned).map_err(str::to_owned),
        });
        release
    }

    pub fn sign_in_url(&self, url: &str, user_code: &str) {
        let _ = self.notification_tx.try_send(Notification::AuthSignInUrl {
            url: url.to_owned(),
            user_code: user_code.to_owned(),
        });
    }

    pub fn login_calls(&self) -> usize {
        lock(&self.state).login_calls
    }

    pub fn logout_calls(&self) -> usize {
        lock(&self.state).logout_calls
    }

    pub fn cancellations(&self) -> usize {
        lock(&self.state).cancellations
    }
}

impl SidecarApi for FakeSidecar {
    async fn login_fork(&self, cancel: &Cancellation) -> Result<String, Error> {
        let script = {
            let mut state = lock(&self.state);
            state.login_calls += 1;
            state.logins.pop_front()
        };
        let _ = self.login_started.send(());
        let Some(script) = script else {
            return Err(Error::Rpc(RpcError::new(1099, "no scripted login")));
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                lock(&self.state).cancellations += 1;
                Err(Error::Cancelled)
            }
            _ = script.release.notified() => match script.outcome {
                Ok(email) => {
                    let mut state = lock(&self.state);
                    state.logged_in = true;
                    state.email = Some(email.clone());
                    Ok(email)
                }
                Err(message) => Err(Error::Rpc(RpcError::new(1099, message))),
            }
        }
    }

    async fn auth_status(&self) -> Result<AuthStatus, Error> {
        let delay = lock(&self.state).auth_status_delay_ms;
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let state = lock(&self.state);
        if let Some(error) = &state.auth_status_error {
            return Err(Error::Rpc(RpcError::new(1099, error)));
        }
        Ok(AuthStatus {
            logged_in: state.logged_in,
            email: state.email.clone(),
        })
    }

    async fn logout(&self) -> Result<(), Error> {
        let mut state = lock(&self.state);
        state.logout_calls += 1;
        state.logged_in = false;
        state.email = None;
        Ok(())
    }

    async fn get_root(&self) -> Result<Node, Error> {
        unreachable!("fake sidecar: drive.getRoot")
    }

    async fn list_children(&self, _parent_uid: &str) -> Result<Vec<Node>, Error> {
        unreachable!("fake sidecar: drive.listChildren")
    }

    async fn get_node(&self, _uid: &str) -> Result<Node, Error> {
        unreachable!("fake sidecar: drive.getNode")
    }

    async fn create_folder(&self, _parent_uid: &str, _name: &str) -> Result<Node, Error> {
        unreachable!("fake sidecar: drive.createFolder")
    }

    async fn get_available_name(&self, _parent_uid: &str, _name: &str) -> Result<String, Error> {
        unreachable!("fake sidecar: drive.getAvailableName")
    }

    async fn rename_node(&self, _node_uid: &str, _new_name: &str) -> Result<Node, Error> {
        unreachable!("fake sidecar: drive.rename")
    }

    async fn move_node(&self, _node_uid: &str, _new_parent_uid: &str) -> Result<bool, Error> {
        unreachable!("fake sidecar: drive.move")
    }

    async fn trash(&self, _uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        unreachable!("fake sidecar: drive.trash")
    }

    async fn restore(&self, _uids: &[String]) -> Result<Vec<TrashResult>, Error> {
        unreachable!("fake sidecar: drive.restore")
    }

    async fn list_trashed(&self) -> Result<Vec<Node>, Error> {
        unreachable!("fake sidecar: drive.listTrashed")
    }

    async fn upload(&self, _params: &UploadParams) -> Result<String, Error> {
        unreachable!("fake sidecar: drive.upload")
    }

    async fn download(&self, _node_uid: &str, _path: &str) -> Result<String, Error> {
        unreachable!("fake sidecar: drive.download")
    }

    async fn transfer_pause(&self, _transfer_id: &str) -> Result<(), Error> {
        unreachable!("fake sidecar: transfer.pause")
    }

    async fn transfer_resume(&self, _transfer_id: &str) -> Result<(), Error> {
        unreachable!("fake sidecar: transfer.resume")
    }

    async fn transfer_cancel(&self, _transfer_id: &str) -> Result<(), Error> {
        unreachable!("fake sidecar: transfer.cancel")
    }

    async fn events_start(
        &self,
        _scope_id: &str,
        _last_event_id: Option<&str>,
    ) -> Result<(), Error> {
        unreachable!("fake sidecar: drive.events.start")
    }

    async fn events_stop(&self, _scope_id: &str) -> Result<(), Error> {
        unreachable!("fake sidecar: drive.events.stop")
    }
}

#[derive(Debug)]
pub enum TestEvent {
    Started(SessionRequest),
    Teardown,
}

pub struct TestFactory {
    events: mpsc::UnboundedSender<TestEvent>,
    teardown_failure: Option<String>,
}

impl TestFactory {
    pub fn new(events: mpsc::UnboundedSender<TestEvent>) -> Self {
        Self {
            events,
            teardown_failure: None,
        }
    }

    /// Makes every session report a normal teardown (unmount) failure.
    pub fn failing_teardown(events: mpsc::UnboundedSender<TestEvent>, message: &str) -> Self {
        Self {
            events,
            teardown_failure: Some(message.to_owned()),
        }
    }
}

impl SessionFactory for TestFactory {
    type Session = TestSession;

    fn create(&mut self, request: SessionRequest) -> Self::Session {
        TestSession {
            request,
            events: self.events.clone(),
            teardown_failure: self.teardown_failure.clone(),
        }
    }
}

pub struct TestSession {
    request: SessionRequest,
    events: mpsc::UnboundedSender<TestEvent>,
    teardown_failure: Option<String>,
}

impl EngineSession for TestSession {
    async fn run(
        &mut self,
        commands: &mut mpsc::Receiver<EngineCommand>,
        mut notifications: NotificationStream,
        control: &SessionControl,
    ) -> SessionExit {
        let _ = self.events.send(TestEvent::Started(self.request.clone()));
        let shutdown = control.shutdown_token();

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
                Event::Shutdown | Event::Command(None) => return SessionExit::Quit,
                Event::Command(Some(EngineCommand::Shutdown)) => return SessionExit::Quit,
                Event::Command(Some(EngineCommand::SignOut)) => return SessionExit::SignOut,
                Event::Command(Some(EngineCommand::SetMode(mode))) => {
                    return SessionExit::ModeSwitch(to_layout_mode(mode));
                }
                Event::Command(Some(_)) => {}
                Event::Notification(Some(_)) => {}
                Event::Notification(None) => {
                    return SessionExit::Failed("sidecar connection lost".to_owned());
                }
            }
        }
    }

    async fn teardown(&mut self, _control: &SessionControl) -> Result<(), String> {
        let _ = self.events.send(TestEvent::Teardown);
        match &self.teardown_failure {
            Some(message) => Err(message.clone()),
            None => Ok(()),
        }
    }
}

#[allow(dead_code)]
pub struct TestRuntime {
    pub dir: tempfile::TempDir,
    pub root: PathBuf,
    pub socket: PathBuf,
    pub api: Arc<FakeSidecar>,
    pub events: mpsc::UnboundedReceiver<TestEvent>,
    pub sidecar_shutdowns: Arc<AtomicUsize>,
    handle: Option<JoinHandle<Result<(), RuntimeError>>>,
    _env: EnvScope,
}

impl TestRuntime {
    pub async fn start(mode: SyncMode) -> Self {
        let (event_tx, events) = mpsc::unbounded_channel();
        let factory = TestFactory::new(event_tx);
        Self::start_configured(mode, factory, events, |_| {}).await
    }

    pub async fn start_configured<F>(
        mode: SyncMode,
        factory: F,
        events: mpsc::UnboundedReceiver<TestEvent>,
        configure: impl FnOnce(&FakeSidecar),
    ) -> Self
    where
        F: SessionFactory + 'static,
    {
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

        let (notification_tx, notifications) = mpsc::channel(32);
        let api = FakeSidecar::new(notification_tx);
        configure(&api);
        let control = ControlServer::bind(ControlConfig::new(&socket))
            .await
            .expect("bind control");

        let sidecar_shutdowns = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&sidecar_shutdowns);
        let sidecar = SidecarShutdown::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        });

        let config = {
            let mut config = RuntimeConfig::new(root.clone(), mode);
            config.cache_cap = None;
            config.install_signal_handlers = false;
            config.projection_interval = Duration::from_millis(10);
            config
        };
        let handle = tokio::spawn(super::run(
            config,
            control,
            Arc::clone(&api),
            notifications,
            sidecar,
            Some(root_lock),
            factory,
        ));

        Self {
            dir,
            root,
            socket,
            api,
            events,
            sidecar_shutdowns,
            handle: Some(handle),
            _env: env,
        }
    }

    pub async fn start_unimplemented(mode: SyncMode, configure: impl FnOnce(&FakeSidecar)) -> Self {
        let (_event_tx, events) = mpsc::unbounded_channel();
        Self::start_configured(mode, super::UnimplementedFactory, events, configure).await
    }

    pub async fn client(&self) -> ControlClient {
        ControlClient::connect(&self.socket).await
    }

    pub async fn next_event(&mut self, wait: Duration) -> Option<TestEvent> {
        timeout(wait, self.events.recv()).await.ok().flatten()
    }

    pub async fn wait_started(&mut self, wait: Duration) -> SessionRequest {
        loop {
            match self.next_event(wait).await {
                Some(TestEvent::Started(request)) => return request,
                Some(TestEvent::Teardown) => continue,
                None => panic!("timed out waiting for a session to start"),
            }
        }
    }

    pub async fn stop(&mut self) {
        if let Some(mut client) = ControlClient::try_connect(&self.socket).await {
            client.send(r#"{"cmd":"Shutdown"}"#).await;
        }
        if let Some(handle) = self.handle.take() {
            let _ = timeout(Duration::from_secs(5), handle).await;
        }
    }

    pub fn socket_exists(&self) -> bool {
        self.socket.exists()
    }
}

pub struct ControlClient {
    writer: OwnedWriteHalf,
    reader: BufReader<tokio::net::unix::OwnedReadHalf>,
}

impl ControlClient {
    pub async fn connect(path: &std::path::Path) -> Self {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            match UnixStream::connect(path).await {
                Ok(stream) => return Self::from_stream(stream),
                Err(error) if tokio::time::Instant::now() < deadline => {
                    let _ = error;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("connect control socket: {error}"),
            }
        }
    }

    pub async fn try_connect(path: &std::path::Path) -> Option<Self> {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        loop {
            match UnixStream::connect(path).await {
                Ok(stream) => return Some(Self::from_stream(stream)),
                Err(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(_) => return None,
            }
        }
    }

    fn from_stream(stream: UnixStream) -> Self {
        let (read, write) = stream.into_split();
        Self {
            writer: write,
            reader: BufReader::new(read),
        }
    }

    pub async fn send(&mut self, line: &str) {
        self.writer
            .write_all(line.as_bytes())
            .await
            .expect("write line");
        self.writer.write_all(b"\n").await.expect("write newline");
    }

    pub async fn next(&mut self, wait: Duration) -> Option<Value> {
        let mut buffer = Vec::new();
        let read = timeout(wait, self.reader.read_until(b'\n', &mut buffer))
            .await
            .ok()?
            .ok()?;
        if read == 0 {
            return None;
        }
        serde_json::from_slice(&buffer).ok()
    }

    pub async fn wait_for(&mut self, name: &str, wait: Duration) -> Value {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                panic!("timed out waiting for {name}");
            }
            let Some(value) = self.next(remaining).await else {
                panic!("connection closed waiting for {name}");
            };
            if value["update"].as_str() == Some(name) {
                return value;
            }
        }
    }

    pub async fn hello(&mut self) -> Value {
        self.send(r#"{"cmd":"Hello","protocol":1}"#).await;
        self.wait_for("Snapshot", Duration::from_secs(3)).await
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poison| poison.into_inner())
}
