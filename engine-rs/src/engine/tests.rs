//! Focused actor tests: command ordering, stale replies, cancellation,
//! watcher readiness, retry/Store inputs, guard-pause state, and shutdown.
//!
//! The tests use a recording [`Workflows`] implementation and drive the real
//! actor task. They never touch a production root, socket, or state DB.

use super::*;
use crate::sidecar::Notification;
use crate::wire::SyncMode;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, mpsc, oneshot};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    Startup,
    Status,
    Inbox,
    Pin(String, bool),
    SetCap(Option<u64>),
    Pause,
    Resume(RunState),
    Notification,
    Batch(Vec<String>),
    Store,
    Retry,
    WatcherReady,
    Shutdown,
}

#[derive(Default)]
struct Host {
    ops: Arc<Mutex<Vec<Op>>>,
    status_started: Option<oneshot::Sender<()>>,
    status_gate: Option<oneshot::Receiver<()>>,
    startup_started: Option<oneshot::Sender<()>>,
    startup_gate: Option<oneshot::Receiver<()>>,
    pin_started: Option<oneshot::Sender<()>>,
    pin_gate: Option<oneshot::Receiver<()>>,
    watcher_ready_notified: Arc<Notify>,
    startup_notified: Arc<Notify>,
    retry_notified: Arc<Notify>,
    store_notified: Arc<Notify>,
    notification_notified: Arc<Notify>,
    next_retry: Arc<Mutex<Option<Instant>>>,
    guard_trip: bool,
}

impl Host {
    fn new() -> Self {
        Self::default()
    }

    fn record(&self, op: Op) {
        self.ops.lock().unwrap().push(op);
    }
}

impl Workflows for Host {
    type WatcherBatch = Vec<String>;

    async fn startup(&mut self) -> Result<(), EngineError> {
        if let Some(started) = self.startup_started.take() {
            let _ = started.send(());
        }
        if let Some(gate) = self.startup_gate.take() {
            let _ = gate.await;
        }
        self.record(Op::Startup);
        self.startup_notified.notify_one();
        Ok(())
    }

    async fn notification(&mut self, _notification: Notification) -> Result<(), EngineError> {
        self.record(Op::Notification);
        self.notification_notified.notify_one();
        Ok(())
    }

    async fn watcher_batch(&mut self, batch: Self::WatcherBatch) -> Result<(), EngineError> {
        self.record(Op::Batch(batch));
        Ok(())
    }

    async fn store_wake(&mut self) -> Result<(), EngineError> {
        self.record(Op::Store);
        self.store_notified.notify_one();
        Ok(())
    }

    async fn retry_deadline(&mut self) -> Result<(), EngineError> {
        self.record(Op::Retry);
        self.retry_notified.notify_one();
        Ok(())
    }

    fn next_retry_deadline(&self) -> Option<Instant> {
        self.next_retry.lock().unwrap().take()
    }

    fn run_state_request(&mut self) -> Option<RunState> {
        if self.guard_trip {
            self.guard_trip = false;
            Some(RunState::GuardPaused)
        } else {
            None
        }
    }

    async fn status(&mut self, context: EngineContext) -> Result<Status, EngineError> {
        if let Some(started) = self.status_started.take() {
            let _ = started.send(());
        }
        if let Some(gate) = self.status_gate.take() {
            let _ = gate.await;
        }
        self.record(Op::Status);
        Ok(Status {
            state: context.run_state,
            mode: SyncMode::Mirror,
            cache_cap: context.cache_cap,
            ..Status::default()
        })
    }

    async fn inbox(&mut self) -> Result<Inbox, EngineError> {
        self.record(Op::Inbox);
        Ok(Inbox::default())
    }

    async fn pin(&mut self, rel: &str, pinned: bool) -> Result<(), EngineError> {
        if pinned {
            if let Some(started) = self.pin_started.take() {
                let _ = started.send(());
            }
            if let Some(gate) = self.pin_gate.take() {
                let _ = gate.await;
            }
        }
        self.record(Op::Pin(rel.to_owned(), pinned));
        Ok(())
    }

    async fn set_cache_cap(&mut self, cap: Option<u64>) -> Result<(), EngineError> {
        self.record(Op::SetCap(cap));
        Ok(())
    }

    async fn pause(&mut self) -> Result<(), EngineError> {
        self.record(Op::Pause);
        Ok(())
    }

    async fn resume(&mut self, from: RunState) -> Result<(), EngineError> {
        self.record(Op::Resume(from));
        Ok(())
    }

    async fn retry_upload(&mut self, _rel: &str) -> Result<(), EngineError> {
        Ok(())
    }

    async fn delete_local(&mut self, _rel: &str) -> Result<(), EngineError> {
        Ok(())
    }

    async fn watcher_ready(&mut self) -> Result<(), EngineError> {
        self.record(Op::WatcherReady);
        self.watcher_ready_notified.notify_one();
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<(), EngineError> {
        self.record(Op::Shutdown);
        Ok(())
    }
}

fn config(capacity: usize) -> EngineConfig {
    EngineConfig {
        command_capacity: capacity,
        reply_timeout: Duration::from_secs(1),
        cache_cap: None,
    }
}

async fn cancel_and_join(handle: &Handle, join: tokio::task::JoinHandle<Exit>) -> Exit {
    handle.cancel();
    join.await.expect("actor task does not panic")
}

#[tokio::test]
async fn commands_are_processed_in_submission_order() {
    let mut host = Host::new();
    let (pin_started, pin_started_rx) = oneshot::channel();
    host.pin_started = Some(pin_started);
    let (pin_gate, pin_gate_rx) = oneshot::channel();
    host.pin_gate = Some(pin_gate_rx);
    let ops = Arc::clone(&host.ops);

    let (engine, handle, _gate) = Engine::new(host, Inputs::silent(), config(8));
    let join = tokio::spawn(engine.run());

    let (pin_reply, pin) = oneshot::channel();
    handle
        .submit(Command::Pin {
            rel: "docs/a.txt".into(),
            reply: pin_reply,
        })
        .await
        .unwrap();
    pin_started_rx.await.unwrap();

    // Queue behind the blocked pin: FIFO order must be preserved.
    let (cap_reply, cap) = oneshot::channel();
    handle
        .submit(Command::SetCacheCap {
            cap: Some(7),
            reply: cap_reply,
        })
        .await
        .unwrap();
    let (unpin_reply, unpin) = oneshot::channel();
    handle
        .submit(Command::Unpin {
            rel: "docs/a.txt".into(),
            reply: unpin_reply,
        })
        .await
        .unwrap();

    pin_gate.send(()).unwrap();
    assert_eq!(pin.await.unwrap(), Ok(()));
    assert_eq!(cap.await.unwrap(), Ok(()));
    assert_eq!(unpin.await.unwrap(), Ok(()));

    assert_eq!(
        ops.lock().unwrap().as_slice(),
        &[
            Op::Startup,
            Op::Pin("docs/a.txt".into(), true),
            Op::SetCap(Some(7)),
            Op::Pin("docs/a.txt".into(), false),
        ]
    );

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
}

#[tokio::test]
async fn a_stale_status_reply_does_not_wedge_the_queue() {
    let mut host = Host::new();
    let (started, started_rx) = oneshot::channel();
    host.status_started = Some(started);
    let (gate, gate_rx) = oneshot::channel();
    host.status_gate = Some(gate_rx);
    let ops = Arc::clone(&host.ops);

    let (engine, handle, _gate) = Engine::new(host, Inputs::silent(), config(8));
    let join = tokio::spawn(engine.run());

    // First request blocks inside the workflow; the caller then times out and
    // drops its receiver.
    let (stale_reply, stale) = oneshot::channel();
    handle
        .submit(Command::Status { reply: stale_reply })
        .await
        .unwrap();
    started_rx.await.unwrap();
    drop(stale);

    // The next request is already queued behind the stale one.
    let (next_reply, next) = oneshot::channel();
    handle
        .try_submit(Command::Status { reply: next_reply })
        .unwrap();

    gate.send(()).unwrap();
    let status = await_reply(next, Duration::from_secs(1)).await.unwrap();
    assert_eq!(status.state, RunState::Running);
    assert_eq!(ops.lock().unwrap().len(), 3);

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
}

#[tokio::test]
async fn cancellation_stops_the_loop_and_runs_shutdown_once() {
    let host = Host::new();
    let ops = Arc::clone(&host.ops);
    let startup_done = Arc::clone(&host.startup_notified);

    let (engine, handle, _gate) = Engine::new(host, Inputs::silent(), config(4));
    let join = tokio::spawn(engine.run());
    tokio::time::timeout(Duration::from_secs(1), startup_done.notified())
        .await
        .expect("startup completed");

    assert!(!handle.is_cancelled());
    handle.cancel();
    handle.cancel(); // idempotent

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
    assert_eq!(exit.error, None);
    assert_eq!(ops.lock().unwrap().as_slice(), &[Op::Startup, Op::Shutdown]);

    assert_eq!(
        handle.status_with_timeout(Duration::from_millis(50)).await,
        Err(EngineError::Unavailable)
    );
}

#[tokio::test]
async fn cancellation_during_startup_does_not_wait_for_bootstrap() {
    let mut host = Host::new();
    let (started, started_rx) = oneshot::channel();
    host.startup_started = Some(started);
    let (startup_gate, startup_gate_rx) = oneshot::channel();
    host.startup_gate = Some(startup_gate_rx);
    let ops = Arc::clone(&host.ops);

    let (engine, handle, _gate) = Engine::new(host, Inputs::silent(), config(4));
    let join = tokio::spawn(engine.run());
    started_rx.await.unwrap();

    handle.cancel();
    let exit = tokio::time::timeout(Duration::from_secs(1), join)
        .await
        .expect("startup did not block cancellation")
        .unwrap();
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
    // Startup never recorded completion; only the one shutdown hook ran.
    assert_eq!(ops.lock().unwrap().as_slice(), &[Op::Shutdown]);
    drop(startup_gate);
}

#[tokio::test]
async fn shutdown_rejects_commands_already_in_the_queue() {
    let host = Host::new();
    let ops = Arc::clone(&host.ops);
    let (engine, handle, _gate) = Engine::new(host, Inputs::silent(), config(4));

    // Both are queued before the actor starts, so shutdown deterministically
    // wins and the status reply is failed immediately.
    handle.try_submit(Command::Shutdown).unwrap();
    let (reply, receiver) = oneshot::channel();
    handle.try_submit(Command::Status { reply }).unwrap();

    let join = tokio::spawn(engine.run());
    assert_eq!(
        await_reply(receiver, Duration::from_secs(1)).await,
        Err(EngineError::Shutdown)
    );

    let exit = join.await.unwrap();
    assert_eq!(exit.reason, ShutdownReason::ShutdownCommand);
    assert_eq!(ops.lock().unwrap().as_slice(), &[Op::Startup, Op::Shutdown]);
}

#[tokio::test]
async fn bounded_command_input_reports_busy() {
    let (engine, handle, _gate) = Engine::new(Host::new(), Inputs::silent(), config(1));

    let (first, first_reply) = oneshot::channel();
    handle.try_submit(Command::Pause { reply: first }).unwrap();
    let (second, second_reply) = oneshot::channel();
    assert_eq!(
        handle.try_submit(Command::Pause { reply: second }),
        Err(EngineError::Busy)
    );

    // The actor was not running yet; start it so the queued pause and the
    // dropped second request are cleaned up.
    let join = tokio::spawn(engine.run());
    assert_eq!(first_reply.await.unwrap(), Ok(()));
    drop(second_reply);

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
}

#[tokio::test]
async fn watcher_readiness_is_announced_to_the_actor_and_waiters() {
    let host = Host::new();
    let notified = Arc::clone(&host.watcher_ready_notified);
    let ops = Arc::clone(&host.ops);

    let (engine, handle, gate) = Engine::new(host, Inputs::silent(), config(4));
    let join = tokio::spawn(engine.run());

    assert!(!handle.is_watcher_ready());
    assert!(!handle.wait_for_watcher(Duration::from_millis(20)).await);

    gate.mark_ready();
    assert!(handle.wait_for_watcher(Duration::from_secs(1)).await);
    tokio::time::timeout(Duration::from_secs(1), notified.notified())
        .await
        .expect("actor observed watcher readiness");
    assert!(handle.is_watcher_ready());
    assert_eq!(
        ops.lock().unwrap().as_slice(),
        &[Op::Startup, Op::WatcherReady]
    );

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
}

#[tokio::test]
async fn store_wake_and_retry_deadline_are_distinct_inputs() {
    let host = Host::new();
    *host.next_retry.lock().unwrap() = Some(Instant::now());
    let retry_notified = Arc::clone(&host.retry_notified);
    let store_notified = Arc::clone(&host.store_notified);
    let ops = Arc::clone(&host.ops);
    let wake = StoreWake::new();

    let (engine, handle, _gate) = Engine::new(
        host,
        Inputs::silent().with_store_wake(wake.clone()),
        config(4),
    );
    let join = tokio::spawn(engine.run());

    tokio::time::timeout(Duration::from_secs(1), retry_notified.notified())
        .await
        .expect("retry deadline fired");
    wake.notify();
    tokio::time::timeout(Duration::from_secs(1), store_notified.notified())
        .await
        .expect("store wake delivered");

    let ops = ops.lock().unwrap().clone();
    assert!(ops.contains(&Op::Retry));
    assert!(ops.contains(&Op::Store));

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
}

#[tokio::test]
async fn guard_pause_request_is_owned_and_cleared_by_resume() {
    let mut host = Host::new();
    host.guard_trip = true;
    let notified = Arc::clone(&host.notification_notified);
    let ops = Arc::clone(&host.ops);

    let (notifications, notification_rx) = mpsc::channel(1);
    let (engine, handle, _gate) = Engine::new(
        host,
        Inputs::new(notification_rx, None::<mpsc::Receiver<Vec<String>>>),
        config(4),
    );
    let join = tokio::spawn(engine.run());

    notifications
        .send(Notification::Other {
            method: "test.guard".into(),
            params: serde_json::Value::Null,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), notified.notified())
        .await
        .expect("notification handled");

    let status = handle.status().await.unwrap();
    assert_eq!(status.state, RunState::GuardPaused);

    handle.resume().await.unwrap();
    let status = handle.status().await.unwrap();
    assert_eq!(status.state, RunState::Running);
    assert!(
        ops.lock()
            .unwrap()
            .contains(&Op::Resume(RunState::GuardPaused))
    );

    let exit = cancel_and_join(&handle, join).await;
    assert_eq!(exit.reason, ShutdownReason::Cancelled);
}

#[tokio::test]
async fn sidecar_notification_eof_is_terminal() {
    let host = Host::new();
    let ops = Arc::clone(&host.ops);
    let (notifications, notification_rx) = mpsc::channel::<Notification>(1);
    let (engine, _handle, _gate) = Engine::new(
        host,
        Inputs::new(notification_rx, None::<mpsc::Receiver<Vec<String>>>),
        config(4),
    );

    drop(notifications);
    let exit = tokio::spawn(engine.run()).await.unwrap();
    assert_eq!(exit.reason, ShutdownReason::SidecarClosed);
    assert_eq!(exit.error, Some(EngineError::SidecarClosed));
    assert_eq!(ops.lock().unwrap().as_slice(), &[Op::Startup, Op::Shutdown]);
}
