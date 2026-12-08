//! Status, inbox, and activity projection.
//!
//! A session exposes an optional [`ProjectionSource`]; the runtime polls it and
//! emits the same legacy `Status`/`Inbox` updates the Go backend's pumps send.
//! Nothing here owns sync state: a source reports a snapshot of whatever the
//! session knows, and the emitter applies the frozen wire encoding.
//!
//! Pumps are session-scoped. They start immediately (the Go backend emits the
//! first status and an empty inbox as soon as the engine starts) and stop on
//! the session cancellation token. A source that has no status yet returns
//! `None`, which keeps the Snapshot `status` section absent instead of
//! inventing a fake running state.

use std::{sync::Arc, time::Duration};

use tokio::task::JoinHandle;

use crate::{
    control::ControlHandle,
    sidecar::Cancellation,
    wire::{ErroredItem, LegacyStatus, LegacyUpdate, Update},
};

/// Default projection cadence (matches the Go engine's two-second pumps).
pub const DEFAULT_PROJECTION_INTERVAL: Duration = Duration::from_secs(2);
/// One status observation from a running session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StatusProjection {
    /// Engine state (`running`, `paused`, `guard-paused`, ...).
    pub state: String,
    /// Machine sync mode (`mirror` or `placeholders`).
    pub mode: String,
    /// Count of synced nodes.
    pub synced_nodes: i64,
    /// Count of dirty nodes.
    pub dirty_nodes: i64,
    /// Count of queued tombstones.
    pub queued_tombstones: i64,
    /// Count of errored nodes.
    pub errored_nodes: i64,
    /// Count of conflicted nodes.
    pub conflicted_nodes: i64,
    /// Backing-cache cap in bytes; `None` means unlimited.
    pub cache_cap: Option<u64>,
    /// Backing-cache usage in bytes.
    pub cache_used: u64,
    /// Whether the engine needs a sign-in.
    pub needs_sign_in: bool,
    /// Whether the Node sidecar is unavailable.
    pub sidecar_unavailable: bool,
}

/// One inbox observation from a running session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InboxProjection {
    /// Parked remote conflicts.
    pub conflicts: Vec<String>,
    /// Terminally-errored uploads.
    pub errored: Vec<ErroredItem>,
    /// Dirty upload paths, ordered by path.
    pub pending: Vec<String>,
}

/// One activity-feed entry from a running session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
// Activity projection is emitted by the running session; status and inbox
// projections share the same session-scoped source.
#[allow(dead_code)]
pub struct ActivityProjection {
    /// Unix seconds.
    pub at_unix: i64,
    /// PascalCase activity kind (`Uploaded`, `Conflict`, ...).
    pub kind: String,
    /// Root-relative path.
    pub path: String,
    /// Optional detail text.
    pub detail: String,
}

/// A session's read-only projection surface.
///
/// Implementations may aggregate database counters or an in-memory store. The
/// runtime calls these from pump tasks, so they must be cheap and non-blocking;
/// a blocking query belongs behind the session's own cache or actor.
pub trait ProjectionSource: Send + Sync {
    /// Current status, or `None` before the session has a real status.
    fn status(&self) -> Option<StatusProjection>;

    /// Current inbox. The empty inbox is a meaningful value and is emitted
    /// once when a session starts.
    fn inbox(&self) -> InboxProjection;

    /// The exact inbox the session emitted at its `EngineStarted` boundary.
    ///
    /// Sessions that emit their own initial Inbox return it here so the pump
    /// can avoid a duplicate without also swallowing a change that lands
    /// before the first post-start tick. `None` keeps the historical
    /// assumption that the current inbox was the announced one.
    fn initial_inbox(&self) -> Option<InboxProjection> {
        None
    }

    /// Whether the session has reached its `EngineStarted` boundary.
    ///
    /// Projections must not reach the wire before the engine announces that it
    /// started: Go spawns its status/inbox pumps only after broadcasting
    /// `EngineStarted`, so an inbox emitted between `AuthOk` and
    /// `EngineStarted` is startup ordering drift. Sources that only exist once
    /// the session is live keep the default (`true`); a source that is polled
    /// from earlier (for example before bootstrap/mounting finishes) overrides
    /// this and flips it at the same point the session emits its own initial
    /// status/inbox.
    fn ready(&self) -> bool {
        true
    }
}

/// Destination for projected legacy updates.
pub trait ProjectionEmitter: Send + Sync {
    /// Emits one legacy update through the control hub.
    fn emit_projection(&self, update: LegacyUpdate);
}

impl ProjectionEmitter for ControlHandle {
    fn emit_projection(&self, update: LegacyUpdate) {
        self.broadcast(Update::legacy(update));
    }
}

impl ProjectionEmitter for super::session::SessionControl {
    fn emit_projection(&self, update: LegacyUpdate) {
        self.emit_legacy(update);
    }
}

/// Projects a status observation to the frozen legacy `Status` shape.
pub fn status_update(projection: &StatusProjection) -> LegacyUpdate {
    LegacyUpdate::status(LegacyStatus {
        state: projection.state.clone(),
        mode: projection.mode.clone(),
        synced_nodes: projection.synced_nodes,
        dirty_nodes: projection.dirty_nodes,
        queued_tombstones: projection.queued_tombstones,
        errored_nodes: projection.errored_nodes,
        conflicted_nodes: projection.conflicted_nodes,
        cache_cap: projection.cache_cap,
        cache_used: projection.cache_used,
        needs_sign_in: projection.needs_sign_in,
        sidecar_unavailable: projection.sidecar_unavailable,
    })
}

/// Projects an inbox observation to the frozen legacy `Inbox` shape.
pub fn inbox_update(projection: &InboxProjection) -> LegacyUpdate {
    let mut update = LegacyUpdate::inbox(projection.conflicts.clone(), projection.errored.clone());
    update.pending = projection.pending.clone();
    update
}

/// Projects an activity observation to the frozen legacy `Activity` shape.
#[allow(dead_code)]
pub fn activity_update(projection: &ActivityProjection) -> LegacyUpdate {
    let mut update = LegacyUpdate::activity(
        projection.at_unix,
        projection.kind.clone(),
        projection.path.clone(),
    );
    if !projection.detail.is_empty() {
        update.detail = Some(projection.detail.clone());
    }
    update
}

/// Starts the session's status and inbox pumps.
///
/// The returned handles finish when `cancel` fires. Callers should cancel the
/// token and then await [`join_projections`] before tearing the session down.
pub fn spawn_projections(
    source: Arc<dyn ProjectionSource>,
    emitter: Arc<dyn ProjectionEmitter>,
    cancel: Cancellation,
    interval: Duration,
) -> Vec<JoinHandle<()>> {
    let interval = interval.max(Duration::from_millis(1));
    // Capture readiness synchronously: a session that is gated at spawn must
    // not race the first task poll after it announces `EngineStarted`.
    let initially_ready = source.ready();
    vec![
        tokio::spawn(status_loop(
            Arc::clone(&source),
            Arc::clone(&emitter),
            cancel.clone(),
            interval,
        )),
        tokio::spawn(inbox_loop(
            source,
            emitter,
            cancel,
            interval,
            initially_ready,
        )),
    ]
}

/// Awaits every pump task after cancellation.
pub async fn join_projections(handles: Vec<JoinHandle<()>>) {
    for handle in handles {
        let _ = handle.await;
    }
}

async fn status_loop(
    source: Arc<dyn ProjectionSource>,
    emitter: Arc<dyn ProjectionEmitter>,
    cancel: Cancellation,
    interval: Duration,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if cancel.is_cancelled() {
            return;
        }
        if let Some(status) = source.status() {
            emitter.emit_projection(status_update(&status));
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = ticker.tick() => {}
        }
    }
}

async fn inbox_loop(
    source: Arc<dyn ProjectionSource>,
    emitter: Arc<dyn ProjectionEmitter>,
    cancel: Cancellation,
    interval: Duration,
    mut was_ready: bool,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last: Option<InboxProjection> = None;
    loop {
        if cancel.is_cancelled() {
            return;
        }
        let ready = source.ready();
        if ready {
            let inbox = source.inbox();
            if !was_ready {
                // The session crossed its EngineStarted boundary and emits the
                // initial status/inbox itself (matching the Go backend's
                // immediate first projection). Compare against the exact
                // announcement, not the current value: an upload can fail
                // between that announcement and this tick, and recording the
                // current value as "already emitted" would swallow the first
                // real change forever.
                let announced = source.initial_inbox().unwrap_or_else(|| inbox.clone());
                if inbox != announced {
                    emitter.emit_projection(inbox_update(&inbox));
                }
                last = Some(inbox);
            } else if last.as_ref() != Some(&inbox) {
                emitter.emit_projection(inbox_update(&inbox));
                last = Some(inbox);
            }
        }
        was_ready = ready;
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = ticker.tick() => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use super::*;

    #[derive(Default)]
    struct RecordingEmitter {
        updates: Mutex<Vec<LegacyUpdate>>,
    }

    impl ProjectionEmitter for RecordingEmitter {
        fn emit_projection(&self, update: LegacyUpdate) {
            self.updates.lock().unwrap().push(update);
        }
    }

    impl RecordingEmitter {
        fn names(&self) -> Vec<String> {
            self.updates
                .lock()
                .unwrap()
                .iter()
                .map(|update| update.update.as_str().to_owned())
                .collect()
        }
    }

    struct FakeSource {
        status: Mutex<Option<StatusProjection>>,
        inbox: Mutex<InboxProjection>,
    }

    impl FakeSource {
        fn new() -> Self {
            Self {
                status: Mutex::new(None),
                inbox: Mutex::new(InboxProjection::default()),
            }
        }
    }

    impl ProjectionSource for FakeSource {
        fn status(&self) -> Option<StatusProjection> {
            self.status.lock().unwrap().clone()
        }

        fn inbox(&self) -> InboxProjection {
            self.inbox.lock().unwrap().clone()
        }
    }

    #[tokio::test]
    async fn emits_initial_empty_inbox_and_status_once_available() {
        let source = Arc::new(FakeSource::new());
        let emitter = Arc::new(RecordingEmitter::default());
        let cancel = Cancellation::new();
        let handles = spawn_projections(
            source.clone(),
            emitter.clone(),
            cancel.clone(),
            Duration::from_millis(5),
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(emitter.names(), vec!["Inbox"]);

        *source.status.lock().unwrap() = Some(StatusProjection {
            state: "running".into(),
            mode: "mirror".into(),
            synced_nodes: 3,
            ..StatusProjection::default()
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let updates = emitter.updates.lock().unwrap().clone();
        assert!(
            updates
                .iter()
                .any(|update| update.update.as_str() == "Status"),
            "status is emitted when the source first has one"
        );
        let status = updates
            .iter()
            .find(|update| update.update.as_str() == "Status")
            .expect("status update");
        assert_eq!(status.state.as_deref(), Some("running"));
        assert_eq!(status.synced_nodes, 3);

        cancel.cancel();
        join_projections(handles).await;
    }

    #[tokio::test]
    async fn inbox_repeats_only_on_change() {
        let source = Arc::new(FakeSource::new());
        let emitter = Arc::new(RecordingEmitter::default());
        let cancel = Cancellation::new();
        let handles = spawn_projections(
            source.clone(),
            emitter.clone(),
            cancel.clone(),
            Duration::from_millis(5),
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        source.inbox.lock().unwrap().conflicts = vec!["Docs/a (conflict).txt".into()];
        tokio::time::sleep(Duration::from_millis(20)).await;

        let inbox_count = emitter
            .names()
            .iter()
            .filter(|name| name.as_str() == "Inbox")
            .count();
        assert_eq!(inbox_count, 2, "initial empty inbox then one change");

        cancel.cancel();
        join_projections(handles).await;
    }

    #[tokio::test]
    async fn gated_source_stays_silent_until_ready_then_reports_changes() {
        struct GatedSource {
            ready: Mutex<bool>,
            inbox: Mutex<InboxProjection>,
        }

        impl ProjectionSource for GatedSource {
            fn status(&self) -> Option<StatusProjection> {
                None
            }

            fn inbox(&self) -> InboxProjection {
                self.inbox.lock().unwrap().clone()
            }

            fn ready(&self) -> bool {
                *self.ready.lock().unwrap()
            }
        }

        let source = Arc::new(GatedSource {
            ready: Mutex::new(false),
            inbox: Mutex::new(InboxProjection::default()),
        });
        let emitter = Arc::new(RecordingEmitter::default());
        let cancel = Cancellation::new();
        let handles = spawn_projections(
            source.clone(),
            emitter.clone(),
            cancel.clone(),
            Duration::from_millis(5),
        );

        // Before the session announces EngineStarted, no Inbox may be sent.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !emitter.names().iter().any(|name| name == "Inbox"),
            "no projection may precede EngineStarted"
        );

        // Crossing the readiness boundary does not duplicate the session's own
        // initial announcement.
        *source.ready.lock().unwrap() = true;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(
            !emitter.names().iter().any(|name| name == "Inbox"),
            "the started session emits its own initial inbox"
        );

        // Later changes are still projected normally.
        source.inbox.lock().unwrap().conflicts = vec!["Docs/a (conflict).txt".into()];
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            emitter
                .names()
                .iter()
                .filter(|name| name.as_str() == "Inbox")
                .count(),
            1
        );

        cancel.cancel();
        join_projections(handles).await;
    }

    #[tokio::test]
    async fn readiness_transition_emits_a_change_after_the_announced_initial_inbox() {
        struct Source {
            ready: Mutex<bool>,
            initial: Mutex<Option<InboxProjection>>,
            inbox: Mutex<InboxProjection>,
        }

        impl ProjectionSource for Source {
            fn status(&self) -> Option<StatusProjection> {
                None
            }

            fn inbox(&self) -> InboxProjection {
                self.inbox.lock().unwrap().clone()
            }

            fn initial_inbox(&self) -> Option<InboxProjection> {
                self.initial.lock().unwrap().clone()
            }

            fn ready(&self) -> bool {
                *self.ready.lock().unwrap()
            }
        }

        let source = Arc::new(Source {
            ready: Mutex::new(false),
            initial: Mutex::new(Some(InboxProjection::default())),
            inbox: Mutex::new(InboxProjection::default()),
        });
        let emitter = Arc::new(RecordingEmitter::default());
        let cancel = Cancellation::new();
        let handles = spawn_projections(
            source.clone(),
            emitter.clone(),
            cancel.clone(),
            Duration::from_millis(5),
        );

        // The session announces an empty Inbox, then the upload fails before
        // the pump's first post-start tick. The pump must not record the
        // already-changed value as the announcement and stay silent.
        source.inbox.lock().unwrap().errored =
            vec![ErroredItem::new("doomed.txt", "fatal".to_owned())];
        *source.ready.lock().unwrap() = true;
        tokio::time::sleep(Duration::from_millis(20)).await;

        let updates = emitter.updates.lock().unwrap().clone();
        let inboxes: Vec<_> = updates
            .iter()
            .filter(|update| update.update.as_str() == "Inbox")
            .collect();
        assert_eq!(
            inboxes.len(),
            1,
            "the first post-start inbox must be emitted exactly once"
        );
        assert_eq!(
            inboxes[0].errored,
            vec![ErroredItem::new("doomed.txt", "fatal".to_owned())]
        );

        cancel.cancel();
        join_projections(handles).await;
    }

    #[test]
    fn projections_match_legacy_wire_shapes() {
        let status = status_update(&StatusProjection {
            state: "running".into(),
            mode: "placeholders".into(),
            cache_cap: Some(0),
            ..StatusProjection::default()
        });
        assert_eq!(status.update.as_str(), "Status");
        assert_eq!(status.cache_cap, Some(0));

        let activity = activity_update(&ActivityProjection {
            at_unix: 7,
            kind: "Uploaded".into(),
            path: "a/b.txt".into(),
            detail: String::new(),
        });
        assert_eq!(activity.at_unix, 7);
        assert!(activity.detail.is_none());
    }
}
