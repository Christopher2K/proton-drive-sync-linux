//! Sidecar transfer correlation, progress, pause/resume, and cancellation.
//!
//! Go behavior (`engine-go/internal/engine/sync.go::runTransfer`) was the
//! behavioral specification for the port:
//!
//! - exactly one transfer is active at a time;
//! - a matching `transfer.done` / `transfer.error` completes it;
//! - `transfer.progress` is informational and never completes a transfer;
//! - completion or error notifications for a *different* transfer, and every
//!   other notification (Drive events, auth) that arrives while the transfer
//!   is active, are backlogged **in arrival order** and replayed afterwards;
//! - a start error is classified as an abort (connection loss / non-RPC) or a
//!   remote failure (`RPC`); only rate limiting (`1003`) is retryable and a
//!   server `retryAfter` hint always wins over the computed backoff;
//! - the `transfers` row is written `running` before completion and
//!   `done` / `error` afterwards. A successful row stores an empty-string
//!   error, matching the Go column shape.
//!
//! This module is deliberately a state machine without I/O. The engine actor
//! owns the one sidecar notification receiver and feeds every notification to
//! [`TransferCoordinator::observe`]. The coordinator itself never awaits, so a
//! pause/resume command can be applied while a transfer is in flight.
//!
//! ## Integration ordering
//!
//! 1. Prepare the transfer (download: [`super::download`]), then issue the
//!    sidecar request and call [`TransferCoordinator::begin`].
//! 2. Write the running row with [`TransferCoordinator::persist_active`].
//! 3. Feed notifications through [`TransferCoordinator::observe`]. While a
//!    transfer is active it returns [`Observation::Consumed`] for every
//!    notification, so the actor must not process Drive events directly.
//! 4. On [`Observation::Completed`], persist the terminal row with
//!    [`TransferCoordinator::persist_completion`] and *then* handle the
//!    outcome (install the download, schedule the retry, …). Only after that
//!    drain [`TransferCoordinator::take_backlog`] in order. This reproduces
//!    the Go `backlog` ordering exactly.
//! 5. `pause`/`resume` return the active transfer id when a sidecar control
//!    call should be issued; `cancel_active` aborts the local wait.

// The coordinator is owned by the integration actor; its public surface is
// also exercised directly by focused tests.

use std::time::Duration;

use crate::domain::retry::{retry_delay as compute_retry_delay, should_retry};
use crate::sidecar::{ERR_CODE_RATE_LIMITED, Error as SidecarError, Notification, RpcError};
use crate::state::StateDb;
use crate::state::db::{Result as StateResult, Transfer as TransferRow};

/// The exact work-pump priority from the Go `pumpWork` loop.
///
/// The actor must drain one step at a time in this order; buffered remote
/// events run before uploads so a not-yet-applied remote edit is never
/// superseded by a local revision upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[allow(dead_code)]
pub enum PumpStep {
    /// Oldest pending tombstone (guard-checked).
    Tombstones,
    /// Remote events buffered mid-transfer, in arrival order.
    BufferedEvents,
    /// Failed-download retries whose backoff matured.
    DownloadRetries,
    /// Dirty uploads (skip errored/conflicted/backing-off rows).
    Uploads,
}

/// Work-pump order, highest priority first.
#[allow(dead_code)]
pub const PUMP_ORDER: [PumpStep; 4] = [
    PumpStep::Tombstones,
    PumpStep::BufferedEvents,
    PumpStep::DownloadRetries,
    PumpStep::Uploads,
];

/// Which side of sync a transfer belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransferKind {
    /// A local file is being uploaded.
    Upload,
    /// Remote content is being downloaded into a local file.
    Download,
}

impl TransferKind {
    /// The `transfers.kind` column value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upload => "upload",
            Self::Download => "download",
        }
    }

    /// Parses a stored `transfers.kind` value.
    #[allow(dead_code)]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "upload" => Some(Self::Upload),
            "download" => Some(Self::Download),
            _ => None,
        }
    }
}

/// Lifecycle state of a transfer row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransferState {
    /// Request accepted, completion pending.
    Running,
    /// A pause was requested; the sidecar may still emit progress.
    Paused,
    /// Completed successfully.
    Done,
    /// Failed, aborted, or cancelled.
    Error,
}

impl TransferState {
    /// The `transfers.state` column value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Paused => "paused",
            Self::Done => "done",
            Self::Error => "error",
        }
    }
}

/// One transfer row plus its in-memory progress.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferRecord {
    /// Sidecar transfer id.
    pub transfer_id: String,
    /// Upload or download.
    pub kind: TransferKind,
    /// Root-relative path the transfer belongs to.
    pub local_path: Option<String>,
    /// Remote node id, when known (download target / upload revision).
    pub node_uid: Option<String>,
    /// Bytes reported by `transfer.progress`.
    pub bytes: i64,
    /// Total bytes reported by `transfer.progress`, if any.
    pub total: Option<i64>,
    /// Current lifecycle state.
    pub state: TransferState,
    /// Terminal error text (empty string for a successful terminal row).
    pub error: Option<String>,
    /// Unix seconds of the last write.
    pub updated_at: i64,
}

impl TransferRecord {
    /// Builds the `running` row written as soon as the request is accepted.
    pub fn running(
        transfer_id: impl Into<String>,
        kind: TransferKind,
        local_path: Option<String>,
        node_uid: Option<String>,
        now_unix: i64,
    ) -> Self {
        Self {
            transfer_id: transfer_id.into(),
            kind,
            local_path,
            node_uid,
            bytes: 0,
            total: None,
            state: TransferState::Running,
            error: None,
            updated_at: now_unix,
        }
    }

    /// Converts to the state-layer row shape.
    #[allow(dead_code)]
    pub fn to_row(&self) -> TransferRow {
        TransferRow {
            transfer_id: self.transfer_id.clone(),
            kind: self.kind.as_str().to_owned(),
            local_path: self.local_path.clone(),
            // Go never stores the remote node id on transfer rows.
            node_uid: None,
            bytes: self.bytes,
            total: self.total,
            state: self.state.as_str().to_owned(),
            error: self.error.clone(),
            updated_at: self.updated_at,
        }
    }

    /// Persists this row (`INSERT … ON CONFLICT`), preserving the Go column
    /// updates: bytes/state/error/updated_at only.
    #[allow(dead_code)]
    pub fn persist(&self, db: &StateDb) -> StateResult<()> {
        db.upsert_transfer(&self.to_row())
    }
}

/// A completed transfer's payload. Downloads ignore the node ids; uploads use
/// them to finalize the revision.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TransferSuccess {
    /// Node id reported by `transfer.done` (uploads).
    pub node_uid: Option<String>,
    /// Node revision id reported by `transfer.done`.
    pub node_revision_uid: Option<String>,
}

/// A failed, aborted, or cancelled transfer.
///
/// `aborted` distinguishes a transport/lifecycle abort (the request may never
/// have reached the remote, or the stream died) from a request/transfer-level
/// remote error, mirroring Go's `transferFailure`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferFailure {
    /// Terminal RPC/transfer code, when the remote produced one.
    pub code: Option<i64>,
    /// Human-readable detail.
    pub message: String,
    /// Sidecar-reported retryability (`transfer.error.retryable`).
    pub retryable: bool,
    /// Server `retryAfter` hint.
    pub retry_after: Option<Duration>,
    /// The local wait was aborted (connection loss, shutdown, cancellation).
    pub aborted: bool,
    /// The transport itself was lost (process exit / broken pipe).
    pub connection_lost: bool,
}

impl TransferFailure {
    /// A transport abort.
    pub fn aborted(message: impl Into<String>) -> Self {
        Self {
            code: None,
            message: message.into(),
            retryable: false,
            retry_after: None,
            aborted: true,
            connection_lost: false,
        }
    }

    /// A transport abort caused by a lost connection.
    #[allow(dead_code)]
    pub fn connection_lost(message: impl Into<String>) -> Self {
        Self {
            connection_lost: true,
            ..Self::aborted(message)
        }
    }

    /// A remote failure.
    pub fn remote(
        code: i64,
        message: impl Into<String>,
        retryable: bool,
        retry_after: Option<Duration>,
    ) -> Self {
        Self {
            code: Some(code),
            message: message.into(),
            retryable,
            retry_after,
            aborted: false,
            connection_lost: false,
        }
    }

    /// The auth code (1001/1002) carried by this failure, if any.
    pub fn auth_code(&self) -> Option<i64> {
        self.code.filter(|code| crate::sidecar::is_auth_code(*code))
    }

    /// Mirrors Go's `failure()` error text, stored in the `error` column.
    pub fn detail(&self) -> String {
        match self.code {
            Some(code) => format!("rpc error {code}: {}", self.message),
            None => self.message.clone(),
        }
    }

    /// Whether this failure reached the terminal attempt limit, so the caller
    /// must mark the node errored instead of scheduling another retry.
    #[allow(dead_code)]
    pub fn is_terminal_at(&self, count: i64) -> bool {
        !self.aborted && self.retryable && !should_retry(count)
    }

    /// The retry delay for the next attempt, or `None` when this failure is
    /// terminal, aborted, or `count` reached the attempt limit.
    ///
    /// `count` is the consecutive-failure count **after** incrementing, as in
    /// the Go upload path. A server hint always wins over exponential backoff.
    #[allow(dead_code)]
    pub fn retry_delay(&self, base: Duration, count: i64) -> Option<Duration> {
        if self.aborted || !self.retryable || !should_retry(count) {
            return None;
        }
        Some(compute_retry_delay(base, count, self.retry_after))
    }
}

/// The terminal payload of a transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferCompletion {
    /// Sidecar transfer id.
    pub transfer_id: String,
    /// Upload or download.
    pub kind: TransferKind,
    /// Root-relative path.
    pub local_path: Option<String>,
    /// Success payload or classified failure.
    pub outcome: Result<TransferSuccess, TransferFailure>,
}

impl TransferCompletion {
    /// Persists the terminal row. A successful download/upload stores an
    /// empty error string exactly like the Go engine; a failure stores its
    /// `failure()` detail.
    pub fn persist(&self, db: &StateDb, now_unix: i64) -> StateResult<()> {
        let (state, error) = match &self.outcome {
            Ok(_) => (TransferState::Done, Some(String::new())),
            Err(failure) => (TransferState::Error, Some(failure.detail())),
        };
        db.upsert_transfer(&TransferRow {
            transfer_id: self.transfer_id.clone(),
            kind: self.kind.as_str().to_owned(),
            local_path: self.local_path.clone(),
            node_uid: None,
            bytes: 0,
            total: None,
            state: state.as_str().to_owned(),
            error,
            updated_at: now_unix,
        })
    }
}

/// Classifies a failure to start a transfer.
///
/// A lost connection is an abort; an RPC error becomes a remote failure and
/// only `1003` (rate limited) is retryable. Anything else is an abort, as in
/// `runTransfer`'s `start()` error branch.
#[allow(dead_code)]
pub fn failure_from_start_error(error: &SidecarError) -> TransferFailure {
    if error.is_connection_lost() {
        return TransferFailure::connection_lost(error.to_string());
    }
    match error {
        SidecarError::Rpc(RpcError { code, message, .. }) => TransferFailure::remote(
            *code,
            message.clone(),
            *code == ERR_CODE_RATE_LIMITED,
            error.retry_after(),
        ),
        _ => TransferFailure::aborted(error.to_string()),
    }
}

/// What the coordinator did with one notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Observation {
    /// No transfer is active; the caller handles this notification normally.
    Ignored,
    /// The notification belonged to the active transfer or was backlogged.
    Consumed,
    /// The active transfer finished; handle this before the backlog.
    Completed(TransferCompletion),
}

/// The active transfer plus its progress.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ActiveTransfer {
    record: TransferRecord,
}

/// One-at-a-time transfer correlation.
#[derive(Debug, Default)]
pub struct TransferCoordinator {
    active: Option<ActiveTransfer>,
    backlog: Vec<Notification>,
    paused: bool,
}

impl TransferCoordinator {
    /// Creates an idle coordinator.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether a transfer is active.
    #[allow(dead_code)]
    pub fn is_active(&self) -> bool {
        self.active.is_some()
    }

    /// Sidecar id of the active transfer.
    #[allow(dead_code)]
    pub fn active_id(&self) -> Option<&str> {
        self.active
            .as_ref()
            .map(|active| active.record.transfer_id.as_str())
    }

    /// The active record, including the latest progress.
    #[allow(dead_code)]
    pub fn active_record(&self) -> Option<&TransferRecord> {
        self.active.as_ref().map(|active| &active.record)
    }

    /// Whether a pause was requested for the active transfer.
    #[allow(dead_code)]
    pub fn is_paused(&self) -> bool {
        self.paused
    }

    /// Notifications withheld while a transfer was active, in arrival order.
    #[allow(dead_code)]
    pub fn backlog(&self) -> &[Notification] {
        &self.backlog
    }

    /// Starts a transfer. Returns `false` when one is already active; the Go
    /// engine never overlaps transfers, and starting one would lose the
    /// first transfer's completion.
    pub fn begin(&mut self, record: TransferRecord) -> bool {
        if self.active.is_some() {
            return false;
        }
        // The backlog belongs to the actor: never drop Drive events that
        // arrived mid-transfer just because a new transfer starts.
        self.paused = false;
        self.active = Some(ActiveTransfer { record });
        true
    }

    /// Feeds one sidecar notification.
    ///
    /// Matching `transfer.done` / `transfer.error` complete the transfer.
    /// Matching `transfer.progress` updates progress only. Every other
    /// notification except *foreign* progress (which Go discards) is
    /// backlogged in arrival order.
    pub fn observe(&mut self, notification: Notification) -> Observation {
        let Some(active_id) = self
            .active
            .as_ref()
            .map(|active| active.record.transfer_id.clone())
        else {
            return Observation::Ignored;
        };
        match notification {
            Notification::TransferProgress {
                transfer_id,
                bytes,
                total,
            } => {
                if transfer_id == active_id {
                    let active = self.active.as_mut().expect("active transfer checked above");
                    active.record.bytes = bytes;
                    active.record.total = Some(total);
                }
                // Foreign progress is informational only; Go drops it
                // instead of adding it to the backlog.
                Observation::Consumed
            }
            Notification::TransferDone {
                transfer_id,
                node_uid,
                node_revision_uid,
            } => {
                if transfer_id != active_id {
                    self.backlog.push(Notification::TransferDone {
                        transfer_id,
                        node_uid,
                        node_revision_uid,
                    });
                    return Observation::Consumed;
                }
                let record = self.take_active(TransferState::Done, None);
                Observation::Completed(TransferCompletion {
                    transfer_id: record.transfer_id,
                    kind: record.kind,
                    local_path: record.local_path,
                    outcome: Ok(TransferSuccess {
                        node_uid,
                        node_revision_uid,
                    }),
                })
            }
            Notification::TransferError {
                transfer_id,
                code,
                message,
                retryable,
                retry_after,
            } => {
                if transfer_id != active_id {
                    self.backlog.push(Notification::TransferError {
                        transfer_id,
                        code,
                        message,
                        retryable,
                        retry_after,
                    });
                    return Observation::Consumed;
                }
                let failure = TransferFailure::remote(code, message, retryable, retry_after);
                let record = self.take_active(TransferState::Error, Some(failure.detail()));
                Observation::Completed(TransferCompletion {
                    transfer_id: record.transfer_id,
                    kind: record.kind,
                    local_path: record.local_path,
                    outcome: Err(failure),
                })
            }
            other => {
                self.backlog.push(other);
                Observation::Consumed
            }
        }
    }

    /// Requests a pause. Returns the active transfer id when the caller should
    /// issue `transfer.pause`; Go issues it whenever a transfer is active.
    pub fn pause(&mut self) -> Option<String> {
        let active = self.active.as_mut()?;
        if self.paused {
            // A repeated Pause command is a no-op (Go only reacts to the
            // Running → Paused transition).
            return None;
        }
        self.paused = true;
        active.record.state = TransferState::Paused;
        Some(active.record.transfer_id.clone())
    }

    /// Requests a resume. Returns the active transfer id when the caller
    /// should issue `transfer.resume`.
    pub fn resume(&mut self) -> Option<String> {
        let active = self.active.as_mut()?;
        self.paused = false;
        active.record.state = TransferState::Running;
        Some(active.record.transfer_id.clone())
    }

    /// Aborts the local wait (shutdown / cancellation) and returns the
    /// completion the caller should persist and report. The sidecar may still
    /// finish; its late notification is ignored because no transfer is active.
    pub fn cancel_active(&mut self, reason: &str) -> Option<TransferCompletion> {
        self.active.as_ref()?;
        let failure = TransferFailure::aborted(reason);
        let record = self.take_active(TransferState::Error, Some(failure.detail()));
        Some(TransferCompletion {
            transfer_id: record.transfer_id,
            kind: record.kind,
            local_path: record.local_path,
            outcome: Err(failure),
        })
    }

    /// Removes and returns the withheld notifications, oldest first.
    pub fn take_backlog(&mut self) -> Vec<Notification> {
        std::mem::take(&mut self.backlog)
    }

    /// Persists the active row (if any).
    ///
    /// The running row always carries zero progress and no node id, matching
    /// the Go engine; progress stays in memory for the UI/status surface.
    pub fn persist_active(&self, db: &StateDb, now_unix: i64) -> StateResult<()> {
        match &self.active {
            Some(active) => db.upsert_transfer(&TransferRow {
                transfer_id: active.record.transfer_id.clone(),
                kind: active.record.kind.as_str().to_owned(),
                local_path: active.record.local_path.clone(),
                node_uid: None,
                bytes: 0,
                total: None,
                state: TransferState::Running.as_str().to_owned(),
                error: None,
                updated_at: now_unix,
            }),
            None => Ok(()),
        }
    }

    /// Persists a completion row.
    pub fn persist_completion(
        &self,
        db: &StateDb,
        completion: &TransferCompletion,
        now_unix: i64,
    ) -> StateResult<()> {
        completion.persist(db, now_unix)
    }

    fn take_active(&mut self, state: TransferState, error: Option<String>) -> TransferRecord {
        let mut active = self
            .active
            .take()
            .expect("observed a transfer completion without an active transfer");
        active.record.state = state;
        active.record.error = error;
        self.paused = false;
        active.record
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sidecar::{ERR_CODE_AUTH_REQUIRED, ERR_CODE_INTERNAL, Notification};
    use std::time::Duration;

    fn record(id: &str) -> TransferRecord {
        TransferRecord::running(
            id,
            TransferKind::Download,
            Some("docs/a.txt".to_owned()),
            Some("node-a".to_owned()),
            100,
        )
    }

    fn done(id: &str) -> Notification {
        Notification::TransferDone {
            transfer_id: id.to_owned(),
            node_uid: Some("node-a".to_owned()),
            node_revision_uid: None,
        }
    }

    fn event(id: &str) -> Notification {
        Notification::Other {
            method: "drive.event".to_owned(),
            params: serde_json::json!({ "eventId": id }),
        }
    }

    #[test]
    fn matching_done_completes_and_foreign_notifications_backlog_in_order() {
        let mut coordinator = TransferCoordinator::new();
        assert!(coordinator.begin(record("transfer-1")));

        assert_eq!(coordinator.observe(event("e1")), Observation::Consumed);
        assert_eq!(
            coordinator.observe(Notification::TransferDone {
                transfer_id: "transfer-9".to_owned(),
                node_uid: None,
                node_revision_uid: None,
            }),
            Observation::Consumed
        );
        let completion = match coordinator.observe(done("transfer-1")) {
            Observation::Completed(completion) => completion,
            other => panic!("expected completion, got {other:?}"),
        };
        assert_eq!(completion.transfer_id, "transfer-1");
        assert_eq!(
            completion.outcome,
            Ok(TransferSuccess {
                node_uid: Some("node-a".to_owned()),
                node_revision_uid: None,
            })
        );
        assert!(!coordinator.is_active());
        let backlog = coordinator.take_backlog();
        assert_eq!(
            backlog,
            vec![
                event("e1"),
                Notification::TransferDone {
                    transfer_id: "transfer-9".to_owned(),
                    node_uid: None,
                    node_revision_uid: None,
                },
            ]
        );
        // The transfer that was not active is never completed by correlation;
        // the caller replays it as a stray notification.
        assert!(coordinator.take_backlog().is_empty());
    }

    #[test]
    fn progress_updates_only_the_active_transfer() {
        let mut coordinator = TransferCoordinator::new();
        assert!(coordinator.begin(record("transfer-1")));
        assert_eq!(
            coordinator.observe(Notification::TransferProgress {
                transfer_id: "transfer-1".to_owned(),
                bytes: 50,
                total: 100,
            }),
            Observation::Consumed
        );
        let active = coordinator.active_record().unwrap();
        assert_eq!(active.bytes, 50);
        assert_eq!(active.total, Some(100));
        assert!(coordinator.backlog().is_empty());

        assert_eq!(
            coordinator.observe(Notification::TransferProgress {
                transfer_id: "transfer-8".to_owned(),
                bytes: 1,
                total: 2,
            }),
            Observation::Consumed
        );
        assert!(coordinator.backlog().is_empty());
        assert_eq!(coordinator.active_record().unwrap().bytes, 50);
    }

    #[test]
    fn error_completion_carries_retry_after_and_abort_semantics() {
        let mut coordinator = TransferCoordinator::new();
        assert!(coordinator.begin(record("transfer-1")));
        let completion = match coordinator.observe(Notification::TransferError {
            transfer_id: "transfer-1".to_owned(),
            code: ERR_CODE_RATE_LIMITED,
            message: "slow down".to_owned(),
            retryable: true,
            retry_after: Some(Duration::from_secs(7)),
        }) {
            Observation::Completed(completion) => completion,
            other => panic!("expected completion, got {other:?}"),
        };
        let failure = completion.outcome.unwrap_err();
        assert!(!failure.aborted);
        assert_eq!(failure.code, Some(ERR_CODE_RATE_LIMITED));
        assert_eq!(failure.retry_after, Some(Duration::from_secs(7)));
        assert_eq!(failure.detail(), "rpc error 1003: slow down");
        assert_eq!(
            failure.retry_delay(Duration::from_secs(1), 1),
            Some(Duration::from_secs(7))
        );
    }

    #[test]
    fn pause_resume_and_cancel_target_the_active_transfer() {
        let mut coordinator = TransferCoordinator::new();
        assert_eq!(coordinator.pause(), None);
        assert_eq!(coordinator.resume(), None);
        assert_eq!(coordinator.cancel_active("shutdown"), None);

        assert!(coordinator.begin(record("transfer-1")));
        assert_eq!(coordinator.pause().as_deref(), Some("transfer-1"));
        assert!(coordinator.is_paused());
        assert_eq!(coordinator.pause(), None, "a repeated pause is a no-op");
        assert_eq!(
            coordinator.active_record().unwrap().state,
            TransferState::Paused
        );
        assert_eq!(coordinator.resume().as_deref(), Some("transfer-1"));
        assert!(!coordinator.is_paused());
        let completion = coordinator
            .cancel_active("shutdown during transfer")
            .unwrap();
        assert!(matches!(
            completion.outcome,
            Err(TransferFailure { aborted: true, .. })
        ));
        assert!(!coordinator.is_active());
        // A late completion after cancellation is not ours any more.
        assert_eq!(
            coordinator.observe(done("transfer-1")),
            Observation::Ignored
        );
    }

    #[test]
    fn only_one_transfer_may_be_active() {
        let mut coordinator = TransferCoordinator::new();
        assert!(coordinator.begin(record("transfer-1")));
        assert!(!coordinator.begin(record("transfer-2")));
        assert_eq!(coordinator.active_id(), Some("transfer-1"));
    }

    #[test]
    fn start_error_classification_matches_go() {
        let lost = SidecarError::connection_closed();
        let failure = failure_from_start_error(&lost);
        assert!(failure.aborted);
        assert!(failure.connection_lost);
        assert_eq!(failure.code, None, "an abort carries no remote code");

        let mut rate = SidecarError::Rpc(RpcError::new(ERR_CODE_RATE_LIMITED, "rate limited"));
        rate = match rate {
            SidecarError::Rpc(mut rpc) => {
                rpc.data = Some(serde_json::json!({ "retryAfter": 12 }));
                SidecarError::Rpc(rpc)
            }
            other => other,
        };
        let failure = failure_from_start_error(&rate);
        assert!(!failure.aborted);
        assert!(failure.retryable);
        assert_eq!(failure.retry_after, Some(Duration::from_secs(12)));

        let auth = SidecarError::Rpc(RpcError::new(ERR_CODE_AUTH_REQUIRED, "sign in"));
        let failure = failure_from_start_error(&auth);
        assert_eq!(failure.auth_code(), Some(ERR_CODE_AUTH_REQUIRED));
        assert!(!failure.retryable);

        let io = SidecarError::Io("broken pipe".to_owned());
        assert!(failure_from_start_error(&io).aborted);
    }

    #[test]
    fn retry_policy_honors_hint_and_attempt_limit() {
        let base = Duration::from_secs(1);
        let failure = TransferFailure::remote(ERR_CODE_RATE_LIMITED, "x", true, None);
        assert_eq!(
            failure.retry_delay(base, 3),
            Some(Duration::from_secs(4)),
            "exponential backoff before the hint"
        );
        let hinted = TransferFailure::remote(
            ERR_CODE_RATE_LIMITED,
            "x",
            true,
            Some(Duration::from_secs(60)),
        );
        assert_eq!(hinted.retry_delay(base, 3), Some(Duration::from_secs(60)));
        assert_eq!(
            failure.retry_delay(base, crate::domain::retry::MAX_UPLOAD_RETRIES),
            None,
            "the attempt limit is terminal"
        );
        assert!(failure.is_terminal_at(crate::domain::retry::MAX_UPLOAD_RETRIES));
        assert!(!failure.is_terminal_at(1));
        assert_eq!(
            TransferFailure::remote(ERR_CODE_INTERNAL, "boom", false, None).retry_delay(base, 1),
            None
        );
        assert_eq!(TransferFailure::aborted("gone").retry_delay(base, 1), None);
    }

    #[tokio::test]
    async fn mock_sidecar_download_completion_and_rate_limit_correlate() {
        use crate::sidecar::mock::Mock;

        let dir = tempfile::tempdir().unwrap();
        let (client, mut notifications, handle) = Mock::new().connect().await;
        let mut coordinator = TransferCoordinator::new();

        let target = dir.path().join("hello.txt");
        let transfer_id = client
            .download("node-hello", target.to_str().unwrap())
            .await
            .unwrap();
        assert!(coordinator.begin(TransferRecord::running(
            transfer_id,
            TransferKind::Download,
            Some("hello.txt".to_owned()),
            Some("node-hello".to_owned()),
            0,
        )));
        let notification = notifications.recv().await.unwrap();
        let completion = match coordinator.observe(notification) {
            Observation::Completed(completion) => completion,
            other => panic!("expected completion, got {other:?}"),
        };
        assert!(completion.outcome.is_ok());
        assert_eq!(
            std::fs::read(&target).unwrap(),
            b"hello drive",
            "the mock wrote through the real correlation path"
        );

        // A scripted rate limit preserves the server hint for retry policy.
        handle.inject_download_failures(
            "node-hello",
            [(
                ERR_CODE_RATE_LIMITED,
                "slow down".to_owned(),
                true,
                Some(3.0),
            )],
        );
        let transfer_id = client
            .download("node-hello", target.to_str().unwrap())
            .await
            .unwrap();
        assert!(coordinator.begin(TransferRecord::running(
            transfer_id,
            TransferKind::Download,
            Some("hello.txt".to_owned()),
            Some("node-hello".to_owned()),
            0,
        )));
        let notification = notifications.recv().await.unwrap();
        let completion = match coordinator.observe(notification) {
            Observation::Completed(completion) => completion,
            other => panic!("expected completion, got {other:?}"),
        };
        let failure = completion.outcome.unwrap_err();
        assert_eq!(failure.retry_after, Some(Duration::from_secs(3)));
        assert_eq!(
            failure.retry_delay(Duration::from_secs(1), 1),
            Some(Duration::from_secs(3))
        );
        client.close().await;
    }

    #[test]
    fn work_pump_order_matches_go() {
        assert_eq!(
            PUMP_ORDER,
            [
                PumpStep::Tombstones,
                PumpStep::BufferedEvents,
                PumpStep::DownloadRetries,
                PumpStep::Uploads,
            ]
        );
    }

    #[test]
    fn journal_matches_the_go_transfer_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let db = StateDb::open(&path).unwrap();
        let coordinator = {
            let mut coordinator = TransferCoordinator::new();
            assert!(coordinator.begin(record("transfer-1")));
            coordinator
        };
        coordinator.persist_active(&db, 101).unwrap();
        let rows = transfer_rows(&path);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].state, "running");
        assert_eq!(rows[0].error, None);
        assert_eq!(rows[0].updated_at, 101);

        let completion = TransferCompletion {
            transfer_id: "transfer-1".to_owned(),
            kind: TransferKind::Download,
            local_path: Some("docs/a.txt".to_owned()),
            outcome: Ok(TransferSuccess::default()),
        };
        coordinator
            .persist_completion(&db, &completion, 102)
            .unwrap();
        let rows = transfer_rows(&path);
        assert_eq!(rows[0].state, "done");
        assert_eq!(
            rows[0].error.as_deref(),
            Some(""),
            "Go stores an empty error on success"
        );
        assert_eq!(rows[0].updated_at, 102);

        let failure = TransferFailure::remote(ERR_CODE_INTERNAL, "boom", false, None);
        let completion = TransferCompletion {
            transfer_id: "transfer-1".to_owned(),
            kind: TransferKind::Download,
            local_path: Some("docs/a.txt".to_owned()),
            outcome: Err(failure),
        };
        coordinator
            .persist_completion(&db, &completion, 103)
            .unwrap();
        let rows = transfer_rows(&path);
        assert_eq!(rows[0].state, "error");
        assert_eq!(rows[0].error.as_deref(), Some("rpc error 1099: boom"));
    }

    fn transfer_rows(path: &std::path::Path) -> Vec<TransferRow> {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut statement = conn
            .prepare(
                "SELECT transfer_id,kind,local_path,node_uid,bytes,total,state,error,updated_at \
                 FROM transfers ORDER BY transfer_id",
            )
            .unwrap();
        statement
            .query_map([], |row| {
                Ok(TransferRow {
                    transfer_id: row.get(0)?,
                    kind: row.get(1)?,
                    local_path: row.get(2)?,
                    node_uid: row.get(3)?,
                    bytes: row.get(4)?,
                    total: row.get(5)?,
                    state: row.get(6)?,
                    error: row.get(7)?,
                    updated_at: row.get(8)?,
                })
            })
            .unwrap()
            .map(|row| row.unwrap())
            .collect()
    }
}
