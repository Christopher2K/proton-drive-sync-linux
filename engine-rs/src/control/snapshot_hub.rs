//! Authoritative Snapshot folding, process identity, and monotonic sequence.
//!
//! [`SnapshotHub`] is the single owner of the cached state a late client
//! receives from `Hello`. Every broadcast line is stamped with the same
//! process-scoped `instance` and a strictly increasing decimal-string `seq`,
//! then folded into the cache. `Hello` responses do not advance `seq`.
//!
//! The folding/reset rules intentionally mirror the Go engine in
//! `engine-go/internal/session/snapshot.go`: `AuthRequired`, `AuthOk`,
//! `SignedOut`, and `ModeSwitched` reset whole sections; `EngineStarted` keeps
//! mount and layout notices but clears a prior fatal; the last `Failed` update
//! is replayed to late clients and cleared by `EngineStarted`/`AuthRequired`.

use std::{
    fmt::Write as _,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::wire::{
    AUTH_STATE_LOGIN_FAILED, AUTH_STATE_LOGIN_PENDING, AUTH_STATE_SIGNED_IN, AUTH_STATE_SIGNED_OUT,
    AuthSnapshot, InboxSnapshot, LegacyUpdate, LifecycleSnapshot, MAX_INBOX_ITEMS, PHASE_FAILED,
    PHASE_LOGIN, PHASE_RUNNING, PHASE_STARTING, PHASE_STOPPED, Snapshot, StatusSnapshot, Update,
    UpdateKind,
};

/// Folds broadcast updates into the authoritative Snapshot cache.
pub struct SnapshotHub {
    instance: String,
    seq: u64,
    snapshot: Snapshot,
    last_failure: Option<Update>,
}

impl SnapshotHub {
    /// Creates a hub for a fresh process instance at sequence `0`.
    pub fn new() -> Self {
        let instance = new_instance_id();
        Self {
            snapshot: Snapshot::initial(&instance),
            instance,
            seq: 0,
            last_failure: None,
        }
    }

    /// Creates a hub with a fixed instance id.
    ///
    /// Production process startup uses [`SnapshotHub::new`]; this constructor
    /// exists for deterministic tests and fixture replay.
    #[allow(dead_code)]
    pub fn with_instance(instance: impl Into<String>) -> Self {
        let instance = instance.into();
        Self {
            snapshot: Snapshot::initial(&instance),
            instance,
            seq: 0,
            last_failure: None,
        }
    }

    /// The process-scoped instance id carried by every line.
    #[allow(dead_code)]
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// The last broadcast sequence (decimal rendering is produced per line).
    #[allow(dead_code)]
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Returns a detached Snapshot stamped with the current instance and
    /// sequence. This is the exact payload answered to `Hello`; it never
    /// advances the sequence.
    pub fn snapshot(&self) -> Snapshot {
        let mut snapshot = self.snapshot.clone();
        snapshot.set_envelope(self.instance.clone(), self.seq);
        snapshot
    }

    /// The last `Failed` update still eligible for replay to a late client.
    ///
    /// Returns a detached copy carrying the instance/sequence it originally
    /// broadcast with. Replay does not advance the sequence.
    pub fn replay_failure(&self) -> Option<Update> {
        self.last_failure.clone()
    }

    /// Stamps `update`, advances the process sequence, folds it into the cache,
    /// and returns the stamped line.
    ///
    /// The sequence advances for every broadcast, including lines a slow client
    /// drops, so clients can detect gaps and ask for a fresh Snapshot.
    pub fn broadcast(&mut self, mut update: Update) -> Update {
        self.seq = self.seq.saturating_add(1);
        let next = self.seq;
        match &mut update {
            Update::Legacy(legacy) => {
                legacy.instance = Some(self.instance.clone());
                legacy.seq = Some(next.to_string());
            }
            Update::Snapshot(snapshot) => {
                snapshot.instance = self.instance.clone();
                snapshot.seq = next.to_string();
            }
        }

        let mut remember_failure = false;
        let mut clear_failure = false;
        if let Update::Legacy(legacy) = &update {
            self.apply_legacy(legacy);
            match legacy.update {
                UpdateKind::Failed => remember_failure = true,
                UpdateKind::EngineStarted | UpdateKind::AuthRequired => clear_failure = true,
                _ => {}
            }
        }

        if remember_failure {
            self.last_failure = Some(update.clone());
        } else if clear_failure {
            self.last_failure = None;
        }
        update
    }

    fn reset_sections(&mut self) {
        self.snapshot.status = None;
        self.snapshot.inbox = InboxSnapshot::default();
        self.snapshot.lifecycle = LifecycleSnapshot::default();
    }

    fn apply_legacy(&mut self, update: &LegacyUpdate) {
        match update.update {
            UpdateKind::AuthRequired => {
                self.snapshot.auth = AuthSnapshot {
                    state: AUTH_STATE_SIGNED_OUT.to_owned(),
                    ..AuthSnapshot::default()
                };
                self.snapshot.phase = PHASE_LOGIN.to_owned();
                self.reset_sections();
            }
            UpdateKind::AuthOk => {
                self.snapshot.auth = AuthSnapshot {
                    state: AUTH_STATE_SIGNED_IN.to_owned(),
                    email: Some(update.email.clone().unwrap_or_default()),
                    ..AuthSnapshot::default()
                };
                self.snapshot.phase = PHASE_STARTING.to_owned();
                self.reset_sections();
            }
            UpdateKind::LoginStarted => {
                self.snapshot.auth.state = AUTH_STATE_LOGIN_PENDING.to_owned();
                self.snapshot.auth.login_url = None;
                self.snapshot.auth.user_code = None;
                self.snapshot.auth.error = None;
                self.snapshot.phase = PHASE_LOGIN.to_owned();
            }
            UpdateKind::LoginUrl => {
                self.snapshot.auth.state = AUTH_STATE_LOGIN_PENDING.to_owned();
                self.snapshot.auth.login_url = Some(update.url.clone().unwrap_or_default());
                self.snapshot.auth.user_code = update
                    .user_code
                    .clone()
                    .filter(|user_code| !user_code.is_empty());
                self.snapshot.auth.error = None;
                self.snapshot.phase = PHASE_LOGIN.to_owned();
            }
            UpdateKind::LoginFailed => {
                self.snapshot.auth.state = AUTH_STATE_LOGIN_FAILED.to_owned();
                self.snapshot.auth.login_url = None;
                self.snapshot.auth.user_code = None;
                self.snapshot.auth.error = Some(update.error.clone().unwrap_or_default());
                self.snapshot.phase = PHASE_LOGIN.to_owned();
            }
            UpdateKind::EngineStarted => {
                self.snapshot.phase = PHASE_RUNNING.to_owned();
                self.snapshot.lifecycle.engine_started = true;
                self.snapshot.lifecycle.fatal = None;
            }
            UpdateKind::LayoutMigrated => {
                self.snapshot.lifecycle.layout_migrated = true;
            }
            UpdateKind::MountUnavailable => {
                self.snapshot.lifecycle.mount_error =
                    Some(update.error.clone().unwrap_or_default());
            }
            UpdateKind::ModeSwitched => {
                self.snapshot.phase = PHASE_STARTING.to_owned();
                self.reset_sections();
            }
            UpdateKind::Status => {
                let status = self
                    .snapshot
                    .status
                    .get_or_insert_with(StatusSnapshot::default);
                status.state = update.state.clone().unwrap_or_default();
                status.mode = update.mode.clone().unwrap_or_default();
                status.cache_cap = update.cache_cap.map(|cap| cap.to_string());
                status.cache_used = update.cache_used.to_string();
                status.synced_nodes = update.synced_nodes.to_string();
                status.dirty_nodes = update.dirty_nodes.to_string();
                status.queued_tombstones = update.queued_tombstones.to_string();
                status.errored_nodes = update.errored_nodes.to_string();
                status.conflicted_nodes = update.conflicted_nodes.to_string();
                status.needs_sign_in = update.needs_sign_in;
                status.sidecar_unavailable = update.sidecar_unavailable;
            }
            UpdateKind::Inbox => {
                self.snapshot.inbox.conflicts = bounded_strings(&update.conflicts);
                self.snapshot.inbox.errored = bounded_errored(&update.errored);
                self.snapshot.inbox.pending = bounded_strings(&update.pending);
            }
            UpdateKind::SignedOut => {
                self.snapshot.auth = AuthSnapshot {
                    state: AUTH_STATE_SIGNED_OUT.to_owned(),
                    ..AuthSnapshot::default()
                };
                self.snapshot.phase = PHASE_LOGIN.to_owned();
                self.reset_sections();
            }
            UpdateKind::Failed => {
                self.snapshot.phase = PHASE_FAILED.to_owned();
                self.snapshot.lifecycle.fatal = Some(update.error.clone().unwrap_or_default());
            }
            UpdateKind::Exited => {
                self.snapshot.phase = PHASE_STOPPED.to_owned();
                self.snapshot.lifecycle.engine_started = false;
            }
            UpdateKind::Activity => {}
        }
    }
}

impl Default for SnapshotHub {
    fn default() -> Self {
        Self::new()
    }
}

fn bounded_strings(values: &[String]) -> Vec<String> {
    values.iter().take(MAX_INBOX_ITEMS).cloned().collect()
}

fn bounded_errored(values: &[crate::wire::ErroredItem]) -> Vec<crate::wire::ErroredItem> {
    values.iter().take(MAX_INBOX_ITEMS).cloned().collect()
}

/// Generates a 16-byte hex process instance id.
fn new_instance_id() -> String {
    let mut bytes = [0_u8; 16];
    if getrandom::fill(&mut bytes).is_ok() {
        let mut rendered = String::with_capacity(32);
        for byte in bytes {
            let _ = write!(rendered, "{byte:02x}");
        }
        return rendered;
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("{}-{nanos}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{ErroredItem, LegacyStatus, MODE_MIRROR, MODE_PLACEHOLDERS};
    use serde_json::Value;

    const UPDATE_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testkit/fixtures/protocol/updates.json"
    ));
    const SNAPSHOT_FIXTURES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../testkit/fixtures/protocol/snapshots.json"
    ));

    fn fixture_line(name: &str) -> String {
        #[derive(serde::Deserialize)]
        struct File {
            cases: Vec<Case>,
        }
        #[derive(serde::Deserialize)]
        struct Case {
            name: String,
            line: String,
        }
        let file: File = serde_json::from_str(SNAPSHOT_FIXTURES).expect("snapshots");
        file.cases
            .into_iter()
            .find(|case| case.name == name)
            .unwrap_or_else(|| panic!("missing snapshot fixture {name}"))
            .line
    }

    fn decode_update_fixture(name: &str) -> Update {
        #[derive(serde::Deserialize)]
        struct File {
            cases: Vec<Case>,
        }
        #[derive(serde::Deserialize)]
        struct Case {
            name: String,
            line: String,
        }
        let file: File = serde_json::from_str(UPDATE_FIXTURES).expect("updates");
        let line = file
            .cases
            .into_iter()
            .find(|case| case.name == name)
            .unwrap_or_else(|| panic!("missing update fixture {name}"))
            .line;
        serde_json::from_str(&line).expect("decode update")
    }

    fn assert_snapshot_matches(hub: &SnapshotHub, name: &str) {
        let got = serde_json::to_value(hub.snapshot()).expect("serialize");
        let want: Value = serde_json::from_str(&fixture_line(name)).expect("fixture json");
        assert_eq!(got, want, "{name} snapshot drifted");
    }

    #[test]
    fn initial_snapshot_matches_shared_fixture() {
        let hub = SnapshotHub::with_instance("fixture-instance");
        assert_eq!(hub.seq(), 0);
        assert_snapshot_matches(&hub, "initial-no-status");
    }

    #[test]
    fn login_pending_snapshot_matches_shared_fixture() {
        let mut hub = SnapshotHub::with_instance("fixture-instance");
        hub.seq = 3;
        hub.broadcast(Update::legacy(LegacyUpdate::login_url(
            "https://account.proton.me/desktop/login?app=drive",
            "ABCD-EFGH",
        )));
        assert_eq!(hub.seq(), 4);
        assert_snapshot_matches(&hub, "login-pending");
    }

    #[test]
    fn running_snapshot_matches_shared_fixture() {
        let mut hub = SnapshotHub::with_instance("fixture-instance");
        hub.seq = 809;
        hub.broadcast(Update::legacy(LegacyUpdate::auth_ok("a@b.c")));
        hub.broadcast(Update::legacy(LegacyUpdate::engine_started()));
        hub.broadcast(Update::legacy(LegacyUpdate::status(LegacyStatus {
            state: "running".to_owned(),
            mode: MODE_PLACEHOLDERS.to_owned(),
            synced_nodes: 3,
            dirty_nodes: 1,
            errored_nodes: 1,
            conflicted_nodes: 2,
            cache_cap: None,
            cache_used: 10_737_418_240,
            ..LegacyStatus::default()
        })));
        let mut inbox = LegacyUpdate::inbox(Vec::new(), Vec::new());
        inbox.pending = vec!["Docs/new.txt".to_owned()];
        hub.apply_legacy(&inbox);
        assert_eq!(hub.seq(), 812);
        assert_snapshot_matches(&hub, "running-unlimited-cache");
    }

    #[test]
    fn failed_and_stopped_snapshots_match_shared_fixtures() {
        let mut hub = SnapshotHub::with_instance("fixture-instance");
        hub.seq = 9;
        for update in [
            LegacyUpdate::auth_required(),
            LegacyUpdate::layout_migrated(),
            LegacyUpdate::mount_unavailable("FUSE is not available"),
            LegacyUpdate::status(LegacyStatus {
                state: "guard-paused".to_owned(),
                mode: MODE_MIRROR.to_owned(),
                synced_nodes: 4,
                queued_tombstones: 6,
                conflicted_nodes: 1,
                cache_cap: Some(10_737_418_240),
                sidecar_unavailable: true,
                ..LegacyStatus::default()
            }),
            LegacyUpdate::inbox(
                vec!["Docs/conflict.txt".to_owned()],
                vec![ErroredItem::new("Docs/bad.txt", "upload failed")],
            ),
            LegacyUpdate::failed("sidecar unavailable"),
        ] {
            hub.apply_legacy(&update);
        }
        assert_snapshot_matches(&hub, "failed-with-notices");

        let mut hub = SnapshotHub::with_instance("fixture-instance");
        hub.seq = 10;
        hub.apply_legacy(&LegacyUpdate::auth_required());
        hub.apply_legacy(&LegacyUpdate::status(LegacyStatus {
            state: "paused".to_owned(),
            mode: MODE_MIRROR.to_owned(),
            ..LegacyStatus::default()
        }));
        hub.apply_legacy(&LegacyUpdate::exited("shutdown"));
        assert_snapshot_matches(&hub, "stopped-all-zero-strings");
    }

    #[test]
    fn status_is_null_until_produced_and_after_session_resets() {
        let mut hub = SnapshotHub::new();
        assert!(hub.snapshot().status.is_none());

        hub.broadcast(Update::legacy(LegacyUpdate::status(LegacyStatus {
            state: "running".to_owned(),
            mode: MODE_MIRROR.to_owned(),
            ..LegacyStatus::default()
        })));
        assert!(hub.snapshot().status.is_some());

        hub.broadcast(Update::legacy(LegacyUpdate::mode_switched(
            MODE_PLACEHOLDERS,
        )));
        assert!(hub.snapshot().status.is_none());
    }

    #[test]
    fn hello_snapshot_carries_cached_state_and_does_not_advance_sequence() {
        let mut hub = SnapshotHub::new();
        hub.broadcast(Update::legacy(LegacyUpdate::auth_ok("a@b.c")));
        hub.broadcast(Update::legacy(LegacyUpdate::status(LegacyStatus {
            state: "running".to_owned(),
            mode: MODE_PLACEHOLDERS.to_owned(),
            synced_nodes: 3,
            dirty_nodes: 1,
            queued_tombstones: 2,
            errored_nodes: 4,
            conflicted_nodes: 5,
            cache_used: 10_737_418_240,
            sidecar_unavailable: true,
            ..LegacyStatus::default()
        })));
        hub.broadcast(Update::legacy(LegacyUpdate::inbox(
            vec!["Docs/conflict.txt".to_owned()],
            vec![ErroredItem::new("Docs/bad.txt", "upload failed")],
        )));
        hub.broadcast(Update::legacy(LegacyUpdate::layout_migrated()));
        hub.broadcast(Update::legacy(LegacyUpdate::engine_started()));

        let before = hub.seq();
        let snapshot = hub.snapshot();
        assert_eq!(hub.seq(), before);
        assert_eq!(snapshot.seq, "5");
        assert_eq!(snapshot.phase, PHASE_RUNNING);
        assert_eq!(snapshot.auth.state, AUTH_STATE_SIGNED_IN);
        assert_eq!(snapshot.auth.email.as_deref(), Some("a@b.c"));
        let status = snapshot.status.expect("status");
        assert_eq!(status.mode, MODE_PLACEHOLDERS);
        assert!(status.cache_cap.is_none());
        assert_eq!(status.cache_used, "10737418240");
        assert_eq!(status.synced_nodes, "3");
        assert_eq!(status.dirty_nodes, "1");
        assert_eq!(status.queued_tombstones, "2");
        assert_eq!(status.errored_nodes, "4");
        assert_eq!(status.conflicted_nodes, "5");
        assert!(status.sidecar_unavailable);
        assert_eq!(snapshot.inbox.conflicts, ["Docs/conflict.txt"]);
        assert_eq!(snapshot.inbox.errored[0].path, "Docs/bad.txt");
        assert!(snapshot.lifecycle.engine_started);
        assert!(snapshot.lifecycle.layout_migrated);
        assert!(snapshot.lifecycle.mount_error.is_none());
        assert!(snapshot.lifecycle.fatal.is_none());
    }

    #[test]
    fn mount_and_fatal_notices_survive_expected_updates() {
        let mut hub = SnapshotHub::new();
        hub.broadcast(Update::legacy(LegacyUpdate::auth_ok("a@b.c")));
        hub.broadcast(Update::legacy(LegacyUpdate::mount_unavailable(
            "FUSE is not available",
        )));
        hub.broadcast(Update::legacy(LegacyUpdate::engine_started()));
        let snapshot = hub.snapshot();
        assert_eq!(
            snapshot.lifecycle.mount_error.as_deref(),
            Some("FUSE is not available")
        );
        assert!(snapshot.lifecycle.fatal.is_none());
        assert!(snapshot.lifecycle.engine_started);

        hub.broadcast(Update::legacy(LegacyUpdate::failed("mount failed")));
        let snapshot = hub.snapshot();
        assert_eq!(snapshot.phase, PHASE_FAILED);
        assert_eq!(snapshot.lifecycle.fatal.as_deref(), Some("mount failed"));
        assert_eq!(
            snapshot.lifecycle.mount_error.as_deref(),
            Some("FUSE is not available")
        );

        // A mode switch restarts the session and clears one-shot notices.
        hub.broadcast(Update::legacy(LegacyUpdate::mode_switched(MODE_MIRROR)));
        let snapshot = hub.snapshot();
        assert!(snapshot.lifecycle.mount_error.is_none());
        assert!(snapshot.lifecycle.fatal.is_none());
        assert!(!snapshot.lifecycle.engine_started);
    }

    #[test]
    fn auth_resets_clear_status_inbox_and_lifecycle() {
        let mut hub = SnapshotHub::new();
        hub.broadcast(Update::legacy(LegacyUpdate::status(LegacyStatus {
            state: "running".to_owned(),
            mode: MODE_MIRROR.to_owned(),
            ..LegacyStatus::default()
        })));
        hub.broadcast(Update::legacy(LegacyUpdate::inbox(
            vec!["x".to_owned()],
            Vec::new(),
        )));
        hub.broadcast(Update::legacy(LegacyUpdate::mount_unavailable("nope")));
        hub.broadcast(Update::legacy(LegacyUpdate::auth_required()));
        let snapshot = hub.snapshot();
        assert!(snapshot.status.is_none());
        assert!(snapshot.inbox.conflicts.is_empty());
        assert!(snapshot.inbox.errored.is_empty());
        assert!(snapshot.lifecycle.mount_error.is_none());
        assert!(!snapshot.lifecycle.layout_migrated);
    }

    #[test]
    fn last_failure_replays_until_cleared() {
        let mut hub = SnapshotHub::new();
        assert!(hub.replay_failure().is_none());

        hub.broadcast(Update::legacy(LegacyUpdate::failed("stale mount")));
        let replay = hub.replay_failure().expect("failure replay");
        assert_eq!(replay.kind_name(), "Failed");
        assert_eq!(replay.seq(), Some("1"));
        assert_eq!(replay.instance(), Some(hub.instance()));

        hub.broadcast(Update::legacy(LegacyUpdate::auth_ok("a@b.c")));
        assert!(hub.replay_failure().is_some(), "AuthOk must not clear");

        hub.broadcast(Update::legacy(LegacyUpdate::engine_started()));
        assert!(hub.replay_failure().is_none());

        hub.broadcast(Update::legacy(LegacyUpdate::failed("again")));
        assert!(hub.replay_failure().is_some());
        hub.broadcast(Update::legacy(LegacyUpdate::auth_required()));
        assert!(hub.replay_failure().is_none());
    }

    #[test]
    fn every_broadcast_advances_one_shared_sequence_and_instance() {
        let mut hub = SnapshotHub::with_instance("instance-1");
        let first = hub.broadcast(Update::legacy(LegacyUpdate::auth_ok("a@b.c")));
        let second = hub.broadcast(Update::legacy(LegacyUpdate::engine_started()));
        assert_eq!(first.seq(), Some("1"));
        assert_eq!(second.seq(), Some("2"));
        assert_eq!(first.instance(), Some("instance-1"));
        assert_eq!(second.instance(), Some("instance-1"));
        assert_eq!(hub.snapshot().seq, "2");
    }

    #[test]
    fn inbox_is_bounded_on_fold() {
        let mut hub = SnapshotHub::new();
        let conflicts = (0..MAX_INBOX_ITEMS + 5)
            .map(|index| format!("conflict-{index}"))
            .collect();
        let errored = (0..MAX_INBOX_ITEMS + 5)
            .map(|index| ErroredItem::new(format!("bad-{index}"), "boom"))
            .collect();
        hub.broadcast(Update::legacy(LegacyUpdate::inbox(conflicts, errored)));
        let snapshot = hub.snapshot();
        assert_eq!(snapshot.inbox.conflicts.len(), MAX_INBOX_ITEMS);
        assert_eq!(snapshot.inbox.errored.len(), MAX_INBOX_ITEMS);
    }

    #[test]
    fn status_cache_cap_and_counts_are_projected_to_decimal_strings() {
        let mut hub = SnapshotHub::new();
        hub.broadcast(Update::legacy(LegacyUpdate::status(LegacyStatus {
            state: "running".to_owned(),
            mode: MODE_MIRROR.to_owned(),
            cache_cap: Some(0),
            synced_nodes: 9_007_199_254_740_993,
            cache_used: 12_345_678_901_234_567_890,
            ..LegacyStatus::default()
        })));
        let status = hub.snapshot().status.expect("status");
        assert_eq!(status.cache_cap.as_deref(), Some("0"));
        assert_eq!(status.synced_nodes, "9007199254740993");
        assert_eq!(status.cache_used, "12345678901234567890");
    }

    #[test]
    fn legacy_fixture_updates_fold_without_error() {
        for name in [
            "AuthRequired",
            "AuthOk",
            "LoginStarted",
            "LoginUrl",
            "LoginFailed",
            "EngineStarted",
            "LayoutMigrated",
            "MountUnavailable",
            "Status/full-with-zero-cache-cap",
            "Inbox/populated",
            "SignedOut",
            "ModeSwitched",
            "Failed",
            "Exited",
        ] {
            let mut hub = SnapshotHub::with_instance("fixture-instance");
            let update = decode_update_fixture(name);
            hub.broadcast(update);
            assert_eq!(hub.seq(), 1, "{name}");
            let _ = hub.snapshot();
        }
    }
}
