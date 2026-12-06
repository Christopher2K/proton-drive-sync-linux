//! Conservative local delete, durable mass-deletion guard, and tombstone drain.
//!
//! Port of the current Go F3 behavior (`sync.go::handleLocalDelete`,
//! `drainOneTombstone`, `removeNodeRecursive`, `cancelStaleTombstone`, and the
//! `guard_paused` metadata in `engine.go`):
//!
//! - A local removal propagates remotely **only** when the node row was
//!   previously confirmed `synced`. Unknown paths are ignored; dirty,
//!   uploading, or downloading paths are local-only removals.
//! - Remote actions are always Trash, one UID at a time, oldest tombstone
//!   first. A failed trash keeps the tombstone for the next pump.
//! - Before trashing an unapproved tombstone, the sliding-window guard records
//!   the delete. More than 20 deletes or more than 25% of the synced nodes in
//!   60 seconds trips it: the engine persists `meta.guard_paused = "1"`, enters
//!   `guard-paused`, and drains nothing until an explicit resume.
//! - An explicit resume is the user's confirmation: every tombstone pending at
//!   that instant is approved and drains without adding to the guard window.
//!   The window is reset. New deletes beyond that approved set record normally
//!   and can trip the guard again.
//! - Approval itself is session state; the pause flag is durable. A restart
//!   restores `guard-paused` and drains nothing until the user resumes again.
//! - An in-place upload only supersedes a queued delete for the same path and
//!   node UID ([`cancel_stale_tombstone`]).
//!
//! ## Integration
//!
//! The actor owns run-state. It should:
//!
//! 1. [`GuardState::load`] at startup and report `RunState::GuardPaused` when
//!    [`GuardState::is_paused`] (needs a startup state seam in `engine/mod.rs`).
//! 2. Call [`GuardState::next_drain`] at the tombstone step of the work pump;
//!    on [`DrainStep::Tripped`] fire the guard activity and set
//!    `RunState::GuardPaused`, then publish a snapshot.
//! 3. Perform the sidecar Trash call for [`DrainStep::Drain`], then call
//!    [`GuardState::finish_trash`]. On sidecar auth/transport failure leave the
//!    tombstone in place.
//! 4. On an explicit resume from `GuardPaused`, call
//!    [`GuardState::approve_pending`] before the next pump.
//!
//! Work-pump order stays exactly: tombstones → buffered remote events →
//! failed-download retries → uploads.

// The integration actor owns this module; the public surface is also
// exercised directly by focused tests.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};

use crate::domain::guard::DeleteGuard;
use crate::sidecar::TrashResult;
use crate::state::db::{Result as StateResult, Tombstone};
use crate::state::{NodeRow, StateDb, SyncState};

/// Durable meta key for the guard pause.
pub const META_GUARD_PAUSED: &str = "guard_paused";
/// Durable value stored when the guard is paused.
pub const GUARD_PAUSED_VALUE: &str = "1";
/// Durable handoff of crash-recovery tombstones that are already approved.
///
/// The Go engine keeps recovery approvals in `Engine.approvedTombstones`,
/// in the same owner as the guard. The Rust bootstrap and guard live in
/// separate values, so crash recovery records the pre-approved paths here and
/// [`GuardState::load`] adopts them at the next session start. Without this
/// handoff a restart with more than 20 vanished uploads would spuriously trip
/// the durable mass-deletion guard while draining its own recovery tombstones.
pub const META_RECOVERY_APPROVED: &str = "recovery_approved_tombstones";

/// Activity kind emitted when the guard trips or is restored.
pub const ACTIVITY_GUARD_PAUSED: &str = "guard-paused";
/// Activity kind emitted after a successful remote trash.
pub const ACTIVITY_TRASHED: &str = "trashed";

/// One user-facing trash/guard event. The actor maps it to an Activity entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TrashEvent {
    /// The guard paused the engine before the delete ran.
    GuardPaused {
        /// The delete that tripped the guard.
        rel: String,
        /// Synced-node count used for the ratio limb.
        synced_total: i64,
        /// Deletes inside the current window.
        window_len: usize,
    },
    /// A tombstone was trashed remotely and removed locally.
    Trashed {
        /// Root-relative path.
        rel: String,
    },
}

impl TrashEvent {
    /// The Activity kind.
    pub fn activity_kind(&self) -> &'static str {
        match self {
            Self::GuardPaused { .. } => ACTIVITY_GUARD_PAUSED,
            Self::Trashed { .. } => ACTIVITY_TRASHED,
        }
    }

    /// The Activity path.
    pub fn activity_path(&self) -> &str {
        match self {
            Self::GuardPaused { rel, .. } | Self::Trashed { rel } => rel,
        }
    }

    /// The Activity detail (always empty in the Go engine).
    pub fn activity_detail(&self) -> &str {
        ""
    }
}

/// What the caller should do with one observed local removal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalDeleteDecision {
    /// Unknown path or engine-internal name: do nothing.
    Ignore,
    /// The row was never confirmed synced: remove local state only, no remote
    /// action.
    RemoveLocalOnly,
    /// Previously synced: persist a durable tombstone and drain it when
    /// running.
    Tombstone,
}

/// Applies the F3.1 rule to a local removal.
///
/// `overwrite_delete` is true for the ordering delete an inbound
/// overwrite-rename queues for its destination. That destination is
/// *replaced*, not deleted: `apply_local_rename` keeps its remote node
/// identity and delivers the source bytes as a revision. Queueing a tombstone
/// here would let the delete lane trash the node (and feed the mass-deletion
/// guard) before the replacement upload runs — an atomic-save pattern
/// (`write tmp; rename tmp over dest`) would look like a user delete wave.
/// The rename/write lanes therefore own the path.
pub fn decide_local_delete(row: Option<&NodeRow>, overwrite_delete: bool) -> LocalDeleteDecision {
    let Some(row) = row else {
        return LocalDeleteDecision::Ignore;
    };
    if overwrite_delete {
        return LocalDeleteDecision::Ignore;
    }
    if row.sync_state != SyncState::Synced {
        return LocalDeleteDecision::RemoveLocalOnly;
    }
    LocalDeleteDecision::Tombstone
}

/// Persists a durable tombstone for a previously synced row.
pub fn queue_tombstone(
    db: &StateDb,
    rel: &str,
    node_uid: &str,
    now_unix: i64,
) -> StateResult<Tombstone> {
    let tombstone = Tombstone {
        local_path: rel.to_owned(),
        node_uid: node_uid.to_owned(),
        deleted_at: now_unix,
    };
    db.add_tombstone(&tombstone)?;
    Ok(tombstone)
}

/// Removes `rel` and every row beneath it (children first).
pub fn remove_node_recursive(db: &StateDb, rel: &str) -> StateResult<()> {
    for row in db.nodes_under(&like_under(rel))? {
        db.remove_node(&row.local_path)?;
    }
    db.remove_node(rel)
}

/// Cancels a queued delete superseded by an in-place update of the same node.
///
/// Returns `true` only when the tombstone existed for `rel` **and** carried the
/// same UID. A UID mismatch leaves the tombstone untouched, matching Go.
#[allow(dead_code)]
pub fn cancel_stale_tombstone(db: &StateDb, rel: &str, uploaded_uid: &str) -> StateResult<bool> {
    let Some(tombstone) = db.tombstones()?.into_iter().find(|t| t.local_path == rel) else {
        return Ok(false);
    };
    if tombstone.node_uid != uploaded_uid {
        return Ok(false);
    }
    db.remove_tombstone(rel)?;
    Ok(true)
}

/// Reports whether a trash response confirms `node_uid`.
pub fn trash_succeeded(results: &[TrashResult], node_uid: &str) -> bool {
    results
        .iter()
        .any(|result| result.uid == node_uid && result.ok)
}

/// One decision from [`GuardState::next_drain`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DrainStep {
    /// No tombstones are pending.
    Empty,
    /// The durable guard pause is active; nothing may drain.
    Paused,
    /// This unapproved delete tripped the guard. The tombstone stays pending
    /// and the state is persisted.
    Tripped {
        /// The tombstone that tripped the guard.
        tombstone: Tombstone,
        /// Synced-node count used for the ratio limb.
        synced_total: i64,
        /// Deletes inside the current window (including this one).
        window_len: usize,
    },
    /// Trash this tombstone. `approved` means an explicit resume covered it,
    /// so the delete must not touch the guard window.
    Drain {
        /// Oldest pending tombstone.
        tombstone: Tombstone,
        /// Whether the user approved this delete.
        approved: bool,
    },
}

/// Result of a sidecar Trash attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DrainOutcome {
    /// Remote trash succeeded; the row/tombstone are gone.
    Trashed {
        /// Root-relative path.
        rel: String,
    },
    /// Remote trash failed or was refused; the tombstone is retained.
    Retained {
        /// Root-relative path.
        rel: String,
        /// Diagnostic detail.
        detail: String,
    },
}

impl DrainOutcome {
    /// Root-relative path this outcome refers to.
    #[allow(dead_code)]
    pub fn rel(&self) -> &str {
        match self {
            Self::Trashed { rel } | Self::Retained { rel, .. } => rel,
        }
    }
}

fn decode_recovery_approvals(raw: &str) -> BTreeSet<String> {
    match serde_json::from_str::<Vec<String>>(raw) {
        Ok(paths) => paths.into_iter().collect(),
        Err(error) => {
            eprintln!("pds-engine: ignoring corrupt {META_RECOVERY_APPROVED} marker: {error}");
            BTreeSet::new()
        }
    }
}

/// Records tombstones created by crash recovery as pre-approved deletes.
///
/// The next [`GuardState::load`] consumes the marker, matching the Go engine
/// where `recoverInterruptedTransfers` writes into the same
/// `approvedTombstones` map that `drainOneTombstone` reads. Existing approvals
/// are merged so repeated recovery passes in one process cannot drop paths.
pub fn persist_recovery_approvals(
    db: &StateDb,
    rels: impl IntoIterator<Item = String>,
) -> StateResult<()> {
    let mut approved = db
        .meta(META_RECOVERY_APPROVED)?
        .as_deref()
        .map(decode_recovery_approvals)
        .unwrap_or_default();
    approved.extend(rels);
    if approved.is_empty() {
        db.remove_meta(META_RECOVERY_APPROVED)?;
        return Ok(());
    }
    let encoded = serde_json::to_string(&approved.iter().collect::<Vec<_>>())
        .map_err(|error| crate::state::StateError::Corrupt(error.to_string()))?;
    db.set_meta(META_RECOVERY_APPROVED, &encoded)
}

/// Durable mass-deletion guard state.
///
/// `approved` is in-memory (the Go engine also loses approval on restart); the
/// pause flag, tombstones, and node rows are durable. Recovery approvals are
/// handed across the bootstrap/guard seam through
/// [`META_RECOVERY_APPROVED`] and consumed by [`GuardState::load`].
#[derive(Debug)]
pub struct GuardState {
    guard: DeleteGuard,
    paused: bool,
    approved: BTreeSet<String>,
}

impl Default for GuardState {
    fn default() -> Self {
        Self::new()
    }
}

impl GuardState {
    /// Creates an unpaused state with a fresh window and no approvals.
    pub fn new() -> Self {
        Self {
            guard: DeleteGuard::default_thresholds(),
            paused: false,
            approved: BTreeSet::new(),
        }
    }

    /// Restores durable pause state from the state DB.
    ///
    /// A previous run that tripped the guard comes back paused; nothing drains
    /// until the user resumes again.
    pub fn load(db: &StateDb) -> StateResult<Self> {
        let paused = db
            .meta(META_GUARD_PAUSED)?
            .is_some_and(|value| value == GUARD_PAUSED_VALUE);
        let handoff = db.meta(META_RECOVERY_APPROVED)?;
        let approved = handoff
            .as_deref()
            .map(decode_recovery_approvals)
            .unwrap_or_default();
        if handoff.is_some() {
            // One-shot handoff: like Go's in-memory map, the next process run
            // only gets approvals from its own recovery pass.
            db.remove_meta(META_RECOVERY_APPROVED)?;
        }
        Ok(Self {
            guard: DeleteGuard::default_thresholds(),
            paused,
            approved,
        })
    }

    /// Whether the engine must be in `guard-paused`.
    pub fn is_paused(&self) -> bool {
        self.paused
    }

    /// Deletes currently inside the sliding window.
    #[allow(dead_code)]
    pub fn window_len(&self) -> usize {
        self.guard.window_len()
    }

    /// Tombstones approved by the current explicit resume and not yet drained.
    #[allow(dead_code)]
    pub fn approved_len(&self) -> usize {
        self.approved.len()
    }

    /// Records an unapproved delete and reports whether it trips the guard.
    #[allow(dead_code)]
    pub fn check_delete(&mut self, now: DateTime<Utc>, synced_total: usize) -> bool {
        self.guard.record_and_check(now, synced_total)
    }

    /// Approves every tombstone pending right now and clears the pause.
    ///
    /// This is the explicit-resume confirmation: approved deletes drain
    /// without touching the guard window, the window resets, and the durable
    /// flag is removed. Returns the number approved.
    pub fn approve_pending(&mut self, db: &StateDb) -> StateResult<usize> {
        let pending = db.tombstones()?;
        self.approved
            .extend(pending.iter().map(|tombstone| tombstone.local_path.clone()));
        db.remove_meta(META_GUARD_PAUSED)?;
        self.guard.reset();
        self.paused = false;
        Ok(pending.len())
    }

    /// Decides the next tombstone action, recording the guard for unapproved
    /// deletes and persisting a trip before returning it.
    pub fn next_drain(&mut self, db: &StateDb, now: DateTime<Utc>) -> StateResult<DrainStep> {
        if self.paused {
            return Ok(DrainStep::Paused);
        }
        let Some(tombstone) = db.tombstones()?.into_iter().next() else {
            return Ok(DrainStep::Empty);
        };
        let approved = self.approved.contains(&tombstone.local_path);
        if !approved {
            let synced_total = db.count_synced().unwrap_or(0);
            if self
                .guard
                .record_and_check(now, usize::try_from(synced_total).unwrap_or(0))
            {
                db.set_meta(META_GUARD_PAUSED, GUARD_PAUSED_VALUE)?;
                self.paused = true;
                return Ok(DrainStep::Tripped {
                    tombstone,
                    synced_total,
                    window_len: self.guard.window_len(),
                });
            }
        }
        Ok(DrainStep::Drain {
            tombstone,
            approved,
        })
    }

    /// Completes a drain attempt.
    ///
    /// Success removes the node subtree and tombstone and forgets the
    /// approval. Failure (including a refused trash) keeps the tombstone.
    pub fn finish_trash(
        &mut self,
        db: &StateDb,
        tombstone: &Tombstone,
        results: &[TrashResult],
    ) -> StateResult<DrainOutcome> {
        if !trash_succeeded(results, &tombstone.node_uid) {
            return Ok(DrainOutcome::Retained {
                rel: tombstone.local_path.clone(),
                detail: "trash failed remotely; keeping tombstone".to_owned(),
            });
        }
        remove_node_recursive(db, &tombstone.local_path)?;
        db.remove_tombstone(&tombstone.local_path)?;
        self.approved.remove(&tombstone.local_path);
        Ok(DrainOutcome::Trashed {
            rel: tombstone.local_path.clone(),
        })
    }

    /// Keeps a tombstone after a transport/auth failure.
    pub fn retain(&self, tombstone: &Tombstone, detail: impl Into<String>) -> DrainOutcome {
        DrainOutcome::Retained {
            rel: tombstone.local_path.clone(),
            detail: detail.into(),
        }
    }

    /// Persists the pause explicitly (test/recovery helper).
    #[allow(dead_code)]
    pub fn persist_pause(&self, db: &StateDb) -> StateResult<()> {
        db.set_meta(META_GUARD_PAUSED, GUARD_PAUSED_VALUE)
    }
}

fn like_under(rel: &str) -> String {
    format!("{}/%", rel.replace('%', "%%"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::guard::MAX_DELETES;
    use crate::sidecar::TrashResult;
    use crate::state::{NodeKind, NodeRow};
    use chrono::TimeZone;

    fn at(offset_secs: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 7, 12, 0, 0).unwrap()
            + chrono::Duration::seconds(offset_secs)
    }

    fn row(rel: &str, state: SyncState) -> NodeRow {
        NodeRow {
            local_path: rel.to_owned(),
            node_uid: format!("uid-{rel}"),
            parent_uid: None,
            name: rel.rsplit('/').next().unwrap().to_owned(),
            kind: NodeKind::File,
            size: Some(1),
            sha1: Some("sha".to_owned()),
            mtime: Some(1),
            mode: None,
            sync_state: state,
            pinned: false,
            synced_sha1: Some("sha".to_owned()),
        }
    }

    fn seed_synced(db: &StateDb, count: usize) {
        for index in 0..count {
            let rel = format!("f{index:02}.txt");
            db.upsert_node(&row(&rel, SyncState::Synced)).unwrap();
        }
    }

    fn ok(uid: &str) -> Vec<TrashResult> {
        vec![TrashResult {
            uid: uid.to_owned(),
            ok: true,
            error: None,
        }]
    }

    #[test]
    fn local_delete_decisions_are_conservative() {
        assert_eq!(
            decide_local_delete(None, false),
            LocalDeleteDecision::Ignore
        );
        assert_eq!(
            decide_local_delete(Some(&row("a.txt", SyncState::Dirty)), false),
            LocalDeleteDecision::RemoveLocalOnly
        );
        assert_eq!(
            decide_local_delete(Some(&row("a.txt", SyncState::Uploading)), false),
            LocalDeleteDecision::RemoveLocalOnly
        );
        assert_eq!(
            decide_local_delete(Some(&row("a.txt", SyncState::Dirty)), true),
            LocalDeleteDecision::Ignore,
            "an overwrite-rename owns its destination"
        );
        assert_eq!(
            decide_local_delete(Some(&row("a.txt", SyncState::Synced)), false),
            LocalDeleteDecision::Tombstone
        );
        assert_eq!(
            decide_local_delete(Some(&row("a.txt", SyncState::Synced)), true),
            LocalDeleteDecision::Ignore,
            "the destination node is replaced by the overwrite, not deleted"
        );
    }

    #[test]
    fn count_threshold_trips_above_twenty_and_persists_before_trashing() {
        let db = StateDb::open_in_memory().unwrap();
        seed_synced(&db, 200);
        for index in 0..30 {
            queue_tombstone(
                &db,
                &format!("f{index:02}.txt"),
                &format!("uid-{index}"),
                index as i64,
            )
            .unwrap();
        }
        let mut guard = GuardState::new();
        for index in 0..MAX_DELETES {
            let step = guard.next_drain(&db, at(index as i64)).unwrap();
            let DrainStep::Drain {
                tombstone,
                approved,
            } = step
            else {
                panic!("expected drain, got {step:?}");
            };
            assert!(!approved);
            let outcome = guard
                .finish_trash(&db, &tombstone, &ok(&tombstone.node_uid))
                .unwrap();
            assert!(matches!(outcome, DrainOutcome::Trashed { .. }));
        }
        let step = guard.next_drain(&db, at(21)).unwrap();
        let DrainStep::Tripped {
            tombstone,
            synced_total,
            window_len,
        } = step
        else {
            panic!("expected trip, got {step:?}");
        };
        assert_eq!(synced_total, 180, "successful drains removed their rows");
        assert_eq!(window_len, MAX_DELETES + 1);
        assert_eq!(tombstone.local_path, "f20.txt");
        assert!(guard.is_paused());
        assert_eq!(
            db.meta(META_GUARD_PAUSED).unwrap().as_deref(),
            Some(GUARD_PAUSED_VALUE)
        );
        // The tripping tombstone was never trashed.
        assert_eq!(db.tombstones().unwrap().len(), 10);
    }

    #[test]
    fn ratio_threshold_trips_above_twenty_five_percent() {
        let db = StateDb::open_in_memory().unwrap();
        seed_synced(&db, 4);
        queue_tombstone(&db, "f00.txt", "uid-0", 0).unwrap();
        queue_tombstone(&db, "f01.txt", "uid-1", 1).unwrap();
        let mut guard = GuardState::new();
        let first = guard.next_drain(&db, at(0)).unwrap();
        let DrainStep::Drain { tombstone, .. } = first else {
            panic!("expected drain, got {first:?}");
        };
        guard
            .finish_trash(&db, &tombstone, &ok(&tombstone.node_uid))
            .unwrap();
        let second = guard.next_drain(&db, at(1)).unwrap();
        assert!(matches!(second, DrainStep::Tripped { .. }));
        assert!(guard.is_paused());
    }

    #[test]
    fn explicit_resume_approves_pending_without_widening_the_window() {
        let db = StateDb::open_in_memory().unwrap();
        seed_synced(&db, 30);
        for index in 0..25 {
            queue_tombstone(
                &db,
                &format!("f{index:02}.txt"),
                &format!("uid-{index}"),
                index as i64,
            )
            .unwrap();
        }
        let mut guard = GuardState::new();
        // Drain until the guard trips, then approve the rest.
        let mut trashed = 0;
        loop {
            match guard.next_drain(&db, at(trashed as i64)).unwrap() {
                DrainStep::Drain { tombstone, .. } => {
                    guard
                        .finish_trash(&db, &tombstone, &ok(&tombstone.node_uid))
                        .unwrap();
                    trashed += 1;
                }
                DrainStep::Tripped { .. } => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(guard.window_len() > 0);
        let approved = guard.approve_pending(&db).unwrap();
        assert_eq!(approved, 25 - trashed);
        assert_eq!(guard.window_len(), 0, "resume resets the window");
        assert!(!guard.is_paused());
        assert!(db.meta(META_GUARD_PAUSED).unwrap().is_none());

        // Approved tombstones drain without recording guard hits.
        while let DrainStep::Drain {
            tombstone,
            approved,
        } = guard.next_drain(&db, at(trashed as i64)).unwrap()
        {
            assert!(approved);
            guard
                .finish_trash(&db, &tombstone, &ok(&tombstone.node_uid))
                .unwrap();
            trashed += 1;
        }
        assert!(db.tombstones().unwrap().is_empty());
        assert_eq!(guard.window_len(), 0);
        assert_eq!(guard.approved_len(), 0);
        assert_eq!(trashed, 25);

        // New deletes beyond the approved set re-trip normally.
        seed_synced(&db, 2);
        queue_tombstone(&db, "new-a.txt", "uid-new-a", 100).unwrap();
        let first = guard.next_drain(&db, at(100)).unwrap();
        let DrainStep::Drain { tombstone, .. } = first else {
            panic!("expected drain, got {first:?}");
        };
        guard
            .finish_trash(&db, &tombstone, &ok(&tombstone.node_uid))
            .unwrap();
        queue_tombstone(&db, "new-b.txt", "uid-new-b", 101).unwrap();
        let second = guard.next_drain(&db, at(101)).unwrap();
        assert!(
            matches!(second, DrainStep::Tripped { .. }),
            "new deletes must re-trip the guard: {second:?}"
        );
        assert!(guard.is_paused());
    }

    #[test]
    fn guard_pause_survives_restart_and_does_not_drain() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        {
            let db = StateDb::open(&path).unwrap();
            seed_synced(&db, 2);
            queue_tombstone(&db, "a.txt", "uid-a", 1).unwrap();
            queue_tombstone(&db, "b.txt", "uid-b", 2).unwrap();
            let mut guard = GuardState::new();
            assert!(matches!(
                guard.next_drain(&db, at(0)).unwrap(),
                DrainStep::Tripped { .. }
            ));
            assert!(guard.is_paused());
        }
        // Fresh process over the same DB: durable pause restored.
        let db = StateDb::open(&path).unwrap();
        let mut guard = GuardState::load(&db).unwrap();
        assert!(guard.is_paused());
        assert_eq!(
            db.meta(META_GUARD_PAUSED).unwrap().as_deref(),
            Some(GUARD_PAUSED_VALUE)
        );
        assert_eq!(
            guard.next_drain(&db, at(10)).unwrap(),
            DrainStep::Paused,
            "restart must not silently resume"
        );
        assert_eq!(db.tombstones().unwrap().len(), 2);

        // Explicit resume approves and drains.
        assert_eq!(guard.approve_pending(&db).unwrap(), 2);
        while let DrainStep::Drain { tombstone, .. } = guard.next_drain(&db, at(20)).unwrap() {
            guard
                .finish_trash(&db, &tombstone, &ok(&tombstone.node_uid))
                .unwrap();
        }
        assert!(db.tombstones().unwrap().is_empty());
        assert!(db.meta(META_GUARD_PAUSED).unwrap().is_none());
        // A later restart is running, not paused.
        assert!(!GuardState::load(&db).unwrap().is_paused());
    }

    #[test]
    fn oldest_tombstone_drains_first() {
        let db = StateDb::open_in_memory().unwrap();
        seed_synced(&db, 100);
        queue_tombstone(&db, "late.txt", "uid-late", 20).unwrap();
        queue_tombstone(&db, "early.txt", "uid-early", 10).unwrap();
        let mut guard = GuardState::new();
        let DrainStep::Drain { tombstone, .. } = guard.next_drain(&db, at(0)).unwrap() else {
            panic!("expected drain");
        };
        assert_eq!(tombstone.local_path, "early.txt");
    }

    #[test]
    fn failed_or_refused_trash_keeps_the_tombstone() {
        let db = StateDb::open_in_memory().unwrap();
        seed_synced(&db, 100);
        db.upsert_node(&row("a.txt", SyncState::Synced)).unwrap();
        queue_tombstone(&db, "a.txt", "uid-a", 1).unwrap();
        let mut guard = GuardState::new();
        let DrainStep::Drain { tombstone, .. } = guard.next_drain(&db, at(0)).unwrap() else {
            panic!("expected drain");
        };
        let refused = vec![TrashResult {
            uid: "uid-a".to_owned(),
            ok: false,
            error: Some("permission denied".to_owned()),
        }];
        let outcome = guard.finish_trash(&db, &tombstone, &refused).unwrap();
        assert!(matches!(outcome, DrainOutcome::Retained { .. }));
        assert_eq!(db.tombstones().unwrap().len(), 1);
        assert!(db.node_by_path("a.txt").unwrap().is_some());

        let outcome = guard
            .finish_trash(&db, &tombstone, &ok("other-uid"))
            .unwrap();
        assert!(matches!(outcome, DrainOutcome::Retained { .. }));
        assert_eq!(db.tombstones().unwrap().len(), 1);
    }

    #[test]
    fn success_removes_the_node_subtree_and_tombstone() {
        let db = StateDb::open_in_memory().unwrap();
        seed_synced(&db, 10);
        db.upsert_node(&row("dir", SyncState::Synced)).unwrap();
        db.upsert_node(&row("dir/child.txt", SyncState::Synced))
            .unwrap();
        db.upsert_node(&row("dir-other.txt", SyncState::Synced))
            .unwrap();
        queue_tombstone(&db, "dir", "uid-dir", 1).unwrap();
        let mut guard = GuardState::new();
        let DrainStep::Drain { tombstone, .. } = guard.next_drain(&db, at(0)).unwrap() else {
            panic!("expected drain");
        };
        let outcome = guard.finish_trash(&db, &tombstone, &ok("uid-dir")).unwrap();
        assert_eq!(
            outcome,
            DrainOutcome::Trashed {
                rel: "dir".to_owned()
            }
        );
        assert!(db.node_by_path("dir").unwrap().is_none());
        assert!(db.node_by_path("dir/child.txt").unwrap().is_none());
        assert!(
            db.node_by_path("dir-other.txt").unwrap().is_some(),
            "sibling with a shared prefix must survive"
        );
        assert!(db.tombstones().unwrap().is_empty());
    }

    #[test]
    fn stale_tombstone_cancels_only_for_the_same_node_uid() {
        let db = StateDb::open_in_memory().unwrap();
        queue_tombstone(&db, "a.txt", "uid-a", 1).unwrap();
        assert!(!cancel_stale_tombstone(&db, "a.txt", "uid-other").unwrap());
        assert_eq!(db.tombstones().unwrap().len(), 1);
        assert!(cancel_stale_tombstone(&db, "a.txt", "uid-a").unwrap());
        assert!(db.tombstones().unwrap().is_empty());
        assert!(!cancel_stale_tombstone(&db, "missing.txt", "uid-x").unwrap());
    }

    #[test]
    fn queue_tombstone_is_insert_or_replace_for_the_same_path() {
        let db = StateDb::open_in_memory().unwrap();
        queue_tombstone(&db, "a.txt", "uid-a", 1).unwrap();
        queue_tombstone(&db, "a.txt", "uid-a", 2).unwrap();
        let tombstones = db.tombstones().unwrap();
        assert_eq!(tombstones.len(), 1);
        assert_eq!(tombstones[0].deleted_at, 2);
    }
}
