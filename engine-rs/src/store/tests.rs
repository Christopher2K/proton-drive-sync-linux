//! Store battery ported from `engine-go/internal/store/*_test.go`.
//!
//! Focus areas: snapshot publication and delete-mark settling, FIFO/unique
//! queue ordering and priority, rename chains/conflicts, overwrite atomicity,
//! hydration generation supersession, delayed write retries, open handles, and
//! eviction protection.

use std::sync::Arc;
use std::time::Duration;

use super::*;

fn node(rel: &str, is_dir: bool) -> VNode {
    let (parent, name) = match rel.rfind('/') {
        Some(index) => (&rel[..index], &rel[index + 1..]),
        None => ("", rel),
    };
    VNode {
        rel: rel.to_owned(),
        parent: parent.to_owned(),
        name: name.to_owned(),
        is_dir,
        size: 123,
        mtime: 0,
        mode: 0o644,
        content_ready: false,
    }
}

fn snapshot_of(store: &Store, rel: &str) -> Option<bool> {
    store
        .snapshot()
        .by_path
        .get(rel)
        .map(|vnode| vnode.content_ready)
}

#[test]
fn store_is_send_and_sync_for_actor_and_fuse_threads() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Store>();
}

#[test]
fn snapshot_builds_sorted_children() {
    let store = Store::new();
    store.publish_snapshot(vec![
        node("b.txt", false),
        node("a.txt", false),
        node("d/x", false),
        node("d", true),
    ]);

    let snapshot = store.snapshot();
    assert_eq!(snapshot.by_path.len(), 4);
    assert_eq!(snapshot.children[""], ["a.txt", "b.txt", "d"]);
    assert_eq!(snapshot.children["d"], ["d/x"]);
}

#[test]
fn snapshot_generation_advances_monotonically() {
    let store = Store::new();
    assert_eq!(store.generation(), 0);

    store.publish_snapshot(vec![node("a.txt", false)]);
    assert_eq!(store.generation(), 1);

    store.publish_snapshot(vec![node("a.txt", false), node("b.txt", false)]);
    assert_eq!(store.generation(), 2);
}

#[test]
fn publish_snapshot_settles_deleted_marks() {
    let store = Store::new();
    store.publish_snapshot(vec![node("a.txt", false), node("b.txt", false)]);
    store.record_delete("a.txt");
    store.record_delete("b.txt");
    store.next_delete_request(); // engine pops; marks must outlive the queue

    // a.txt is gone from the new snapshot → mark settled; b.txt is still
    // served → mark kept for the rmdir emptiness check.
    store.publish_snapshot(vec![node("b.txt", false)]);
    assert!(!store.has_pending_delete("a.txt"));
    assert!(store.has_pending_delete("b.txt"));
}

#[test]
fn snapshot_preserves_content_readiness() {
    let store = Store::new();
    let mut ready = node("ready.txt", false);
    ready.content_ready = true;
    store.publish_snapshot(vec![ready, node("placeholder.txt", false)]);

    let rows = store.snapshot();
    assert!(rows.by_path["ready.txt"].content_ready);
    assert!(!rows.by_path["placeholder.txt"].content_ready);
    assert_eq!(snapshot_of(&store, "ready.txt"), Some(true));
    assert_eq!(snapshot_of(&store, "missing.txt"), None);
}

#[test]
fn hydrate_queue_dedups_and_tracks() {
    let store = Store::new();
    assert!(store.begin_hydrate("a.txt"));
    assert!(!store.begin_hydrate("a.txt"));

    let request = store.next_hydrate_request().expect("queued request");
    assert_eq!(request.rel, "a.txt");
    assert_eq!(request.generation, 0);
    assert_eq!(store.hydrating_count(), 1);
    assert_eq!(store.pending_hydrations(), 0);
    assert!(store.next_hydrate_request().is_none());

    store.finish_hydrate("a.txt", false);
    assert_eq!(store.hydrating_count(), 0);
    assert!(
        store.begin_hydrate("a.txt"),
        "failed hydration is retryable"
    );
}

#[test]
fn backing_registration_unblocks() {
    let store = Store::new();
    store.begin_hydrate("a.txt");
    store.set_backing("a.txt", "/tmp/x");
    // The queued request is dropped because content is already there.
    assert!(store.next_hydrate_request().is_none());
    assert_eq!(store.backing_path("a.txt").as_deref(), Some("/tmp/x"));
    assert_eq!(store.hydrated_count(), 1);
}

#[test]
fn hydration_failure_is_prompt_and_retryable() {
    let store = Store::new();
    store.begin_hydrate("a.txt");
    assert_eq!(store.next_hydrate_request().unwrap().rel, "a.txt");
    store.finish_hydrate("a.txt", false);
    assert!(store.hydration_failed("a.txt"));

    assert!(store.begin_hydrate("a.txt"));
    assert!(!store.hydration_failed("a.txt"));
}

#[test]
fn hydration_install_preserves_superseding_local_mutation() {
    let store = Store::new();
    store.begin_hydrate("a.txt");
    let generation = store.next_hydrate_request().unwrap().generation;

    let mutation = store.begin_local_mutation(&["a.txt"]);
    drop(mutation);

    let mut install_called = false;
    let outcome = store
        .install_hydration("a.txt", generation, || {
            install_called = true;
            Ok::<(), std::io::Error>(())
        })
        .unwrap();
    assert_eq!(outcome, InstallOutcome::Superseded);
    assert!(!install_called, "stale remote bytes must not be installed");
}

#[test]
fn hydration_install_waits_for_in_flight_local_mutation() {
    let store = Arc::new(Store::new());
    store.begin_hydrate("a.txt");
    let generation = store.next_hydrate_request().unwrap().generation;

    let mutation = store.begin_local_mutation(&["a.txt"]);
    let worker = Arc::clone(&store);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let outcome = worker
            .install_hydration("a.txt", generation, || Ok::<(), std::io::Error>(()))
            .unwrap();
        let _ = tx.send(outcome);
    });

    assert!(
        rx.recv_timeout(Duration::from_millis(20)).is_err(),
        "installation crossed an in-flight local mutation"
    );
    drop(mutation);
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(1)).unwrap(),
        InstallOutcome::Superseded,
        "mutation must supersede the blocked installation"
    );
}

#[test]
fn hydration_parent_mutation_fences_child_install() {
    let store = Store::new();
    store.begin_hydrate("docs/a.txt");
    let generation = store.next_hydrate_request().unwrap().generation;

    drop(store.begin_local_mutation(&["docs"]));

    let outcome = store
        .install_hydration("docs/a.txt", generation, || Ok::<(), std::io::Error>(()))
        .unwrap();
    assert_eq!(outcome, InstallOutcome::Superseded);
}

#[test]
fn adopt_existing_backing_respects_presence() {
    let store = Store::new();
    assert!(!store.adopt_existing_backing("a.txt", "/tmp/a", || false));
    assert!(store.backing_path("a.txt").is_none());

    assert!(store.adopt_existing_backing("a.txt", "/tmp/a", || true));
    assert_eq!(store.backing_path("a.txt").as_deref(), Some("/tmp/a"));
}

#[test]
fn delayed_write_does_not_spin_and_follows_rename() {
    let store = Store::new();
    store.record_write("old.txt");
    assert_eq!(store.next_write_request().as_deref(), Some("old.txt"));

    store.finish_write_delayed("old.txt", Duration::from_millis(40));
    for _ in 0..100 {
        assert!(
            store.next_write_request().is_none(),
            "delayed write became immediately eligible"
        );
    }

    store.record_rename("old.txt", "new.txt");
    std::thread::sleep(Duration::from_millis(60));
    let request = store.next_work_request().expect("rename work");
    assert_eq!(request.kind, WorkKind::Rename);
    assert_eq!(request.rel, "old.txt");
    assert_eq!(request.new_rel, "new.txt");
    store.finish_rename("old.txt", "new.txt", true, false);

    assert_eq!(
        store.next_write_request().as_deref(),
        Some("new.txt"),
        "delayed retry did not follow rename"
    );
}

#[test]
fn finish_write_delayed_publishes_deadline() {
    let store = Store::new();
    store.record_write("a.txt");
    assert_eq!(store.next_write_request().as_deref(), Some("a.txt"));

    store.finish_write_delayed("a.txt", Duration::from_secs(60));
    assert!(store.next_write_deadline().is_some());
    assert!(store.next_write_request().is_none());

    store.forget("a.txt");
    assert!(store.next_write_deadline().is_none());
}

#[tokio::test]
async fn clearing_a_delayed_retry_wakes_the_actor() {
    let store = Store::new();
    let signal = store.notifier();
    store.record_write("a.txt");
    tokio::time::timeout(Duration::from_millis(50), signal.notified())
        .await
        .expect("initial write wake");
    assert_eq!(store.next_write_request().as_deref(), Some("a.txt"));

    store.finish_write_delayed("a.txt", Duration::from_secs(60));
    assert!(store.next_write_deadline().is_some());

    // Already queued, but the retry is now cleared: the actor must be woken
    // because the previously published deadline no longer applies.
    store.record_write("a.txt");
    tokio::time::timeout(Duration::from_millis(50), signal.notified())
        .await
        .expect("clearing the deadline must wake the actor");
    assert!(store.next_write_deadline().is_none());
    assert_eq!(store.next_write_request().as_deref(), Some("a.txt"));
}

#[test]
fn write_queue_roundtrip_and_retry() {
    let store = Store::new();
    assert_eq!(store.pending_writes(), 0);

    store.record_write("new.txt");
    store.record_write("new.txt"); // dedup while queued
    assert_eq!(store.pending_writes(), 1);
    assert_eq!(store.next_write_request().as_deref(), Some("new.txt"));
    assert!(store.is_uploading("new.txt"));

    // Re-queue during upload is kept for the retry pass.
    store.record_write("new.txt");
    assert_eq!(store.pending_writes(), 2);
    assert!(store.next_write_request().is_none());

    store.finish_write("new.txt", true);
    assert!(!store.is_uploading("new.txt"));
    assert_eq!(store.next_write_request().as_deref(), Some("new.txt"));

    store.finish_write("new.txt", false); // failure re-queues
    assert_eq!(store.next_write_request().as_deref(), Some("new.txt"));
    store.finish_write("new.txt", true);

    store.record_write("gone.txt");
    store.forget("gone.txt");
    assert!(store.next_write_request().is_none());
}

#[test]
fn write_queue_is_fifo_and_unique() {
    let store = Store::new();
    store.record_write("a.txt");
    store.record_write("b.txt");
    store.record_write("c.txt");
    store.record_write("a.txt"); // duplicate keeps first position

    assert_eq!(store.pending_counts().writes, 3);
    assert_eq!(store.next_write_request().as_deref(), Some("a.txt"));
    assert_eq!(store.next_write_request().as_deref(), Some("b.txt"));
    assert_eq!(store.next_write_request().as_deref(), Some("c.txt"));
    assert!(store.next_work_request().is_none());
}

#[test]
fn mkdir_and_delete_queues() {
    let store = Store::new();
    store.record_mkdir("docs");
    store.record_mkdir("docs/sub");
    assert_eq!(store.next_mkdir_request().as_deref(), Some("docs"));
    assert_eq!(store.next_mkdir_request().as_deref(), Some("docs/sub"));
    assert!(store.next_mkdir_request().is_none());

    // A failed remote create re-queues without duplicate loss.
    store.record_mkdir("retry-me");
    assert_eq!(store.next_mkdir_request().as_deref(), Some("retry-me"));
    store.requeue_mkdir("retry-me");
    assert_eq!(store.next_mkdir_request().as_deref(), Some("retry-me"));
    store.requeue_mkdir("retry-me");
    assert_eq!(store.next_mkdir_request().as_deref(), Some("retry-me"));
    assert!(store.next_mkdir_request().is_none());

    store.record_delete("docs/sub/a.txt");
    store.record_delete("docs/sub/a.txt"); // dedup
    assert_eq!(store.pending_writes(), 0);
    assert_eq!(
        store.next_delete_request().as_deref(),
        Some("docs/sub/a.txt")
    );
    assert!(store.next_delete_request().is_none());
}

#[test]
fn forget_tree_drops_queued_work_and_bookkeeping() {
    let store = Store::new();
    store.record_mkdir("gone");
    store.record_write("gone/f.txt");
    store.add_open_handle("gone/f.txt");
    store.set_backing("gone/f.txt", "/tmp/gone");
    store.record_access("gone/f.txt");

    store.forget_tree("gone");

    assert!(store.next_mkdir_request().is_none());
    assert!(store.next_write_request().is_none());
    assert!(!store.is_open("gone/f.txt"));
    assert!(store.hydrated_by_age().is_empty());
}

#[test]
fn rename_queue_roundtrip_and_chaining() {
    let store = Store::new();
    store.record_rename("a.txt", "b.txt");
    store.record_rename("a.txt", "b.txt"); // dedup
    assert_eq!(
        store.next_rename_request(),
        Some(RenameRequest {
            old_rel: "a.txt".to_owned(),
            new_rel: "b.txt".to_owned(),
        })
    );
    store.finish_rename("a.txt", "b.txt", true, false);
    assert!(store.next_rename_request().is_none());

    // Failure re-queues.
    store.record_rename("a.txt", "b.txt");
    assert_eq!(store.next_rename_request().unwrap().new_rel, "b.txt");
    store.finish_rename("a.txt", "b.txt", false, false);
    assert_eq!(store.next_rename_request().unwrap().old_rel, "a.txt");
    store.finish_rename("a.txt", "b.txt", true, false);

    // Chained back onto the source cancels.
    store.record_rename("a.txt", "b.txt");
    store.record_rename("b.txt", "a.txt");
    assert!(store.next_rename_request().is_none());

    // Chained destination re-key: a→b then b→c merges into a→c.
    store.record_rename("a.txt", "b.txt");
    store.record_rename("b.txt", "c.txt");
    assert_eq!(
        store.next_rename_request(),
        Some(RenameRequest {
            old_rel: "a.txt".to_owned(),
            new_rel: "c.txt".to_owned(),
        })
    );
    store.finish_rename("a.txt", "c.txt", true, false);

    // Forget drops renames touching the path.
    store.record_rename("x.txt", "y.txt");
    store.forget("x.txt");
    assert!(store.next_rename_request().is_none());
}

#[test]
fn rename_conflicts_are_capped_but_transient_failures_are_not() {
    let store = Store::new();

    // Transient failures re-queue without limit.
    store.record_rename("a.txt", "b.txt");
    for index in 0..RENAME_MAX_CONFLICT_RETRIES * 2 {
        assert_eq!(
            store.next_rename_request().map(|r| (r.old_rel, r.new_rel)),
            Some(("a.txt".to_owned(), "b.txt".to_owned())),
            "transient {index}"
        );
        assert!(store.finish_rename("a.txt", "b.txt", false, false));
    }

    // Name conflicts stop after the cap so the main loop can reach
    // pump_work and free the remote name.
    for index in 1..RENAME_MAX_CONFLICT_RETRIES {
        assert!(store.next_rename_request().is_some(), "conflict {index}");
        assert!(store.finish_rename("a.txt", "b.txt", false, true));
    }
    assert!(store.next_rename_request().is_some());
    assert!(!store.finish_rename("a.txt", "b.txt", false, true));
    assert!(store.next_rename_request().is_none());

    // Dropping cleared the count: a fresh queue gets a full budget.
    store.record_rename("a.txt", "b.txt");
    for index in 1..RENAME_MAX_CONFLICT_RETRIES {
        assert!(store.next_rename_request().is_some(), "budget {index}");
        assert!(store.finish_rename("a.txt", "b.txt", false, true));
    }
    assert!(store.next_rename_request().is_some());
    assert!(!store.finish_rename("a.txt", "b.txt", false, true));
    assert!(store.next_rename_request().is_none());

    // Success clears the count too.
    store.record_rename("a.txt", "b.txt");
    assert!(store.next_rename_request().is_some());
    assert!(store.finish_rename("a.txt", "b.txt", true, false));
    store.record_rename("a.txt", "b.txt");
    for index in 1..RENAME_MAX_CONFLICT_RETRIES {
        assert!(
            store.next_rename_request().is_some(),
            "post-success {index}"
        );
        assert!(store.finish_rename("a.txt", "b.txt", false, true));
    }
    assert!(store.next_rename_request().is_some());
}

#[test]
fn access_tracking_and_open_handles() {
    let store = Store::new();
    store.set_backing("a.txt", "/tmp/a");
    store.set_backing("b.txt", "/tmp/b");

    store.record_access("a.txt");
    store.record_access("b.txt");
    let ages = store.hydrated_by_age();
    assert_eq!(ages.len(), 2);
    assert_eq!(ages[0].rel, "a.txt", "older access evicts first");
    assert_eq!(ages[1].rel, "b.txt");

    store.record_access("a.txt");
    let ages = store.hydrated_by_age();
    assert_eq!(ages[0].rel, "b.txt");

    store.add_open_handle("b.txt");
    assert!(store.is_open("b.txt"));
    store.add_open_handle("b.txt");
    store.remove_open_handle("b.txt");
    assert!(store.is_open("b.txt"));
    store.remove_open_handle("b.txt");
    assert!(!store.is_open("b.txt"));

    store.forget("a.txt");
    assert!(store.hydrated_by_age().iter().all(|age| age.rel != "a.txt"));
}

#[test]
fn open_handle_counter_never_underflows() {
    let store = Store::new();
    store.remove_open_handle("never-opened");
    assert!(!store.is_open("never-opened"));
    assert_eq!(store.open_handle_count("never-opened"), 0);

    store.add_open_handle("a.txt");
    store.remove_open_handle("a.txt");
    store.remove_open_handle("a.txt");
    assert!(!store.is_open("a.txt"));
    assert_eq!(store.open_handle_count("a.txt"), 0);
}

#[test]
fn eviction_protections_follow_open_handles_and_writes() {
    let store = Store::new();
    store.set_backing("a.txt", "/tmp/a");
    assert!(!store.is_evict_protected("a.txt"));

    store.add_open_handle("a.txt");
    assert!(store.is_evict_protected("a.txt"));
    store.remove_open_handle("a.txt");
    assert!(!store.is_evict_protected("a.txt"));

    store.record_write("a.txt");
    assert!(store.is_evict_protected("a.txt"));
    assert_eq!(store.next_write_request().as_deref(), Some("a.txt"));
    assert!(
        store.is_evict_protected("a.txt"),
        "in-flight upload protects"
    );
    store.finish_write("a.txt", true);
    assert!(!store.is_evict_protected("a.txt"));
}

#[test]
fn next_work_request_drains_in_priority_order() {
    let store = Store::new();
    // Simulate the VFS's overwrite-rename: delete + rename + write queued
    // together.
    store.record_overwrite("dest.txt", "tmp-dest", "dest.txt");
    store.record_write("plain.txt");

    assert_eq!(
        store.pending_counts(),
        PendingCounts {
            deletes: 1,
            renames: 1,
            writes: 2,
        }
    );

    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Delete);
    assert_eq!(request.rel, "dest.txt");

    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Rename);
    assert_eq!(request.rel, "tmp-dest");
    assert_eq!(request.new_rel, "dest.txt");

    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Write);
    assert_eq!(request.rel, "dest.txt");

    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Write);
    assert_eq!(request.rel, "plain.txt");

    assert!(store.next_work_request().is_none());
}

#[test]
fn next_work_request_holds_in_flight_writes() {
    let store = Store::new();
    store.record_write("a.txt");
    assert!(store.next_work_request().is_some());
    store.record_write("a.txt"); // re-queued while in flight
    store.record_write("b.txt");

    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Write);
    assert_eq!(request.rel, "b.txt");

    store.finish_write("a.txt", true);
    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Write);
    assert_eq!(request.rel, "a.txt");
}

#[test]
fn record_overwrite_queues_atomically() {
    let store = Store::new();
    store.record_overwrite("dest.txt", "tmp-abc", "dest.txt");

    assert!(store.has_pending_delete("dest.txt"));
    assert!(store.rename_inbound("dest.txt"));
    assert_eq!(
        store.pending_counts(),
        PendingCounts {
            deletes: 1,
            renames: 1,
            writes: 1,
        }
    );

    assert_eq!(store.next_work_request().unwrap().kind, WorkKind::Delete);
    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Rename);
    assert_eq!(request.rel, "tmp-abc");
    assert_eq!(request.new_rel, "dest.txt");
    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Write);
    assert_eq!(request.rel, "dest.txt");
}

#[test]
fn overwrite_delete_mark_is_consumed_and_a_later_delete_promotes_it() {
    let store = Store::new();
    store.record_overwrite("dest.txt", "tmp-abc", "dest.txt");
    assert_eq!(store.next_work_request().unwrap().rel, "dest.txt");
    assert!(
        store.take_overwrite_delete("dest.txt"),
        "the ordering delete belongs to the overwrite"
    );
    assert!(!store.take_overwrite_delete("dest.txt"));

    // Delete-after-rename: the ordered delete entry is reused, but the
    // explicit delete must win.
    store.record_overwrite("dest.txt", "tmp-def", "dest.txt");
    store.record_delete("dest.txt");
    assert_eq!(store.next_work_request().unwrap().rel, "dest.txt");
    assert!(
        !store.take_overwrite_delete("dest.txt"),
        "a user delete must not be swallowed by the overwrite mark"
    );
}

#[test]
fn record_overwrite_rekeys_pending_rename_destination() {
    let store = Store::new();
    store.record_rename("src", "mid");
    store.record_overwrite("mid", "mid", "final");

    assert_eq!(
        store.pending_counts(),
        PendingCounts {
            deletes: 1,
            renames: 2,
            writes: 1,
        }
    );

    assert_eq!(store.next_work_request().unwrap().rel, "mid");
    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Rename);
    assert_eq!(request.rel, "src");
    assert_eq!(request.new_rel, "final");
    // The standalone overwrite pair stays queued after the merge, exactly
    // as the Go store leaves it; the remote rename of `mid` is a no-op once
    // the chained pair has moved the source away.
    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Rename);
    assert_eq!(request.rel, "mid");
    assert_eq!(request.new_rel, "final");
    let request = store.next_work_request().unwrap();
    assert_eq!(request.kind, WorkKind::Write);
    assert_eq!(request.rel, "final");
}

#[test]
fn record_rename_rekeys_in_flight_upload() {
    let store = Store::new();
    store.record_write("a.txt");
    assert_eq!(store.next_write_request().as_deref(), Some("a.txt"));

    store.record_rename("a.txt", "b.txt");
    assert!(!store.is_uploading("a.txt"));
    assert_eq!(store.next_write_request().as_deref(), Some("b.txt"));
}

#[test]
fn record_rename_moves_queued_upload() {
    let store = Store::new();
    store.record_write("a.txt");
    store.record_write("b.txt"); // would-be destination upload, superseded
    store.record_rename("a.txt", "b.txt");

    assert_eq!(store.pending_writes(), 1);
    assert_eq!(store.next_write_request().as_deref(), Some("b.txt"));
}

#[test]
fn record_metadata_coalesces_per_path() {
    let store = Store::new();
    store.record_metadata("a.txt", Some(123), None);
    store.record_metadata("a.txt", Some(456), Some(0o755));
    store.record_metadata("b.txt", None, Some(0o755));

    assert_eq!(
        store.next_metadata_request(),
        Some(MetadataChange {
            rel: "a.txt".to_owned(),
            mtime: Some(456),
            mode: Some(0o755),
        })
    );
    assert_eq!(
        store.next_metadata_request(),
        Some(MetadataChange {
            rel: "b.txt".to_owned(),
            mtime: None,
            mode: Some(0o755),
        })
    );
    assert!(store.next_metadata_request().is_none());
}

#[test]
fn record_write_clears_stale_delete_mark() {
    let store = Store::new();
    store.record_delete("a.txt");
    store.next_delete_request(); // engine popped; mark lingers
    assert!(store.has_pending_delete("a.txt"));

    store.record_write("a.txt");
    assert!(!store.has_pending_delete("a.txt"));
}

#[test]
fn backing_file_path_mirrors_the_tree() {
    let path = backing_file_path(std::path::Path::new("/cache"), "docs/a.txt");
    assert_eq!(path, std::path::PathBuf::from("/cache/docs/a.txt"));
}

#[tokio::test]
async fn wake_coalesces_while_pending() {
    let store = Store::new();
    let signal = store.notifier();

    store.record_delete("a.txt");
    tokio::time::timeout(Duration::from_millis(50), signal.notified())
        .await
        .expect("first store work must wake the actor");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), signal.notified())
            .await
            .is_err(),
        "wake should be consumed"
    );

    store.record_delete("b.txt");
    store.record_delete("c.txt");
    tokio::time::timeout(Duration::from_millis(50), signal.notified())
        .await
        .expect("coalesced wake");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), signal.notified())
            .await
            .is_err(),
        "two wakes must coalesce into one"
    );
}

#[tokio::test]
async fn begin_hydrate_wakes_once_per_request() {
    let store = Store::new();
    let signal = store.notifier();

    assert!(store.begin_hydrate("a.txt"));
    tokio::time::timeout(Duration::from_millis(50), signal.notified())
        .await
        .expect("first request should wake the engine");

    assert!(!store.begin_hydrate("a.txt"));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), signal.notified())
            .await
            .is_err(),
        "duplicate request must not wake again"
    );
}
