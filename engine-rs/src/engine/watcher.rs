//! Local filesystem watcher and 500 ms debounce pipeline.
//!
//! Port of the Go watcher layer (`engine-go/internal/engine/watcher.go`):
//! notify/inotify watches the root recursively, raw events are coalesced per
//! path into a last-wins map, and the set is flushed after a sliding quiet
//! window. Batches are sorted by path so replay is deterministic.
//!
//! Reserved engine-internal paths are dropped at the source. Non-UTF-8 and
//! temp paths are kept in the batch so the pipeline can report/skip them in
//! one place. The watcher announces readiness through [`WatcherGate`] only
//! after the real watch attached; that signal is the desktop mount gate.
//!
//! # Bounded coalescing and overflow
//!
//! The Go layer deliberately never drops a path silently: a busy engine can
//! hold delivery for a whole transfer, so the watcher keeps coalescing into a
//! bounded map and, if it ever exceeds [`DEFAULT_WATCHER_DEFERRED_LIMIT`],
//! discards the path set but emits an explicit [`EventOp::Overflow`] marker.
//! The local pipeline answers that marker with a conservative disk rescan
//! ([`super::local_upload`] `handle_watcher_overflow`), so edits/creates and
//! deletes still converge while memory stays bounded. Delivery is a separate
//! task that applies backpressure through the bounded actor channel; the
//! notify callback and debounce timer never block on the engine.

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use notify::{Event, EventKind, RecursiveMode, Watcher, event::ModifyKind};
use tokio::sync::{Notify, mpsc};

use crate::{
    domain::path::{RelCheck, classify_rel, is_internal_path},
    engine::WatcherGate,
};

use super::bootstrap::{LocalError, log_line};

/// Go's `defaultWatcherDeferredLimit`: 131072 distinct paths.
pub const DEFAULT_WATCHER_DEFERRED_LIMIT: usize = 1 << 17;

/// Coarse operation attached to one watched path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOp {
    /// Path appeared.
    Create,
    /// Path content changed.
    Write,
    /// Path was removed.
    Remove,
    /// Path was renamed/moved.
    Rename,
    /// Metadata changed.
    #[allow(dead_code)]
    Chmod,
    /// The bounded coalescing buffer overflowed; the path set was discarded.
    ///
    /// This is a synthetic marker with an empty path. The local pipeline must
    /// reconcile the live tree from disk instead of trusting the dropped set.
    Overflow,
}

/// One coalesced watcher event (absolute path).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalEvent {
    /// Absolute filesystem path.
    pub path: PathBuf,
    /// Last observed operation.
    pub op: EventOp,
}

/// One debounced batch, sorted by path.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LocalBatch(pub Vec<LocalEvent>);

impl LocalBatch {
    /// Builds the synthetic overflow batch the pipeline reconciles from disk.
    pub fn overflow() -> Self {
        Self(vec![LocalEvent {
            path: PathBuf::new(),
            op: EventOp::Overflow,
        }])
    }

    /// Whether this batch is the explicit overflow marker.
    pub fn is_overflow(&self) -> bool {
        self.0.iter().any(|event| event.op == EventOp::Overflow)
    }
}

/// Owns the OS watcher plus the debounce and delivery tasks for one lifetime.
pub struct WatcherHandle {
    #[allow(dead_code)]
    watcher: notify::RecommendedWatcher,
    debounce: tokio::task::JoinHandle<()>,
    delivery: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for WatcherHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatcherHandle").finish_non_exhaustive()
    }
}

impl Drop for WatcherHandle {
    fn drop(&mut self) {
        self.debounce.abort();
        self.delivery.abort();
        // Dropping the OS watcher closes its backend thread; events already
        // queued are irrelevant once the actor is stopping.
    }
}

/// Shared coalescing buffer between the notify callback, the debounce timer,
/// and the delivery task. Small critical sections only; never holds the lock
/// across `.await`.
#[derive(Debug)]
struct Buffer {
    /// Coalesced paths for the current window / while delivery is blocked.
    deferred: BTreeMap<PathBuf, EventOp>,
    /// At most one batch is staged for delivery so a blocked actor cannot make
    /// the staging queue grow without bound.
    ready: Option<Vec<LocalEvent>>,
    /// A bound was exceeded; the next delivery is the explicit overflow marker.
    overflow: bool,
    limit: usize,
}

struct Shared {
    buffer: Mutex<Buffer>,
    /// Raw event / debounce-window wake.
    changed: Notify,
    /// Delivery wake.
    deliver: Notify,
}

impl Shared {
    fn new(limit: usize) -> Self {
        Self {
            buffer: Mutex::new(Buffer {
                deferred: BTreeMap::new(),
                ready: None,
                overflow: false,
                limit: limit.max(1),
            }),
            changed: Notify::new(),
            deliver: Notify::new(),
        }
    }

    /// Coalesces one raw filesystem event batch. Last event per path wins.
    fn record(&self, paths: Vec<PathBuf>, op: EventOp) {
        let overflow = {
            let mut buffer = self
                .buffer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for path in paths {
                buffer.deferred.insert(path, op);
            }
            if buffer.deferred.len() > buffer.limit {
                // Bounded-memory fallback: discard the path set and ask the
                // pipeline for a full local reconciliation. This is explicit
                // and lossless at the tree level.
                buffer.deferred.clear();
                buffer.overflow = true;
            }
            buffer.overflow
        };
        if overflow {
            self.deliver.notify_one();
        } else {
            self.changed.notify_one();
        }
    }

    /// Stages the coalesced set after the quiet window, preserving at most one
    /// ready batch. Returns whether a delivery was staged.
    fn stage(&self) -> bool {
        let mut buffer = self
            .buffer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if buffer.overflow {
            // The explicit marker already owns the next delivery.
            buffer.deferred.clear();
            return false;
        }
        if buffer.ready.is_some() || buffer.deferred.is_empty() {
            return false;
        }
        let events = std::mem::take(&mut buffer.deferred)
            .into_iter()
            .map(|(path, op)| LocalEvent { path, op })
            .collect();
        buffer.ready = Some(events);
        true
    }

    /// Takes the next unit of work for the delivery task.
    fn take(&self) -> Option<LocalBatch> {
        let mut buffer = self
            .buffer
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if buffer.overflow {
            buffer.overflow = false;
            buffer.deferred.clear();
            return Some(LocalBatch::overflow());
        }
        buffer.ready.take().map(LocalBatch)
    }
}

/// Attaches a recursive watcher and starts the debounce/delivery pumps.
///
/// The readiness gate is marked only after `watch()` accepted the root, so a
/// mount that waits on it can never miss pre-existing local files.
pub fn start(
    root: &Path,
    sender: mpsc::Sender<LocalBatch>,
    gate: Option<WatcherGate>,
    window: Duration,
) -> Result<WatcherHandle, LocalError> {
    start_with_limit(root, sender, gate, window, DEFAULT_WATCHER_DEFERRED_LIMIT)
}

/// Like [`start`], with an explicit coalescing bound (tests use a tiny one).
pub fn start_with_limit(
    root: &Path,
    sender: mpsc::Sender<LocalBatch>,
    gate: Option<WatcherGate>,
    window: Duration,
    deferred_limit: usize,
) -> Result<WatcherHandle, LocalError> {
    let shared = Arc::new(Shared::new(deferred_limit));
    let callback = Arc::clone(&shared);
    let filter_root = root.to_path_buf();
    let mut watcher = notify::recommended_watcher(move |result: notify::Result<Event>| {
        let Ok(event) = result else {
            return;
        };
        let Some(op) = event_op(&event.kind) else {
            return;
        };
        let paths: Vec<PathBuf> = event
            .paths
            .into_iter()
            .filter(|path| {
                // Never watch or report our own state dirs (day-one rule).
                !matches!(
                    classify_rel(&filter_root, path),
                    RelCheck::Valid(rel) if is_internal_path(&rel)
                )
            })
            .collect();
        if !paths.is_empty() {
            callback.record(paths, op);
        }
    })
    .map_err(|error| LocalError::other(format!("watcher init: {error}")))?;

    watcher
        .watch(root, RecursiveMode::Recursive)
        .map_err(|error| LocalError::other(format!("watcher init: {error}")))?;

    let debounce = tokio::spawn(debounce(Arc::clone(&shared), window));
    let delivery = tokio::spawn(deliver(shared, sender));
    if let Some(gate) = gate {
        gate.mark_ready();
    } else {
        log_line("watcher attached (no readiness gate configured)");
    }
    Ok(WatcherHandle {
        watcher,
        debounce,
        delivery,
    })
}

async fn debounce(shared: Arc<Shared>, window: Duration) {
    let mut deadline: Option<tokio::time::Instant> = None;
    loop {
        let timer = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = shared.changed.notified() => {
                deadline = Some(tokio::time::Instant::now() + window);
            }
            () = timer => {
                if shared.stage() {
                    shared.deliver.notify_one();
                }
                // Keep a timer while a batch is staged or deferred work
                // remains, so a blocked delivery still makes progress.
                let pending = {
                    let buffer = shared
                        .buffer
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    buffer.ready.is_some() || !buffer.deferred.is_empty() || buffer.overflow
                };
                deadline = pending.then(|| tokio::time::Instant::now() + window);
            }
        }
    }
}

async fn deliver(shared: Arc<Shared>, sender: mpsc::Sender<LocalBatch>) {
    loop {
        shared.deliver.notified().await;
        while let Some(batch) = shared.take() {
            // Backpressure, never a silent drop: the actor eventually drains
            // this bounded channel. Coalescing continues while we wait.
            if sender.send(batch).await.is_err() {
                return;
            }
            shared.changed.notify_one();
        }
    }
}

fn event_op(kind: &EventKind) -> Option<EventOp> {
    match kind {
        EventKind::Create(_) => Some(EventOp::Create),
        EventKind::Remove(_) => Some(EventOp::Remove),
        EventKind::Modify(ModifyKind::Name(_)) => Some(EventOp::Rename),
        EventKind::Modify(_) => Some(EventOp::Write),
        EventKind::Any | EventKind::Other => Some(EventOp::Write),
        // Access events fire for reads too; they are not content changes.
        EventKind::Access(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::bootstrap::test_support::test_gate;
    use std::time::{Duration, Instant};

    fn test_root() -> tempfile::TempDir {
        let base = std::env::var_os("PDS_TEST_TMP")
            .map(PathBuf::from)
            .filter(|path| path.is_dir())
            .unwrap_or_else(std::env::temp_dir);
        tempfile::Builder::new()
            .prefix("pds-watch-")
            .tempdir_in(base)
            .expect("temp dir")
    }

    async fn next_batch(rx: &mut mpsc::Receiver<LocalBatch>) -> LocalBatch {
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("watcher batch within 10s")
            .expect("watcher channel open")
    }

    #[tokio::test]
    async fn gateway_marks_ready_only_after_attach_and_delivers_recursive_events() {
        let dir = test_root();
        let root = dir.path();
        // Create the nested directory before attaching so the recursive watch
        // exists up front; newly created directories are recovered by the
        // pipeline's sweep in local_upload.
        std::fs::create_dir_all(root.join("nested")).unwrap();
        let (tx, mut rx) = mpsc::channel(64);
        let gate = test_gate();
        let watcher = start(root, tx, Some(gate.clone()), Duration::from_millis(100))
            .expect("watcher starts");
        assert!(gate.is_ready());

        std::fs::write(root.join("nested/file.txt"), b"hello").unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut saw_file = false;
        while Instant::now() < deadline {
            let batch = next_batch(&mut rx).await;
            if batch.0.iter().any(|event| {
                event.path.ends_with("nested/file.txt")
                    && matches!(event.op, EventOp::Create | EventOp::Write)
            }) {
                saw_file = true;
                break;
            }
        }
        assert!(saw_file, "recursive watcher never reported the nested file");
        drop(watcher);
    }

    #[tokio::test]
    async fn reserved_paths_are_filtered_and_batches_are_sorted() {
        let dir = test_root();
        let root = dir.path();
        let (tx, mut rx) = mpsc::channel(64);
        let watcher = start(root, tx, None, Duration::from_millis(120)).expect("watcher starts");

        std::fs::create_dir_all(root.join(".pds")).unwrap();
        std::fs::write(root.join(".pds/secret.txt"), b"internal").unwrap();
        std::fs::write(root.join("b.txt"), b"b").unwrap();
        std::fs::write(root.join("a.txt"), b"a").unwrap();

        let mut seen: Vec<String> = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline
            && !(seen.iter().any(|p| p.ends_with("a.txt"))
                && seen.iter().any(|p| p.ends_with("b.txt")))
        {
            let batch = next_batch(&mut rx).await;
            for event in batch.0 {
                let path = event.path.to_string_lossy().into_owned();
                assert!(!path.contains("/.pds/"), "reserved path leaked: {path}");
                seen.push(path);
            }
        }
        assert!(seen.iter().any(|p| p.ends_with("a.txt")), "a.txt missing");
        assert!(seen.iter().any(|p| p.ends_with("b.txt")), "b.txt missing");
        drop(watcher);
    }

    #[test]
    fn coalescing_is_last_wins_and_bounded() {
        let shared = Shared::new(2);
        shared.record(vec![PathBuf::from("/r/a")], EventOp::Create);
        shared.record(vec![PathBuf::from("/r/a")], EventOp::Write);
        shared.record(vec![PathBuf::from("/r/b")], EventOp::Remove);
        {
            let buffer = shared.buffer.lock().unwrap();
            assert_eq!(buffer.deferred.len(), 2);
            assert_eq!(
                buffer.deferred.get(Path::new("/r/a")),
                Some(&EventOp::Write)
            );
            assert!(!buffer.overflow);
        }
        // A third distinct path exceeds the bound: the set is discarded and
        // only the explicit overflow marker survives.
        shared.record(vec![PathBuf::from("/r/c")], EventOp::Create);
        {
            let buffer = shared.buffer.lock().unwrap();
            assert!(buffer.deferred.is_empty());
            assert!(buffer.overflow);
        }
        assert_eq!(shared.take(), Some(LocalBatch::overflow()));
        let buffer = shared.buffer.lock().unwrap();
        assert!(!buffer.overflow);
        assert!(buffer.deferred.is_empty());
    }

    #[tokio::test]
    async fn saturated_actor_channel_delivers_edits_and_deletes_without_loss() {
        let dir = test_root();
        let root = dir.path();
        std::fs::write(root.join("gone.txt"), b"old").unwrap();
        // A one-slot channel with no reader yet simulates a saturated actor.
        let (tx, mut rx) = mpsc::channel(1);
        let watcher = start(root, tx, None, Duration::from_millis(80)).expect("watcher starts");

        std::fs::write(root.join("edited.txt"), b"v1").unwrap();
        std::fs::write(root.join("edited.txt"), b"v2").unwrap();
        std::fs::remove_file(root.join("gone.txt")).unwrap();

        // Give the debounce/delivery tasks time to run while the channel is
        // full, then drain. Nothing may have been dropped.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut saw_edit = false;
        let mut saw_delete = false;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && !(saw_edit && saw_delete) {
            let batch = next_batch(&mut rx).await;
            assert!(!batch.is_overflow(), "default limit must not overflow here");
            for event in batch.0 {
                let path = event.path.to_string_lossy();
                if path.ends_with("edited.txt")
                    && matches!(event.op, EventOp::Create | EventOp::Write)
                {
                    saw_edit = true;
                }
                if path.ends_with("gone.txt") && event.op == EventOp::Remove {
                    saw_delete = true;
                }
            }
        }
        assert!(saw_edit, "the edit was lost under channel saturation");
        assert!(saw_delete, "the delete was lost under channel saturation");
        drop(watcher);
    }

    #[tokio::test]
    async fn watcher_storm_emits_an_explicit_overflow_marker() {
        let dir = test_root();
        let root = dir.path();
        let (tx, mut rx) = mpsc::channel(1);
        // Tiny bound + saturated channel: the storm must overflow instead of
        // growing memory forever or dropping paths silently.
        let watcher =
            start_with_limit(root, tx, None, Duration::from_millis(40), 4).expect("watcher starts");

        for index in 0..64 {
            std::fs::write(root.join(format!("storm-{index}.txt")), b"x").unwrap();
        }

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut saw_overflow = false;
        while Instant::now() < deadline {
            let batch = next_batch(&mut rx).await;
            if batch.is_overflow() {
                saw_overflow = true;
                break;
            }
        }
        assert!(saw_overflow, "bounded coalescing never reported overflow");
        drop(watcher);
    }
}
