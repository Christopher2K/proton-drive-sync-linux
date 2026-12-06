//! Placeholder publication, hydration, eviction, and pins.
//!
//! Port of the current Go placeholder paths
//! (`engine-go/internal/engine/placeholder.go`): the VFS tree snapshot is a
//! pure projection of the state DB plus backing-file existence, hydration is a
//! generation-fenced two-phase download (start then verify/install), eviction is
//! an LRU pass over hydrated paths, and pins mark a file or whole subtree and
//! hydrate whatever is missing.
//!
//! # Safety invariants
//!
//! - A download installs only while its generation still matches. When a local
//!   writer superseded it, the local bytes are adopted, the row is marked
//!   `dirty` (so a later remote event cannot mistake them for an untouched
//!   synced copy), and only the private download temp is removed.
//! - A failed hydration never replaces local content. The row keeps its bytes,
//!   is parked `downloading` with the error and an exponential retry.
//! - Hydration verifies the SHA-1 of the private temp against the synced row
//!   hash before installation; a mismatch is a download failure, not an
//!   install.
//! - Eviction skips pinned, non-synced (dirty/uploading/downloading), open,
//!   write-pending, and just-hydrated files, and never calls the remote.
//!
//! # Two-phase seam
//!
//! [`prepare_hydration`] starts the transfer and returns a [`HydrationJob`];
//! [`finish_hydration`] consumes the completion notification. The actor can
//! therefore keep owning the single sidecar notification stream while
//! hydration is in flight. [`hydrate_one`] is the blocking convenience used by
//! pins and by focused tests.
//!
//! # Integration (owned by the orchestrator)
//!
//! `MirrorWorkflows` must:
//!
//! 1. Hold a [`Placeholder`] built from the shared `Arc<Store>`, the
//!    placeholder content root (the backing directory), and the resolved cache
//!    cap.
//! 2. Call [`Placeholder::publish`] after bootstrap/mode conversion, after
//!    every remote event, delete, rename, hydration, eviction, and metadata
//!    change (the Go main loop publishes at each of those points).
//! 3. Route `Store` hydration wakes through [`prepare_hydration`] +
//!    [`finish_hydration`] (or [`hydrate_one`] when a blocking transport
//!    adapter is acceptable).
//! 4. Route `Pin` through [`Placeholder::pin`]/[`Placeholder::pin_mark`] and
//!    `Unpin` through [`Placeholder::unpin`].
//! 5. Route `SetCacheCap` through [`Placeholder::set_cap`] after persisting the
//!    cap, and drain [`Placeholder::take_eviction_recheck`] after any hydration
//!    completes.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use crate::{
    domain::{
        path::{path_limit_reason, to_abs, transfer_temp_rel},
        retry::retry_backoff,
    },
    engine::{
        EngineError,
        bootstrap::{
            ActivityKind, LocalEngine, LocalFuture, UploadFailure, is_regular_file, log_line,
            sha1_file,
        },
        conflicts::apply_file_metadata,
    },
    sidecar::is_auth_code,
    state::{NodeRow, StateDb, StateResult, SyncState, db::like_under},
    store::{InstallOutcome, Store, VNode},
};

/// One node's path components (parent `""` at the root).
fn split_rel(rel: &str) -> (&str, &str) {
    match rel.rsplit_once('/') {
        Some((parent, name)) => (parent, name),
        None => ("", rel),
    }
}

/// Projects the state DB into the VFS snapshot.
///
/// Files with a regular backing file are `content_ready`; everything else is a
/// placeholder. Sizes are clamped to non-negative, missing mtimes become 0,
/// files default to 0644 (persisted mode wins), and directories to 0755.
pub fn publish_snapshot(db: &StateDb, store: &Store, content_root: &Path) -> StateResult<()> {
    let rows = db.all_nodes()?;
    let mut nodes = Vec::with_capacity(rows.len());
    for row in rows {
        let (parent, name) = split_rel(&row.local_path);
        let size = row.size.unwrap_or(0).max(0) as u64;
        let mtime = row.mtime.unwrap_or(0);
        let mode = if row.is_file() {
            row.mode.unwrap_or(0o644) & 0o777
        } else {
            0o755
        };
        let content_ready = is_regular_file(&to_abs(content_root, &row.local_path));
        nodes.push(VNode {
            rel: row.local_path.clone(),
            parent: parent.to_owned(),
            name: name.to_owned(),
            is_dir: !row.is_file(),
            size,
            mtime,
            mode,
            content_ready,
        });
    }
    store.publish_snapshot(nodes);
    Ok(())
}

/// Recursive on-disk size of the backing cache (regular files only).
///
/// Used for the Status `cache_used` figure in placeholder mode. A missing or
/// unreadable directory counts as zero, and symlinks/specials are never
/// followed.
pub fn cache_used(content_root: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(content_root) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(metadata) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if metadata.is_dir() {
            total += cache_used(&path);
        } else if metadata.is_file() {
            total += metadata.len();
        }
    }
    total
}

/// Applies a VFS `setattr` metadata change to the row and snapshot.
///
/// Timestamp- or mode-only changes deliberately do **not** queue an upload: the
/// content hash is unchanged, so a revision would be remote churn. The stored
/// mtime/mode ride along on the next real content edit.
pub fn apply_metadata_update(
    db: &StateDb,
    store: &Store,
    content_root: &Path,
    rel: &str,
    mtime: Option<i64>,
    mode: Option<u32>,
) {
    let Some(mut row) = db.node_by_path(rel).ok().flatten() else {
        return;
    };
    if let Some(mtime) = mtime {
        row.mtime = Some(mtime);
    }
    if let Some(mode) = mode {
        row.mode = Some(mode & 0o777);
    }
    if let Err(error) = db.upsert_node(&row) {
        log_line(&format!("{rel}: metadata update failed: {error}"));
        return;
    }
    if let Err(error) = publish_snapshot(db, store, content_root) {
        log_line(&format!(
            "{rel}: post-metadata VFS snapshot failed: {error}"
        ));
    }
}

/// Starts hydration transfers for the actor.
///
/// `start_download` issues the sidecar request and returns its transfer id
/// without waiting; completion arrives as a notification. The blocking
/// [`HydrationTransport`] adds an `await_download` for pins/tests.
pub trait HydrationStarter: Send {
    /// Starts downloading `uid` into `temp`; returns the sidecar transfer id.
    fn start_download<'a>(
        &'a mut self,
        uid: &'a str,
        temp: &'a Path,
    ) -> LocalFuture<'a, Result<String, UploadFailure>>;
}

/// A starter that can also wait for its own completion.
///
/// Production code uses [`HydrationStarter`] plus the actor's notification
/// pipeline; this seam keeps focused tests usable without a full actor.
#[cfg(test)]
pub trait HydrationTransport: HydrationStarter {
    /// Waits for `transfer_id` and returns its terminal outcome.
    fn await_download<'a>(
        &'a mut self,
        transfer_id: &'a str,
    ) -> LocalFuture<'a, Result<(), UploadFailure>>;
}

/// One in-flight hydration: a verified temp download awaiting completion.
#[derive(Debug, Clone)]
pub struct HydrationJob {
    rel: String,
    generation: u64,
    transfer_id: String,
    temp: PathBuf,
    target: PathBuf,
    expected_sha1: Option<String>,
    mtime: Option<i64>,
    mode: Option<u32>,
}

impl HydrationJob {
    /// Root-relative path.
    pub fn rel(&self) -> &str {
        &self.rel
    }

    /// Sidecar transfer id awaiting completion.
    pub fn transfer_id(&self) -> &str {
        &self.transfer_id
    }
}

/// Terminal hydration outcome after a completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HydrationOutcome {
    /// The verified download was installed; the file is now backed.
    Installed,
    /// A local mutation won the race; local bytes were kept.
    Superseded,
    /// No row existed (or the path vanished); nothing was installed.
    Skipped,
}

/// Records a hydration failure: keep local content, park the row as
/// `downloading` with the error, and schedule exponential retry.
pub fn record_hydration_failure(local: &mut LocalEngine, rel: &str, detail: &str) {
    if local.is_shutting_down() {
        // A shutdown is not an environment failure: leave the row for the next
        // run's recovery instead of scheduling a retry.
        return;
    }
    let count = {
        let db = local.db();
        match db.node_by_path(rel) {
            Ok(Some(row))
                if row.sync_state == SyncState::Synced
                    || row.sync_state == SyncState::Downloading =>
            {
                let _ = db.set_sync_state(rel, SyncState::Downloading);
            }
            Ok(None) => {
                let _ = db.set_sync_state(rel, SyncState::Downloading);
            }
            _ => {}
        }
        let _ = db.mark_upload_errored(rel, detail);
        db.record_retryable_failure(rel).unwrap_or(1)
    };
    let backoff = retry_backoff(local.retry_base(), count);
    local.schedule_retry(rel, backoff);
    local.emit_activity(ActivityKind::DownloadErrored, rel, detail.to_owned());
    log_line(&format!(
        "{rel}: hydration failed; keeping local content and retrying: {detail}"
    ));
}

fn note_transport_failure(local: &mut LocalEngine, rel: &str, failure: &UploadFailure) {
    if failure.connection_lost {
        local.note_sidecar_failure(&failure.message);
    } else if is_auth_code(failure.code) {
        local.note_auth_required(rel, failure.code, &failure.message);
    }
}

/// Aborts one in-flight hydration during engine shutdown.
///
/// The download temp is removed, the row is left `Downloading` for the next
/// session's recovery pass, and the store publishes a terminal failure so any
/// FUSE `open`/`read` currently waiting for this path returns promptly instead
/// of polling until its own timeout. No retry is scheduled: the process is
/// stopping, and recovery owns the next attempt.
pub fn abort_hydration(local: &mut LocalEngine, store: &Store, job: HydrationJob, reason: &str) {
    let rel = job.rel;
    let _ = std::fs::remove_file(&job.temp);
    if let Ok(Some(row)) = local.db().node_by_path(&rel)
        && row.sync_state == SyncState::Synced
    {
        let _ = local.db().set_sync_state(&rel, SyncState::Downloading);
    }
    store.finish_hydrate(&rel, false);
    log_line(&format!("{rel}: hydration aborted: {reason}"));
}

/// Fails every queued (not yet started) hydration during shutdown.
///
/// Waiting VFS callers observe [`Store::hydration_failed`] immediately; the
/// requests are deliberately not carried across a process/session stop.
pub fn abort_pending_hydrations(store: &Store) -> usize {
    let mut aborted = 0;
    while let Some(request) = store.next_hydrate_request() {
        store.finish_hydrate(&request.rel, false);
        aborted += 1;
    }
    if aborted > 0 {
        log_line(&format!(
            "aborted {aborted} queued hydration(s) during shutdown"
        ));
    }
    aborted
}

/// Keeps local content that won a hydration race.
///
/// Removes only the private temp, adopts the existing backing file, marks the
/// row `dirty` so a later remote event cannot mistake it for an untouched synced
/// copy, publishes the snapshot, and unblocks the waiting reader.
fn keep_local_on_supersede(
    local: &mut LocalEngine,
    store: &Store,
    rel: &str,
    target: &Path,
    temp: &Path,
) -> HydrationOutcome {
    let _ = std::fs::remove_file(temp);
    let backing = target.to_string_lossy().into_owned();
    if store.adopt_existing_backing(rel, &backing, || is_regular_file(target)) {
        if let Ok(Some(current)) = local.db().node_by_path(rel)
            && current.is_file()
        {
            let _ = local.db().set_sync_state(rel, SyncState::Dirty);
        }
        store.finish_hydrate(rel, true);
        if let Err(error) = publish_snapshot(local.db(), store, local.content_root()) {
            log_line(&format!(
                "{rel}: post-superseded-hydration snapshot failed: {error}"
            ));
        }
        log_line(&format!(
            "{rel}: hydration superseded; keeping newer local content"
        ));
        return HydrationOutcome::Superseded;
    }
    store.finish_hydrate(rel, false);
    HydrationOutcome::Superseded
}

/// Starts one hydration: adopt existing backing, or create the temp and issue
/// the download request.
///
/// `None` means no transfer was started (already backed, or the failure was
/// fully recorded and the waiting reader unblocked).
pub async fn prepare_hydration(
    local: &mut LocalEngine,
    store: &Store,
    starter: &mut dyn HydrationStarter,
    rel: &str,
    generation: u64,
) -> Result<Option<HydrationJob>, EngineError> {
    let Some(row) = local
        .db()
        .node_by_path(rel)
        .map_err(|error| EngineError::Workflow(error.to_string()))?
    else {
        store.finish_hydrate(rel, false);
        return Ok(None);
    };

    let content_root = local.content_root().to_path_buf();
    let target = to_abs(&content_root, rel);
    let backing = target.to_string_lossy().into_owned();

    // A local mutation may have completed before the request was popped, or
    // backing content may survive from a previous process/converted layout.
    // Route it through the write path: unchanged content hash-dedups without
    // an upload, changed content becomes a guarded local revision.
    if store.adopt_existing_backing(rel, &backing, || is_regular_file(&target)) {
        store.record_write(rel);
        store.finish_hydrate(rel, true);
        return Ok(None);
    }

    if (row.sync_state == SyncState::Synced || row.sync_state == SyncState::Downloading)
        && let Err(error) = local.db().set_sync_state(rel, SyncState::Downloading)
    {
        log_line(&format!(
            "{rel}: failed to mark hydration in progress: {error}"
        ));
    }
    // Only Synced/Downloading rows carry a remote hash contract; Dirty rows
    // keep their local content.
    let verify = row.sync_state == SyncState::Synced || row.sync_state == SyncState::Downloading;
    let expected_sha1 = if verify { row.sha1.clone() } else { None };

    if let Some(reason) = path_limit_reason(&content_root, rel) {
        local.report_unmaterializable(rel, &reason);
        record_hydration_failure(local, rel, &reason);
        store.finish_hydrate(rel, false);
        return Ok(None);
    }

    let temp = to_abs(&content_root, &transfer_temp_rel(rel));
    if let Some(parent) = temp.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        let detail = format!("prepare hydration temp {}: {error}", temp.display());
        record_hydration_failure(local, rel, &detail);
        store.finish_hydrate(rel, false);
        return Ok(None);
    }
    if let Err(error) = std::fs::File::create(&temp) {
        let detail = format!("prepare hydration target {}: {error}", target.display());
        record_hydration_failure(local, rel, &detail);
        store.finish_hydrate(rel, false);
        return Ok(None);
    }

    let transfer_id = match starter.start_download(&row.node_uid, &temp).await {
        Ok(transfer_id) => transfer_id,
        Err(failure) => {
            let _ = std::fs::remove_file(&temp);
            note_transport_failure(local, rel, &failure);
            record_hydration_failure(local, rel, &failure.error_text());
            store.finish_hydrate(rel, false);
            return Ok(None);
        }
    };

    Ok(Some(HydrationJob {
        rel: rel.to_owned(),
        generation,
        transfer_id,
        temp,
        target,
        expected_sha1,
        mtime: row.mtime,
        mode: row.mode,
    }))
}

/// Completes one hydration: verify, install under the generation fence, then
/// publish the snapshot.
pub fn finish_hydration(
    local: &mut LocalEngine,
    store: &Store,
    job: HydrationJob,
    result: Result<(), UploadFailure>,
) -> HydrationOutcome {
    let HydrationJob {
        rel,
        generation,
        transfer_id: _,
        temp,
        target,
        expected_sha1,
        mtime,
        mode,
    } = job;

    if let Err(failure) = result {
        let _ = std::fs::remove_file(&temp);
        note_transport_failure(local, &rel, &failure);
        record_hydration_failure(local, &rel, &failure.error_text());
        store.finish_hydrate(&rel, false);
        return HydrationOutcome::Skipped;
    }

    if store.hydration_generation(&rel) != generation {
        return keep_local_on_supersede(local, store, &rel, &target, &temp);
    }

    if let Some(expected) = expected_sha1 {
        match sha1_file(&temp) {
            Ok((sha, _)) if sha == expected => {}
            Ok((sha, _)) => {
                let detail = format!("hydrated {rel}: sha1 {sha} != remote {expected}");
                let _ = std::fs::remove_file(&temp);
                record_hydration_failure(local, &rel, &detail);
                store.finish_hydrate(&rel, false);
                return HydrationOutcome::Skipped;
            }
            Err(error) => {
                let detail = format!("hash hydrated {rel}: {error}");
                let _ = std::fs::remove_file(&temp);
                record_hydration_failure(local, &rel, &detail);
                store.finish_hydrate(&rel, false);
                return HydrationOutcome::Skipped;
            }
        }
    }

    let backing = target.to_string_lossy().into_owned();
    let install = store.install_hydration(&rel, generation, || {
        std::fs::rename(&temp, &target).map_err(|error| {
            std::io::Error::other(format!(
                "install hydrated file {}: {error}",
                target.display()
            ))
        })?;
        apply_file_metadata(&target, mtime, mode).map_err(std::io::Error::other)?;
        Ok::<(), std::io::Error>(())
    });
    match install {
        Ok(InstallOutcome::Installed) => {}
        Ok(InstallOutcome::Superseded) => {
            return keep_local_on_supersede(local, store, &rel, &target, &temp);
        }
        Err(error) => {
            let detail = error.to_string();
            let _ = std::fs::remove_file(&temp);
            record_hydration_failure(local, &rel, &detail);
            store.finish_hydrate(&rel, false);
            return HydrationOutcome::Skipped;
        }
    }

    // Never rewrite a row with pending local changes (Dirty/Uploading).
    if let Ok(Some(current)) = local.db().node_by_path(&rel)
        && (current.sync_state == SyncState::Downloading || current.sync_state == SyncState::Synced)
    {
        if let Err(error) = local.db().set_sync_state(&rel, SyncState::Synced) {
            log_line(&format!(
                "{rel}: failed to mark hydration complete: {error}"
            ));
        }
        clear_upload_blocks(local.db(), &rel);
        local.clear_retry(&rel);
    }

    if let Err(error) = publish_snapshot(local.db(), store, local.content_root()) {
        log_line(&format!("{rel}: post-hydrate snapshot failed: {error}"));
    }
    // Publish before registering the backing path: readers wait on
    // `backing_path`, and waking them while the snapshot still says
    // `content_ready = false` exposes a placeholder view of installed content
    // (and can queue a redundant hydration) for the whole publication window.
    store.set_backing(&rel, &backing);
    log_line(&format!("hydrated on demand: {rel}"));
    store.finish_hydrate(&rel, true);
    HydrationOutcome::Installed
}

/// Starts an engine-originated backing download without waiting for the
/// transfer (an overwrite-rename source or a pin target).
///
/// The caller completes it from the notification stream through
/// [`finish_hydration`]. Generation fencing is armed through
/// [`Store::begin_direct_hydration`] so a concurrent VFS write still wins.
pub async fn prepare_backing_download(
    local: &mut LocalEngine,
    store: &Store,
    starter: &mut dyn HydrationStarter,
    uid: &str,
    rel: &str,
    mtime: Option<i64>,
    mode: Option<u32>,
) -> Result<Option<HydrationJob>, EngineError> {
    let content_root = local.content_root().to_path_buf();
    let target = to_abs(&content_root, rel);
    if is_regular_file(&target) {
        return Ok(None); // already hydrated (lost wake-up)
    }
    if let Some(reason) = path_limit_reason(&content_root, rel) {
        local.report_unmaterializable(rel, &reason);
        return Err(EngineError::Workflow(reason));
    }
    let temp = to_abs(&content_root, &transfer_temp_rel(rel));
    if let Some(parent) = temp.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        return Err(EngineError::Workflow(format!(
            "prepare download target {}: {error}",
            target.display()
        )));
    }
    if let Err(error) = std::fs::File::create(&temp) {
        return Err(EngineError::Workflow(format!(
            "prepare download target {}: {error}",
            target.display()
        )));
    }
    let generation = store.begin_direct_hydration(rel);
    let transfer_id = match starter.start_download(uid, &temp).await {
        Ok(transfer_id) => transfer_id,
        Err(failure) => {
            let _ = std::fs::remove_file(&temp);
            note_transport_failure(local, rel, &failure);
            store.finish_hydrate(rel, false);
            return Err(EngineError::Workflow(failure.error_text()));
        }
    };
    Ok(Some(HydrationJob {
        rel: rel.to_owned(),
        generation,
        transfer_id,
        temp,
        target,
        expected_sha1: None,
        mtime,
        mode,
    }))
}

/// Non-VFS install path used by an engine-side rename (Go
/// `downloadToBacking`): pull a remote placeholder's content straight into
/// `rel`'s backing path without generation fencing.
///
/// VFS-originated opens must use [`prepare_hydration`]/[`finish_hydration`]
/// instead: those carry the generation fence that protects concurrent local
/// writes.
#[cfg(test)]
pub async fn download_to_backing(
    local: &mut LocalEngine,
    transport: &mut dyn HydrationTransport,
    uid: &str,
    rel: &str,
    mtime: Option<i64>,
    mode: Option<u32>,
) -> Result<(), EngineError> {
    let content_root = local.content_root().to_path_buf();
    let target = to_abs(&content_root, rel);
    if is_regular_file(&target) {
        return Ok(()); // already hydrated (lost wake-up)
    }
    if let Some(reason) = path_limit_reason(&content_root, rel) {
        local.report_unmaterializable(rel, &reason);
        return Err(EngineError::Workflow(reason));
    }
    let temp = to_abs(&content_root, &transfer_temp_rel(rel));
    if let Some(parent) = temp.parent()
        && let Err(error) = std::fs::create_dir_all(parent)
    {
        return Err(EngineError::Workflow(format!(
            "prepare download target {}: {error}",
            target.display()
        )));
    }
    if let Err(error) = std::fs::File::create(&temp) {
        return Err(EngineError::Workflow(format!(
            "prepare download target {}: {error}",
            target.display()
        )));
    }
    let transfer_id = match transport.start_download(uid, &temp).await {
        Ok(transfer_id) => transfer_id,
        Err(failure) => {
            let _ = std::fs::remove_file(&temp);
            note_transport_failure(local, rel, &failure);
            return Err(EngineError::Workflow(failure.error_text()));
        }
    };
    if let Err(failure) = transport.await_download(&transfer_id).await {
        let _ = std::fs::remove_file(&temp);
        note_transport_failure(local, rel, &failure);
        return Err(EngineError::Workflow(failure.error_text()));
    }
    std::fs::rename(&temp, &target).map_err(|error| {
        let _ = std::fs::remove_file(&temp);
        EngineError::Workflow(format!(
            "install downloaded file {}: {error}",
            target.display()
        ))
    })?;
    let _ = apply_file_metadata(&target, mtime, mode);
    Ok(())
}

/// Two-phase hydration convenience: start, wait, finish.
#[cfg(test)]
pub async fn hydrate_one(
    local: &mut LocalEngine,
    store: &Store,
    transport: &mut dyn HydrationTransport,
    rel: &str,
    generation: u64,
) -> Result<Option<HydrationOutcome>, EngineError> {
    let Some(job) = prepare_hydration(local, store, transport, rel, generation).await? else {
        return Ok(None);
    };
    let transfer_id = job.transfer_id().to_owned();
    let result = transport.await_download(&transfer_id).await;
    Ok(Some(finish_hydration(local, store, job, result)))
}

fn clear_upload_blocks(db: &StateDb, rel: &str) {
    let _ = db.clear_upload_failures(rel);
    let _ = db.set_remote_conflicted(rel, false);
}

/// Placeholder-mode state the orchestrator keeps alongside the store.
///
/// Owns the effective cache cap, the post-hydration eviction recheck flag, and
/// publishing/eviction/pin policy. All DB access is caller-supplied so the
/// engine's single DB owner stays authoritative.
pub struct Placeholder {
    store: std::sync::Arc<Store>,
    content_root: PathBuf,
    cap: Option<u64>,
    eviction_recheck: bool,
}

impl Placeholder {
    /// Builds the placeholder policy over the shared store.
    pub fn new(store: std::sync::Arc<Store>, content_root: PathBuf, cap: Option<u64>) -> Self {
        Self {
            store,
            content_root,
            cap,
            eviction_recheck: false,
        }
    }

    /// The shared VFS store.
    pub fn store(&self) -> &Store {
        self.store.as_ref()
    }

    /// Backing/content root (the external backing cache in placeholder mode).
    pub fn content_root(&self) -> &Path {
        &self.content_root
    }

    /// Current effective cap; `None` is unlimited.
    #[cfg(test)]
    pub fn cap(&self) -> Option<u64> {
        self.cap
    }

    /// Publishes the current DB state as the VFS snapshot.
    pub fn publish(&self, db: &StateDb) -> StateResult<()> {
        publish_snapshot(db, self.store.as_ref(), &self.content_root)
    }

    /// Applies a `setattr` metadata-only change and republishes.
    pub fn apply_metadata(&self, db: &StateDb, rel: &str, mtime: Option<i64>, mode: Option<u32>) {
        apply_metadata_update(
            db,
            self.store.as_ref(),
            &self.content_root,
            rel,
            mtime,
            mode,
        );
    }

    /// Applies a live cache cap and runs an immediate eviction pass.
    ///
    /// When a hydration is still in flight it was not part of this pass; the
    /// caller must drain [`Self::take_eviction_recheck`] after it finishes.
    pub fn set_cap(&mut self, db: &StateDb, cap: Option<u64>) {
        self.cap = cap;
        self.maybe_evict(db, "");
        if self.store.hydrating_count() > 0 {
            self.eviction_recheck = true;
        }
    }

    /// Takes the "a cap change landed mid-hydration" flag.
    pub fn take_eviction_recheck(&mut self) -> bool {
        std::mem::take(&mut self.eviction_recheck)
    }

    /// Dehydrates least-recently-used files while hydrated bytes exceed the cap.
    ///
    /// Never touches pinned, non-synced, open, write-pending, or `protect` (the
    /// file that just hydrated) paths. The store's local-mutation guard makes
    /// the decide+unlink step atomic against a concurrent VFS writer.
    pub fn maybe_evict(&self, db: &StateDb, protect: &str) {
        let Some(cap) = self.cap else {
            return;
        };
        let Ok(rows) = db.all_nodes() else {
            return;
        };
        let by_path: HashMap<&str, &NodeRow> = rows
            .iter()
            .map(|row| (row.local_path.as_str(), row))
            .collect();
        let ages = self.store.hydrated_by_age();
        let mut total: u64 = ages
            .iter()
            .filter_map(|age| by_path.get(age.rel.as_str()).and_then(|row| row.size))
            .map(|size| size.max(0) as u64)
            .sum();
        if total <= cap {
            return;
        }

        for age in ages {
            if total <= cap {
                break;
            }
            let rel = age.rel.as_str();
            if rel == protect {
                continue;
            }
            let abs = to_abs(&self.content_root, rel);
            match by_path.get(rel) {
                None => {
                    // Stale backing entry after a delete: drop the file only if
                    // a new local write has not claimed the path meanwhile.
                    let mutation = self.store.begin_local_mutation(&[rel]);
                    if self.store.is_write_pending(rel) {
                        drop(mutation);
                        continue;
                    }
                    let _ = std::fs::remove_file(&abs);
                    self.store.clear_backing(rel);
                    drop(mutation);
                }
                Some(row) => {
                    if row.pinned
                        || row.sync_state != SyncState::Synced
                        || self.store.is_open(rel)
                        || self.store.is_write_pending(rel)
                    {
                        continue;
                    }
                    let size = row.size.unwrap_or(0).max(0) as u64;
                    let mutation = self.store.begin_local_mutation(&[rel]);
                    if self.store.is_write_pending(rel) {
                        drop(mutation);
                        continue;
                    }
                    let removed = std::fs::remove_file(&abs).is_ok();
                    if removed {
                        self.store.clear_backing(rel);
                    }
                    drop(mutation);
                    if removed {
                        total = total.saturating_sub(size);
                        log_line(&format!("dehydrated (LRU eviction): {rel} ({size} bytes)"));
                    }
                }
            }
        }

        // Snapshot so content_ready flips back to placeholder immediately.
        if let Err(error) = self.publish(db) {
            log_line(&format!("post-evict VFS snapshot failed: {error}"));
        }
    }

    /// Pins `rel` (recursively for a folder) and returns every path that was
    /// marked, including the folder itself.
    ///
    /// This is the non-blocking half used by the store drain: it mutates only
    /// SQLite. A caller that owns a blocking hydration transport hydrates the
    /// returned file targets through [`hydrate_one`].
    pub fn pin_mark(
        &self,
        db: &StateDb,
        rel: &str,
        placeholders: bool,
    ) -> Result<Vec<String>, EngineError> {
        if !placeholders {
            return Err(EngineError::Workflow(
                "pins apply to placeholder (mount) mode".to_owned(),
            ));
        }
        let row = db
            .node_by_path(rel)
            .map_err(|error| EngineError::Workflow(error.to_string()))?
            .ok_or_else(|| EngineError::Workflow(format!("unknown path `{rel}`")))?;
        let mut targets = Vec::new();
        if row.is_file() {
            targets.push(rel.to_owned());
        } else {
            let children = db
                .nodes_under(&like_under(rel))
                .map_err(|error| EngineError::Workflow(error.to_string()))?;
            targets.extend(
                children
                    .into_iter()
                    .filter(|child| child.is_file())
                    .map(|child| child.local_path),
            );
            targets.push(rel.to_owned());
        }
        for target in &targets {
            db.set_pinned(target, true)
                .map_err(|error| EngineError::Workflow(error.to_string()))?;
        }
        Ok(targets)
    }

    /// Pins and hydrates `rel` using a blocking transport (focused tests only;
    /// the actor queues hydrations instead).
    #[cfg(test)]
    pub async fn pin(
        &mut self,
        local: &mut LocalEngine,
        transport: &mut dyn HydrationTransport,
        rel: &str,
    ) -> Result<(), EngineError> {
        let targets = self.pin_mark(
            local.db(),
            rel,
            local.mode() == crate::layout::SyncMode::Placeholders,
        )?;
        let store = std::sync::Arc::clone(&self.store);
        for target in &targets {
            if store.backing_path(target).is_some() {
                continue;
            }
            if !local
                .db()
                .node_by_path(target)
                .ok()
                .flatten()
                .is_some_and(|row| row.is_file())
            {
                continue; // a folder itself has no content
            }
            let generation = store.begin_direct_hydration(target);
            hydrate_one(local, store.as_ref(), transport, target, generation).await?;
        }
        log_line(&format!("pinned: {rel} ({} files)", targets.len()));
        Ok(())
    }

    /// Drops the pin flag; content stays until the eviction pass picks it.
    pub fn unpin(&self, db: &StateDb, rel: &str, placeholders: bool) -> Result<(), EngineError> {
        if !placeholders {
            return Err(EngineError::Workflow(
                "pins apply to placeholder (mount) mode".to_owned(),
            ));
        }
        let row = db
            .node_by_path(rel)
            .map_err(|error| EngineError::Workflow(error.to_string()))?
            .ok_or_else(|| EngineError::Workflow(format!("unknown path `{rel}`")))?;
        let result = if row.is_file() {
            db.set_pinned(rel, false)
        } else {
            db.set_pinned_tree(rel, false)
        };
        result.map_err(|error| EngineError::Workflow(error.to_string()))?;
        log_line(&format!("unpinned: {rel}"));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::{
            bootstrap::{
                LocalEngineConfig, UploadOutcome, UploadTransport,
                test_support::{NoopMaterializer, RecordingActions},
            },
            conflicts::sha1_file as sha1_path,
        },
        layout::SyncMode,
        sidecar::{
            Notification, NotificationStream, SidecarClient, UploadParams,
            mock::{Mock, MockHandle},
        },
        store::Store,
    };
    use std::{
        path::PathBuf,
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::sync::Mutex as AsyncMutex;

    struct Rig {
        _dir: tempfile::TempDir,
        root: PathBuf,
        backing: PathBuf,
        mock: MockHandle,
        local: LocalEngine,
        store: Arc<Store>,
        placeholder: Placeholder,
        transport: BlockingTransport,
    }

    struct BlockingTransport {
        client: SidecarClient,
        notifications: Arc<AsyncMutex<NotificationStream>>,
    }

    impl HydrationStarter for BlockingTransport {
        fn start_download<'a>(
            &'a mut self,
            uid: &'a str,
            temp: &'a Path,
        ) -> LocalFuture<'a, Result<String, UploadFailure>> {
            Box::pin(async move {
                self.client
                    .download(uid, &temp.to_string_lossy())
                    .await
                    .map_err(|error| UploadFailure::from_sidecar(&error))
            })
        }
    }

    impl HydrationTransport for BlockingTransport {
        fn await_download<'a>(
            &'a mut self,
            transfer_id: &'a str,
        ) -> LocalFuture<'a, Result<(), UploadFailure>> {
            Box::pin(async move {
                loop {
                    let notification = match tokio::time::timeout(
                        Duration::from_secs(5),
                        self.notifications.lock().await.recv(),
                    )
                    .await
                    {
                        Ok(Some(notification)) => notification,
                        Ok(None) => {
                            return Err(UploadFailure::aborted(
                                "sidecar notification stream closed",
                            ));
                        }
                        Err(_) => {
                            return Err(UploadFailure::aborted("transfer completion timed out"));
                        }
                    };
                    match notification {
                        Notification::TransferDone {
                            transfer_id: id, ..
                        } if id == transfer_id => {
                            return Ok(());
                        }
                        Notification::TransferError {
                            transfer_id: id,
                            code,
                            message,
                            retryable,
                            retry_after,
                        } if id == transfer_id => {
                            return Err(UploadFailure {
                                code,
                                message,
                                retryable,
                                retry_after,
                                aborted: false,
                                connection_lost: false,
                            });
                        }
                        _ => {}
                    }
                }
            })
        }
    }

    struct UploadTransportImpl {
        client: SidecarClient,
        notifications: Arc<AsyncMutex<NotificationStream>>,
    }

    impl UploadTransport for UploadTransportImpl {
        fn upload<'a>(
            &'a mut self,
            params: &'a UploadParams,
        ) -> LocalFuture<'a, Result<UploadOutcome, UploadFailure>> {
            Box::pin(async move {
                let transfer_id = self
                    .client
                    .upload(params)
                    .await
                    .map_err(|error| UploadFailure::from_sidecar(&error))?;
                loop {
                    let notification = match tokio::time::timeout(
                        Duration::from_secs(5),
                        self.notifications.lock().await.recv(),
                    )
                    .await
                    {
                        Ok(Some(notification)) => notification,
                        Ok(None) => {
                            return Err(UploadFailure::aborted(
                                "sidecar notification stream closed",
                            ));
                        }
                        Err(_) => {
                            return Err(UploadFailure::aborted("transfer completion timed out"));
                        }
                    };
                    match notification {
                        Notification::TransferDone {
                            transfer_id: id,
                            node_uid,
                            ..
                        } if id == transfer_id => {
                            return Ok(UploadOutcome {
                                node_uid,
                                transfer_id: Some(transfer_id),
                            });
                        }
                        Notification::TransferError {
                            transfer_id: id,
                            code,
                            message,
                            retryable,
                            retry_after,
                        } if id == transfer_id => {
                            return Err(UploadFailure {
                                code,
                                message,
                                retryable,
                                retry_after,
                                aborted: false,
                                connection_lost: false,
                            });
                        }
                        _ => {}
                    }
                }
            })
        }
    }

    impl Rig {
        async fn new() -> Self {
            Self::with_remote(&[]).await
        }

        async fn with_remote(extra: &[(&str, &str, &[u8])]) -> Self {
            let dir = tempfile::Builder::new()
                .prefix("pds-w4-placeholder-")
                .tempdir()
                .expect("tempdir");
            let root = dir.path().join("sync");
            let backing = dir.path().join("backing");
            std::fs::create_dir_all(&root).expect("root");
            std::fs::create_dir_all(&backing).expect("backing");
            let db_path = dir.path().join("state.db");
            let mock = Mock::new();
            let (client, notifications, handle) = mock.connect().await;
            let notifications = Arc::new(AsyncMutex::new(notifications));
            for (parent, name, content) in extra {
                handle.remote_create_file(parent, name, content);
            }
            let db = StateDb::open(&db_path).expect("db");
            let sink = Arc::new(Mutex::new(Vec::new()));
            let mut local = LocalEngine::new(
                client.clone(),
                db,
                LocalEngineConfig {
                    root: root.clone(),
                    backing_dir: Some(backing.clone()),
                    mode: SyncMode::Placeholders,
                    watch_local: false,
                    retry_base: Duration::from_millis(1),
                    watcher_gate: None,
                },
                Box::new(NoopMaterializer),
                Box::new(UploadTransportImpl {
                    client: client.clone(),
                    notifications: Arc::clone(&notifications),
                }),
                Box::new(RecordingActions::default()),
            );
            local.set_activity_sink(Arc::clone(&sink));
            local.startup().await.expect("startup");
            let store = Arc::new(Store::new());
            publish_snapshot(local.db(), &store, &backing).expect("publish");
            let placeholder = Placeholder::new(Arc::clone(&store), backing.clone(), None);
            let transport = BlockingTransport {
                client: client.clone(),
                notifications: Arc::clone(&notifications),
            };
            Self {
                _dir: dir,
                root,
                backing,
                mock: handle,
                local,
                store,
                placeholder,
                transport,
            }
        }

        fn ready(&self, rel: &str) -> bool {
            self.store
                .snapshot()
                .by_path
                .get(rel)
                .is_some_and(|node| node.content_ready)
        }

        fn backing_bytes(&self, rel: &str) -> Option<Vec<u8>> {
            std::fs::read(to_abs(&self.backing, rel)).ok()
        }

        async fn hydrate(&mut self, rel: &str) {
            self.store.begin_hydrate(rel);
            let request = self.store.next_hydrate_request().expect("hydrate request");
            let outcome = hydrate_one(
                &mut self.local,
                &self.store,
                &mut self.transport,
                &request.rel,
                request.generation,
            )
            .await
            .expect("hydrate");
            assert_eq!(outcome, Some(HydrationOutcome::Installed));
        }

        async fn shutdown(mut self) {
            let _ = self.local.shutdown().await;
            let _ = self.mock;
            let _ = &mut self.transport;
        }
    }

    #[tokio::test]
    async fn publish_projects_placeholders_without_materializing() {
        let rig = Rig::new().await;
        let snapshot = rig.store.snapshot();
        let hello = snapshot.by_path.get("hello.txt").expect("hello snapshot");
        assert!(!hello.is_dir);
        assert!(!hello.content_ready);
        assert_eq!(hello.size, 11);
        assert_eq!(hello.mode, 0o644);
        assert!(snapshot.by_path.contains_key("Documents"));
        assert!(snapshot.by_path["Documents"].is_dir);
        assert!(!to_abs(&rig.root, "hello.txt").exists());
        let counts = rig.store.pending_counts();
        assert_eq!((counts.deletes, counts.renames, counts.writes), (0, 0, 0));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn hydration_downloads_verifies_and_installs_backing_content() {
        let mut rig = Rig::new().await;
        rig.hydrate("hello.txt").await;
        assert_eq!(
            rig.backing_bytes("hello.txt").expect("backing"),
            b"hello drive"
        );
        assert!(rig.ready("hello.txt"));
        assert!(!to_abs(&rig.root, "hello.txt").exists());
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(
            rig.store.backing_path("hello.txt").as_deref(),
            Some(to_abs(&rig.backing, "hello.txt").to_string_lossy().as_ref())
        );
        assert_eq!(cache_used(&rig.backing), 11);
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn local_write_supersedes_hydration_and_keeps_local_bytes() {
        let mut rig = Rig::new().await;
        rig.store.begin_hydrate("hello.txt");
        let request = rig.store.next_hydrate_request().expect("request");
        let job = prepare_hydration(
            &mut rig.local,
            &rig.store,
            &mut rig.transport,
            &request.rel,
            request.generation,
        )
        .await
        .expect("prepare")
        .expect("job");

        // A VFS writer lands new content while the download is in flight.
        let mutation = rig.store.begin_local_mutation(&["hello.txt"]);
        std::fs::write(to_abs(&rig.backing, "hello.txt"), b"new local save").expect("write");
        rig.store.record_write("hello.txt");
        drop(mutation);

        let outcome = finish_hydration(&mut rig.local, &rig.store, job, Ok(()));
        assert_eq!(outcome, HydrationOutcome::Superseded);
        assert_eq!(
            rig.backing_bytes("hello.txt").expect("local bytes"),
            b"new local save"
        );
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert!(rig.store.is_write_pending("hello.txt"));
        assert!(rig.ready("hello.txt"));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn hydration_failure_is_sticky_and_retries_later() {
        let mut rig = Rig::new().await;
        rig.mock.inject_download_failures(
            "node-hello",
            [(0, "temporary download failure".to_owned(), true, None)],
        );
        rig.store.begin_hydrate("hello.txt");
        let request = rig.store.next_hydrate_request().expect("request");
        let outcome = hydrate_one(
            &mut rig.local,
            &rig.store,
            &mut rig.transport,
            &request.rel,
            request.generation,
        )
        .await
        .expect("hydrate");
        assert_eq!(outcome, Some(HydrationOutcome::Skipped));
        assert!(rig.store.hydration_failed("hello.txt"));
        assert!(!rig.ready("hello.txt"));
        assert_eq!(rig.backing_bytes("hello.txt"), None);
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Downloading);
        assert!(rig.local.retry_at("hello.txt").is_some());
        assert!(rig.local.db().upload_error("hello.txt").unwrap().is_some());

        // A later request clears the sticky failure and succeeds.
        rig.hydrate("hello.txt").await;
        assert!(!rig.store.hydration_failed("hello.txt"));
        assert_eq!(
            rig.backing_bytes("hello.txt").expect("backing"),
            b"hello drive"
        );
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn eviction_skips_pinned_open_dirty_write_pending_and_just_hydrated() {
        let mut rig = Rig::with_remote(&[
            ("root", "other.txt", b"other content"),
            ("root", "dirty.txt", b"dirty content"),
            ("root", "pending.txt", b"pending content"),
            ("root", "fresh.txt", b"fresh content"),
        ])
        .await;
        for rel in [
            "hello.txt",
            "other.txt",
            "dirty.txt",
            "pending.txt",
            "fresh.txt",
        ] {
            rig.hydrate(rel).await;
        }
        // pinned, open, dirty, and write-pending content must each survive a
        // zero cap.
        rig.local.db().set_pinned("hello.txt", true).unwrap();
        rig.store.add_open_handle("other.txt");
        rig.local
            .db()
            .set_sync_state("dirty.txt", SyncState::Dirty)
            .unwrap();
        rig.store.record_write("pending.txt");

        rig.placeholder.cap = Some(0);
        rig.placeholder.maybe_evict(rig.local.db(), "fresh.txt");

        for rel in [
            "hello.txt",
            "other.txt",
            "dirty.txt",
            "pending.txt",
            "fresh.txt",
        ] {
            assert!(rig.backing_bytes(rel).is_some(), "{rel} must survive");
            assert!(rig.ready(rel));
        }

        // Releasing the protections lets the pass dehydrate everything.
        rig.local.db().set_pinned("hello.txt", false).unwrap();
        rig.store.remove_open_handle("other.txt");
        rig.local
            .db()
            .set_sync_state("dirty.txt", SyncState::Synced)
            .unwrap();
        // Drain the queued write entry the way the store drain would before
        // finishing it; only then is the path evictable.
        let popped = rig.store.next_write_request().expect("pending write");
        assert_eq!(popped, "pending.txt");
        rig.store.finish_write("pending.txt", true);
        rig.placeholder.maybe_evict(rig.local.db(), "");
        for rel in [
            "hello.txt",
            "other.txt",
            "dirty.txt",
            "pending.txt",
            "fresh.txt",
        ] {
            assert!(!rig.ready(rel), "{rel} should be a placeholder");
            assert!(
                rig.backing_bytes(rel).is_none(),
                "{rel} backing should be gone"
            );
        }
        assert!(rig.mock.trashed_uids().is_empty());
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn hydration_sha_mismatch_is_rejected_without_installing() {
        let mut rig = Rig::new().await;
        let mut row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        row.sha1 = Some("0000000000000000000000000000000000000000".to_owned());
        rig.local.db().upsert_node(&row).unwrap();
        rig.store.begin_hydrate("hello.txt");
        let request = rig.store.next_hydrate_request().expect("request");
        let outcome = hydrate_one(
            &mut rig.local,
            &rig.store,
            &mut rig.transport,
            &request.rel,
            request.generation,
        )
        .await
        .expect("hydrate");
        assert_eq!(outcome, Some(HydrationOutcome::Skipped));
        assert!(rig.store.hydration_failed("hello.txt"));
        assert!(rig.backing_bytes("hello.txt").is_none());
        assert!(!rig.ready("hello.txt"));
        // The private temp is always removed; the backing cache stays clean.
        assert!(!to_abs(&rig.backing, &transfer_temp_rel("hello.txt")).exists());
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Downloading);
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn pin_recursively_hydrates_a_folder_and_unpin_allows_eviction() {
        let mut rig = Rig::with_remote(&[
            ("node-docs", "a.txt", b"alpha"),
            ("node-docs", "b.txt", b"beta"),
        ])
        .await;
        rig.placeholder
            .pin(&mut rig.local, &mut rig.transport, "Documents")
            .await
            .expect("pin");
        assert_eq!(
            rig.backing_bytes("Documents/a.txt").as_deref(),
            Some(&b"alpha"[..])
        );
        assert_eq!(
            rig.backing_bytes("Documents/b.txt").as_deref(),
            Some(&b"beta"[..])
        );
        for rel in ["Documents", "Documents/a.txt", "Documents/b.txt"] {
            let row = rig.local.db().node_by_path(rel).unwrap().unwrap();
            assert!(row.pinned, "{rel} must be pinned");
        }

        rig.placeholder
            .unpin(rig.local.db(), "Documents", true)
            .expect("unpin");
        for rel in ["Documents", "Documents/a.txt", "Documents/b.txt"] {
            let row = rig.local.db().node_by_path(rel).unwrap().unwrap();
            assert!(!row.pinned, "{rel} must be unpinned");
        }

        rig.placeholder.set_cap(rig.local.db(), Some(0));
        assert!(rig.backing_bytes("Documents/a.txt").is_none());
        assert!(rig.backing_bytes("Documents/b.txt").is_none());
        assert!(rig.store.snapshot().by_path.contains_key("Documents/a.txt"));
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn cache_cap_change_mid_hydration_requests_a_recheck() {
        let mut rig = Rig::new().await;
        // Simulate an in-flight hydration without completing it.
        let _generation = rig.store.begin_direct_hydration("hello.txt");
        rig.placeholder.set_cap(rig.local.db(), Some(0));
        assert_eq!(rig.placeholder.cap(), Some(0));
        assert!(rig.placeholder.take_eviction_recheck());
        assert!(!rig.placeholder.take_eviction_recheck());
        rig.store.finish_hydrate("hello.txt", false);
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn metadata_updates_row_and_snapshot_without_uploading() {
        let rig = Rig::new().await;
        rig.placeholder.apply_metadata(
            rig.local.db(),
            "hello.txt",
            Some(1_600_000_000),
            Some(0o755),
        );
        let row = rig.local.db().node_by_path("hello.txt").unwrap().unwrap();
        assert_eq!(row.mtime, Some(1_600_000_000));
        assert_eq!(row.mode, Some(0o755));
        let node = rig.store.snapshot().by_path["hello.txt"].clone();
        assert_eq!(node.mtime, 1_600_000_000);
        assert_eq!(node.mode, 0o755);
        assert!(!rig.store.is_write_pending("hello.txt"));
        assert!(rig.mock.uploaded_names().is_empty());
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn converted_backing_content_is_published_ready_and_adopted_without_download() {
        // Simulate a mirror→placeholders layout conversion that already moved a
        // tracked file into the backing cache before the engine started.
        let mut rig = Rig::new().await;
        let converted = to_abs(&rig.backing, "converted.txt");
        if let Some(parent) = converted.parent() {
            std::fs::create_dir_all(parent).expect("backing dir");
        }
        std::fs::write(&converted, b"converted").expect("seed backing");
        let sha1 = sha1_path(&converted).expect("hash").0;
        rig.local
            .db()
            .upsert_node(&NodeRow {
                local_path: "converted.txt".to_owned(),
                node_uid: "node-converted".to_owned(),
                parent_uid: Some("root".to_owned()),
                name: "converted.txt".to_owned(),
                kind: crate::state::NodeKind::File,
                size: Some(9),
                sha1: Some(sha1),
                mtime: Some(1_700_000_000),
                mode: Some(0o644),
                sync_state: SyncState::Synced,
                pinned: false,
                synced_sha1: None,
            })
            .expect("row");
        rig.placeholder.publish(rig.local.db()).expect("publish");
        assert!(rig.ready("converted.txt"));

        // Opening it adopts the existing bytes instead of downloading again.
        rig.store.begin_hydrate("converted.txt");
        let request = rig.store.next_hydrate_request().expect("request");
        let job = prepare_hydration(
            &mut rig.local,
            &rig.store,
            &mut rig.transport,
            &request.rel,
            request.generation,
        )
        .await
        .expect("prepare");
        assert!(job.is_none());
        assert_eq!(
            rig.backing_bytes("converted.txt").expect("backing"),
            b"converted"
        );
        // Adoption routes through the write path (deduped later by hash).
        assert!(rig.store.is_write_pending("converted.txt"));
        assert!(rig.store.hydration_generation("converted.txt") == 0);
        rig.shutdown().await;
    }

    #[tokio::test]
    async fn empty_file_hydrates_and_rehydrates_after_eviction() {
        let mut rig = Rig::with_remote(&[("root", "empty.txt", b"")]).await;
        let node = rig.store.snapshot().by_path["empty.txt"].clone();
        assert!(!node.content_ready);
        assert_eq!(node.size, 0);
        rig.hydrate("empty.txt").await;
        assert_eq!(rig.backing_bytes("empty.txt").as_deref(), Some(&b""[..]));
        assert!(rig.ready("empty.txt"));

        // A second (non-empty) hydrated file makes the cache exceed the cap;
        // the zero-byte file is still dehydrated in the same pass.
        rig.hydrate("hello.txt").await;
        rig.placeholder.set_cap(rig.local.db(), Some(0));
        assert!(!rig.ready("empty.txt"));
        assert!(rig.backing_bytes("empty.txt").is_none());
        assert!(!rig.ready("hello.txt"));

        rig.placeholder.set_cap(rig.local.db(), None);
        rig.hydrate("empty.txt").await;
        assert!(rig.ready("empty.txt"));
        rig.shutdown().await;
    }
}
