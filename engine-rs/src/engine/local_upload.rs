//! Local create/edit/hash/upload pipeline.
//!
//! Port of the Go `handleFsBatch` / `upsertLocalFile` / `uploadOne` /
//! `uploadRow` / `ensureRemoteFolder` path for mirror mode. The pipeline is
//! deliberately conservative:
//!
//! - Reserved (`.pds`, `.pds-vfs-backing`) and transient temp names never
//!   enter the queue.
//! - Symlinks, FIFOs, sockets, and devices are reported, never hashed or
//!   followed.
//! - A new local name that collides remotely is renamed locally (keep both).
//! - A dirty local revision checks the remote head first and leaves conflict
//!   handling to the remote/conflict lane.
//! - Non-retryable failures mark the node errored; retryable failures back off
//!   with the server hint or the exponential schedule.
//!
//! Downloads, transfer correlation, and conservative deletes are supplied by
//! the owning lanes through [`super::bootstrap`]'s seams.

use std::{collections::HashSet, os::unix::fs::MetadataExt, path::Path, time::Instant};

use crate::{
    domain::path::{is_internal_path, is_temp_file, to_abs},
    sidecar::{ERR_CODE_CONFLICT, UploadParams, is_auth_code},
    state::{NodeRow, SyncState},
};

use super::{
    bootstrap::{
        ActivityKind, FileId, LocalEngine, LocalEntry, LocalError, LocalProbe, UploadFailure,
        UploadOutcome, classify_local_entry, file_identity, is_name_conflict, is_regular_file,
        log_line, probe_local_entry,
    },
    watcher::{EventOp, LocalBatch, LocalEvent},
};

/// One queued pipeline entry; parents precede children.
#[derive(Debug, Clone, PartialEq, Eq)]
struct QueueItem {
    rel: String,
    is_dir: bool,
}

/// Immutable identity of the bytes a transfer was handed.
///
/// `size` plus the nanosecond mtime/ctime describe one content generation. A
/// write, truncate, or atomic save replaces the generation (Linux updates
/// ctime even when a caller resets mtime); the upload completion compares the
/// current fingerprint with this one before it claims the remote head. Without
/// that check a local write landing while the sidecar streams the file would
/// stamp the *old* hash as synced while the remote already holds newer bytes —
/// the next revision then mistakes the engine's own upload for a foreign
/// remote edit and creates a conflict copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentFingerprint {
    size: u64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

impl ContentFingerprint {
    /// Fingerprints `abs`, or `None` when it no longer exists.
    fn of(abs: &Path) -> Option<Self> {
        let meta = std::fs::metadata(abs).ok()?;
        Some(Self {
            size: meta.len(),
            mtime: meta.mtime(),
            mtime_nsec: meta.mtime_nsec(),
            ctime: meta.ctime(),
            ctime_nsec: meta.ctime_nsec(),
        })
    }
}

/// Preconditions captured when one upload starts.
///
/// The fingerprint is taken from the same stable content generation that
/// produced `params.sha1`; transfer completion uses it to decide whether the
/// local bytes are still the bytes the sidecar was asked to upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadStart {
    pub params: UploadParams,
    pub fingerprint: ContentFingerprint,
}

/// One stable content generation read from disk for upload.
struct StableContent {
    sha1: String,
    size: u64,
    mtime: i64,
    mode: u32,
    fingerprint: ContentFingerprint,
}

/// Outcome of one stable content read.
enum StableHash {
    Stable(StableContent),
    /// The file vanished between reads; delete/rename owns it now.
    Vanished,
    /// A writer kept replacing the file across every attempt.
    Changing,
}

impl LocalEngine {
    /// Applies one debounced watcher batch.
    pub async fn handle_batch(&mut self, batch: LocalBatch) -> Result<(), LocalError> {
        if batch.is_overflow() {
            // The watcher's bounded coalescing buffer overflowed and its path
            // set was deliberately discarded. Rebuild work from the live tree
            // instead of silently missing edits/creates/deletes. Boxed because
            // the reconcile path re-enters `handle_batch` with synthetic
            // events.
            return Box::pin(self.handle_watcher_overflow()).await;
        }
        let mut events = batch.0;

        // Pair inode identities first so a rename is not handled as delete +
        // create (TG-06/TG-12). The filesystem has already moved by now; the
        // inode indexes remember what used to live where.
        for pair in self.detect_dir_renames() {
            match self.apply_local_rename(&pair.old, &pair.new).await {
                Ok(()) => filter_events_under(&mut events, self.root(), &pair.old),
                Err(error) => log_line(&format!(
                    "local folder rename failed: {} -> {}: {error}",
                    pair.old, pair.new
                )),
            }
        }
        for pair in self.detect_case_only_file_renames() {
            match self.apply_local_rename(&pair.old, &pair.new).await {
                Ok(()) => filter_events_under(&mut events, self.root(), &pair.old),
                Err(error) => log_line(&format!(
                    "local case-only rename failed: {} -> {}: {error}",
                    pair.old, pair.new
                )),
            }
        }

        let mut queue: Vec<QueueItem> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for event in events {
            let rel = match super::bootstrap::classify_event_rel(self.root(), &event.path) {
                Ok(rel) => rel,
                Err(crate::domain::path::RelCheck::NotUtf8(raw)) => {
                    self.report_non_utf8(&raw);
                    continue;
                }
                Err(_) => continue,
            };
            if rel.is_empty() {
                continue;
            }
            if is_internal_path(&rel) {
                self.report_reserved(&rel);
                continue;
            }
            if !seen.insert(rel.clone()) {
                continue;
            }
            if is_temp_file(&rel) {
                continue;
            }
            let abs = to_abs(self.root(), &rel);
            match probe_local_entry(&abs) {
                LocalProbe::Dir => {
                    // A directory created together with its contents can beat
                    // the recursive watch; sweep its live subtree now.
                    let known = self.db().node_by_path(&rel)?.is_some();
                    queue.push(QueueItem {
                        rel: rel.clone(),
                        is_dir: true,
                    });
                    if !known {
                        self.sweep_new_dir(&rel, &mut seen, &mut queue);
                    }
                }
                LocalProbe::File => queue.push(QueueItem { rel, is_dir: false }),
                LocalProbe::Missing => {
                    // Re-checked below before any tombstone is queued: a
                    // delete may have lost the race.
                    queue.push(QueueItem { rel, is_dir: false });
                }
                LocalProbe::Special(special) => self.report_special(&rel, special),
                LocalProbe::Unknown => {
                    // EACCES/EIO/ENOTCONN/ENOTDIR and similar probe failures
                    // mean the local state is unknown, not that the user
                    // deleted the path. Never queue a delete for them.
                    log_line(&format!(
                        "{rel}: transient scan error; leaving sync state unchanged"
                    ));
                }
            }
        }

        for item in queue {
            let abs = self.content_path(&item.rel);
            if item.is_dir {
                self.ensure_remote_folder(&item.rel).await?;
                self.remember_dir_inode(&item.rel);
                continue;
            }
            // Re-probe immediately before acting. Only a genuine ENOENT may
            // reach `local_delete`/tombstoning; a transient probe failure
            // leaves the row and remote content untouched.
            match probe_local_entry(&abs) {
                LocalProbe::File => {
                    self.remember_file_inode(&item.rel);
                    self.upsert_local_file(item.rel).await?;
                }
                LocalProbe::Missing => {
                    self.local_delete(&item.rel).await?;
                    self.forget_local_ids(&item.rel);
                }
                LocalProbe::Dir => {
                    self.ensure_remote_folder(&item.rel).await?;
                    self.remember_dir_inode(&item.rel);
                }
                LocalProbe::Special(special) => self.report_special(&item.rel, special),
                LocalProbe::Unknown => {
                    log_line(&format!(
                        "{}: transient scan error before delete; leaving sync state unchanged",
                        item.rel
                    ));
                }
            }
        }
        Ok(())
    }

    /// Rebuilds watcher work from the live tree after bounded coalescing
    /// overflowed (port of Go `handleWatcherOverflow`).
    ///
    /// New/changed files become dirty uploads, unchanged synced files are left
    /// alone, and tracked paths that vanished become deletes (highest ancestor
    /// first so a removed folder is trashed once, not per child). A download in
    /// progress is never mistaken for a user deletion.
    async fn handle_watcher_overflow(&mut self) -> Result<(), LocalError> {
        let base = self.content_root().to_path_buf();
        let mut seen: HashSet<String> = HashSet::new();
        // Subtrees whose live state could not be inspected (EACCES/EIO/
        // ENOTCONN/ENOTDIR/...). Nothing beneath them may be tombstoned.
        let mut unknown: HashSet<String> = HashSet::new();
        let mut events: Vec<LocalEvent> = Vec::new();
        let mut stack = vec![String::new()];
        while let Some(rel) = stack.pop() {
            let abs_dir = if rel.is_empty() {
                base.clone()
            } else {
                to_abs(&base, &rel)
            };
            let entries = match std::fs::read_dir(&abs_dir) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    note_missing_overflow_dir(rel, &mut seen, &mut unknown);
                    continue;
                }
                Err(error) => {
                    log_line(&format!(
                        "{rel}: watcher overflow cannot scan directory ({error}); treating subtree as unknown"
                    ));
                    unknown.insert(rel);
                    continue;
                }
            };
            for entry in entries.flatten() {
                let abs = entry.path();
                let child = match super::bootstrap::classify_event_rel(&base, &abs) {
                    Ok(child) => child,
                    Err(crate::domain::path::RelCheck::NotUtf8(raw)) => {
                        self.report_non_utf8(&raw);
                        continue;
                    }
                    Err(_) => continue,
                };
                if is_internal_path(&child) || is_temp_file(&child) {
                    continue;
                }
                match probe_local_entry(&abs) {
                    LocalProbe::Dir => {
                        seen.insert(child.clone());
                        if self.db().node_by_path(&child)?.is_none() {
                            events.push(LocalEvent {
                                path: abs.clone(),
                                op: EventOp::Create,
                            });
                        }
                        stack.push(child);
                    }
                    LocalProbe::File => {
                        seen.insert(child.clone());
                        let row = self.db().node_by_path(&child)?;
                        // A download in progress owns this content; do not
                        // queue a partial local file back as an upload.
                        if row
                            .as_ref()
                            .is_some_and(|row| row.sync_state == SyncState::Downloading)
                        {
                            continue;
                        }
                        let diverged = match row.as_ref() {
                            None => true,
                            Some(row) => {
                                row.sync_state == SyncState::Dirty
                                    || row.sync_state == SyncState::Uploading
                                    || crate::engine::conflicts::local_content_diverged(row, &abs)
                            }
                        };
                        if diverged {
                            events.push(LocalEvent {
                                path: abs,
                                op: EventOp::Write,
                            });
                        }
                    }
                    LocalProbe::Special(kind) => self.report_special(&child, kind),
                    LocalProbe::Missing => {
                        // Vanished between readdir and lstat; the row pass
                        // re-probes it before queueing any delete.
                    }
                    LocalProbe::Unknown => {
                        log_line(&format!(
                            "{child}: watcher overflow cannot inspect path; treating as unknown"
                        ));
                        unknown.insert(child);
                    }
                }
            }
        }

        let rows = self.db().all_nodes()?;
        let mut missing: Vec<String> = Vec::new();
        for row in rows {
            if seen.contains(&row.local_path) {
                continue;
            }
            // A download in progress is not a user deletion: its file is
            // legitimately absent right now.
            if row.sync_state == SyncState::Downloading {
                continue;
            }
            // Suppress everything beneath an unreadable/uninspectable
            // directory: a transient mount or permission failure is not a
            // user deletion wave.
            if subtree_is_unknown(&row.local_path, &unknown) {
                continue;
            }
            let abs = to_abs(&base, &row.local_path);
            // Re-check immediately before tombstoning. Only a genuine ENOENT
            // is a deletion; any other lstat error leaves the row untouched.
            if probe_local_entry(&abs) == LocalProbe::Missing {
                missing.push(row.local_path);
            }
        }
        // Highest ancestor first: one Remove covers a vanished folder subtree.
        missing.sort_by(|left, right| {
            let left_depth = left.matches('/').count();
            let right_depth = right.matches('/').count();
            left_depth.cmp(&right_depth).then(left.cmp(right))
        });
        let mut covered: HashSet<String> = HashSet::new();
        for rel in missing {
            let mut ancestor_missing = false;
            let mut ancestor = rel.as_str();
            while let Some(index) = ancestor.rfind('/') {
                ancestor = &ancestor[..index];
                if covered.contains(ancestor) {
                    ancestor_missing = true;
                    break;
                }
            }
            if ancestor_missing {
                continue;
            }
            covered.insert(rel.clone());
            events.push(LocalEvent {
                path: to_abs(&base, &rel),
                op: EventOp::Remove,
            });
        }
        events.sort_by(|left, right| left.path.cmp(&right.path));
        log_line(&format!(
            "watcher overflow: reconciling {} local path(s) from disk",
            events.len()
        ));
        self.handle_batch(LocalBatch(events)).await
    }

    fn detect_case_only_file_renames(&self) -> Vec<RenamePair> {
        let mut vanished: Vec<(String, FileId)> = Vec::new();
        for (rel, id) in self.file_ids() {
            if is_regular_file(&to_abs(self.root(), rel)) {
                continue;
            }
            match self.db().node_by_path(rel) {
                Ok(Some(row)) if row.is_file() => vanished.push((rel.clone(), *id)),
                _ => {}
            }
        }
        if vanished.is_empty() {
            return Vec::new();
        }
        let mut used: HashSet<String> = HashSet::new();
        let mut pairs = Vec::new();
        for (old_rel, id) in vanished {
            let (parent, old_name) = split_parent_name(&old_rel);
            let parent_abs = match &parent {
                Some(parent) => to_abs(self.root(), parent),
                None => self.root().to_path_buf(),
            };
            let Ok(entries) = std::fs::read_dir(&parent_abs) else {
                continue;
            };
            let mut entries: Vec<_> = entries.flatten().collect();
            entries.sort_by_key(|entry| entry.file_name());
            for entry in entries {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name == old_name || !name.eq_ignore_ascii_case(&old_name) {
                    continue;
                }
                let new_rel = match &parent {
                    Some(parent) => format!("{parent}/{name}"),
                    None => name,
                };
                if used.contains(&new_rel) {
                    continue;
                }
                if self.db().node_by_path(&new_rel).ok().flatten().is_some() {
                    continue;
                }
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if !meta.is_file() {
                    continue;
                }
                let Some(candidate) = file_identity(&meta) else {
                    continue;
                };
                if candidate != id {
                    continue;
                }
                used.insert(new_rel.clone());
                pairs.push(RenamePair {
                    old: old_rel.clone(),
                    new: new_rel,
                });
                break;
            }
        }
        pairs
    }

    /// Lists existing directories that are untracked at their exact path,
    /// with their filesystem identities (rename destinations).
    fn scan_untracked_dirs(&self) -> Vec<(String, FileId)> {
        let mut out = Vec::new();
        let mut stack = vec![String::new()];
        while let Some(rel) = stack.pop() {
            let abs = if rel.is_empty() {
                self.root().to_path_buf()
            } else {
                to_abs(self.root(), &rel)
            };
            let Ok(entries) = std::fs::read_dir(&abs) else {
                continue;
            };
            for entry in entries.flatten() {
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                if !meta.is_dir() {
                    continue;
                }
                let Some(child) = crate::domain::path::to_rel(self.root(), &entry.path()) else {
                    continue;
                };
                if is_internal_path(&child) {
                    continue;
                }
                if let Some(id) = file_identity(&meta) {
                    let known = self.dir_ids().get(&child).copied();
                    let tracked = self.db().node_by_path(&child).ok().flatten().is_some();
                    if !tracked && known != Some(id) {
                        out.push((child.clone(), id));
                    }
                }
                stack.push(child);
            }
        }
        out
    }

    /// Every tracked direct child of `old_rel` still exists in the directory
    /// now at `new_rel` (inode numbers can be reused after a deletion).
    fn rename_shape_matches(&self, old_rel: &str, new_rel: &str) -> bool {
        let Ok(rows) = self
            .db()
            .nodes_under(&crate::state::db::like_under(old_rel))
        else {
            return false;
        };
        let mut disk = HashSet::new();
        if let Ok(entries) = std::fs::read_dir(to_abs(self.root(), new_rel)) {
            for entry in entries.flatten() {
                disk.insert(entry.file_name().to_string_lossy().into_owned());
            }
        }
        for row in rows {
            let rest = row
                .local_path
                .strip_prefix(old_rel)
                .unwrap_or("")
                .trim_start_matches('/');
            if rest.is_empty() || rest.contains('/') {
                continue;
            }
            if !disk.contains(rest) {
                return false;
            }
        }
        true
    }

    /// Pairs tracked directories that vanished from disk with newly appeared,
    /// still-untracked directories carrying the same filesystem identity.
    fn detect_dir_renames(&mut self) -> Vec<RenamePair> {
        let mut vanished: Vec<(String, FileId)> = Vec::new();
        for (rel, id) in self.dir_ids() {
            let still_dir = std::fs::metadata(to_abs(self.root(), rel))
                .map(|meta| meta.is_dir())
                .unwrap_or(false);
            if still_dir {
                continue;
            }
            match self.db().node_by_path(rel) {
                Ok(Some(row)) if !row.is_file() => vanished.push((rel.clone(), *id)),
                _ => {}
            }
        }
        if vanished.is_empty() {
            return Vec::new();
        }
        // Shallowest first: a parent rename carries its subtree.
        vanished.sort_by_key(|(rel, _)| rel.matches('/').count());
        let appeared = self.scan_untracked_dirs();
        let mut used: HashSet<String> = HashSet::new();
        let mut matched_old: Vec<String> = Vec::new();
        let mut unmatched: Vec<String> = Vec::new();
        let mut pairs = Vec::new();
        for (old, id) in vanished {
            if matched_old
                .iter()
                .any(|prefix| old == *prefix || old.starts_with(&format!("{prefix}/")))
            {
                continue;
            }
            let candidate = appeared
                .iter()
                .find(|(rel, cand)| *cand == id && !used.contains(rel))
                .map(|(rel, _)| rel.clone());
            let Some(candidate) = candidate else {
                unmatched.push(old);
                continue;
            };
            if !self.rename_shape_matches(&old, &candidate) {
                unmatched.push(old);
                continue;
            }
            used.insert(candidate.clone());
            matched_old.push(old.clone());
            pairs.push(RenamePair {
                old,
                new: candidate,
            });
        }
        // Real deletions drop stale identities so inode reuse cannot pair them
        // with an unrelated folder later.
        for old in unmatched {
            let prefix = format!("{old}/");
            self.dir_ids_mut()
                .retain(|rel, _| rel != &old && !rel.starts_with(&prefix));
        }
        pairs
    }

    /// Re-keys DB rows beneath `old_rel` and mirrors the rename remotely
    /// (`drive.rename` + `drive.move` when the parent changed) — never a
    /// trash + re-upload, so content and revision history survive.
    pub async fn apply_local_rename(
        &mut self,
        old_rel: &str,
        new_rel: &str,
    ) -> Result<(), LocalError> {
        if old_rel == new_rel || new_rel.starts_with(&format!("{old_rel}/")) {
            log_line(&format!(
                "{old_rel} -> {new_rel}: invalid rename target (into itself)"
            ));
            return Ok(());
        }
        let Some(source) = self.db().node_by_path(old_rel)? else {
            return Ok(());
        };
        let new_name = file_name(new_rel);

        // Overwrite-rename (tmp -> existing destination): keep the
        // destination node; the content arrives as a revision of it.
        if source.is_file()
            && let Some(mut dest) = self.db().node_by_path(new_rel)?
            && dest.is_file()
        {
            let source_is_remote = !is_pending(&source.node_uid);
            if source_is_remote {
                let api = self.api_clone();
                match self
                    .call(api.trash(std::slice::from_ref(&source.node_uid)))
                    .await
                {
                    Ok(results) => {
                        if !results.iter().any(|r| r.uid == source.node_uid && r.ok) {
                            log_line(&format!(
                                "{}: overwritten source node trash rejected; continuing",
                                source.node_uid
                            ));
                        }
                    }
                    Err(error) => log_line(&format!(
                        "{}: overwritten source node trash failed: {error}",
                        source.node_uid
                    )),
                }
            }
            self.db().remove_node(old_rel)?;
            self.file_ids_mut().remove(old_rel);
            self.remember_file_inode(new_rel);
            dest.sync_state = SyncState::Dirty;
            self.db().upsert_node(&dest)?;
            log_line(&format!(
                "{old_rel} -> {new_rel}: overwrite rename merged into existing node {}",
                dest.node_uid
            ));
            return Ok(());
        }

        let (old_parent, source_name) = split_parent_name(old_rel);
        let (new_parent, _) = split_parent_name(new_rel);
        let cross_folder = old_parent != new_parent;

        // Mirror remotely first, while rows still key the old path.
        if !is_pending(&source.node_uid) {
            if cross_folder {
                let parent_uid = match &new_parent {
                    Some(parent) => self.ensure_remote_folder(parent).await?,
                    None => self.root_uid()?,
                };
                let api = self.api_clone();
                let moved = self
                    .call(api.move_node(&source.node_uid, &parent_uid))
                    .await?;
                if !moved {
                    return Err(LocalError::other(format!(
                        "remote move of {} rejected",
                        source.node_uid
                    )));
                }
            }
            if source.name != new_name {
                let api = self.api_clone();
                self.call(api.rename_node(&source.node_uid, &new_name))
                    .await?;
            }
        }

        // Re-key rows (children first, delete then insert).
        let mut rows = self
            .db()
            .nodes_under(&crate::state::db::like_under(old_rel))?;
        rows.push(source.clone());
        for row in &rows {
            self.db().remove_node(&row.local_path)?;
        }
        for mut row in rows {
            if row.local_path == old_rel {
                row.local_path = new_rel.to_owned();
                row.name = new_name.clone();
            } else {
                row.local_path = format!("{new_rel}/{}", &row.local_path[old_rel.len() + 1..]);
            }
            self.db().upsert_node(&row)?;
        }
        if cross_folder {
            let parent_uid = match &new_parent {
                Some(parent) => self.db().node_by_path(parent)?.map(|row| row.node_uid),
                None => self.root_uid().ok(),
            };
            if let Some(parent_uid) = parent_uid
                && let Some(mut row) = self.db().node_by_path(new_rel)?
            {
                row.parent_uid = Some(parent_uid);
                self.db().upsert_node(&row)?;
            }
        }

        // The watcher already moved the content; move it for any other caller
        // (FUSE/store rename) so hydration state follows the rows.
        let from = self.content_path(old_rel);
        let to = self.content_path(new_rel);
        if std::fs::symlink_metadata(&from).is_ok() {
            if let Some(parent) = to.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            std::fs::rename(&from, &to)?;
        }

        self.rekey_local_inodes(old_rel, new_rel);
        if source.is_file() {
            self.remember_file_inode(new_rel);
        }
        log_line(&format!(
            "rename applied: {old_rel} -> {new_rel} (from {source_name})"
        ));
        Ok(())
    }

    fn rekey_local_inodes(&mut self, old_rel: &str, new_rel: &str) {
        rekey_inode_map(self.dir_ids_mut(), old_rel, new_rel);
        rekey_inode_map(self.file_ids_mut(), old_rel, new_rel);
    }

    /// Drops remembered identities after a local delete.
    fn forget_local_ids(&mut self, rel: &str) {
        let prefix = format!("{rel}/");
        self.dir_ids_mut()
            .retain(|path, _| path != rel && !path.starts_with(&prefix));
        self.file_ids_mut()
            .retain(|path, _| path != rel && !path.starts_with(&prefix));
    }
    fn sweep_new_dir(&mut self, rel: &str, seen: &mut HashSet<String>, queue: &mut Vec<QueueItem>) {
        let dir = to_abs(self.root(), rel);
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let child = match super::bootstrap::classify_event_rel(self.root(), &path) {
                Ok(child) => child,
                Err(crate::domain::path::RelCheck::NotUtf8(raw)) => {
                    self.report_non_utf8(&raw);
                    continue;
                }
                Err(_) => continue,
            };
            if is_internal_path(&child) {
                self.report_reserved(&child);
                continue;
            }
            if is_temp_file(&child) || !seen.insert(child.clone()) {
                continue;
            }
            let (kind, special) = classify_local_entry(&path);
            match kind {
                LocalEntry::Dir => {
                    queue.push(QueueItem {
                        rel: child.clone(),
                        is_dir: true,
                    });
                    self.sweep_new_dir(&child, seen, queue);
                }
                LocalEntry::File => queue.push(QueueItem {
                    rel: child,
                    is_dir: false,
                }),
                LocalEntry::Missing => {
                    if let Some(special) = special {
                        self.report_special(&child, special);
                    }
                }
            }
        }
    }

    /// Hashes a local file and records it dirty, then uploads when allowed.
    pub async fn upsert_local_file(&mut self, rel: String) -> Result<(), LocalError> {
        self.remember_ancestor_dir_inodes(&rel);
        let mut rel = rel;
        let mut fresh_content = false;

        loop {
            let abs = self.content_path(&rel);
            // Defensive: never hash a symlink/FIFO/socket.
            let (kind, special) = classify_local_entry(&abs);
            match kind {
                LocalEntry::File => {}
                LocalEntry::Missing => {
                    if let Some(special) = special {
                        self.report_special(&rel, special);
                    }
                    return Ok(());
                }
                LocalEntry::Dir => return Ok(()),
            }
            if std::fs::metadata(&abs).is_err() {
                return Ok(()); // vanished again; the delete path owns it
            }
            let (sha1, size, mtime, mode) = match self.hash_local(&abs) {
                Ok(values) => values,
                Err(error) => {
                    return self.record_local_upload_failure(
                        &rel,
                        format!("read local file {}: {error}", abs.display()),
                    );
                }
            };
            let name = file_name(&rel);
            let row = self.db().node_by_path(&rel)?;

            let parent_uid: Option<String>;
            let node_uid: Option<String>;
            let synced_sha1: Option<String>;
            if let Some(row) = row {
                // A write that reaches an existing node proves the file came
                // back: cancel a tombstone queued by a lost delete race.
                if !is_pending(&row.node_uid) {
                    self.cancel_stale_tombstone(&rel, &row.node_uid);
                }
                let row_sha1 = row.sha1.clone().unwrap_or_default();
                if row.sync_state == SyncState::Synced && row_sha1 == sha1 {
                    // Content unchanged; a chmod still persists the mode.
                    if row.mode != Some(mode) {
                        let mut updated = row;
                        updated.mode = Some(mode);
                        self.db().upsert_node(&updated)?;
                    }
                    return Ok(());
                }
                // A fresh edit resets failure bookkeeping; re-hashing an
                // already-dirty row must not clear errored/backoff state.
                fresh_content = row.sync_state != SyncState::Dirty || row_sha1 != sha1;
                node_uid = if is_pending(&row.node_uid) {
                    None
                } else {
                    Some(row.node_uid.clone())
                };
                parent_uid = row.parent_uid.clone();
                synced_sha1 = row.synced_sha1.clone();
            } else {
                // New file: make sure the folder chain exists remotely.
                parent_uid = Some(if let Some((parent_rel, _)) = split_parent(&rel) {
                    self.ensure_remote_folder(&parent_rel).await?
                } else {
                    self.root_uid()?
                });
                node_uid = None;
                synced_sha1 = None;
                // F7: never silently overwrite a remote sibling.
                let parent = parent_uid.clone().expect("parent resolved");
                let api = self.api_clone();
                let available = self.call(api.get_available_name(&parent, &name)).await?;
                if available != name {
                    let new_rel = if let Some((parent_rel, _)) = split_parent(&rel) {
                        format!("{parent_rel}/{available}")
                    } else {
                        available
                    };
                    log_line(&format!(
                        "{rel}: remote name collision, keeping both (renamed to {new_rel})"
                    ));
                    std::fs::rename(&abs, self.content_path(&new_rel))?;
                    rel = new_rel;
                    continue;
                }
            }

            let uid = node_uid.clone().unwrap_or_else(|| format!("pending:{rel}"));
            self.db().upsert_node(&NodeRow {
                local_path: rel.clone(),
                node_uid: uid,
                parent_uid,
                name,
                kind: crate::state::NodeKind::File,
                size: Some(size_to_i64(size)),
                sha1: Some(sha1),
                mtime: Some(mtime),
                mode: Some(mode),
                sync_state: SyncState::Dirty,
                pinned: false,
                synced_sha1,
            })?;
            break;
        }

        if fresh_content {
            self.db().clear_upload_failures(&rel)?;
            self.clear_retry(&rel);
        }
        if !self.can_upload() {
            return Ok(()); // buffered dirty
        }
        self.upload_one(rel).await
    }

    /// Uploads one dirty node (must exist with hashes set).
    pub async fn upload_one(&mut self, rel: String) -> Result<(), LocalError> {
        let Some(start) = self.begin_upload(rel.clone()).await? else {
            return Ok(());
        };
        match self.upload_transfer(&start.params).await {
            Ok(outcome) => self.finish_upload_success_checked(
                &rel,
                outcome,
                Some(&start.params.sha1),
                Some(start.fingerprint),
            ),
            Err(failure) => self.finish_upload_failure(&rel, failure),
        }
    }

    /// Hashes `abs` only when it produced a stable content generation.
    ///
    /// The fingerprint is read before and after hashing; a mismatch means a
    /// writer changed the file mid-read, so the hash cannot identify the bytes
    /// the sidecar will later stream. Retrying until the generation settles
    /// keeps the row hash, the sidecar request hash, and the completion
    /// fingerprint describing the same bytes without holding a lock across the
    /// sidecar call.
    fn stable_hash_local(&self, abs: &Path) -> Result<StableHash, LocalError> {
        for _ in 0..8 {
            let Some(before) = ContentFingerprint::of(abs) else {
                return Ok(StableHash::Vanished);
            };
            let (sha1, size, mtime, mode) = self.hash_local(abs)?;
            let Some(after) = ContentFingerprint::of(abs) else {
                return Ok(StableHash::Vanished);
            };
            if before == after && after.size == size {
                return Ok(StableHash::Stable(StableContent {
                    sha1,
                    size,
                    mtime,
                    mode,
                    fingerprint: after,
                }));
            }
        }
        Ok(StableHash::Changing)
    }

    /// Current content generation of `rel`, or `None` once it is gone.
    pub fn content_fingerprint(&self, rel: &str) -> Option<ContentFingerprint> {
        ContentFingerprint::of(&self.content_path(rel))
    }

    /// Checks every precondition for one upload and starts it, returning the
    /// sidecar parameters (row marked `uploading`) without awaiting completion.
    ///
    /// This is the actor-safe half of [`Self::upload_one`]: the integration
    /// layer issues `drive.upload`, registers the transfer, and calls
    /// [`Self::finish_upload_success_checked`]/[`Self::finish_upload_failure`]
    /// when the completion notification arrives. The actor's single
    /// notification receiver is therefore never lent to a blocking upload.
    pub async fn begin_upload(&mut self, rel: String) -> Result<Option<UploadStart>, LocalError> {
        let Some(row) = self.db().node_by_path(&rel)? else {
            return Ok(None);
        };
        if row.sync_state != SyncState::Dirty || !row.is_file() {
            return Ok(None);
        }
        // Terminally errored, parked conflicted, or waiting out a backoff.
        if self.db().upload_error(&rel)?.is_some() {
            return Ok(None);
        }
        if self.db().is_remote_conflicted(&rel)? {
            return Ok(None);
        }
        if self
            .retry_at(&rel)
            .is_some_and(|deadline| deadline > Instant::now())
        {
            return Ok(None);
        }
        let abs = self.content_path(&rel);
        if classify_local_entry(&abs).0 != LocalEntry::File {
            return Ok(None); // vanished before upload; delete path owns it
        }
        let mut row = row;
        if !is_pending(&row.node_uid) {
            let proceed = self.check_remote_head(&rel, &row).await?;
            if !proceed || self.needs_sign_in() || self.sidecar_down() {
                return Ok(None);
            }
            let Some(current) = self.db().node_by_path(&rel)? else {
                return Ok(None);
            };
            if current.sync_state != SyncState::Dirty {
                return Ok(None);
            }
            row = current;
        } else if row.parent_uid.is_none() {
            // Pending row without a parent UID: resolve it now (legacy self-heal).
            let uid = if let Some((parent_rel, _)) = split_parent(&rel) {
                self.ensure_remote_folder(&parent_rel).await?
            } else {
                self.root_uid()?
            };
            row.parent_uid = Some(uid);
            self.db().upsert_node(&row)?;
        }

        // Re-hash at the moment the transfer starts. Content can change
        // between the write queue's preparation and this pump pass (a second
        // fd writing an already-queued path, or an atomic save); sending the
        // bytes that existed during preparation while recording that older
        // hash would let the engine mistake its own next revision for a
        // foreign remote edit.
        let StableContent {
            sha1,
            size,
            mtime,
            mode,
            fingerprint,
        } = match self.stable_hash_local(&abs) {
            Ok(StableHash::Stable(content)) => content,
            Ok(StableHash::Vanished) => return Ok(None), // delete/rename owns it
            Ok(StableHash::Changing) => {
                // A writer is actively replacing the file. Leave it dirty and
                // retry after the normal backoff instead of uploading a
                // half-read generation or parking it as a permanent error.
                log_line(&format!(
                    "{rel}: local file kept changing while preparing its upload; retrying"
                ));
                self.schedule_retry(&rel, self.retry_base());
                return Ok(None);
            }
            Err(error) => {
                self.record_local_upload_failure(
                    &rel,
                    format!("read local file {}: {error}", abs.display()),
                )?;
                return Ok(None);
            }
        };
        if row.sha1.as_deref() != Some(sha1.as_str())
            || row.size != Some(size as i64)
            || row.mtime != Some(mtime)
            || row.mode != Some(mode)
        {
            row.sha1 = Some(sha1);
            row.size = Some(size as i64);
            row.mtime = Some(mtime);
            row.mode = Some(mode);
            self.db().upsert_node(&row)?;
        }

        if let Err(error) = std::fs::File::open(&abs) {
            self.record_local_upload_failure(
                &rel,
                format!("read local file {}: {error}", abs.display()),
            )?;
            return Ok(None);
        }
        let params = upload_params(&row, &abs);
        self.db().set_sync_state(&rel, SyncState::Uploading)?;
        Ok(Some(UploadStart {
            params,
            fingerprint,
        }))
    }

    /// Completes a transfer that [`Self::begin_upload`] started.
    pub fn finish_upload_success(
        &mut self,
        rel: &str,
        outcome: UploadOutcome,
    ) -> Result<(), LocalError> {
        self.finish_upload_success_checked(rel, outcome, None, None)
    }

    /// Completes an upload only when the row and the on-disk content still
    /// describe the bytes that were sent.
    ///
    /// Two independent guards protect content identity:
    ///
    /// * the row hash must still equal the hash handed to the sidecar (a
    ///   write-through preparation can re-dirty the row mid-transfer), and
    /// * the backing file's content fingerprint must still match the
    ///   generation captured when the transfer started.
    ///
    /// A mismatch means local bytes changed while the sidecar streamed the
    /// file. The remote head is the bytes this transfer was asked to upload
    /// (the sidecar claims `expectedSha1`), so record that hash as the synced
    /// baseline and leave the row `Dirty`: the queued/fresh local content then
    /// uploads as one follow-up revision. Stamping the *old* head as synced
    /// would make that follow-up mistake the engine's own upload for a foreign
    /// remote edit and create a bogus conflict copy.
    pub fn finish_upload_success_checked(
        &mut self,
        rel: &str,
        outcome: UploadOutcome,
        uploaded_sha1: Option<&str>,
        fingerprint: Option<ContentFingerprint>,
    ) -> Result<(), LocalError> {
        let Some(row) = self.db().node_by_path(rel)? else {
            return Ok(());
        };
        let mut current = row;
        if current.sync_state != SyncState::Uploading {
            log_line(&format!(
                "{rel}: upload completion ignored; row is {:?} instead of uploading",
                current.sync_state
            ));
            return Ok(());
        }
        let content_changed = fingerprint.is_some_and(|expected| {
            self.content_fingerprint(rel)
                .is_some_and(|current| current != expected)
        });
        if content_changed
            || uploaded_sha1.is_some_and(|expected| current.sha1.as_deref() != Some(expected))
        {
            if let Some(node_uid) = outcome.node_uid {
                current.node_uid = node_uid;
            }
            current.sync_state = SyncState::Dirty;
            // The successful transfer made `uploaded_sha1` the remote head.
            // Keeping it as the precondition lets the next revision upload
            // over the engine's own work without a conflict.
            if let Some(expected) = uploaded_sha1 {
                current.synced_sha1 = Some(expected.to_owned());
            }
            self.db().upsert_node(&current)?;
            log_line(&format!(
                "{rel}: local content changed during upload; keeping the row dirty for another revision"
            ));
            return Ok(());
        }
        if let Some(node_uid) = outcome.node_uid {
            current.node_uid = node_uid;
        }
        current.sync_state = SyncState::Synced;
        current.synced_sha1 = current.sha1.clone();
        self.db().upsert_node(&current)?;
        self.clear_upload_blocks(rel)?;
        self.clear_retry(rel);
        self.note_sidecar_ok();
        log_line(&format!("uploaded {rel}"));
        self.emit_activity(ActivityKind::Uploaded, rel, "");
        Ok(())
    }

    /// Returns an interrupted `Uploading` row to `Dirty`.
    ///
    /// Used when the engine cancels an in-flight transfer during shutdown:
    /// the next session then re-uploads through normal recovery instead of
    /// leaving the row invisible to the dirty-row pump.
    pub fn reset_uploading_after_abort(&mut self, rel: &str) {
        if let Ok(Some(row)) = self.db().node_by_path(rel)
            && row.sync_state == SyncState::Uploading
        {
            let _ = self.db().set_sync_state(rel, SyncState::Dirty);
            log_line(&format!(
                "{rel}: upload aborted; row returned to dirty for recovery"
            ));
        }
    }

    /// Records the failure of a transfer that [`Self::begin_upload`] started.
    pub fn finish_upload_failure(
        &mut self,
        rel: &str,
        failure: UploadFailure,
    ) -> Result<(), LocalError> {
        let Some(row) = self.db().node_by_path(rel)? else {
            return Ok(());
        };
        self.handle_upload_failure(rel, &row, failure)
    }

    /// F7 precondition for revision uploads. Returns whether the upload may
    /// proceed; a changed remote head is preserved by the conflict lane first.
    async fn check_remote_head(&mut self, rel: &str, row: &NodeRow) -> Result<bool, LocalError> {
        let api = self.api_clone();
        let node = match self.call(api.get_node(&row.node_uid)).await {
            Ok(node) => node,
            Err(LocalError::Sidecar(error)) => {
                if error.is_connection_lost() {
                    // Transport death must NOT be mistaken for "node vanished".
                    self.note_sidecar_failure(&error.to_string());
                    return Ok(false);
                }
                if error.code().is_some_and(is_auth_code) {
                    self.note_auth_required(rel, error.code().unwrap_or(0), &error.to_string());
                    return Ok(false);
                }
                // Node gone remotely: re-upload as a NEW file.
                log_line(&format!(
                    "{rel}: remote node vanished before upload ({error}); re-uploading as new file"
                ));
                if let Some(mut current) = self.db().node_by_path(rel)? {
                    current.node_uid = format!("pending:{rel}");
                    current.sync_state = SyncState::Dirty;
                    self.db().upsert_node(&current)?;
                }
                return Ok(false);
            }
            Err(other) => return Err(other),
        };
        let head_matches = match (&row.synced_sha1, &node.sha1) {
            (Some(synced), Some(remote)) => synced == remote,
            _ => true,
        };
        if head_matches {
            return Ok(true);
        }
        self.keep_remote_head_as_conflict(rel, &node).await?;
        log_line(&format!(
            "{rel}: remote head changed while local copy dirty: keeping both"
        ));
        Ok(false)
    }

    /// Performs the upload transfer for a dirty row (blocking test seam).
    #[allow(dead_code)]
    async fn upload_row(&mut self, rel: String, row: NodeRow) -> Result<(), LocalError> {
        let abs = self.content_path(&rel);
        // Never send a path the sidecar may read as empty (TG-19).
        if let Err(error) = std::fs::File::open(&abs) {
            return self.record_local_upload_failure(
                &rel,
                format!("read local file {}: {error}", abs.display()),
            );
        }
        let params = upload_params(&row, &abs);
        self.db().set_sync_state(&rel, SyncState::Uploading)?;
        match self.upload_transfer(&params).await {
            Ok(outcome) => self.finish_upload_success(&rel, outcome),
            Err(failure) => self.finish_upload_failure(&rel, failure),
        }
    }

    fn handle_upload_failure(
        &mut self,
        rel: &str,
        row: &NodeRow,
        failure: UploadFailure,
    ) -> Result<(), LocalError> {
        if failure.aborted {
            if self.db().node_by_path(rel)?.is_some() {
                self.db().set_sync_state(rel, SyncState::Dirty)?;
            }
            if self.is_shutting_down() {
                return Err(LocalError::other(failure.error_text()));
            }
            if !failure.connection_lost {
                return Err(LocalError::other(failure.error_text()));
            }
            // Transport death mid-transfer: stay alive, visibly degraded.
            self.note_sidecar_failure(&failure.error_text());
            self.schedule_retry(rel, crate::domain::retry::RETRY_BACKOFF_MAX);
            return Ok(());
        }
        if self.db().node_by_path(rel)?.is_none() {
            return Ok(()); // vanished mid-transfer; delete path owns it
        }
        self.db().set_sync_state(rel, SyncState::Dirty)?;

        // Auth expired mid-transfer: park, never loop.
        if is_auth_code(failure.code) {
            self.note_auth_required(rel, failure.code, &failure.message);
            return Ok(());
        }
        // The 409 class: the remote head moved under us — the safety net.
        if is_revision_conflict(failure.code, &failure.message) && !is_pending(&row.node_uid) {
            self.db().set_remote_conflicted(rel, true)?;
            log_line(&format!(
                "{rel}: revision upload rejected (stale base); parked as remote-conflicted, awaiting remote event ({})",
                failure.message
            ));
            self.emit_activity(
                ActivityKind::Conflict,
                rel,
                "remote changed during upload; awaiting reconciliation",
            );
            return Ok(());
        }
        if !failure.retryable {
            self.db().mark_upload_errored(rel, &failure.message)?;
            self.clear_retry(rel);
            log_line(&format!(
                "{rel}: non-retryable upload error (code {}): {}; node marked errored",
                failure.code, failure.message
            ));
            self.emit_activity(ActivityKind::UploadErrored, rel, failure.message.clone());
            return Ok(());
        }
        let count = self.db().record_retryable_failure(rel)?;
        if count >= crate::domain::retry::MAX_UPLOAD_RETRIES {
            self.db().mark_upload_errored(rel, &failure.message)?;
            self.clear_retry(rel);
            log_line(&format!(
                "{rel}: upload failed too many times ({count}); node marked errored"
            ));
            self.emit_activity(ActivityKind::UploadErrored, rel, failure.message.clone());
            return Ok(());
        }
        let backoff =
            crate::domain::retry::retry_delay(self.retry_base(), count, failure.retry_after);
        self.schedule_retry(rel, backoff);
        log_line(&format!(
            "{rel}: retryable upload error (attempt {count}); backing off {}ms",
            backoff.as_millis()
        ));
        Ok(())
    }

    /// Records a local source that could not be read. Never contacts the
    /// uploader with it.
    fn record_local_upload_failure(
        &mut self,
        rel: &str,
        message: String,
    ) -> Result<(), LocalError> {
        self.db().set_sync_state(rel, SyncState::Dirty)?;
        self.db().mark_upload_errored(rel, &message)?;
        self.clear_retry(rel);
        log_line(&format!(
            "{rel}: local upload source unreadable; node marked errored: {message}"
        ));
        self.emit_activity(ActivityKind::UploadErrored, rel, message);
        Ok(())
    }

    /// Ensures every component of `rel` exists remotely; returns the deepest
    /// folder UID.
    pub async fn ensure_remote_folder(&mut self, rel: &str) -> Result<String, LocalError> {
        let mut parent_uid = self.root_uid()?;
        let mut prefix = String::new();
        for part in rel.split('/') {
            if part.is_empty() {
                continue;
            }
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(part);
            if let Some(row) = self.db().node_by_path(&prefix)? {
                parent_uid = row.node_uid;
                continue;
            }
            let api = self.api_clone();
            let node = match self.call(api.create_folder(&parent_uid, part)).await {
                Ok(node) => node,
                Err(LocalError::Sidecar(error)) if is_name_conflict(&error) => {
                    // Exists remotely but not in our DB — adopt it.
                    let api = self.api_clone();
                    let children = self.call(api.list_children(&parent_uid)).await?;
                    children
                        .into_iter()
                        .find(|child| child.name == part && child.is_folder())
                        .ok_or_else(|| {
                            LocalError::other(format!(
                                "folder `{part}` conflict but not found remotely"
                            ))
                        })?
                }
                Err(other) => return Err(other),
            };
            self.upsert_from_node(&node, &prefix, SyncState::Synced)?;
            parent_uid = node.uid;
        }
        Ok(parent_uid)
    }

    /// Drops a queued delete superseded by an in-place update of the same
    /// node (TG-05).
    fn cancel_stale_tombstone(&mut self, rel: &str, uploaded_uid: &str) {
        let Ok(tombstones) = self.db().tombstones() else {
            return;
        };
        for tombstone in tombstones {
            if tombstone.local_path != rel {
                continue;
            }
            if tombstone.node_uid != uploaded_uid {
                return;
            }
            if self.db().remove_tombstone(rel).is_ok() {
                log_line(&format!(
                    "{rel}: cancelled stale tombstone: in-place update superseded the queued delete"
                ));
            }
            return;
        }
    }

    /// Re-uploads every due retry (actor retry-deadline input).
    #[allow(dead_code)]
    pub async fn retry_deadline(&mut self) -> Result<(), LocalError> {
        let due = self.take_due_retries(Instant::now());
        for rel in due {
            self.upload_one(rel).await?;
        }
        Ok(())
    }

    /// Uploads one eligible dirty row (Go `pumpWork` upload branch).
    #[allow(dead_code)]
    pub async fn pump_uploads(&mut self) -> Result<bool, LocalError> {
        if !self.can_upload() {
            return Ok(false);
        }
        let errored: HashSet<String> = self.db().errored_paths()?.into_iter().collect();
        let conflicted: HashSet<String> =
            self.db().remote_conflicted_paths()?.into_iter().collect();
        let now = Instant::now();
        let dirty = self.db().nodes_with_state(SyncState::Dirty)?;
        for row in dirty {
            if errored.contains(&row.local_path) || conflicted.contains(&row.local_path) {
                continue;
            }
            if self.retry_at(&row.local_path).is_some_and(|at| at > now) {
                continue;
            }
            self.upload_one(row.local_path).await?;
            return Ok(true);
        }
        Ok(false)
    }
}

fn file_name(rel: &str) -> String {
    rel.rsplit('/').next().unwrap_or(rel).to_owned()
}

/// One detected local rename (`old` -> `new`), paired by filesystem identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenamePair {
    pub old: String,
    pub new: String,
}

/// Splits a root-relative path into `(parent, name)`.
fn split_parent_name(rel: &str) -> (Option<String>, String) {
    match rel.rfind('/') {
        Some(index) => (Some(rel[..index].to_owned()), rel[index + 1..].to_owned()),
        None => (None, rel.to_owned()),
    }
}

/// Records a directory that vanished between its parent's scan and its own.
///
/// A missing sync root makes the whole tree unknown, never an empty tree. For
/// a subdirectory, removing it from `seen` lets the row pass queue one ancestor
/// delete which covers all of its children.
fn note_missing_overflow_dir(
    rel: String,
    seen: &mut HashSet<String>,
    unknown: &mut HashSet<String>,
) {
    if rel.is_empty() {
        unknown.insert(rel);
    } else {
        seen.remove(&rel);
    }
}

/// Whether `rel` is, or is beneath, a subtree whose live state is unknown.
///
/// The empty string means the sync root itself was uninspectable or absent and
/// suppresses every removal in that pass.
fn subtree_is_unknown(rel: &str, unknown: &HashSet<String>) -> bool {
    if unknown.contains("") {
        return true;
    }
    let mut current = rel;
    loop {
        if unknown.contains(current) {
            return true;
        }
        match current.rfind('/') {
            Some(index) => current = &current[..index],
            None => return false,
        }
    }
}

/// Removes watcher events for `old_rel` and everything beneath it after a
/// paired rename was applied.
fn filter_events_under(events: &mut Vec<LocalEvent>, root: &Path, old_rel: &str) {
    let old_abs = to_abs(root, old_rel);
    events.retain(|event| event.path != old_abs && !event.path.starts_with(&old_abs));
}

/// Rekeys one inode map after a rename.
fn rekey_inode_map(
    map: &mut std::collections::HashMap<String, FileId>,
    old_rel: &str,
    new_rel: &str,
) {
    let prefix = format!("{old_rel}/");
    let moved: Vec<(String, FileId)> = map
        .iter()
        .filter(|(rel, _)| rel.as_str() == old_rel || rel.starts_with(&prefix))
        .map(|(rel, id)| (rel.clone(), *id))
        .collect();
    for (rel, _) in &moved {
        map.remove(rel);
    }
    for (rel, id) in moved {
        let new_path = if rel == old_rel {
            new_rel.to_owned()
        } else {
            format!("{new_rel}/{}", &rel[old_rel.len() + 1..])
        };
        map.insert(new_path, id);
    }
}

fn split_parent(rel: &str) -> Option<(String, String)> {
    let index = rel.rfind('/')?;
    Some((rel[..index].to_owned(), rel[index + 1..].to_owned()))
}

fn is_pending(node_uid: &str) -> bool {
    node_uid.starts_with("pending:")
}

fn size_to_i64(size: u64) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

fn is_revision_conflict(code: i64, message: &str) -> bool {
    code == ERR_CODE_CONFLICT || message.to_lowercase().contains("no longer up to date")
}

fn upload_params(row: &NodeRow, abs: &Path) -> UploadParams {
    let mut params = UploadParams {
        name: row.name.clone(),
        path: abs.to_string_lossy().into_owned(),
        size: row.size.unwrap_or(0),
        sha1: row.sha1.clone().unwrap_or_default(),
        mtime: row.mtime.unwrap_or(0),
        parent_uid: None,
        node_uid: None,
    };
    if is_pending(&row.node_uid) {
        params.parent_uid = row.parent_uid.clone();
    } else {
        params.node_uid = Some(row.node_uid.clone());
    }
    params
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::bootstrap::sha1_file,
        engine::bootstrap::test_support::{
            ActionCall, NoopMaterializer, RecordingActions, TestRig, batch,
        },
        engine::watcher::EventOp,
    };
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime};

    fn event(path: &Path, op: EventOp) -> LocalBatch {
        batch(&[(path, op)])
    }

    fn set_mtime(path: &Path, seconds: u64) {
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(seconds))
            .unwrap();
    }

    async fn ready(rig: &mut TestRig) -> LocalEngine {
        let mut engine = rig.engine();
        engine.bootstrap_once().await.expect("bootstrap");
        engine
    }

    /// Builds a real conservative-delete action seam so tests can inspect the
    /// tombstones an overflow reconciliation actually queues.
    fn engine_with_real_actions(rig: &mut TestRig) -> LocalEngine {
        let actions = crate::engine::integration::MirrorActions::new(std::sync::Arc::new(
            std::sync::Mutex::new(std::collections::VecDeque::new()),
        ));
        let transport = rig.take_transport();
        let engine = rig.engine_with(transport, Box::new(NoopMaterializer), Box::new(actions));
        // These tests exercise reconciliation only; a normal boot persists the
        // remote root UID before any upload path can run.
        engine.db().set_meta("root_uid", "root").unwrap();
        engine
    }

    fn seed_row(engine: &LocalEngine, rel: &str, kind: crate::state::NodeKind, state: SyncState) {
        engine
            .db()
            .upsert_node(&NodeRow {
                local_path: rel.to_owned(),
                node_uid: format!("node-{rel}"),
                parent_uid: Some("root".to_owned()),
                name: file_name(rel),
                kind,
                size: Some(1),
                sha1: Some("seed-sha".to_owned()),
                mtime: Some(1_700_000_000),
                mode: None,
                sync_state: state,
                pinned: false,
                synced_sha1: Some("seed-sha".to_owned()),
            })
            .unwrap();
    }

    #[tokio::test]
    async fn local_create_and_edit_upload_and_preserve_metadata() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("note.txt");
        std::fs::write(&path, b"v1").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640)).unwrap();
        set_mtime(&path, 1_700_000_123);

        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("upload create");

        let row = engine.db().node_by_path("note.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.size, Some(2));
        assert_eq!(row.mode, Some(0o640));
        assert_eq!(row.mtime, Some(1_700_000_123));
        assert_eq!(row.sha1, Some(sha1_file(&path).unwrap().0));
        let uid = rig.mock.find_uid("root", "note.txt").expect("remote node");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v1");
        assert_eq!(row.node_uid, uid);

        std::fs::write(&path, b"v2").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Write))
            .await
            .expect("upload revision");

        let row = engine.db().node_by_path("note.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.node_uid, uid, "revision reuses the same remote node");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v2");
        assert_eq!(
            rig.mock.file_sha1(&uid).unwrap(),
            sha1_file(&path).unwrap().0
        );
        let uploads = engine
            .activity()
            .iter()
            .filter(|entry| entry.kind == ActivityKind::Uploaded)
            .count();
        assert_eq!(uploads, 2);
    }

    #[tokio::test]
    async fn write_during_upload_records_uploaded_head_and_retries_without_conflict() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("race.txt");
        std::fs::write(&path, b"v1").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("upload create");
        let uid = rig.mock.find_uid("root", "race.txt").expect("remote node");

        // Start a revision for v1, then let a second writer replace the file
        // before the transfer completes.
        std::fs::write(&path, b"v1").unwrap();
        let row = engine.db().node_by_path("race.txt").unwrap().unwrap();
        let mut row = row;
        row.sync_state = SyncState::Dirty;
        row.sha1 = Some(sha1_file(&path).unwrap().0);
        row.synced_sha1 = Some(rig.mock.file_sha1(&uid).unwrap());
        engine.db().upsert_node(&row).unwrap();
        let start = engine
            .begin_upload("race.txt".to_owned())
            .await
            .expect("begin upload")
            .expect("dirty row is uploadable");
        std::fs::write(&path, b"v2").unwrap();

        engine
            .finish_upload_success_checked(
                "race.txt",
                UploadOutcome {
                    node_uid: Some(uid.clone()),
                    transfer_id: None,
                },
                Some(&start.params.sha1),
                Some(start.fingerprint),
            )
            .expect("complete racing upload");

        let row = engine.db().node_by_path("race.txt").unwrap().unwrap();
        assert_eq!(
            row.sync_state,
            SyncState::Dirty,
            "newer local bytes must not be stamped synced"
        );
        assert_eq!(
            row.synced_sha1.as_deref(),
            Some(start.params.sha1.as_str()),
            "the successful transfer is the remote head baseline"
        );
        assert_eq!(row.node_uid, uid, "the revision keeps its node identity");

        // The follow-up upload sees its own previous revision as the head and
        // converges without a conflict copy.
        engine
            .pump_uploads()
            .await
            .expect("upload follow-up revision");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v2");
        let row = engine.db().node_by_path("race.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(
            rig.mock
                .child_names("root")
                .iter()
                .filter(|name| *name == "race.txt")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn empty_local_root_never_deletes_or_trashes_remote_content() {
        let mut rig = TestRig::new().await;
        let engine = ready(&mut rig).await;

        assert!(engine.db().tombstones().unwrap().is_empty());
        assert!(rig.mock.trashed_uids().is_empty());
        assert!(engine.db().node_by_path("hello.txt").unwrap().is_some());
    }

    #[tokio::test]
    async fn first_run_uploads_local_only_files_before_the_watcher() {
        let mut rig = TestRig::new().await;
        rig.write("mine.txt", b"local first-run");
        let engine = ready(&mut rig).await;

        assert!(rig.mock.uploaded_names().contains(&"mine.txt".to_owned()));
        assert!(rig.mock.find_uid("root", "mine.txt").is_some());
        assert!(engine.db().tombstones().unwrap().is_empty());
        assert!(rig.mock.trashed_uids().is_empty());
    }

    #[tokio::test]
    async fn reserved_and_temp_paths_never_enter_the_upload_pipeline() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let reserved = [
            rig.root.join(".pds/notes.txt"),
            rig.root.join(".pds-vfs-backing/blob"),
        ];
        for path in &reserved {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"reserved").unwrap();
        }
        let temp_name = ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part";
        let temp = rig.root.join(temp_name);
        std::fs::write(&temp, b"temp").unwrap();
        let user = rig.root.join("not-a-temp.pds-part.md");
        std::fs::write(&user, b"user file").unwrap();
        let user_suffix = rig.root.join("user.pds-part");
        std::fs::write(&user_suffix, b"user suffix").unwrap();
        let regular = rig.root.join("visible.md");
        std::fs::write(&regular, b"visible").unwrap();

        let mut paths: Vec<(&Path, EventOp)> = reserved
            .iter()
            .map(|path| (path.as_path(), EventOp::Create))
            .collect();
        paths.push((temp.as_path(), EventOp::Create));
        paths.push((user.as_path(), EventOp::Create));
        paths.push((user_suffix.as_path(), EventOp::Create));
        paths.push((regular.as_path(), EventOp::Create));
        engine.handle_batch(batch(&paths)).await.expect("batch");

        let uploaded = rig.mock.uploaded_names();
        assert!(!uploaded.contains(&"notes.txt".to_owned()));
        assert!(!uploaded.contains(&"blob".to_owned()));
        assert!(!uploaded.contains(&temp_name.to_owned()));
        assert!(uploaded.contains(&"not-a-temp.pds-part.md".to_owned()));
        assert!(uploaded.contains(&"user.pds-part".to_owned()));
        assert!(uploaded.contains(&"visible.md".to_owned()));
        assert!(
            engine
                .activity()
                .iter()
                .any(|entry| entry.path == ".pds" && entry.kind == ActivityKind::Skipped)
        );
    }

    #[tokio::test]
    async fn nested_new_folder_is_created_remotely() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("Docs/readme.md");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"hi").unwrap();

        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("batch");

        assert!(rig.mock.child_names("root").contains(&"Docs".to_owned()));
        let docs = rig.mock.find_uid("root", "Docs").expect("Docs uid");
        assert!(
            rig.mock
                .child_names(&docs)
                .contains(&"readme.md".to_owned())
        );
        assert!(
            engine
                .db()
                .node_by_path("Docs/readme.md")
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn empty_file_uploads_with_zero_size() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("empty.txt");
        std::fs::write(&path, b"").unwrap();

        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("batch");

        let uid = rig.mock.find_uid("root", "empty.txt").expect("uid");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), Vec::<u8>::new());
        let row = engine.db().node_by_path("empty.txt").unwrap().unwrap();
        assert_eq!(row.size, Some(0));
        assert_eq!(row.sync_state, SyncState::Synced);
    }

    #[tokio::test]
    async fn non_retryable_upload_failure_marks_errored_without_looping() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("doomed.txt");
        std::fs::write(&path, b"v1").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("create");
        let uid = rig.mock.find_uid("root", "doomed.txt").expect("uid");
        rig.mock
            .inject_upload_failures(&uid, [(1099, "fatal".to_owned(), false, None)]);

        std::fs::write(&path, b"v2").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Write))
            .await
            .expect("revision");

        let row = engine.db().node_by_path("doomed.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Dirty);
        assert_eq!(
            engine.db().upload_error("doomed.txt").unwrap().as_deref(),
            Some("fatal")
        );
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v1");
    }

    #[tokio::test]
    async fn retryable_upload_failure_backs_off_then_succeeds() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("flaky.txt");
        std::fs::write(&path, b"v1").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("create");
        let uid = rig.mock.find_uid("root", "flaky.txt").expect("uid");
        rig.mock
            .inject_upload_failures(&uid, [(1003, "rate limited".to_owned(), true, Some(0.01))]);

        std::fs::write(&path, b"v2").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Write))
            .await
            .expect("revision");
        assert!(engine.retry_at("flaky.txt").is_some());
        assert_eq!(
            engine
                .db()
                .node_by_path("flaky.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Dirty
        );

        tokio::time::sleep(Duration::from_millis(30)).await;
        engine.retry_deadline().await.expect("retry");

        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v2");
        let row = engine.db().node_by_path("flaky.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert!(engine.retry_at("flaky.txt").is_none());
    }

    #[tokio::test]
    async fn revision_conflict_409_parks_remote_conflicted() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let path = rig.root.join("parked.txt");
        std::fs::write(&path, b"v1").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("create");
        let uid = rig.mock.find_uid("root", "parked.txt").expect("uid");
        rig.mock.inject_upload_failures(
            &uid,
            [(1005, "no longer up to date".to_owned(), false, None)],
        );

        std::fs::write(&path, b"v2").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Write))
            .await
            .expect("revision");

        assert!(engine.db().is_remote_conflicted("parked.txt").unwrap());
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"v1");
    }

    #[tokio::test]
    async fn changed_remote_head_is_delegated_to_the_conflict_lane() {
        let mut rig = TestRig::new().await;
        let recorder = RecordingActions::default();
        let calls = recorder.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(transport, Box::new(NoopMaterializer), Box::new(recorder));
        engine.bootstrap_once().await.expect("bootstrap");
        let path = rig.root.join("head.txt");
        std::fs::write(&path, b"local v1").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("create");
        let uid = rig.mock.find_uid("root", "head.txt").expect("uid");
        rig.mock.remote_update_file(&uid, b"remote v2");

        std::fs::write(&path, b"local v2").unwrap();
        engine
            .handle_batch(event(&path, EventOp::Write))
            .await
            .expect("revision");

        let recorded = calls.lock().unwrap();
        assert!(
            recorded.contains(&ActionCall::RemoteHead("head.txt".to_owned())),
            "conflict seam was not invoked: {recorded:?}"
        );
        drop(recorded);
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"remote v2");
        assert_eq!(
            engine
                .db()
                .node_by_path("head.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Dirty
        );
    }

    #[tokio::test]
    async fn remote_name_collision_renames_locally_and_keeps_both() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        rig.mock.remote_create_file("root", "taken.txt", b"remote");
        let path = rig.root.join("taken.txt");
        std::fs::write(&path, b"local").unwrap();

        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("batch");

        let names = rig.mock.child_names("root");
        assert!(names.contains(&"taken.txt".to_owned()));
        assert!(names.contains(&"taken (1).txt".to_owned()));
        assert!(!rig.root.join("taken.txt").exists());
        assert!(rig.root.join("taken (1).txt").exists());
    }

    #[tokio::test]
    async fn symlinks_are_skipped_and_never_uploaded() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        let target = rig.root.join("target.txt");
        std::fs::write(&target, b"payload").unwrap();
        let link = rig.root.join("link.txt");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        engine
            .handle_batch(event(&link, EventOp::Create))
            .await
            .expect("batch");

        assert!(!rig.mock.uploaded_names().contains(&"link.txt".to_owned()));
        assert!(
            engine
                .activity()
                .iter()
                .any(|entry| entry.path == "link.txt" && entry.kind == ActivityKind::Skipped)
        );
    }

    #[tokio::test]
    async fn pause_buffers_dirty_rows_and_resume_pumps_them() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        engine.pause();
        let path = rig.root.join("paused.txt");
        std::fs::write(&path, b"buffered").unwrap();

        engine
            .handle_batch(event(&path, EventOp::Create))
            .await
            .expect("batch");
        assert!(!rig.mock.uploaded_names().contains(&"paused.txt".to_owned()));
        assert_eq!(
            engine
                .db()
                .node_by_path("paused.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Dirty
        );

        engine.resume();
        assert!(engine.pump_uploads().await.expect("pump"));
        let uid = rig.mock.find_uid("root", "paused.txt").expect("uid");
        assert_eq!(rig.mock.file_content(&uid).unwrap(), b"buffered");
        assert_eq!(
            engine
                .db()
                .node_by_path("paused.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Synced
        );
    }

    #[tokio::test]
    async fn new_directory_batch_sweeps_live_children() {
        let mut rig = TestRig::new().await;
        let mut engine = ready(&mut rig).await;
        std::fs::create_dir_all(rig.root.join("fresh/deep")).unwrap();
        std::fs::write(rig.root.join("fresh/one.txt"), b"one").unwrap();
        std::fs::write(rig.root.join("fresh/deep/two.txt"), b"two").unwrap();
        let dir = rig.root.join("fresh");

        engine
            .handle_batch(event(&dir, EventOp::Create))
            .await
            .expect("batch");

        assert!(rig.mock.find_uid("root", "fresh").is_some());
        let fresh = rig.mock.find_uid("root", "fresh").expect("fresh uid");
        assert!(rig.mock.child_names(&fresh).contains(&"one.txt".to_owned()));
        let deep = rig.mock.find_uid(&fresh, "deep").expect("deep uid");
        assert!(rig.mock.child_names(&deep).contains(&"two.txt".to_owned()));
        assert_eq!(
            engine
                .db()
                .node_by_path("fresh/deep/two.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Synced
        );
    }

    #[tokio::test]
    async fn mode_and_scope_helpers_report_mirror_state() {
        let mut rig = TestRig::new().await;
        let engine = ready(&mut rig).await;
        assert_eq!(engine.mode(), crate::layout::SyncMode::Mirror);
        assert_eq!(engine.scope_id(), Some("scope-1"));
        assert_eq!(engine.content_root(), rig.root.as_path());
    }

    #[tokio::test]
    async fn overflow_batch_reconciles_new_changed_and_missing_paths_from_disk() {
        let mut rig = TestRig::new().await;
        let actions = RecordingActions::default();
        let calls = actions.shared();
        let transport = rig.take_transport();
        let mut engine = rig.engine_with(transport, Box::new(NoopMaterializer), Box::new(actions));
        engine.bootstrap_once().await.expect("bootstrap");

        let write = |rel: &str, content: &[u8]| {
            let abs = rig.root.join(rel);
            if let Some(parent) = abs.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(&abs, content).unwrap();
        };
        write("changed.txt", b"new");
        write("edit.txt", b"brand new");
        write("unchanged.txt", b"same");

        let row = |rel: &str, kind: crate::state::NodeKind, state: SyncState, sha: Option<&str>| {
            NodeRow {
                local_path: rel.to_owned(),
                node_uid: format!("node-{rel}"),
                parent_uid: Some("root".to_owned()),
                name: rel.rsplit('/').next().unwrap().to_owned(),
                kind,
                size: Some(1),
                sha1: sha.map(str::to_owned),
                mtime: Some(1_700_000_000),
                mode: None,
                sync_state: state,
                pinned: false,
                synced_sha1: sha.map(str::to_owned),
            }
        };
        let same_sha = sha1_file(&rig.root.join("unchanged.txt")).unwrap().0;
        for seeded in [
            row(
                "changed.txt",
                crate::state::NodeKind::File,
                SyncState::Synced,
                Some("stale"),
            ),
            row(
                "unchanged.txt",
                crate::state::NodeKind::File,
                SyncState::Synced,
                Some(&same_sha),
            ),
            row(
                "gone.txt",
                crate::state::NodeKind::File,
                SyncState::Synced,
                Some("missing"),
            ),
            row(
                "gone-dir",
                crate::state::NodeKind::Folder,
                SyncState::Synced,
                None,
            ),
            row(
                "gone-dir/child.txt",
                crate::state::NodeKind::File,
                SyncState::Synced,
                Some("missing"),
            ),
        ] {
            engine.db().upsert_node(&seeded).unwrap();
        }

        engine.pause();
        engine
            .handle_batch(LocalBatch::overflow())
            .await
            .expect("overflow reconcile");

        let changed = engine.db().node_by_path("changed.txt").unwrap().unwrap();
        assert_eq!(changed.sync_state, SyncState::Dirty);
        assert_eq!(
            changed.sha1.as_deref(),
            Some(sha1_file(&rig.root.join("changed.txt")).unwrap().0.as_str())
        );
        let edit = engine.db().node_by_path("edit.txt").unwrap().unwrap();
        assert_eq!(edit.sync_state, SyncState::Dirty);
        let unchanged = engine.db().node_by_path("unchanged.txt").unwrap().unwrap();
        assert_eq!(
            unchanged.sync_state,
            SyncState::Synced,
            "unchanged content must stay synced"
        );

        let deletes: Vec<String> = calls
            .lock()
            .unwrap()
            .iter()
            .filter_map(|call| match call {
                ActionCall::Delete(rel) => Some(rel.clone()),
                _ => None,
            })
            .collect();
        assert!(
            deletes.contains(&"gone.txt".to_owned()),
            "deletes = {deletes:?}"
        );
        assert!(
            deletes.contains(&"gone-dir".to_owned()),
            "the vanished folder must be deleted once"
        );
        assert!(
            !deletes.contains(&"gone-dir/child.txt".to_owned()),
            "a folder delete covers its children: {deletes:?}"
        );
    }

    #[tokio::test]
    async fn overflow_unreadable_subtree_queues_no_tombstones() {
        // Root can read through mode 000, so the EACCES branch is only
        // reproducible as an unprivileged user. The ENOTDIR test below covers
        // the same "non-ENOENT probe failure" invariant deterministically.
        if unsafe { libc::geteuid() } == 0 {
            return;
        }
        let mut rig = TestRig::new().await;
        let mut engine = engine_with_real_actions(&mut rig);
        std::fs::create_dir_all(rig.root.join("locked/nested")).unwrap();
        std::fs::write(rig.root.join("locked/hidden.txt"), b"hidden").unwrap();
        std::fs::write(rig.root.join("locked/nested/deep.txt"), b"deep").unwrap();
        seed_row(
            &engine,
            "locked",
            crate::state::NodeKind::Folder,
            SyncState::Synced,
        );
        seed_row(
            &engine,
            "locked/hidden.txt",
            crate::state::NodeKind::File,
            SyncState::Synced,
        );
        seed_row(
            &engine,
            "locked/nested/deep.txt",
            crate::state::NodeKind::File,
            SyncState::Synced,
        );
        std::fs::set_permissions(
            rig.root.join("locked"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();

        engine
            .handle_batch(LocalBatch::overflow())
            .await
            .expect("overflow reconcile");
        std::fs::set_permissions(
            rig.root.join("locked"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();

        assert!(
            engine.db().tombstones().unwrap().is_empty(),
            "an EACCES subtree is unknown state, never a deletion"
        );
        for rel in ["locked/hidden.txt", "locked/nested/deep.txt"] {
            assert_eq!(
                engine.db().node_by_path(rel).unwrap().unwrap().sync_state,
                SyncState::Synced,
                "{rel} must keep its synced row"
            );
        }
    }

    #[tokio::test]
    async fn overflow_enotdir_subtree_queues_no_tombstones() {
        let mut rig = TestRig::new().await;
        let mut engine = engine_with_real_actions(&mut rig);
        // A non-directory in place of a tracked folder makes every child
        // lstat fail with ENOTDIR (a non-ENOENT error) on every platform and
        // even as root.
        std::fs::write(rig.root.join("opaque"), b"not a directory").unwrap();
        seed_row(
            &engine,
            "opaque/nested",
            crate::state::NodeKind::Folder,
            SyncState::Synced,
        );
        seed_row(
            &engine,
            "opaque/hidden.txt",
            crate::state::NodeKind::File,
            SyncState::Synced,
        );
        seed_row(
            &engine,
            "opaque/nested/deep.txt",
            crate::state::NodeKind::File,
            SyncState::Synced,
        );
        engine.pause();

        engine
            .handle_batch(LocalBatch::overflow())
            .await
            .expect("overflow reconcile");

        assert!(
            engine.db().tombstones().unwrap().is_empty(),
            "ENOTDIR means the subtree is unknown, never deleted"
        );
        for rel in ["opaque/hidden.txt", "opaque/nested/deep.txt"] {
            assert_eq!(
                engine.db().node_by_path(rel).unwrap().unwrap().sync_state,
                SyncState::Synced,
                "{rel} must keep its synced row"
            );
        }
    }

    #[tokio::test]
    async fn overflow_missing_root_queues_no_tombstones() {
        let mut rig = TestRig::new().await;
        let mut engine = engine_with_real_actions(&mut rig);
        seed_row(
            &engine,
            "tracked.txt",
            crate::state::NodeKind::File,
            SyncState::Synced,
        );
        std::fs::remove_dir_all(&rig.root).unwrap();

        engine
            .handle_batch(LocalBatch::overflow())
            .await
            .expect("overflow reconcile");

        assert!(
            engine.db().tombstones().unwrap().is_empty(),
            "an absent sync root is unknown state, never an empty tree"
        );
        assert_eq!(
            engine
                .db()
                .node_by_path("tracked.txt")
                .unwrap()
                .unwrap()
                .sync_state,
            SyncState::Synced
        );
    }

    #[test]
    fn overflow_vanished_directory_is_unseen_and_missing_root_is_unknown() {
        let mut seen = HashSet::from(["gone-dir".to_owned()]);
        let mut unknown = HashSet::new();
        note_missing_overflow_dir("gone-dir".to_owned(), &mut seen, &mut unknown);
        assert!(!seen.contains("gone-dir"));
        assert!(unknown.is_empty());

        note_missing_overflow_dir(String::new(), &mut seen, &mut unknown);
        assert!(unknown.contains(""));
        assert!(subtree_is_unknown("any/child.txt", &unknown));
    }

    #[tokio::test]
    async fn overflow_genuine_enoent_still_tombstones() {
        let mut rig = TestRig::new().await;
        let mut engine = engine_with_real_actions(&mut rig);
        seed_row(
            &engine,
            "gone.txt",
            crate::state::NodeKind::File,
            SyncState::Synced,
        );

        engine
            .handle_batch(LocalBatch::overflow())
            .await
            .expect("overflow reconcile");

        let tombstones = engine.db().tombstones().unwrap();
        assert_eq!(
            tombstones.len(),
            1,
            "a genuine ENOENT must still queue exactly one tombstone"
        );
        assert_eq!(tombstones[0].local_path, "gone.txt");
        assert_eq!(tombstones[0].node_uid, "node-gone.txt");
    }
}
