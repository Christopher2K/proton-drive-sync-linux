//! Remote enumeration, local-only scan, and first-run materialization.
//!
//! Port of the Go `initialSync` / `enumerateRemote` / `scanLocalOnly` /
//! `remoteFilesNeedingDownload` path. The remote tree is enumerated exactly
//! once per root (the protocol's tree-scan allowance); the local pass is a
//! local-only scan and never lists remote folders again.
//!
//! First-run safety: this module uploads local-only files and materializes
//! remote files, but never queues a tombstone or trashes anything. An empty
//! local folder therefore cannot wipe the Drive.

use std::path::Path;

use crate::{
    layout::SyncMode,
    sidecar::Node,
    state::{NodeRow, SyncState},
};

use super::bootstrap::{
    DownloadRequest, LocalEngine, LocalEntry, LocalError, classify_local_entry, is_regular_file,
    local_content_diverged, log_line, sha1_file, stored_kind,
};

impl LocalEngine {
    /// Enumerates the remote tree, materializes mirror content, then uploads
    /// local-only files.
    pub async fn initial_sync(&mut self, root: &Node) -> Result<(), LocalError> {
        self.enumerate_remote(root).await?;
        if self.mode() != SyncMode::Placeholders {
            let requests = self.remote_files_needing_download().await?;
            // Go's `downloadFile` records a failed materialization as a
            // retryable `downloading` row and keeps initial sync going, while
            // permanent NAME_MAX/PATH_MAX rejections are surfaced once as
            // Skipped. It never aborts bootstrap and re-enumerates the remote
            // tree: that would issue a second `getRoot`/`listChildren` burst
            // and push `events.start` behind the retry. The actor pump owns the
            // backoff and reissues just the download.
            self.materialize_download_requests(requests).await?;
        }
        let local_only = self.scan_local_only().await?;
        for rel in local_only {
            self.upsert_local_file(rel).await?;
        }
        Ok(())
    }

    /// Breadth-first remote enumeration into the state DB.
    async fn enumerate_remote(&mut self, root: &Node) -> Result<(), LocalError> {
        let mut stack = vec![(root.clone(), String::new())];
        while let Some((node, rel_dir)) = stack.pop() {
            let api = self.api_clone();
            let children = self.call(api.list_children(&node.uid)).await?;
            for child in children {
                let rel = if rel_dir.is_empty() {
                    child.name.clone()
                } else {
                    format!("{rel_dir}/{}", child.name)
                };
                self.upsert_from_node(&child, &rel, SyncState::Synced)?;
                if child.is_folder() {
                    if self.mode() != SyncMode::Placeholders {
                        let abs = self.content_path(&rel);
                        if let Some(reason) = self.unmaterializable_reason(&rel) {
                            self.report_unmaterializable(&rel, &reason);
                        } else if !abs.exists() {
                            std::fs::create_dir_all(&abs)?;
                        }
                    }
                    stack.push((child, rel));
                }
            }
        }
        Ok(())
    }

    /// Upserts a remote node row without clobbering local-only metadata.
    pub fn upsert_from_node(
        &mut self,
        node: &Node,
        rel: &str,
        state: SyncState,
    ) -> Result<(), LocalError> {
        // Mode is local-only (D2): a remote update must not wipe a user mode.
        let mode = self.db().node_by_path(rel)?.and_then(|row| row.mode);
        self.db().upsert_node(&NodeRow {
            local_path: rel.to_owned(),
            node_uid: node.uid.clone(),
            parent_uid: node.parent_uid.clone(),
            name: node.name.clone(),
            kind: stored_kind(node.kind),
            size: node.size,
            sha1: node.sha1.clone(),
            mtime: node.mtime,
            mode,
            sync_state: state,
            pinned: false,
            synced_sha1: node.sha1.clone(),
        })?;
        if state == SyncState::Synced {
            // Reconciled against remote state: any upload parking is stale.
            self.clear_upload_blocks(rel)?;
        }
        Ok(())
    }

    /// Files whose local copy is missing or content-different. Diverged local
    /// content is renamed to a keep-both conflict name first.
    pub async fn remote_files_needing_download(
        &mut self,
    ) -> Result<Vec<DownloadRequest>, LocalError> {
        let rows = self.db().nodes_with_state(SyncState::Synced)?;
        let mut out = Vec::new();
        for row in rows {
            if !row.is_file() {
                continue;
            }
            let abs = self.content_path(&row.local_path);
            if !is_regular_file(&abs) {
                out.push(LocalEngine::download_request(&row));
                continue;
            }
            if local_content_diverged(&row, &abs) {
                let conflicted = self.rename_for_conflict(&row.local_path).await?;
                log_line(&format!(
                    "{}: initial sync: local/remote content differ, keeping both (renamed to {conflicted})",
                    row.local_path
                ));
                self.emit_activity(
                    super::bootstrap::ActivityKind::Conflict,
                    &row.local_path,
                    format!("kept both; local copy renamed to {conflicted}"),
                );
            }
            out.push(LocalEngine::download_request(&row));
        }
        Ok(out)
    }

    /// Lists local files with no DB row. Folder chains are created remotely as
    /// a side effect of the scan (never by re-enumerating the remote tree).
    pub async fn scan_local_only(&mut self) -> Result<Vec<String>, LocalError> {
        let mut out = Vec::new();
        let mut stack = vec![self.root().to_path_buf()];
        while let Some(dir) = stack.pop() {
            let entries = std::fs::read_dir(&dir)?;
            let mut entries: Vec<_> = entries.filter_map(std::result::Result::ok).collect();
            // Go's `os.ReadDir` returns entries sorted by name; keep the
            // reserved skip/activity order and local-only upload order
            // identical to the reference engine.
            entries.sort_by_key(|entry| entry.file_name());
            let mut dirs = Vec::new();
            for entry in entries {
                let path = entry.path();
                let rel = match super::bootstrap::classify_event_rel(self.root(), &path) {
                    Ok(rel) => rel,
                    Err(crate::domain::path::RelCheck::NotUtf8(raw)) => {
                        self.report_non_utf8(&raw);
                        continue;
                    }
                    Err(_) => continue,
                };
                if crate::domain::path::is_internal_path(&rel) {
                    self.report_reserved(&rel);
                    continue;
                }
                let (kind, special) = classify_local_entry(&path);
                match kind {
                    LocalEntry::Dir => dirs.push((rel, path)),
                    LocalEntry::File => {
                        let known = self.db().node_by_path(&rel)?.is_some();
                        if !known {
                            out.push(rel);
                        }
                    }
                    LocalEntry::Missing => {
                        if let Some(special) = special {
                            self.report_special(&rel, special);
                        }
                    }
                }
            }
            for (rel, path) in dirs {
                if self.db().node_by_path(&rel)?.is_none() {
                    self.ensure_remote_folder(&rel).await?;
                }
                stack.push(path);
            }
        }
        Ok(out)
    }

    /// Uploads one local-only file through the normal hash/upload path.
    #[allow(dead_code)]
    pub async fn upload_local_only(&mut self, rel: &str) -> Result<(), LocalError> {
        self.upsert_local_file(rel.to_owned()).await
    }

    /// Reads a file and hashes it, returning `(sha1, size, mtime, mode)`.
    pub fn hash_local(&self, abs: &Path) -> Result<(String, u64, i64, u32), LocalError> {
        use std::os::unix::fs::PermissionsExt;
        let meta = std::fs::metadata(abs)?;
        let (sha1, size) = sha1_file(abs)?;
        Ok((
            sha1,
            size,
            meta.modified()
                .ok()
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|since| since.as_secs() as i64)
                .unwrap_or(0),
            meta.permissions().mode() & 0o777,
        ))
    }
}
