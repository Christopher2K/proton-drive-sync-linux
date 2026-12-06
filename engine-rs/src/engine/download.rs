//! Safe download, install, and retry workflow.
//!
//! Port of the current Go mirror path (`sync.go::tryDownloadFile`,
//! `recordDownloadFailure`, and the `*.pds-part` sweep in `recoverInterruptedTransfers`).
//!
//! ## Safety invariants
//!
//! - Network bytes only ever land in the hashed sibling temp
//!   ([`crate::domain::path::transfer_temp_rel`], same directory as the
//!   destination), never in the live file.
//! - A failed, aborted, or superseded download removes only its temp. The
//!   previous local content is untouched until a successful completion
//!   renames the temp over it atomically.
//! - The target directory and temp file are created before the transfer so
//!   permission/ENOSPC failures surface as the OS cause without touching the
//!   live file.
//! - Remote mtime and the user's local mode are applied *after* the rename;
//!   mtime first, then mode (a restrictive mode would block the write-open).
//! - Interrupted `downloading` rows are re-fetched on restart; stale
//!   `*.pds-part` temps are swept from every content root.
//!
//! ## Parity notes
//!
//! - The sidecar/SDK verifies download integrity; this module does not add an
//!   extra size/SHA rejection to the normal path (the authoritative Go engine
//!   does not). [`verify_temp`] is exposed for callers that already have a
//!   trusted expectation.
//! - Download failures retry with exponential backoff indefinitely and are
//!   surfaced through `last_error`, exactly like Go. They are not subject to
//!   the upload terminal-attempt limit.
//! - Authentication failures park the path and still record a download
//!   failure, matching `tryDownloadFile` + `downloadFile`.

// The integration actor owns this module; the public surface is also
// exercised directly by focused tests.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha1::{Digest, Sha1};

use crate::domain::path::{is_engine_part_temp_name, to_abs, transfer_temp_rel};
use crate::domain::retry::retry_backoff;
use crate::sidecar::Node;
use crate::state::db::Result as StateResult;
use crate::state::{NodeRow, StateDb, SyncState};

use super::transfer::TransferFailure;

/// Activity kinds emitted by the download path (SPEC §6 vocabulary).
#[allow(dead_code)]
pub const ACTIVITY_DOWNLOADED: &str = "downloaded";
/// A download attempt failed; the previous local content is retained.
#[allow(dead_code)]
pub const ACTIVITY_DOWNLOAD_ERRORED: &str = "download-errored";
/// The session expired during a download.
#[allow(dead_code)]
pub const ACTIVITY_SIGN_IN_REQUIRED: &str = "sign-in-required";
/// The sidecar transport disappeared.
#[allow(dead_code)]
pub const ACTIVITY_SIDECAR_UNAVAILABLE: &str = "sidecar-unavailable";

/// One user-facing download event. The actor maps this to an Activity entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadEvent {
    /// Content was installed and the row is synced.
    Downloaded {
        /// Root-relative path.
        rel: String,
    },
    /// The attempt failed; local content is unchanged and a retry is queued.
    #[allow(dead_code)]
    Errored {
        /// Root-relative path.
        rel: String,
        /// Recorded `last_error` text.
        detail: String,
        /// Backoff scheduled for the next attempt.
        backoff: Duration,
    },
    /// The session expired; the path is parked until re-authentication.
    #[allow(dead_code)]
    SignInRequired {
        /// Root-relative path.
        rel: String,
        /// Auth code (1001/1002).
        code: i64,
        /// Sidecar message.
        message: String,
    },
    /// The sidecar transport was lost; the engine should enter degraded mode.
    #[allow(dead_code)]
    SidecarUnavailable {
        /// Diagnostic text.
        detail: String,
    },
}

#[allow(dead_code)]
impl DownloadEvent {
    /// The Activity kind for this event.
    pub fn activity_kind(&self) -> &'static str {
        match self {
            Self::Downloaded { .. } => ACTIVITY_DOWNLOADED,
            Self::Errored { .. } => ACTIVITY_DOWNLOAD_ERRORED,
            Self::SignInRequired { .. } => ACTIVITY_SIGN_IN_REQUIRED,
            Self::SidecarUnavailable { .. } => ACTIVITY_SIDECAR_UNAVAILABLE,
        }
    }

    /// The Activity path (`""` for transport failures).
    pub fn activity_path(&self) -> &str {
        match self {
            Self::Downloaded { rel }
            | Self::Errored { rel, .. }
            | Self::SignInRequired { rel, .. } => rel,
            Self::SidecarUnavailable { .. } => "",
        }
    }

    /// The Activity detail text.
    pub fn activity_detail(&self) -> &str {
        match self {
            Self::Downloaded { .. } => "",
            Self::Errored { detail, .. } => detail,
            Self::SignInRequired { message, .. } => message,
            Self::SidecarUnavailable { detail } => detail,
        }
    }
}

/// What the download retry policy should do after a failed transfer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FailureDisposition {
    /// Park the path until the session is restored.
    SignInRequired { code: i64, message: String },
    /// Abort silently (shutdown/cancel) or flag a lost connection.
    Aborted {
        message: String,
        connection_lost: bool,
    },
    /// Record and retry with exponential backoff.
    Retry { detail: String },
}

/// Classifies a terminal transfer failure for a download.
pub fn classify_failure(failure: &TransferFailure) -> FailureDisposition {
    if failure.aborted {
        return FailureDisposition::Aborted {
            message: failure.message.clone(),
            connection_lost: failure.connection_lost,
        };
    }
    if let Some(code) = failure.auth_code() {
        return FailureDisposition::SignInRequired {
            code,
            message: failure.message.clone(),
        };
    }
    FailureDisposition::Retry {
        detail: failure.detail(),
    }
}

/// Absolute/relative paths for one download attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadPaths {
    /// Root-relative destination.
    pub rel: String,
    /// Absolute destination under the content root.
    pub final_abs: PathBuf,
    /// Hashed sibling temp (`.<sha1>.pds-part`), root-relative.
    pub temp_rel: String,
    /// Absolute temp path.
    pub temp_abs: PathBuf,
}

impl DownloadPaths {
    /// Computes the paths for `rel` under `content_dir`.
    pub fn plan(content_dir: &Path, rel: &str) -> Self {
        let temp_rel = transfer_temp_rel(rel);
        Self {
            rel: rel.to_owned(),
            final_abs: to_abs(content_dir, rel),
            temp_abs: to_abs(content_dir, &temp_rel),
            temp_rel,
        }
    }
}

/// Creates the destination directory and pre-flights the temp file.
///
/// A previous temp from a crashed run is truncated, exactly like `os.Create`.
/// Failure leaves the live file untouched.
pub fn prepare(paths: &DownloadPaths) -> io::Result<()> {
    if let Some(parent) = paths.final_abs.parent() {
        fs::create_dir_all(parent)?;
    }
    // Touch/truncate the temp now so permission and ENOSPC surface before the
    // sidecar transfer starts.
    fs::File::create(&paths.temp_abs)?;
    Ok(())
}

/// Removes the temp file, ignoring absence. Never touches the destination.
pub fn discard(paths: &DownloadPaths) {
    let _ = fs::remove_file(&paths.temp_abs);
}

/// Verifies a downloaded temp against a trusted remote node.
///
/// Size and SHA-1 are checked only when the node supplies them. This is not
/// part of the normal mirror path (the SDK verifies); callers with an explicit
/// integrity gate can use it before [`install`], and must [`discard`] on error.
#[allow(dead_code)]
pub fn verify_temp(paths: &DownloadPaths, node: &Node) -> Result<(), String> {
    if let Some(expected) = node.size {
        let actual = fs::metadata(&paths.temp_abs)
            .map_err(|error| format!("stat download temp: {error}"))?
            .len();
        if actual != expected as u64 {
            return Err(format!(
                "download size mismatch for `{}`: got {actual}, expected {expected}",
                paths.rel
            ));
        }
    }
    if let Some(expected) = node.sha1.as_deref() {
        let bytes =
            fs::read(&paths.temp_abs).map_err(|error| format!("read download temp: {error}"))?;
        let actual = hex_lower(&Sha1::digest(&bytes));
        if !actual.eq_ignore_ascii_case(expected) {
            return Err(format!(
                "download SHA-1 mismatch for `{}`: got {actual}, expected {expected}",
                paths.rel
            ));
        }
    }
    Ok(())
}

/// Atomically installs the completed temp over the destination, then applies
/// remote mtime and the preserved local mode.
///
/// On rename failure the caller must [`discard`] the temp; the previous file
/// is still in place. Metadata failures are best-effort, matching Go.
pub fn install(paths: &DownloadPaths, mtime: Option<i64>, mode: Option<u32>) -> io::Result<()> {
    fs::rename(&paths.temp_abs, &paths.final_abs)?;
    apply_file_metadata(&paths.final_abs, mtime, mode);
    Ok(())
}

/// Applies mtime then mode, ignoring individual failures (Go parity).
pub fn apply_file_metadata(path: &Path, mtime: Option<i64>, mode: Option<u32>) {
    if let Some(mtime) = mtime
        && let Ok(c_path) = {
            use std::os::unix::ffi::OsStrExt;
            std::ffi::CString::new(path.as_os_str().as_bytes())
        }
    {
        // `os.Chtimes` equivalent: both atime and mtime, no write-open
        // requirement (a restrictive preserved mode must not block this).
        let times = [
            libc::timespec {
                tv_sec: mtime as libc::time_t,
                tv_nsec: 0,
            },
            libc::timespec {
                tv_sec: mtime as libc::time_t,
                tv_nsec: 0,
            },
        ];
        // SAFETY: `c_path` is a valid NUL-terminated path and `times` has
        // exactly the two entries utimensat reads for an existing path.
        unsafe {
            libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0);
        }
    }
    if let Some(mode) = mode {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(mode & 0o777));
    }
}

/// Current local mode for `rel`, preserved across re-downloads (mode is
/// local-only and never overwritten by remote metadata).
#[allow(dead_code)]
pub fn existing_mode(db: &StateDb, rel: &str) -> StateResult<Option<u32>> {
    Ok(db.node_by_path(rel)?.and_then(|row| row.mode))
}

/// Marks the row `downloading` before the transfer, creating it from the
/// remote node when needed.
///
/// Returns the local mode captured before any row rewrite so a later
/// [`finalize`] can preserve it.
#[allow(dead_code)]
pub fn begin(db: &StateDb, rel: &str, uid: &str, node: Option<&Node>) -> StateResult<Option<u32>> {
    if let Some(node) = node {
        let missing = db.node_by_path(rel)?.is_none();
        if missing {
            upsert_from_node(db, node, rel, uid, SyncState::Downloading)?;
        }
    }
    match db.node_by_path(rel)? {
        Some(row)
            if row.sync_state == SyncState::Synced || row.sync_state == SyncState::Downloading =>
        {
            db.set_sync_state(rel, SyncState::Downloading)?;
        }
        None => db.set_sync_state(rel, SyncState::Downloading)?,
        // Dirty/uploading local content wins; the caller decides whether the
        // download should run at all. The state is left alone.
        Some(_) => {}
    }
    existing_mode(db, rel)
}

/// Writes the synced row after a successful install and clears upload
/// parking, matching `tryDownloadFile`'s completion block.
pub fn finalize(
    db: &StateDb,
    rel: &str,
    uid: &str,
    node: Option<&Node>,
    mtime: Option<i64>,
    mode: Option<u32>,
) -> StateResult<DownloadEvent> {
    let name = rel.rsplit('/').next().unwrap_or(rel).to_owned();
    let (parent_uid, size, sha1) = match node {
        Some(node) => (node.parent_uid.clone(), node.size, node.sha1.clone()),
        None => (None, None, None),
    };
    db.upsert_node(&NodeRow {
        local_path: rel.to_owned(),
        node_uid: uid.to_owned(),
        parent_uid,
        name,
        kind: crate::state::NodeKind::File,
        size,
        sha1: sha1.clone(),
        mtime,
        mode,
        sync_state: SyncState::Synced,
        pinned: false,
        synced_sha1: sha1,
    })?;
    db.clear_upload_failures(rel)?;
    db.set_remote_conflicted(rel, false)?;
    Ok(DownloadEvent::Downloaded {
        rel: rel.to_owned(),
    })
}

/// Bookkeeping for a failed download attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadRetry {
    /// Consecutive-failure count after this failure.
    pub retry_count: i64,
    /// Exponential backoff before the next attempt.
    pub backoff: Duration,
}

/// Records a failed download: keep the row visible as `downloading`, store
/// the error, increment the retry count, and schedule exponential backoff.
///
/// The previous local content is never modified here.
pub fn record_failure(
    db: &StateDb,
    rel: &str,
    detail: &str,
    retry_base: Duration,
) -> StateResult<DownloadRetry> {
    match db.node_by_path(rel)? {
        Some(row)
            if row.sync_state == SyncState::Synced || row.sync_state == SyncState::Downloading =>
        {
            db.set_sync_state(rel, SyncState::Downloading)?;
        }
        None => db.set_sync_state(rel, SyncState::Downloading)?,
        Some(_) => {}
    }
    let retry_count = db.record_retryable_failure(rel).unwrap_or(1);
    db.mark_upload_errored(rel, detail)?;
    Ok(DownloadRetry {
        retry_count,
        backoff: retry_backoff(retry_base, retry_count),
    })
}

/// One row that must be re-downloaded after a previous run stopped mid-flight.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub struct RecoveryDownload {
    /// Root-relative path.
    pub rel: String,
    /// Remote node id.
    pub node_uid: String,
}

/// Rows left `downloading` by a previous run, ordered by path.
#[allow(dead_code)]
pub fn recovery_plan(db: &StateDb) -> StateResult<Vec<RecoveryDownload>> {
    Ok(db
        .nodes_with_state(SyncState::Downloading)?
        .into_iter()
        .map(|row| RecoveryDownload {
            rel: row.local_path,
            node_uid: row.node_uid,
        })
        .collect())
}

/// Removes stale engine-owned `.pds-<40 lowercase hex>.pds-part` files below
/// `dir` recursively. Ordinary user files ending in `.pds-part` are preserved.
#[allow(dead_code)]
pub fn sweep_part_temps(dir: &Path) -> usize {
    let mut removed = 0;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let Ok(entries) = fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                stack.push(path);
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if is_engine_part_temp_name(&name) && fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
    }
    removed
}

/// Sweeps both the visible root and the placeholder backing cache.
///
/// `backing` may be `None` or the same directory as `root`; duplicates are
/// skipped.
#[allow(dead_code)]
pub fn sweep_content_roots(root: &Path, backing: Option<&Path>) -> usize {
    let mut removed = sweep_part_temps(root);
    if let Some(backing) = backing
        && backing != root
    {
        removed += sweep_part_temps(backing);
    }
    removed
}

/// Rejects a non-file transfer target.
#[allow(dead_code)]
pub fn supports_node(node: &Node) -> bool {
    node.is_file()
}

#[allow(dead_code)]
fn upsert_from_node(
    db: &StateDb,
    node: &Node,
    rel: &str,
    uid: &str,
    sync_state: SyncState,
) -> StateResult<()> {
    // Mode is local-only: never wipe the user's mode with remote metadata.
    let mode = existing_mode(db, rel)?;
    db.upsert_node(&NodeRow {
        local_path: rel.to_owned(),
        node_uid: uid.to_owned(),
        parent_uid: node.parent_uid.clone(),
        name: node.name.clone(),
        kind: crate::state::NodeKind::File,
        size: node.size,
        sha1: node.sha1.clone(),
        mtime: node.mtime,
        mode,
        sync_state,
        pinned: false,
        synced_sha1: node.sha1.clone(),
    })
}

#[allow(dead_code)]
fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sidecar::{Node, NodeKind};
    use crate::state::{NodeKind as StateNodeKind, SyncState};
    use std::os::unix::fs::PermissionsExt;
    use std::time::UNIX_EPOCH;

    fn node(uid: &str, name: &str, content: &[u8]) -> Node {
        Node {
            uid: uid.to_owned(),
            parent_uid: Some("root".to_owned()),
            name: name.to_owned(),
            kind: NodeKind::File,
            size: Some(content.len() as i64),
            mtime: Some(1_700_000_000),
            sha1: Some(hex_lower(&Sha1::digest(content))),
            tree_event_scope_id: "scope-1".to_owned(),
        }
    }

    #[test]
    fn temp_is_a_hashed_sibling_and_prepare_creates_it() {
        let dir = tempfile::tempdir().unwrap();
        let paths = DownloadPaths::plan(dir.path(), "docs/report.pdf");
        assert_eq!(paths.temp_rel, transfer_temp_rel("docs/report.pdf"));
        assert_eq!(paths.temp_abs.parent(), paths.final_abs.parent());
        prepare(&paths).unwrap();
        assert!(paths.temp_abs.exists());
        assert!(!paths.final_abs.exists());
    }

    #[test]
    fn install_replaces_content_and_applies_mtime_then_mode() {
        let dir = tempfile::tempdir().unwrap();
        let final_path = dir.path().join("a.txt");
        fs::write(&final_path, b"old content").unwrap();
        let paths = DownloadPaths::plan(dir.path(), "a.txt");
        prepare(&paths).unwrap();
        fs::write(&paths.temp_abs, b"new content").unwrap();

        install(&paths, Some(1_650_000_000), Some(0o640)).unwrap();

        assert_eq!(fs::read(&final_path).unwrap(), b"new content");
        assert!(!paths.temp_abs.exists());
        let meta = fs::metadata(&final_path).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o640);
        let modified = meta
            .modified()
            .unwrap()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert_eq!(modified, 1_650_000_000);
    }

    #[test]
    fn failed_download_keeps_previous_content_and_discards_only_the_temp() {
        let dir = tempfile::tempdir().unwrap();
        let final_path = dir.path().join("a.txt");
        fs::write(&final_path, b"precious local bytes").unwrap();
        let paths = DownloadPaths::plan(dir.path(), "a.txt");
        prepare(&paths).unwrap();
        fs::write(&paths.temp_abs, b"partial").unwrap();

        // The transfer failed: abort only the temp.
        discard(&paths);

        assert_eq!(fs::read(&final_path).unwrap(), b"precious local bytes");
        assert!(!paths.temp_abs.exists());
    }

    #[test]
    fn verify_temp_rejects_corruption_without_touching_destination() {
        let dir = tempfile::tempdir().unwrap();
        let final_path = dir.path().join("a.txt");
        fs::write(&final_path, b"previous").unwrap();
        let paths = DownloadPaths::plan(dir.path(), "a.txt");
        prepare(&paths).unwrap();
        fs::write(&paths.temp_abs, b"wrong").unwrap();
        let expected = node("node-a", "a.txt", b"right");

        let error = verify_temp(&paths, &expected).unwrap_err();
        assert!(error.contains("SHA-1 mismatch"));
        discard(&paths);
        assert_eq!(fs::read(&final_path).unwrap(), b"previous");
    }

    #[test]
    fn begin_and_finalize_mirror_the_go_row_transitions() {
        let db = StateDb::open_in_memory().unwrap();
        let remote = node("node-a", "a.txt", b"remote");
        // Seed a local mode and synced row.
        db.upsert_node(&NodeRow {
            local_path: "a.txt".to_owned(),
            node_uid: "node-a".to_owned(),
            parent_uid: Some("root".to_owned()),
            name: "a.txt".to_owned(),
            kind: StateNodeKind::File,
            size: Some(6),
            sha1: Some("old-sha".to_owned()),
            mtime: Some(1),
            mode: Some(0o600),
            sync_state: SyncState::Synced,
            pinned: false,
            synced_sha1: Some("old-sha".to_owned()),
        })
        .unwrap();

        let mode = begin(&db, "a.txt", "node-a", Some(&remote)).unwrap();
        assert_eq!(mode, Some(0o600));
        assert_eq!(
            db.node_by_path("a.txt").unwrap().unwrap().sync_state,
            SyncState::Downloading
        );

        let event = finalize(&db, "a.txt", "node-a", Some(&remote), remote.mtime, mode).unwrap();
        assert_eq!(
            event,
            DownloadEvent::Downloaded {
                rel: "a.txt".to_owned()
            }
        );
        let row = db.node_by_path("a.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Synced);
        assert_eq!(row.mode, Some(0o600));
        assert_eq!(row.size, remote.size);
        assert_eq!(row.sha1, remote.sha1);
        assert_eq!(row.synced_sha1, remote.sha1);
        assert_eq!(row.mtime, remote.mtime);
    }

    #[test]
    fn begin_creates_a_downloading_row_for_a_new_remote_file() {
        let db = StateDb::open_in_memory().unwrap();
        let remote = node("node-new", "new.txt", b"x");
        assert_eq!(
            begin(&db, "new.txt", "node-new", Some(&remote)).unwrap(),
            None
        );
        let row = db.node_by_path("new.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Downloading);
        assert_eq!(row.synced_sha1, remote.sha1);
        assert_eq!(row.mode, None);
    }

    #[test]
    fn begin_does_not_downgrade_dirty_local_work() {
        let db = StateDb::open_in_memory().unwrap();
        let remote = node("node-a", "a.txt", b"remote");
        db.upsert_node(&NodeRow {
            local_path: "a.txt".to_owned(),
            node_uid: "node-a".to_owned(),
            parent_uid: None,
            name: "a.txt".to_owned(),
            kind: StateNodeKind::File,
            size: Some(1),
            sha1: None,
            mtime: None,
            mode: None,
            sync_state: SyncState::Dirty,
            pinned: false,
            synced_sha1: None,
        })
        .unwrap();
        begin(&db, "a.txt", "node-a", Some(&remote)).unwrap();
        assert_eq!(
            db.node_by_path("a.txt").unwrap().unwrap().sync_state,
            SyncState::Dirty
        );
    }

    #[test]
    fn failure_bookkeeping_increments_and_backs_off_exponentially() {
        let db = StateDb::open_in_memory().unwrap();
        let remote = node("node-a", "a.txt", b"remote");
        begin(&db, "a.txt", "node-a", Some(&remote)).unwrap();

        let first = record_failure(&db, "a.txt", "boom", Duration::from_secs(1)).unwrap();
        assert_eq!(first.retry_count, 1);
        assert_eq!(first.backoff, Duration::from_secs(1));
        let row = db.node_by_path("a.txt").unwrap().unwrap();
        assert_eq!(row.sync_state, SyncState::Downloading);
        assert_eq!(db.upload_error("a.txt").unwrap().as_deref(), Some("boom"));

        let second = record_failure(&db, "a.txt", "boom again", Duration::from_secs(1)).unwrap();
        assert_eq!(second.retry_count, 2);
        assert_eq!(second.backoff, Duration::from_secs(2));
    }

    #[test]
    fn failure_disposition_matches_the_go_download_branches() {
        use crate::sidecar::{ERR_CODE_AUTH_REQUIRED, ERR_CODE_RATE_LIMITED};
        assert_eq!(
            classify_failure(&TransferFailure::remote(
                ERR_CODE_AUTH_REQUIRED,
                "sign in",
                false,
                None
            )),
            FailureDisposition::SignInRequired {
                code: ERR_CODE_AUTH_REQUIRED,
                message: "sign in".to_owned(),
            }
        );
        assert_eq!(
            classify_failure(&TransferFailure::connection_lost("gone")),
            FailureDisposition::Aborted {
                message: "gone".to_owned(),
                connection_lost: true,
            }
        );
        assert_eq!(
            classify_failure(&TransferFailure::remote(
                ERR_CODE_RATE_LIMITED,
                "slow",
                true,
                Some(Duration::from_secs(2))
            )),
            FailureDisposition::Retry {
                detail: "rpc error 1003: slow".to_owned(),
            }
        );
    }

    #[test]
    fn recovery_lists_only_downloading_rows_in_path_order() {
        let db = StateDb::open_in_memory().unwrap();
        for (rel, state) in [
            ("b.txt", SyncState::Downloading),
            ("a.txt", SyncState::Downloading),
            ("c.txt", SyncState::Synced),
        ] {
            db.upsert_node(&NodeRow {
                local_path: rel.to_owned(),
                node_uid: format!("node-{rel}"),
                parent_uid: None,
                name: rel.to_owned(),
                kind: StateNodeKind::File,
                size: None,
                sha1: None,
                mtime: None,
                mode: None,
                sync_state: state,
                pinned: false,
                synced_sha1: None,
            })
            .unwrap();
        }
        let plan = recovery_plan(&db).unwrap();
        assert_eq!(
            plan,
            vec![
                RecoveryDownload {
                    rel: "a.txt".to_owned(),
                    node_uid: "node-a.txt".to_owned(),
                },
                RecoveryDownload {
                    rel: "b.txt".to_owned(),
                    node_uid: "node-b.txt".to_owned(),
                },
            ]
        );
    }

    #[test]
    fn sweep_removes_only_transfer_temps_recursively() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("docs/nested")).unwrap();
        fs::write(
            dir.path()
                .join(".pds-0123456789abcdef0123456789abcdef01234567.pds-part"),
            b"stale",
        )
        .unwrap();
        fs::write(
            dir.path()
                .join("docs/nested/.pds-abcdef0123456789abcdef0123456789abcdef01.pds-part"),
            b"stale",
        )
        .unwrap();
        fs::write(dir.path().join("docs/not-a-temp.pds-part.md"), b"keep").unwrap();
        fs::write(dir.path().join("docs/report.pds-part.bak"), b"keep").unwrap();
        fs::write(dir.path().join("docs/user.pds-part"), b"go removes suffix").unwrap();

        assert_eq!(sweep_part_temps(dir.path()), 2);
        assert!(
            !dir.path()
                .join(".pds-0123456789abcdef0123456789abcdef01234567.pds-part")
                .exists()
        );
        assert!(
            !dir.path()
                .join("docs/nested/.pds-abcdef0123456789abcdef0123456789abcdef01.pds-part")
                .exists()
        );
        assert!(dir.path().join("docs/user.pds-part").exists());
        assert!(dir.path().join("docs/not-a-temp.pds-part.md").exists());
        assert!(dir.path().join("docs/report.pds-part.bak").exists());
    }

    #[test]
    fn event_vocabulary_matches_activity_kinds() {
        let event = DownloadEvent::Downloaded {
            rel: "a.txt".to_owned(),
        };
        assert_eq!(event.activity_kind(), "downloaded");
        assert_eq!(event.activity_path(), "a.txt");
        assert_eq!(event.activity_detail(), "");
        assert_eq!(
            DownloadEvent::SidecarUnavailable {
                detail: "gone".to_owned()
            }
            .activity_kind(),
            "sidecar-unavailable"
        );
    }
}
