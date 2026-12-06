//! SQLite state database ownership and schema.
//!
//! The Go engine (`engine-go/internal/db`) is the compatibility specification:
//! both engines open the same `state.db`, apply the same additive migration
//! order, and use the same WAL/busy-timeout PRAGMAs. Rust uses `rusqlite` with
//! bundled SQLite.
//!
//! Ownership model: one [`StateDb`] owns exactly one connection. Blocking
//! SQLite calls are serialized behind a mutex (mirroring the Go engine's
//! mutex) and are expected to run on a dedicated blocking thread or bounded
//! blocking task, never on an async worker with a lock held across `.await`.

use rusqlite::Connection;
use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use thiserror::Error;

/// State-layer error (SQLite, filesystem, or a corrupt row).
#[derive(Debug, Error)]
pub enum StateError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("state I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("corrupt state: {0}")]
    Corrupt(String),
}

/// Result alias for state operations.
pub type Result<T> = std::result::Result<T, StateError>;

/// Node kinds as stored in the `kind` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeKind {
    File,
    Folder,
}

impl NodeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            NodeKind::File => "file",
            NodeKind::Folder => "folder",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "file" => Some(NodeKind::File),
            "folder" => Some(NodeKind::Folder),
            _ => None,
        }
    }
}

impl fmt::Display for NodeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sync state of a node row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncState {
    Synced,
    Dirty,
    Uploading,
    Downloading,
}

impl SyncState {
    pub fn as_str(self) -> &'static str {
        match self {
            SyncState::Synced => "synced",
            SyncState::Dirty => "dirty",
            SyncState::Uploading => "uploading",
            SyncState::Downloading => "downloading",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "synced" => Some(SyncState::Synced),
            "dirty" => Some(SyncState::Dirty),
            "uploading" => Some(SyncState::Uploading),
            "downloading" => Some(SyncState::Downloading),
            _ => None,
        }
    }
}

impl fmt::Display for SyncState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One row of the `nodes` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRow {
    /// Root-relative, `/`-separated. The root itself is not stored.
    pub local_path: String,
    pub node_uid: String,
    pub parent_uid: Option<String>,
    pub name: String,
    pub kind: NodeKind,
    pub size: Option<i64>,
    pub sha1: Option<String>,
    pub mtime: Option<i64>,
    /// Local POSIX permission bits (0o777 mask), never uploaded.
    pub mode: Option<u32>,
    pub sync_state: SyncState,
    pub pinned: bool,
    /// Remote head SHA-1 as of the last completed sync, used as the upload
    /// precondition for revision writes.
    pub synced_sha1: Option<String>,
}

impl NodeRow {
    pub fn is_file(&self) -> bool {
        self.kind == NodeKind::File
    }
}

/// A pending local delete (offline or guard-blocked) to drain remotely.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tombstone {
    pub local_path: String,
    pub node_uid: String,
    pub deleted_at: i64,
}

/// One row of the `transfers` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transfer {
    pub transfer_id: String,
    /// `"upload"` or `"download"`.
    pub kind: String,
    pub local_path: Option<String>,
    pub node_uid: Option<String>,
    pub bytes: i64,
    pub total: Option<i64>,
    pub state: String,
    pub error: Option<String>,
    pub updated_at: i64,
}

/// One entry of an all-or-nothing re-key batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Move {
    pub old: String,
    pub row: NodeRow,
}

/// One terminally errored node with its recorded error text (Inbox producer).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErroredUpload {
    pub local_path: String,
    pub error: String,
}

/// Exact schema shared with the Go engine. Kept byte-for-byte equivalent in
/// semantics; column order matters for `PRAGMA table_info`.
pub const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS nodes (
    local_path TEXT PRIMARY KEY,
    node_uid   TEXT NOT NULL UNIQUE,
    parent_uid TEXT,
    name       TEXT NOT NULL,
    kind       TEXT NOT NULL CHECK (kind IN ('file','folder')),
    size       INTEGER,
    sha1       TEXT,
    mtime      INTEGER,
    mode       INTEGER,
    sync_state TEXT NOT NULL CHECK (sync_state IN ('synced','dirty','uploading','downloading')),
    pinned     INTEGER NOT NULL DEFAULT 0,
    synced_sha1 TEXT,
    retry_count INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    remote_conflicted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS tombstones (
    local_path TEXT PRIMARY KEY,
    node_uid   TEXT NOT NULL,
    deleted_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS transfers (
    transfer_id TEXT PRIMARY KEY,
    kind        TEXT NOT NULL CHECK (kind IN ('upload','download')),
    local_path  TEXT,
    node_uid    TEXT,
    bytes       INTEGER NOT NULL DEFAULT 0,
    total       INTEGER,
    state       TEXT NOT NULL,
    error       TEXT,
    updated_at  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS event_cursor (
    scope_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"#;

pub(crate) const NODE_COLUMNS: &str =
    "local_path,node_uid,parent_uid,name,kind,size,sha1,mtime,sync_state,pinned,synced_sha1,mode";

/// The state database. One owned connection, serialized by a mutex.
///
/// Cloning shares the same connection: every clone serializes on the same
/// mutex, so the actor composite can keep a handle for remote-event workflows
/// while [`crate::engine::bootstrap::LocalEngine`] owns another.
#[derive(Clone)]
pub struct StateDb {
    conn: Arc<Mutex<Connection>>,
    path: Option<PathBuf>,
}

impl fmt::Debug for StateDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateDb").field("path", &self.path).finish()
    }
}

impl StateDb {
    /// Opens (creating if needed) the state DB at `path` in WAL mode.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(&path)?;
        configure_file_connection(&conn)?;
        conn.execute_batch(SCHEMA)?;
        crate::state::migrations::apply(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            path: Some(path),
        })
    }

    /// Opens an in-memory DB (tests).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(SCHEMA)?;
        crate::state::migrations::apply(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            path: None,
        })
    }

    /// Path of the backing file, if this is not an in-memory DB.
    #[allow(dead_code)]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Closes the connection explicitly. Dropping the value also closes it.
    #[allow(dead_code)]
    pub fn close(self) {}

    pub(crate) fn lock(&self) -> MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Applies the file-backed PRAGMAs in the exact Go order.
fn configure_file_connection(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch("PRAGMA journal_mode=WAL;")?;
    // A mode-switch/sign-out restart reopens the file immediately; without a
    // busy timeout the new connection races the dying one out of the WAL.
    conn.execute_batch("PRAGMA busy_timeout = 5000;")?;
    Ok(())
}

/// Builds the legacy subtree pattern (`rel || '/%'`, with `%` in the prefix
/// doubled). Kept for callers that still pass a pattern to
/// [`StateDb::nodes_under`]; new code should call
/// [`StateDb::nodes_under_rel`] directly.
///
/// The pattern is *decoded* rather than handed to SQLite `LIKE`: `LIKE` is
/// case-insensitive for ASCII and treats `%`/`_` as wildcards, which made a
/// subtree delete/rekey/rename reach case-differing siblings or names that
/// merely contain those characters.
#[allow(dead_code)]
pub fn like_under(rel: &str) -> String {
    format!("{}/%", rel.replace('%', "%%"))
}

/// Recovers the literal relative directory from a legacy subtree pattern
/// produced by [`like_under`] (or the engine's private copies of it).
///
/// The only transformation those helpers apply is doubling `%` in the prefix
/// and appending `/%`. Nothing else is escaped, so `_`, `\`, and case are
/// already literal and must stay that way.
pub(crate) fn subtree_rel_from_pattern(pattern: &str) -> String {
    let escaped = pattern.strip_suffix("/%").unwrap_or(pattern);
    escaped.replace("%%", "%")
}

/// Reports whether `path` opens as a readable SQLite database. Used to guard
/// legacy state adoption: the original is dropped only once the copy opens.
pub fn verify_file(path: impl AsRef<Path>) -> bool {
    match Connection::open(path) {
        Ok(conn) => conn
            .query_row("SELECT count(*) FROM sqlite_master", [], |row| {
                row.get::<_, i64>(0)
            })
            .map(|count| count >= 0)
            .unwrap_or(false),
        Err(_) => false,
    }
}

/// Reads the `nodes` column set from `PRAGMA table_info`.
pub(crate) fn table_columns(conn: &Connection, table: &str) -> rusqlite::Result<HashSet<String>> {
    let mut statement = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = statement.query([])?;
    let mut columns = HashSet::new();
    while let Some(row) = rows.next()? {
        columns.insert(row.get::<_, String>(1)?);
    }
    Ok(columns)
}

/// Reads one node row. Panics only on schema drift, never on valid DB data.
pub(crate) fn scan_node(row: &rusqlite::Row<'_>) -> Result<NodeRow> {
    let local_path: String = row.get(0)?;
    let node_uid: String = row.get(1)?;
    let parent_uid: Option<String> = row.get(2)?;
    let name: String = row.get(3)?;
    let kind: String = row.get(4)?;
    let size: Option<i64> = row.get(5)?;
    let sha1: Option<String> = row.get(6)?;
    let mtime: Option<i64> = row.get(7)?;
    let sync_state: String = row.get(8)?;
    let pinned: i64 = row.get(9)?;
    let synced_sha1: Option<String> = row.get(10)?;
    let mode: Option<i64> = row.get(11)?;
    Ok(NodeRow {
        local_path,
        node_uid,
        parent_uid,
        name,
        kind: NodeKind::parse(&kind)
            .ok_or_else(|| StateError::Corrupt(format!("bad node kind {kind:?}")))?,
        size,
        sha1,
        mtime,
        mode: mode.map(|m| m as u32),
        sync_state: SyncState::parse(&sync_state)
            .ok_or_else(|| StateError::Corrupt(format!("bad sync_state {sync_state:?}")))?,
        pinned: pinned != 0,
        synced_sha1,
    })
}
