//! Representative queries used by the engine actor.
//!
//! Column lists, ordering, `INSERT OR REPLACE`, non-clobbering upserts, and
//! transaction boundaries mirror `engine-go/internal/db` exactly. Only the
//! caller-visible behavior matters here; callers must not rely on SQL text.

use crate::state::db::{
    ErroredUpload, Move, NODE_COLUMNS, NodeRow, Result, StateDb, SyncState, Tombstone, Transfer,
    scan_node,
};
use rusqlite::{OptionalExtension, params};

const INSERT_NODE: &str = "INSERT INTO nodes (local_path, node_uid, parent_uid, name, kind, size, sha1, mtime, sync_state, pinned, synced_sha1, mode)
     VALUES (?,?,?,?,?,?,?,?,?,?,?,?)";

impl StateDb {
    // ---- nodes ----

    /// Inserts or updates a node row keyed by `local_path`.
    ///
    /// Retry/failure columns (`retry_count`, `last_error`,
    /// `remote_conflicted`) are deliberately untouched so row rewrites never
    /// clobber them.
    pub fn upsert_node(&self, row: &NodeRow) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO nodes (local_path, node_uid, parent_uid, name, kind, size, sha1, mtime, sync_state, pinned, synced_sha1, mode)
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(local_path) DO UPDATE SET
               node_uid=excluded.node_uid, parent_uid=excluded.parent_uid, name=excluded.name,
               kind=excluded.kind, size=excluded.size, sha1=excluded.sha1, mtime=excluded.mtime,
               sync_state=excluded.sync_state, pinned=excluded.pinned, synced_sha1=excluded.synced_sha1,
               mode=excluded.mode",
            params![
                row.local_path,
                row.node_uid,
                row.parent_uid,
                row.name,
                row.kind.as_str(),
                row.size,
                row.sha1,
                row.mtime,
                row.sync_state.as_str(),
                row.pinned as i64,
                row.synced_sha1,
                row.mode.map(i64::from),
            ],
        )?;
        Ok(())
    }

    /// Looks a node row up by root-relative path.
    pub fn node_by_path(&self, local_path: &str) -> Result<Option<NodeRow>> {
        let conn = self.lock();
        node_where(&conn, "local_path=?", local_path)
    }

    /// Looks a node row up by remote node UID.
    pub fn node_by_uid(&self, node_uid: &str) -> Result<Option<NodeRow>> {
        let conn = self.lock();
        node_where(&conn, "node_uid=?", node_uid)
    }

    /// Deletes one node row.
    pub fn remove_node(&self, local_path: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute("DELETE FROM nodes WHERE local_path=?", params![local_path])?;
        Ok(())
    }

    /// All-or-nothing re-key of node rows.
    ///
    /// Every old path is deleted before any destination is inserted, inside
    /// one transaction, so a conflicting destination rolls everything back.
    pub fn rekey(&self, moves: &[Move]) -> Result<()> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        for item in moves {
            tx.execute("DELETE FROM nodes WHERE local_path=?", params![item.old])?;
        }
        for item in moves {
            tx.execute(
                INSERT_NODE,
                params![
                    item.row.local_path,
                    item.row.node_uid,
                    item.row.parent_uid,
                    item.row.name,
                    item.row.kind.as_str(),
                    item.row.size,
                    item.row.sha1,
                    item.row.mtime,
                    item.row.sync_state.as_str(),
                    item.row.pinned as i64,
                    item.row.synced_sha1,
                    item.row.mode.map(i64::from),
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Updates the sync state of one row.
    #[allow(dead_code)]
    pub fn set_sync_state(&self, local_path: &str, state: SyncState) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE nodes SET sync_state=? WHERE local_path=?",
            params![state.as_str(), local_path],
        )?;
        Ok(())
    }

    /// Sets the pin flag for one row.
    pub fn set_pinned(&self, local_path: &str, pinned: bool) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE nodes SET pinned=? WHERE local_path=?",
            params![pinned as i64, local_path],
        )?;
        Ok(())
    }

    /// Sets the pin flag for `rel` and every path below it.
    ///
    /// The subtree comparison is byte-exact on the `rel/` prefix, so
    /// case-differing siblings and names containing `%`, `_`, or `\` are not
    /// touched (SQLite `LIKE` was case-insensitive and wildcard-sensitive).
    pub fn set_pinned_tree(&self, rel: &str, pinned: bool) -> Result<()> {
        let conn = self.lock();
        let lower = format!("{rel}/");
        let upper = format!("{rel}0");
        conn.execute(
            "UPDATE nodes SET pinned=? WHERE local_path=? OR (local_path >= ? AND local_path < ?)",
            params![pinned as i64, rel, lower, upper],
        )?;
        Ok(())
    }

    /// All rows in `state`, ordered by path.
    pub fn nodes_with_state(&self, state: SyncState) -> Result<Vec<NodeRow>> {
        let conn = self.lock();
        let mut statement = conn.prepare(&format!(
            "SELECT {NODE_COLUMNS} FROM nodes WHERE sync_state=? ORDER BY local_path"
        ))?;
        collect_nodes(&mut statement, params![state.as_str()])
    }

    /// Counts rows in the synced state.
    pub fn count_synced(&self) -> Result<i64> {
        let conn = self.lock();
        Ok(conn.query_row(
            "SELECT COUNT(*) FROM nodes WHERE sync_state='synced'",
            [],
            |row| row.get(0),
        )?)
    }

    // ---- upload failure bookkeeping ----

    /// Increments the consecutive-failure counter and returns the new count.
    pub fn record_retryable_failure(&self, local_path: &str) -> Result<i64> {
        let conn = self.lock();
        conn.execute(
            "UPDATE nodes SET retry_count = retry_count + 1 WHERE local_path=?",
            params![local_path],
        )?;
        Ok(conn.query_row(
            "SELECT retry_count FROM nodes WHERE local_path=?",
            params![local_path],
            |row| row.get::<_, i64>(0),
        )?)
    }

    /// Marks a node terminally errored (surfaced in the Inbox).
    pub fn mark_upload_errored(&self, local_path: &str, error: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE nodes SET last_error=? WHERE local_path=?",
            params![error, local_path],
        )?;
        Ok(())
    }

    /// Terminal error recorded for a path, if any.
    pub fn upload_error(&self, local_path: &str) -> Result<Option<String>> {
        let conn = self.lock();
        let value: Option<Option<String>> = conn
            .query_row(
                "SELECT last_error FROM nodes WHERE local_path=?",
                params![local_path],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value.flatten())
    }

    /// All terminally errored nodes with their error text, ordered by path.
    pub fn errored_uploads(&self) -> Result<Vec<ErroredUpload>> {
        let conn = self.lock();
        let mut statement = conn.prepare(
            "SELECT local_path, last_error FROM nodes \
             WHERE last_error IS NOT NULL ORDER BY local_path",
        )?;
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(ErroredUpload {
                local_path: row.get(0)?,
                error: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
            });
        }
        Ok(out)
    }

    /// Paths of all terminally errored nodes.
    pub fn errored_paths(&self) -> Result<Vec<String>> {
        let conn = self.lock();
        let mut statement =
            conn.prepare("SELECT local_path FROM nodes WHERE last_error IS NOT NULL")?;
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(row.get(0)?);
        }
        Ok(out)
    }

    /// Counts terminally errored nodes.
    pub fn count_errored(&self) -> Result<i64> {
        let conn = self.lock();
        Ok(conn.query_row(
            "SELECT COUNT(*) FROM nodes WHERE last_error IS NOT NULL",
            [],
            |row| row.get(0),
        )?)
    }

    /// Resets failure state (successful upload or a fresh local edit).
    pub fn clear_upload_failures(&self, local_path: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE nodes SET retry_count=0, last_error=NULL WHERE local_path=?",
            params![local_path],
        )?;
        Ok(())
    }

    // ---- remote-conflict parking ----

    /// Sets or clears the stale-base conflict-parking flag.
    pub fn set_remote_conflicted(&self, local_path: &str, on: bool) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "UPDATE nodes SET remote_conflicted=? WHERE local_path=?",
            params![on as i64, local_path],
        )?;
        Ok(())
    }

    /// Reads the conflict-parking flag (false for unknown paths).
    pub fn is_remote_conflicted(&self, local_path: &str) -> Result<bool> {
        let conn = self.lock();
        let value: Option<Option<i64>> = conn
            .query_row(
                "SELECT remote_conflicted FROM nodes WHERE local_path=?",
                params![local_path],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value.flatten().map(|v| v != 0).unwrap_or(false))
    }

    /// All parked-conflict paths.
    pub fn remote_conflicted_paths(&self) -> Result<Vec<String>> {
        let conn = self.lock();
        let mut statement =
            conn.prepare("SELECT local_path FROM nodes WHERE remote_conflicted != 0")?;
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(row.get(0)?);
        }
        Ok(out)
    }

    /// Counts parked-conflict rows.
    pub fn count_remote_conflicted(&self) -> Result<i64> {
        let conn = self.lock();
        Ok(conn.query_row(
            "SELECT COUNT(*) FROM nodes WHERE remote_conflicted != 0",
            [],
            |row| row.get(0),
        )?)
    }

    /// Direct children of a node UID (remote tree walk).
    #[allow(dead_code)]
    pub fn children_of_uid(&self, node_uid: &str) -> Result<Vec<NodeRow>> {
        let conn = self.lock();
        let mut statement = conn.prepare(&format!(
            "SELECT {NODE_COLUMNS} FROM nodes WHERE parent_uid=? ORDER BY local_path"
        ))?;
        collect_nodes(&mut statement, params![node_uid])
    }

    /// All rows strictly below `rel` (exact, case-sensitive subtree).
    ///
    /// Uses a byte range on the primary-key text rather than `LIKE`: with
    /// SQLite's default `BINARY` collation, `[rel/, rel0)` is exactly the set
    /// of paths that start with `rel/`. `%`, `_`, and `\` are therefore
    /// literal, and `Dir` never matches `dir`.
    pub fn nodes_under_rel(&self, rel: &str) -> Result<Vec<NodeRow>> {
        let conn = self.lock();
        let lower = format!("{rel}/");
        let upper = format!("{rel}0");
        let mut statement = conn.prepare(&format!(
            "SELECT {NODE_COLUMNS} FROM nodes \
             WHERE local_path >= ?1 AND local_path < ?2 ORDER BY local_path"
        ))?;
        collect_nodes(&mut statement, params![lower, upper])
    }

    /// All rows below a legacy subtree pattern (`rel || '/%'`).
    ///
    /// This is the compatibility entry point for callers that build the
    /// pattern with [`crate::state::db::like_under`]. It decodes the literal
    /// prefix and delegates to [`Self::nodes_under_rel`]; SQLite never sees a
    /// `LIKE`, so wildcard and case behavior cannot leak into delete, rekey,
    /// or rename subtree selection.
    pub fn nodes_under(&self, like_pattern: &str) -> Result<Vec<NodeRow>> {
        let rel = crate::state::db::subtree_rel_from_pattern(like_pattern);
        self.nodes_under_rel(&rel)
    }

    /// Every row, unordered (VFS snapshot publication).
    pub fn all_nodes(&self) -> Result<Vec<NodeRow>> {
        let conn = self.lock();
        let mut statement = conn.prepare(&format!("SELECT {NODE_COLUMNS} FROM nodes"))?;
        collect_nodes(&mut statement, [])
    }

    // ---- tombstones ----

    /// Records a pending delete (`INSERT OR REPLACE`).
    pub fn add_tombstone(&self, tombstone: &Tombstone) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT OR REPLACE INTO tombstones (local_path, node_uid, deleted_at) VALUES (?,?,?)",
            params![
                tombstone.local_path,
                tombstone.node_uid,
                tombstone.deleted_at
            ],
        )?;
        Ok(())
    }

    /// Pending deletes, oldest first.
    pub fn tombstones(&self) -> Result<Vec<Tombstone>> {
        let conn = self.lock();
        let mut statement = conn.prepare(
            "SELECT local_path, node_uid, deleted_at FROM tombstones ORDER BY deleted_at",
        )?;
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(Tombstone {
                local_path: row.get(0)?,
                node_uid: row.get(1)?,
                deleted_at: row.get(2)?,
            });
        }
        Ok(out)
    }

    /// Removes a tombstone row.
    pub fn remove_tombstone(&self, local_path: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "DELETE FROM tombstones WHERE local_path=?",
            params![local_path],
        )?;
        Ok(())
    }

    // ---- transfers ----

    /// Inserts or updates a transfer row keyed by `transfer_id`.
    pub fn upsert_transfer(&self, transfer: &Transfer) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO transfers (transfer_id,kind,local_path,node_uid,bytes,total,state,error,updated_at)
             VALUES (?,?,?,?,?,?,?,?,?)
             ON CONFLICT(transfer_id) DO UPDATE SET
               bytes=excluded.bytes, state=excluded.state, error=excluded.error, updated_at=excluded.updated_at",
            params![
                transfer.transfer_id,
                transfer.kind,
                transfer.local_path,
                transfer.node_uid,
                transfer.bytes,
                transfer.total,
                transfer.state,
                transfer.error,
                transfer.updated_at,
            ],
        )?;
        Ok(())
    }

    // ---- event cursor ----

    /// Persists the event-stream resume token for a scope.
    pub fn set_event_cursor(&self, scope_id: &str, event_id: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT OR REPLACE INTO event_cursor (scope_id, event_id) VALUES (?,?)",
            params![scope_id, event_id],
        )?;
        Ok(())
    }

    /// Persisted resume token, if any.
    pub fn event_cursor(&self, scope_id: &str) -> Result<Option<String>> {
        let conn = self.lock();
        Ok(conn
            .query_row(
                "SELECT event_id FROM event_cursor WHERE scope_id=?",
                params![scope_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    // ---- meta ----

    /// Persists a meta key/value.
    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute(
            "INSERT OR REPLACE INTO meta (key, value) VALUES (?,?)",
            params![key, value],
        )?;
        Ok(())
    }

    /// Reads a meta value, or `None` when unset.
    pub fn meta(&self, key: &str) -> Result<Option<String>> {
        let conn = self.lock();
        Ok(conn
            .query_row("SELECT value FROM meta WHERE key=?", params![key], |row| {
                row.get(0)
            })
            .optional()?)
    }

    /// Deletes a meta key.
    pub fn remove_meta(&self, key: &str) -> Result<()> {
        let conn = self.lock();
        conn.execute("DELETE FROM meta WHERE key=?", params![key])?;
        Ok(())
    }
}

fn node_where(
    conn: &rusqlite::Connection,
    where_clause: &str,
    arg: &str,
) -> Result<Option<NodeRow>> {
    let mut statement = conn.prepare(&format!(
        "SELECT {NODE_COLUMNS} FROM nodes WHERE {where_clause}"
    ))?;
    let mut rows = statement.query(params![arg])?;
    match rows.next()? {
        Some(row) => Ok(Some(scan_node(row)?)),
        None => Ok(None),
    }
}

fn collect_nodes(
    statement: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
) -> Result<Vec<NodeRow>> {
    let mut rows = statement.query(params)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(scan_node(row)?);
    }
    Ok(out)
}
