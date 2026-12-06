//! Exact additive migration order shared with the Go engine.
//!
//! A DB created by an older build is upgraded in place. `CREATE TABLE IF NOT
//! EXISTS` already includes every current column, so each `ALTER` runs only
//! when `PRAGMA table_info(nodes)` does not report the column. Order is part
//! of the contract: `synced_sha1`, `retry_count`, `last_error`,
//! `remote_conflicted`, `mode`.

use crate::state::db::table_columns;
use rusqlite::Connection;

/// `(column, DDL)` pairs in the exact Go order.
pub(crate) const MIGRATIONS: &[(&str, &str)] = &[
    (
        "synced_sha1",
        "ALTER TABLE nodes ADD COLUMN synced_sha1 TEXT",
    ),
    (
        "retry_count",
        "ALTER TABLE nodes ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0",
    ),
    ("last_error", "ALTER TABLE nodes ADD COLUMN last_error TEXT"),
    (
        "remote_conflicted",
        "ALTER TABLE nodes ADD COLUMN remote_conflicted INTEGER NOT NULL DEFAULT 0",
    ),
    ("mode", "ALTER TABLE nodes ADD COLUMN mode INTEGER"),
];

/// Applies missing columns in order. Idempotent.
pub(crate) fn apply(conn: &Connection) -> rusqlite::Result<()> {
    let columns = table_columns(conn, "nodes")?;
    for (column, ddl) in MIGRATIONS {
        if !columns.contains(*column) {
            conn.execute_batch(ddl)?;
        }
    }
    Ok(())
}
