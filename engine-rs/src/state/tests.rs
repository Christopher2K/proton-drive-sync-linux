//! State-layer tests: schema-fixture consumer, migration order, and the
//! representative query battery ported from `engine-go/internal/db/db_test.go`.

use crate::state::db::{NodeKind, NodeRow, StateDb, SyncState, Tombstone, Transfer};
use crate::state::migrations;
use rusqlite::{Connection, params};
use serde_json::Value;
use std::path::{Path, PathBuf};

fn fixture_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testkit")
        .join("fixtures")
        .join(relative)
}

fn load_fixture(relative: &str) -> Value {
    let path = fixture_path(relative);
    let data = std::fs::read(&path)
        .unwrap_or_else(|error| panic!("read fixture {}: {error}", path.display()));
    serde_json::from_slice(&data)
        .unwrap_or_else(|error| panic!("decode fixture {}: {error}", path.display()))
}

fn row(local_path: &str, uid: &str) -> NodeRow {
    NodeRow {
        local_path: local_path.to_owned(),
        node_uid: uid.to_owned(),
        parent_uid: Some("root".to_owned()),
        name: local_path.to_owned(),
        kind: NodeKind::File,
        size: None,
        sha1: None,
        mtime: None,
        mode: None,
        sync_state: SyncState::Synced,
        pinned: false,
        synced_sha1: None,
    }
}

fn memory_db() -> StateDb {
    StateDb::open_in_memory().expect("open in-memory state DB")
}

#[test]
fn state_db_is_send_and_sync_for_the_actor() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<StateDb>();
    assert_send_sync::<crate::state::RootLock>();
}

// ---------------------------------------------------------------------------
// Shared schema fixture
// ---------------------------------------------------------------------------

#[test]
fn schema_fixture_matches_runtime_tables_columns_and_pragmas() {
    let fixture = load_fixture("state/schema.json");
    assert_eq!(fixture["format"], "pds-fixture/v1");
    assert_eq!(fixture["kind"], "state-schema");

    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("state.db");
    let db = StateDb::open(&path).expect("open file DB");
    let conn = db.lock();

    let journal_mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .expect("journal_mode");
    assert_eq!(journal_mode.to_lowercase(), "wal");
    let busy_timeout: i64 = conn
        .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
        .expect("busy_timeout");
    assert_eq!(busy_timeout, 5000);

    // The fixture declares the same PRAGMAs in order.
    let pragmas = fixture["pragmas"].as_array().expect("pragmas");
    assert_eq!(pragmas.len(), 2);
    assert_eq!(pragmas[0]["name"], "journal_mode");
    assert_eq!(pragmas[0]["value"], "WAL");
    assert_eq!(pragmas[1]["name"], "busy_timeout");
    assert_eq!(pragmas[1]["value"], 5000);

    for table in fixture["tables"].as_array().expect("tables") {
        let name = table["name"].as_str().expect("table name");
        let actual = table_info(&conn, name);
        let expected = table["columns"].as_array().expect("columns");
        assert_eq!(
            actual.len(),
            expected.len(),
            "{name}: column count mismatch (runtime {actual:?})"
        );
        for (index, column) in expected.iter().enumerate() {
            let actual = &actual[index];
            assert_eq!(
                actual.name,
                column["name"].as_str().unwrap(),
                "{name} column {index}"
            );
            assert_eq!(
                actual.type_name,
                column["type"].as_str().unwrap(),
                "{name}.{}",
                actual.name
            );
            assert_eq!(
                actual.not_null,
                column["not_null"].as_bool().unwrap(),
                "{name}.{} not_null",
                actual.name
            );
            assert_eq!(
                actual.pk,
                column["pk"].as_bool().unwrap(),
                "{name}.{} primary key",
                actual.name
            );
            let expected_default = match &column["default"] {
                Value::Null => None,
                Value::String(value) => Some(value.clone()),
                other => Some(other.to_string()),
            };
            assert_eq!(
                actual.default, expected_default,
                "{name}.{} default",
                actual.name
            );

            let primary = table["primary_key"].as_array().expect("primary_key");
            let is_declared_pk = primary.iter().any(|v| v.as_str() == Some(&actual.name));
            assert_eq!(
                actual.pk, is_declared_pk,
                "{name}.{} pk declaration",
                actual.name
            );
        }

        for unique in table["unique"].as_array().expect("unique") {
            let columns: Vec<&str> = unique
                .as_array()
                .expect("unique columns")
                .iter()
                .map(|value| value.as_str().expect("unique column"))
                .collect();
            assert!(
                has_unique_index(&conn, name, &columns),
                "{name}: missing UNIQUE index over {columns:?}"
            );
        }
    }

    // Enum columns are frozen by the fixture.
    let kinds: Vec<&str> = fixture["node_kinds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["file", "folder"]);
    let states: Vec<&str> = fixture["sync_states"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(states, ["synced", "dirty", "uploading", "downloading"]);
    let transfer_kinds: Vec<&str> = fixture["transfer_kinds"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(transfer_kinds, ["upload", "download"]);

    // CHECK constraints reject values outside the frozen vocabularies.
    assert!(insert_kind(&conn, "bogus", "synced").is_err());
    assert!(insert_kind(&conn, "file", "bogus").is_err());
    assert!(insert_transfer_kind(&conn, "bogus").is_err());
    assert!(insert_kind(&conn, "file", "synced").is_ok());
    assert!(insert_transfer_kind(&conn, "upload").is_ok());
}

#[derive(Debug)]
struct ColumnInfo {
    name: String,
    type_name: String,
    not_null: bool,
    default: Option<String>,
    pk: bool,
}

fn table_info(conn: &Connection, table: &str) -> Vec<ColumnInfo> {
    let mut statement = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .expect("prepare table_info");
    let mut rows = statement.query([]).expect("query table_info");
    let mut out = Vec::new();
    while let Some(row) = rows.next().expect("table_info row") {
        out.push(ColumnInfo {
            name: row.get(1).unwrap(),
            type_name: row.get(2).unwrap(),
            not_null: row.get::<_, i64>(3).unwrap() != 0,
            default: row.get(4).unwrap(),
            pk: row.get::<_, i64>(5).unwrap() != 0,
        });
    }
    out
}

fn has_unique_index(conn: &Connection, table: &str, columns: &[&str]) -> bool {
    let mut statement = conn
        .prepare(&format!("PRAGMA index_list({table})"))
        .expect("prepare index_list");
    let mut rows = statement.query([]).expect("query index_list");
    while let Some(row) = rows.next().expect("index_list row") {
        let unique: i64 = row.get(2).unwrap();
        let origin: String = row.get(3).unwrap();
        let index_name: String = row.get(1).unwrap();
        if unique == 0 || origin != "u" {
            continue;
        }
        let mut info = conn
            .prepare(&format!("PRAGMA index_info({index_name})"))
            .expect("prepare index_info");
        let mut info_rows = info.query([]).expect("query index_info");
        let mut found = Vec::new();
        while let Some(info_row) = info_rows.next().expect("index_info row") {
            found.push(info_row.get::<_, String>(2).unwrap());
        }
        if found.iter().map(String::as_str).eq(columns.iter().copied()) {
            return true;
        }
    }
    false
}

fn insert_kind(conn: &Connection, kind: &str, state: &str) -> rusqlite::Result<usize> {
    conn.execute(
        "INSERT INTO nodes (local_path, node_uid, name, kind, sync_state) VALUES (?,?,?,?,?)",
        params![
            format!("{kind}-{state}"),
            format!("uid-{kind}-{state}"),
            "n",
            kind,
            state
        ],
    )
}

fn insert_transfer_kind(conn: &Connection, kind: &str) -> rusqlite::Result<usize> {
    conn.execute(
        "INSERT INTO transfers (transfer_id, kind, state, updated_at) VALUES (?,?,?,?)",
        params![format!("t-{kind}"), kind, "running", 1],
    )
}

#[test]
fn schema_fixture_meta_keys_are_stable_and_writable() {
    let fixture = load_fixture("state/schema.json");
    let keys: Vec<&str> = fixture["meta_keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value["key"].as_str().unwrap())
        .collect();
    assert_eq!(
        keys,
        [
            "sync_mode",
            "cache_cap_bytes",
            "root_uid",
            "initial_sync_done",
            "materialized_for_mirror",
            "guard_paused",
        ]
    );

    let db = memory_db();
    for key in keys {
        db.set_meta(key, "probe").expect("write meta key");
        assert_eq!(db.meta(key).unwrap().as_deref(), Some("probe"));
        db.remove_meta(key).expect("remove meta key");
        assert_eq!(db.meta(key).unwrap(), None);
    }
}

#[test]
fn migrations_apply_in_exact_order_and_preserve_rows() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("state.db");
    // A pre-migration DB created by an older build.
    {
        let conn = Connection::open(&path).expect("legacy DB");
        conn.execute_batch(
            "CREATE TABLE nodes (
                local_path TEXT PRIMARY KEY,
                node_uid   TEXT NOT NULL UNIQUE,
                parent_uid TEXT,
                name       TEXT NOT NULL,
                kind       TEXT NOT NULL CHECK (kind IN ('file','folder')),
                size       INTEGER,
                sha1       TEXT,
                mtime      INTEGER,
                sync_state TEXT NOT NULL CHECK (sync_state IN ('synced','dirty','uploading','downloading')),
                pinned     INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE tombstones (local_path TEXT PRIMARY KEY, node_uid TEXT NOT NULL, deleted_at INTEGER NOT NULL);
            CREATE TABLE transfers (transfer_id TEXT PRIMARY KEY, kind TEXT NOT NULL, local_path TEXT, node_uid TEXT, bytes INTEGER NOT NULL DEFAULT 0, total INTEGER, state TEXT NOT NULL, error TEXT, updated_at INTEGER NOT NULL);
            CREATE TABLE event_cursor (scope_id TEXT PRIMARY KEY, event_id TEXT NOT NULL);
            CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            INSERT INTO nodes (local_path, node_uid, name, kind, sync_state)
              VALUES ('legacy.txt','uid-legacy','legacy.txt','file','synced');",
        )
        .expect("legacy schema");
    }

    let db = StateDb::open(&path).expect("open legacy DB");
    {
        let conn = db.lock();
        let columns = table_info(&conn, "nodes");
        let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
        let appended = &names[names.len() - migrations::MIGRATIONS.len()..];
        let expected: Vec<&str> = migrations::MIGRATIONS
            .iter()
            .map(|(name, _)| *name)
            .collect();
        assert_eq!(appended, expected.as_slice(), "migration order drifted");

        let defaults: Vec<(String, Option<String>)> = columns
            .iter()
            .filter(|column| expected.contains(&column.name.as_str()))
            .map(|column| (column.name.clone(), column.default.clone()))
            .collect();
        assert_eq!(
            defaults,
            vec![
                ("synced_sha1".to_owned(), None),
                ("retry_count".to_owned(), Some("0".to_owned())),
                ("last_error".to_owned(), None),
                ("remote_conflicted".to_owned(), Some("0".to_owned())),
                ("mode".to_owned(), None),
            ]
        );
    }
    let legacy = db.node_by_path("legacy.txt").unwrap().expect("legacy row");
    assert_eq!(legacy.node_uid, "uid-legacy");
    assert_eq!(legacy.sync_state, SyncState::Synced);
    // Fresh defaults on the migrated row.
    assert_eq!(db.record_retryable_failure("legacy.txt").unwrap(), 1);
    assert!(!db.is_remote_conflicted("legacy.txt").unwrap());
    drop(db);

    // Re-opening is idempotent (no duplicate-column error) and the failure
    // bookkeeping persisted.
    let reopened = StateDb::open(&path).expect("reopen migrated DB");
    assert_eq!(reopened.record_retryable_failure("legacy.txt").unwrap(), 2);
    assert_eq!(table_info(&reopened.lock(), "nodes").len(), 15);
}

// ---------------------------------------------------------------------------
// Query battery (ported from engine-go/internal/db/db_test.go)
// ---------------------------------------------------------------------------

#[test]
fn rekey_nodes_is_all_or_nothing() {
    let db = memory_db();
    db.upsert_node(&row("a.txt", "uid-a")).unwrap();
    db.upsert_node(&row("b.txt", "uid-b")).unwrap();

    let bad = vec![
        crate::state::Move {
            old: "a.txt".to_owned(),
            row: row("dest.txt", "uid-a"),
        },
        crate::state::Move {
            old: "b.txt".to_owned(),
            row: row("dest.txt", "uid-b"),
        },
    ];
    assert!(db.rekey(&bad).is_err());
    assert!(db.node_by_path("a.txt").unwrap().is_some());
    assert!(db.node_by_path("b.txt").unwrap().is_some());
    assert!(db.node_by_path("dest.txt").unwrap().is_none());

    let good = vec![
        crate::state::Move {
            old: "a.txt".to_owned(),
            row: row("c.txt", "uid-a"),
        },
        crate::state::Move {
            old: "b.txt".to_owned(),
            row: row("d.txt", "uid-b"),
        },
    ];
    db.rekey(&good).unwrap();
    assert!(db.node_by_path("a.txt").unwrap().is_none());
    assert!(db.node_by_path("b.txt").unwrap().is_none());
    assert_eq!(db.node_by_path("c.txt").unwrap().unwrap().node_uid, "uid-a");
    assert_eq!(db.node_by_path("d.txt").unwrap().unwrap().node_uid, "uid-b");
}

#[test]
fn node_crud_and_lookups() {
    let db = memory_db();
    let mut first = row("docs/report.pdf", "uid-1");
    first.size = Some(1024);
    first.mtime = Some(1_731_000_000);
    first.sha1 = Some("abc".to_owned());
    first.mode = Some(0o755);
    first.synced_sha1 = Some("abc".to_owned());
    db.upsert_node(&first).unwrap();

    let got = db.node_by_path("docs/report.pdf").unwrap().unwrap();
    assert_eq!(got.node_uid, "uid-1");
    assert_eq!(got.kind, NodeKind::File);
    assert_eq!(got.sync_state, SyncState::Synced);
    assert_eq!(got.size, Some(1024));
    assert_eq!(got.mode, Some(0o755));
    assert_eq!(
        db.node_by_uid("uid-1").unwrap().unwrap().local_path,
        "docs/report.pdf"
    );

    let mut updated = got.clone();
    updated.sync_state = SyncState::Dirty;
    updated.pinned = true;
    db.upsert_node(&updated).unwrap();
    let dirty = db.nodes_with_state(SyncState::Dirty).unwrap();
    assert_eq!(dirty.len(), 1);
    assert!(dirty[0].pinned);
    assert_eq!(db.count_synced().unwrap(), 0);

    db.remove_node("docs/report.pdf").unwrap();
    assert!(db.node_by_path("docs/report.pdf").unwrap().is_none());
}

#[test]
fn pins_and_tree() {
    let db = memory_db();
    for path in [
        "dir",
        "dir/a.txt",
        "dir/sub",
        "dir/sub/b.txt",
        "other/c.txt",
    ] {
        let mut item = row(path, &format!("uid-{path}"));
        if path == "dir" || path == "dir/sub" || path == "other" {
            item.kind = NodeKind::Folder;
        }
        db.upsert_node(&item).unwrap();
    }
    db.set_pinned_tree("dir", true).unwrap();
    for path in ["dir", "dir/a.txt", "dir/sub", "dir/sub/b.txt"] {
        assert!(
            db.node_by_path(path).unwrap().unwrap().pinned,
            "{path} pinned"
        );
    }
    assert!(!db.node_by_path("other/c.txt").unwrap().unwrap().pinned);
    db.set_pinned("dir/a.txt", false).unwrap();
    assert!(!db.node_by_path("dir/a.txt").unwrap().unwrap().pinned);
}

#[test]
fn failure_bookkeeping_survives_row_rewrites() {
    let db = memory_db();
    db.upsert_node(&row("f.txt", "uid-f")).unwrap();
    for want in 1..=3 {
        assert_eq!(db.record_retryable_failure("f.txt").unwrap(), want);
    }
    let mut dirty = row("f.txt", "uid-f");
    dirty.sync_state = SyncState::Dirty;
    db.upsert_node(&dirty).unwrap();
    assert_eq!(db.record_retryable_failure("f.txt").unwrap(), 4);

    db.mark_upload_errored("f.txt", "boom").unwrap();
    assert_eq!(db.upload_error("f.txt").unwrap().as_deref(), Some("boom"));
    assert_eq!(db.errored_paths().unwrap(), vec!["f.txt".to_owned()]);
    assert_eq!(db.count_errored().unwrap(), 1);
    let uploads = db.errored_uploads().unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].error, "boom");
    db.clear_upload_failures("f.txt").unwrap();
    assert_eq!(db.upload_error("f.txt").unwrap(), None);
}

#[test]
fn conflict_parking() {
    let db = memory_db();
    db.upsert_node(&row("c.txt", "uid-c")).unwrap();
    assert!(!db.is_remote_conflicted("c.txt").unwrap());
    assert!(!db.is_remote_conflicted("missing").unwrap());
    db.set_remote_conflicted("c.txt", true).unwrap();
    assert!(db.is_remote_conflicted("c.txt").unwrap());
    assert_eq!(
        db.remote_conflicted_paths().unwrap(),
        vec!["c.txt".to_owned()]
    );
    assert_eq!(db.count_remote_conflicted().unwrap(), 1);
    db.set_remote_conflicted("c.txt", false).unwrap();
    assert_eq!(db.count_remote_conflicted().unwrap(), 0);
}

#[test]
fn tombstones_transfers_cursor_and_meta() {
    let db = memory_db();
    db.add_tombstone(&Tombstone {
        local_path: "x.txt".to_owned(),
        node_uid: "uid-x".to_owned(),
        deleted_at: 2,
    })
    .unwrap();
    db.add_tombstone(&Tombstone {
        local_path: "y.txt".to_owned(),
        node_uid: "uid-y".to_owned(),
        deleted_at: 1,
    })
    .unwrap();
    let tombstones = db.tombstones().unwrap();
    assert_eq!(tombstones.len(), 2);
    assert_eq!(tombstones[0].local_path, "y.txt");
    db.remove_tombstone("y.txt").unwrap();
    assert_eq!(db.tombstones().unwrap()[0].local_path, "x.txt");

    db.upsert_transfer(&Transfer {
        transfer_id: "t1".to_owned(),
        kind: "upload".to_owned(),
        local_path: Some("x.txt".to_owned()),
        node_uid: Some("uid-x".to_owned()),
        bytes: 10,
        total: Some(100),
        state: "running".to_owned(),
        error: None,
        updated_at: 1,
    })
    .unwrap();
    db.upsert_transfer(&Transfer {
        transfer_id: "t1".to_owned(),
        kind: "upload".to_owned(),
        local_path: None,
        node_uid: None,
        bytes: 50,
        total: None,
        state: "done".to_owned(),
        error: None,
        updated_at: 2,
    })
    .unwrap();
    assert_eq!(db.event_cursor("scope").unwrap(), None);
    db.set_event_cursor("scope", "ev-1").unwrap();
    db.set_event_cursor("scope", "ev-2").unwrap();
    assert_eq!(db.event_cursor("scope").unwrap().as_deref(), Some("ev-2"));

    assert_eq!(db.meta("k").unwrap(), None);
    db.set_meta("k", "v1").unwrap();
    db.set_meta("k", "v2").unwrap();
    assert_eq!(db.meta("k").unwrap().as_deref(), Some("v2"));
    db.remove_meta("k").unwrap();
    assert_eq!(db.meta("k").unwrap(), None);
}

#[test]
fn nodes_under_matches_the_subtree_pattern() {
    let db = memory_db();
    for path in ["dir", "dir/a.txt", "dir/sub", "dir/sub/b.txt", "dirother/x"] {
        db.upsert_node(&row(path, &format!("uid-{path}"))).unwrap();
    }
    let rows = db.nodes_under("dir/%").unwrap();
    let paths: Vec<&str> = rows.iter().map(|row| row.local_path.as_str()).collect();
    assert_eq!(paths, ["dir/a.txt", "dir/sub", "dir/sub/b.txt"]);
}

#[test]
fn subtree_queries_are_literal_case_sensitive_and_wildcard_safe() {
    let db = memory_db();
    let paths = [
        "dir",
        "dir/a.txt",
        "dir/sub",
        "dir/sub/b.txt",
        "Dir/a.txt",
        "DIR/a.txt",
        "di_r/a.txt",
        "dirother/x",
        "100%/a.txt",
        "100x/a.txt",
        "100_/a.txt",
        "back\\slash/a.txt",
        "backslash/a.txt",
    ];
    for path in paths {
        db.upsert_node(&row(path, &format!("uid-{path}"))).unwrap();
    }

    let expect = |rel: &str, want: &[&str]| {
        let rows = db.nodes_under_rel(rel).unwrap();
        let got: Vec<&str> = rows.iter().map(|row| row.local_path.as_str()).collect();
        assert_eq!(got.as_slice(), want, "nodes_under_rel({rel:?})");
    };
    expect("dir", &["dir/a.txt", "dir/sub", "dir/sub/b.txt"]);
    expect("Dir", &["Dir/a.txt"]);
    expect("DIR", &["DIR/a.txt"]);
    expect("di_r", &["di_r/a.txt"]);
    expect("100%", &["100%/a.txt"]);
    expect("100_", &["100_/a.txt"]);
    expect("back\\slash", &["back\\slash/a.txt"]);

    // The compatibility wrapper must decode `%` doubling and never feed a
    // wildcard pattern to SQLite.
    let legacy = db
        .nodes_under(&crate::state::db::like_under("100%"))
        .unwrap();
    let got: Vec<&str> = legacy.iter().map(|row| row.local_path.as_str()).collect();
    assert_eq!(got, ["100%/a.txt"]);
    let legacy = db
        .nodes_under(&crate::state::db::like_under("di_r"))
        .unwrap();
    let got: Vec<&str> = legacy.iter().map(|row| row.local_path.as_str()).collect();
    assert_eq!(got, ["di_r/a.txt"]);
}

#[test]
fn subtree_delete_and_rekey_never_touch_literal_siblings() {
    let db = memory_db();
    for path in [
        "dir",
        "dir/a.txt",
        "dir/sub/b.txt",
        "Dir/a.txt",
        "di_r/a.txt",
        "dirother/x",
        "100%/file.txt",
        "100x/file.txt",
    ] {
        db.upsert_node(&row(path, &format!("uid-{path}"))).unwrap();
    }

    // Delete the rows a subtree delete would select for `dir`.
    for item in db.nodes_under_rel("dir").unwrap() {
        db.remove_node(&item.local_path).unwrap();
    }
    for gone in ["dir/a.txt", "dir/sub/b.txt"] {
        assert!(db.node_by_path(gone).unwrap().is_none(), "{gone} deleted");
    }
    for kept in [
        "dir",
        "Dir/a.txt",
        "di_r/a.txt",
        "dirother/x",
        "100%/file.txt",
        "100x/file.txt",
    ] {
        assert!(db.node_by_path(kept).unwrap().is_some(), "{kept} kept");
    }

    // Re-key the rows a folder rename would select for `Dir`.
    let moves: Vec<crate::state::Move> = db
        .nodes_under_rel("Dir")
        .unwrap()
        .into_iter()
        .map(|item| {
            let mut moved = item.clone();
            moved.local_path = item.local_path.replacen("Dir", "Moved", 1);
            crate::state::Move {
                old: item.local_path,
                row: moved,
            }
        })
        .collect();
    db.rekey(&moves).unwrap();
    assert!(db.node_by_path("Dir/a.txt").unwrap().is_none());
    assert!(db.node_by_path("Moved/a.txt").unwrap().is_some());
    for kept in ["di_r/a.txt", "dirother/x", "100%/file.txt", "100x/file.txt"] {
        assert!(db.node_by_path(kept).unwrap().is_some(), "{kept} kept");
    }
}

#[test]
fn set_pinned_tree_never_touches_case_or_wildcard_siblings() {
    let db = memory_db();
    for path in [
        "dir",
        "dir/a.txt",
        "Dir/a.txt",
        "di_r/a.txt",
        "dirother/x",
        "100%/a.txt",
        "100x/a.txt",
    ] {
        db.upsert_node(&row(path, &format!("uid-{path}"))).unwrap();
    }
    db.set_pinned_tree("dir", true).unwrap();
    for path in ["dir", "dir/a.txt"] {
        assert!(
            db.node_by_path(path).unwrap().unwrap().pinned,
            "{path} pinned"
        );
    }
    for path in [
        "Dir/a.txt",
        "di_r/a.txt",
        "dirother/x",
        "100%/a.txt",
        "100x/a.txt",
    ] {
        assert!(
            !db.node_by_path(path).unwrap().unwrap().pinned,
            "{path} must stay unpinned"
        );
    }
}

#[test]
fn file_db_persists_rows_across_reopen() {
    let temp = tempfile::tempdir().expect("tempdir");
    let path = temp.path().join("state.db");
    {
        let db = StateDb::open(&path).unwrap();
        db.upsert_node(&row("persist.txt", "uid-p")).unwrap();
    }
    let db = StateDb::open(&path).unwrap();
    assert_eq!(
        db.node_by_path("persist.txt").unwrap().unwrap().node_uid,
        "uid-p"
    );
}
