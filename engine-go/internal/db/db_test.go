package db

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func sp(s string) *string { return &s }
func si(v int64) *int64   { return &v }
func su(v uint32) *uint32 { return &v }

func row(localPath, uid string) *NodeRow {
	parent := "root"
	return &NodeRow{
		LocalPath:  localPath,
		NodeUID:    uid,
		ParentUID:  &parent,
		Name:       localPath,
		Kind:       KindFile,
		Size:       nil,
		SHA1:       nil,
		Mtime:      nil,
		Mode:       nil,
		SyncState:  StateSynced,
		Pinned:     false,
		SyncedSHA1: nil,
	}
}

func mustOpenMemory(t *testing.T) *Db {
	t.Helper()
	d, err := OpenMemory()
	if err != nil {
		t.Fatalf("OpenMemory: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// Port of db.rs rekey_nodes_is_all_or_nothing.
func TestRekeyNodesIsAllOrNothing(t *testing.T) {
	d := mustOpenMemory(t)
	d.UpsertNode(row("a.txt", "uid-a"))
	d.UpsertNode(row("b.txt", "uid-b"))

	// Two rows moved onto the same destination: the insert conflicts and
	// the whole transaction must roll back (the old paths stay intact).
	bad := []Move{
		{Old: "a.txt", Row: row("dest.txt", "uid-a")},
		{Old: "b.txt", Row: row("dest.txt", "uid-b")},
	}
	if err := d.Rekey(bad); err == nil {
		t.Fatal("conflicting rekey must fail")
	}
	for _, p := range []string{"a.txt", "b.txt"} {
		if r, _ := d.NodeByPath(p); r == nil {
			t.Errorf("%s vanished after failed rekey", p)
		}
	}
	if r, _ := d.NodeByPath("dest.txt"); r != nil {
		t.Error("dest.txt must not exist after failed rekey")
	}

	// A valid multi-row re-key moves every row atomically.
	good := []Move{
		{Old: "a.txt", Row: row("c.txt", "uid-a")},
		{Old: "b.txt", Row: row("d.txt", "uid-b")},
	}
	if err := d.Rekey(good); err != nil {
		t.Fatalf("valid rekey: %v", err)
	}
	if r, _ := d.NodeByPath("a.txt"); r != nil {
		t.Error("a.txt must be gone")
	}
	if r, _ := d.NodeByPath("b.txt"); r != nil {
		t.Error("b.txt must be gone")
	}
	if r, _ := d.NodeByPath("c.txt"); r == nil || r.NodeUID != "uid-a" {
		t.Errorf("c.txt = %+v, want uid-a", r)
	}
	if r, _ := d.NodeByPath("d.txt"); r == nil || r.NodeUID != "uid-b" {
		t.Errorf("d.txt = %+v, want uid-b", r)
	}
}

func TestNodeCRUDAndLookups(t *testing.T) {
	d := mustOpenMemory(t)
	r := row("docs/report.pdf", "uid-1")
	r.Size, r.Mtime, r.SHA1 = si(1024), si(1731000000), sp("abc")
	r.Mode = su(0o755)
	r.SyncedSHA1 = sp("abc")
	if err := d.UpsertNode(r); err != nil {
		t.Fatal(err)
	}

	got, err := d.NodeByPath("docs/report.pdf")
	if err != nil || got == nil {
		t.Fatalf("NodeByPath: %v %v", got, err)
	}
	if got.NodeUID != "uid-1" || got.Kind != KindFile || got.SyncState != StateSynced {
		t.Errorf("roundtrip mismatch: %+v", got)
	}
	if got.Size == nil || *got.Size != 1024 || got.Mode == nil || *got.Mode != 0o755 {
		t.Errorf("size/mode mismatch: %+v", got)
	}
	byUID, _ := d.NodeByUID("uid-1")
	if byUID == nil || byUID.LocalPath != "docs/report.pdf" {
		t.Errorf("NodeByUID: %+v", byUID)
	}

	// Update via upsert (same path) keeps one row.
	r2 := *r
	r2.SyncState = StateDirty
	r2.Pinned = true
	if err := d.UpsertNode(&r2); err != nil {
		t.Fatal(err)
	}
	dirty, _ := d.NodesWithState(StateDirty)
	if len(dirty) != 1 || dirty[0].Pinned != true {
		t.Errorf("dirty rows: %+v", dirty)
	}
	n, _ := d.CountSynced()
	if n != 0 {
		t.Errorf("CountSynced = %d, want 0 after dirty update", n)
	}

	if err := d.RemoveNode("docs/report.pdf"); err != nil {
		t.Fatal(err)
	}
	if r, _ := d.NodeByPath("docs/report.pdf"); r != nil {
		t.Error("row must be removed")
	}
}

func TestPinsAndTree(t *testing.T) {
	d := mustOpenMemory(t)
	for _, p := range []string{"dir", "dir/a.txt", "dir/sub/b.txt", "other/c.txt"} {
		r := row(p, "uid-"+p)
		if p == "dir" || p == "dir/sub" || p == "other" {
			r.Kind = KindFolder
		}
		if err := d.UpsertNode(r); err != nil {
			t.Fatal(err)
		}
	}
	d.UpsertNode(row("dir/sub", "uid-dir/sub")) // ensure folder row exists
	if err := d.SetPinnedTree("dir", true); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"dir", "dir/a.txt", "dir/sub/b.txt"} {
		r, _ := d.NodeByPath(p)
		if r == nil || !r.Pinned {
			t.Errorf("%s must be pinned", p)
		}
	}
	if r, _ := d.NodeByPath("other/c.txt"); r == nil || r.Pinned {
		t.Error("other/c.txt must not be pinned")
	}
	if err := d.SetPinned("dir/a.txt", false); err != nil {
		t.Fatal(err)
	}
	if r, _ := d.NodeByPath("dir/a.txt"); r == nil || r.Pinned {
		t.Error("dir/a.txt pin must be cleared")
	}
}

func TestFailureBookkeeping(t *testing.T) {
	d := mustOpenMemory(t)
	d.UpsertNode(row("f.txt", "uid-f"))

	// Retry counter increments and survives a row rewrite (upsert does not
	// clobber retry_count/last_error — same contract as db.rs).
	for want := int64(1); want <= 3; want++ {
		got, err := d.RecordRetryableFailure("f.txt")
		if err != nil || got != want {
			t.Fatalf("RecordRetryableFailure = %d, %v; want %d", got, err, want)
		}
	}
	r := row("f.txt", "uid-f")
	r.SyncState = StateDirty
	d.UpsertNode(r)
	if got, _ := d.RecordRetryableFailure("f.txt"); got != 4 {
		t.Errorf("retry_count must survive upsert; got %d", got)
	}

	if err := d.MarkUploadErrored("f.txt", "boom"); err != nil {
		t.Fatal(err)
	}
	if e, _ := d.UploadError("f.txt"); e != "boom" {
		t.Errorf("UploadError = %q", e)
	}
	paths, _ := d.ErroredPaths()
	if len(paths) != 1 || paths[0] != "f.txt" {
		t.Errorf("ErroredPaths = %v", paths)
	}
	n, _ := d.CountErrored()
	if n != 1 {
		t.Errorf("CountErrored = %d", n)
	}
	if err := d.ClearUploadFailures("f.txt"); err != nil {
		t.Fatal(err)
	}
	if e, _ := d.UploadError("f.txt"); e != "" {
		t.Errorf("UploadError after clear = %q", e)
	}
}

func TestConflictParking(t *testing.T) {
	d := mustOpenMemory(t)
	d.UpsertNode(row("c.txt", "uid-c"))
	if on, _ := d.IsRemoteConflicted("c.txt"); on {
		t.Error("default must be unparked")
	}
	if on, _ := d.IsRemoteConflicted("missing"); on {
		t.Error("unknown path must read as unparked")
	}
	d.SetRemoteConflicted("c.txt", true)
	if on, _ := d.IsRemoteConflicted("c.txt"); !on {
		t.Error("must be parked")
	}
	paths, _ := d.RemoteConflictedPaths()
	if len(paths) != 1 || paths[0] != "c.txt" {
		t.Errorf("RemoteConflictedPaths = %v", paths)
	}
	if n, _ := d.CountRemoteConflicted(); n != 1 {
		t.Errorf("CountRemoteConflicted = %d", n)
	}
	d.SetRemoteConflicted("c.txt", false)
	if n, _ := d.CountRemoteConflicted(); n != 0 {
		t.Errorf("after unpark: %d", n)
	}
}

func TestTombstonesTransfersCursorMeta(t *testing.T) {
	d := mustOpenMemory(t)

	d.AddTombstone(&Tombstone{LocalPath: "x.txt", NodeUID: "uid-x", DeletedAt: 2})
	d.AddTombstone(&Tombstone{LocalPath: "y.txt", NodeUID: "uid-y", DeletedAt: 1})
	tbs, _ := d.Tombstones()
	if len(tbs) != 2 || tbs[0].LocalPath != "y.txt" {
		t.Errorf("tombstones not oldest-first: %+v", tbs)
	}
	d.RemoveTombstone("y.txt")
	if tbs, _ = d.Tombstones(); len(tbs) != 1 || tbs[0].LocalPath != "x.txt" {
		t.Errorf("after remove: %+v", tbs)
	}

	lp := "x.txt"
	if err := d.UpsertTransfer(&Transfer{
		TransferID: "t1", Kind: "upload", LocalPath: &lp, NodeUID: sp("uid-x"),
		Bytes: 10, Total: si(100), State: "running", UpdatedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.UpsertTransfer(&Transfer{
		TransferID: "t1", Kind: "upload", Bytes: 50, State: "done", UpdatedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}

	if id, _ := d.EventCursor("scope"); id != "" {
		t.Errorf("empty cursor must read as \"\", got %q", id)
	}
	d.SetEventCursor("scope", "ev-1")
	if id, _ := d.EventCursor("scope"); id != "ev-1" {
		t.Errorf("cursor = %q", id)
	}
	d.SetEventCursor("scope", "ev-2")
	if id, _ := d.EventCursor("scope"); id != "ev-2" {
		t.Errorf("cursor after replace = %q", id)
	}

	if v, _ := d.Meta("k"); v != "" {
		t.Errorf("unset meta must read as \"\", got %q", v)
	}
	d.SetMeta("k", "v1")
	d.SetMeta("k", "v2")
	if v, _ := d.Meta("k"); v != "v2" {
		t.Errorf("meta = %q", v)
	}
	d.RemoveMeta("k")
	if v, _ := d.Meta("k"); v != "" {
		t.Errorf("meta after remove = %q", v)
	}
}

// NodesUnder must match the subtree pattern used for subtree removal.
func TestNodesUnder(t *testing.T) {
	d := mustOpenMemory(t)
	for _, p := range []string{"dir", "dir/a.txt", "dir/sub", "dir/sub/b.txt", "dirother/x"} {
		if err := d.UpsertNode(row(p, "uid-"+p)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := d.NodesUnder("dir/%")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 { // dir/a.txt, dir/sub, dir/sub/b.txt — NOT dirother/x
		var paths []string
		for _, r := range got {
			paths = append(paths, r.LocalPath)
		}
		t.Errorf("NodesUnder = %v, want the 3 dir/* rows", paths)
	}
}

// Subtree queries must be literal, case-sensitive, and wildcard-safe: LIKE
// treated `%`/`_` as wildcards and matched ASCII case-insensitively, so a
// delete/rekey/rename of `dir` could touch `Dir`/`di_r`/`dirother` rows.
func TestSubtreeQueriesAreLiteralAndCaseSensitive(t *testing.T) {
	d := mustOpenMemory(t)
	paths := []string{
		"dir", "dir/a.txt", "dir/sub", "dir/sub/b.txt",
		"Dir/a.txt", "DIR/a.txt", "di_r/a.txt", "dirother/x",
		"100%/a.txt", "100x/a.txt", "100_/a.txt",
		"back\\slash/a.txt", "backslash/a.txt",
	}
	for _, p := range paths {
		if err := d.UpsertNode(row(p, "uid-"+p)); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(rel string, want ...string) {
		t.Helper()
		rows, err := d.NodesUnderRel(rel)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(rows))
		for _, r := range rows {
			got = append(got, r.LocalPath)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("NodesUnderRel(%q) = %v, want %v", rel, got, want)
		}
	}
	expect("dir", "dir/a.txt", "dir/sub", "dir/sub/b.txt")
	expect("Dir", "Dir/a.txt")
	expect("DIR", "DIR/a.txt")
	expect("di_r", "di_r/a.txt")
	expect("100%", "100%/a.txt")
	expect("100_", "100_/a.txt")
	expect("back\\slash", "back\\slash/a.txt")

	// The compatibility wrapper decodes `%` doubling but never hands a
	// wildcard pattern to SQLite.
	for _, rel := range []string{"100%", "di_r", "dir"} {
		rows, err := d.NodesUnder(likeUnder(rel))
		if err != nil {
			t.Fatal(err)
		}
		direct, _ := d.NodesUnderRel(rel)
		if len(rows) != len(direct) {
			t.Errorf("NodesUnder(likeUnder(%q)) = %d rows, direct = %d", rel, len(rows), len(direct))
		}
		for i := range rows {
			if rows[i].LocalPath != direct[i].LocalPath {
				t.Errorf("NodesUnder(likeUnder(%q))[%d] = %q, want %q",
					rel, i, rows[i].LocalPath, direct[i].LocalPath)
			}
		}
	}
}

func TestSubtreeDeleteAndRekeyLeaveLiteralSiblings(t *testing.T) {
	d := mustOpenMemory(t)
	for _, p := range []string{
		"dir", "dir/a.txt", "dir/sub/b.txt",
		"Dir/a.txt", "di_r/a.txt", "dirother/x",
		"100%/file.txt", "100x/file.txt",
	} {
		if err := d.UpsertNode(row(p, "uid-"+p)); err != nil {
			t.Fatal(err)
		}
	}

	// Delete the rows a subtree delete would select for `dir`.
	selected, err := d.NodesUnderRel("dir")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range selected {
		if err := d.RemoveNode(r.LocalPath); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{"dir/a.txt", "dir/sub/b.txt"} {
		if r, _ := d.NodeByPath(p); r != nil {
			t.Errorf("%s must be deleted", p)
		}
	}
	for _, p := range []string{"dir", "Dir/a.txt", "di_r/a.txt", "dirother/x", "100%/file.txt", "100x/file.txt"} {
		if r, _ := d.NodeByPath(p); r == nil {
			t.Errorf("%s must be kept", p)
		}
	}

	// Re-key the rows a folder rename would select for `Dir`.
	moves := []Move{}
	for _, r := range mustNodesUnderRel(t, d, "Dir") {
		moved := *r
		moved.LocalPath = strings.Replace(r.LocalPath, "Dir", "Moved", 1)
		moves = append(moves, Move{Old: r.LocalPath, Row: &moved})
	}
	if err := d.Rekey(moves); err != nil {
		t.Fatal(err)
	}
	if r, _ := d.NodeByPath("Dir/a.txt"); r != nil {
		t.Error("Dir/a.txt must be re-keyed away")
	}
	if r, _ := d.NodeByPath("Moved/a.txt"); r == nil {
		t.Error("Moved/a.txt must exist")
	}
	for _, p := range []string{"di_r/a.txt", "dirother/x", "100%/file.txt", "100x/file.txt"} {
		if r, _ := d.NodeByPath(p); r == nil {
			t.Errorf("%s must be kept", p)
		}
	}
}

func mustNodesUnderRel(t *testing.T, d *Db, rel string) []*NodeRow {
	t.Helper()
	rows, err := d.NodesUnderRel(rel)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestSetPinnedTreeLeavesCaseAndWildcardSiblingsAlone(t *testing.T) {
	d := mustOpenMemory(t)
	for _, p := range []string{
		"dir", "dir/a.txt", "Dir/a.txt", "di_r/a.txt", "dirother/x",
		"100%/a.txt", "100x/a.txt",
	} {
		if err := d.UpsertNode(row(p, "uid-"+p)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.SetPinnedTree("dir", true); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"dir", "dir/a.txt"} {
		if r, _ := d.NodeByPath(p); r == nil || !r.Pinned {
			t.Errorf("%s must be pinned", p)
		}
	}
	for _, p := range []string{"Dir/a.txt", "di_r/a.txt", "dirother/x", "100%/a.txt", "100x/a.txt"} {
		if r, _ := d.NodeByPath(p); r == nil || r.Pinned {
			t.Errorf("%s must stay unpinned", p)
		}
	}
}

// Schema compatibility: a DB file created by this Go package must be openable
// by the Rust engine, and vice versa — the same state.db serves both engines
// during migration. The Rust leg runs in db_compat_rust_test.go (skipped when
// the Rust workspace is not built).
func TestOpenFilePersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	d, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.UpsertNode(row("persist.txt", "uid-p")); err != nil {
		t.Fatal(err)
	}
	d.Close()

	d2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer d2.Close()
	if r, _ := d2.NodeByPath("persist.txt"); r == nil || r.NodeUID != "uid-p" {
		t.Errorf("row did not persist: %+v", r)
	}
}

// ---------------------------------------------------------------------------
// Shared state-schema fixture consumer (testkit/fixtures/state/schema.json)
// ---------------------------------------------------------------------------

type schemaFixture struct {
	Format        string   `json:"format"`
	Kind          string   `json:"kind"`
	NodeKinds     []string `json:"node_kinds"`
	SyncStates    []string `json:"sync_states"`
	TransferKinds []string `json:"transfer_kinds"`
	Pragmas       []struct {
		Name  string `json:"name"`
		Value any    `json:"value"`
	} `json:"pragmas"`
	Tables []struct {
		Name       string     `json:"name"`
		PrimaryKey []string   `json:"primary_key"`
		Unique     [][]string `json:"unique"`
		Checks     []struct {
			Column string   `json:"column"`
			Values []string `json:"values"`
		} `json:"checks"`
		Columns []struct {
			Name    string  `json:"name"`
			Type    string  `json:"type"`
			NotNull bool    `json:"not_null"`
			PK      bool    `json:"pk"`
			Default *string `json:"default"`
		} `json:"columns"`
	} `json:"tables"`
	Migrations []struct {
		Order  int    `json:"order"`
		Table  string `json:"table"`
		Column string `json:"column"`
		DDL    string `json:"ddl"`
	} `json:"migrations"`
	MetaKeys []struct {
		Key string `json:"key"`
	} `json:"meta_keys"`
}

func loadSchemaFixture(t *testing.T) schemaFixture {
	t.Helper()
	path := filepath.Join("..", "..", "..", "testkit", "fixtures", "state", "schema.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read state schema fixture: %v", err)
	}
	var fx schemaFixture
	if err := json.Unmarshal(data, &fx); err != nil {
		t.Fatalf("decode state schema fixture: %v", err)
	}
	if fx.Format != "pds-fixture/v1" || fx.Kind != "state-schema" {
		t.Fatalf("fixture envelope = %s/%s", fx.Format, fx.Kind)
	}
	return fx
}

type columnInfo struct {
	name    string
	ctype   string
	notNull bool
	dflt    *string
	pk      bool
}

func tableInfo(t *testing.T, conn *sql.DB, table string) []columnInfo {
	t.Helper()
	rows, err := conn.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		t.Fatalf("PRAGMA table_info(%s): %v", table, err)
	}
	defer rows.Close()
	var out []columnInfo
	for rows.Next() {
		var cid int
		var info columnInfo
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &info.name, &info.ctype, &notNull, &dflt, &pk); err != nil {
			t.Fatalf("scan table_info(%s): %v", table, err)
		}
		info.notNull = notNull != 0
		info.pk = pk != 0
		if dflt.Valid {
			value := dflt.String
			info.dflt = &value
		}
		out = append(out, info)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("table_info(%s): %v", table, err)
	}
	return out
}

func hasUniqueIndex(t *testing.T, conn *sql.DB, table string, columns []string) bool {
	t.Helper()
	rows, err := conn.Query("PRAGMA index_list(" + table + ")")
	if err != nil {
		t.Fatalf("PRAGMA index_list(%s): %v", table, err)
	}
	type index struct {
		name   string
		unique bool
		origin string
	}
	var indexes []index
	for rows.Next() {
		var seq, unique, partial int
		var name, origin string
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			rows.Close()
			t.Fatalf("scan index_list(%s): %v", table, err)
		}
		indexes = append(indexes, index{name: name, unique: unique != 0, origin: origin})
	}
	rows.Close()
	for _, idx := range indexes {
		if !idx.unique || idx.origin != "u" {
			continue
		}
		info, err := conn.Query("PRAGMA index_info(" + idx.name + ")")
		if err != nil {
			t.Fatalf("PRAGMA index_info(%s): %v", idx.name, err)
		}
		var found []string
		for info.Next() {
			var seqno, cid int
			var name string
			if err := info.Scan(&seqno, &cid, &name); err != nil {
				info.Close()
				t.Fatalf("scan index_info(%s): %v", idx.name, err)
			}
			found = append(found, name)
		}
		info.Close()
		if reflect.DeepEqual(found, columns) {
			return true
		}
	}
	return false
}

// TestStateSchemaFixture pins the live schema, migration order, PRAGMAs, and
// meta keys to the shared contract consumed by the Rust engine.
func TestStateSchemaFixture(t *testing.T) {
	fx := loadSchemaFixture(t)
	temp := t.TempDir()
	path := filepath.Join(temp, "state.db")
	d, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	var journalMode string
	if err := d.conn.QueryRow("PRAGMA journal_mode").Scan(&journalMode); err != nil {
		t.Fatalf("PRAGMA journal_mode: %v", err)
	}
	if journalMode != "wal" {
		t.Errorf("journal_mode = %q, want wal", journalMode)
	}
	var busyTimeout int
	if err := d.conn.QueryRow("PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		t.Fatalf("PRAGMA busy_timeout: %v", err)
	}
	if busyTimeout != 5000 {
		t.Errorf("busy_timeout = %d, want 5000", busyTimeout)
	}
	if len(fx.Pragmas) != 2 || fx.Pragmas[0].Name != "journal_mode" || fx.Pragmas[1].Name != "busy_timeout" {
		t.Errorf("fixture pragmas = %+v", fx.Pragmas)
	}

	if !reflect.DeepEqual(fx.NodeKinds, []string{"file", "folder"}) {
		t.Errorf("node_kinds = %v", fx.NodeKinds)
	}
	if !reflect.DeepEqual(fx.SyncStates, []string{"synced", "dirty", "uploading", "downloading"}) {
		t.Errorf("sync_states = %v", fx.SyncStates)
	}
	if !reflect.DeepEqual(fx.TransferKinds, []string{"upload", "download"}) {
		t.Errorf("transfer_kinds = %v", fx.TransferKinds)
	}

	for _, table := range fx.Tables {
		got := tableInfo(t, d.conn, table.Name)
		if len(got) != len(table.Columns) {
			t.Fatalf("%s: runtime columns = %d, fixture = %d (%+v)", table.Name, len(got), len(table.Columns), got)
		}
		for i, want := range table.Columns {
			info := got[i]
			if info.name != want.Name {
				t.Errorf("%s column %d = %q, want %q", table.Name, i, info.name, want.Name)
			}
			if info.ctype != want.Type {
				t.Errorf("%s.%s type = %q, want %q", table.Name, info.name, info.ctype, want.Type)
			}
			if info.notNull != want.NotNull {
				t.Errorf("%s.%s not_null = %v, want %v", table.Name, info.name, info.notNull, want.NotNull)
			}
			if info.pk != want.PK {
				t.Errorf("%s.%s pk = %v, want %v", table.Name, info.name, info.pk, want.PK)
			}
			if !reflect.DeepEqual(info.dflt, want.Default) {
				t.Errorf("%s.%s default = %v, want %v", table.Name, info.name, info.dflt, want.Default)
			}
			isPK := false
			for _, pk := range table.PrimaryKey {
				if pk == info.name {
					isPK = true
				}
			}
			if info.pk != isPK {
				t.Errorf("%s.%s pk declaration mismatch", table.Name, info.name)
			}
		}
		for _, unique := range table.Unique {
			if !hasUniqueIndex(t, d.conn, table.Name, unique) {
				t.Errorf("%s: missing UNIQUE index over %v", table.Name, unique)
			}
		}
	}

	// CHECK constraints reject values outside the frozen vocabularies.
	if _, err := d.conn.Exec(
		"INSERT INTO nodes (local_path,node_uid,name,kind,sync_state) VALUES ('bad-kind','uid-bad-kind','n','bogus','synced')",
	); err == nil {
		t.Error("nodes.kind CHECK must reject unknown kinds")
	}
	if _, err := d.conn.Exec(
		"INSERT INTO nodes (local_path,node_uid,name,kind,sync_state) VALUES ('bad-state','uid-bad-state','n','file','bogus')",
	); err == nil {
		t.Error("nodes.sync_state CHECK must reject unknown states")
	}
	if _, err := d.conn.Exec(
		"INSERT INTO transfers (transfer_id,kind,state,updated_at) VALUES ('t-bad','bogus','running',1)",
	); err == nil {
		t.Error("transfers.kind CHECK must reject unknown kinds")
	}

	var metaKeys []string
	for _, meta := range fx.MetaKeys {
		metaKeys = append(metaKeys, meta.Key)
		if err := d.SetMeta(meta.Key, "probe"); err != nil {
			t.Fatalf("SetMeta(%s): %v", meta.Key, err)
		}
		if value, _ := d.Meta(meta.Key); value != "probe" {
			t.Errorf("Meta(%s) = %q", meta.Key, value)
		}
	}
	wantKeys := []string{
		"sync_mode", "cache_cap_bytes", "root_uid",
		"initial_sync_done", "materialized_for_mirror", "guard_paused",
	}
	if !reflect.DeepEqual(metaKeys, wantKeys) {
		t.Errorf("meta_keys = %v, want %v", metaKeys, wantKeys)
	}
}

// TestStateFixtureMigrationOrder proves a legacy DB is upgraded in the same
// column order as the fixture and that rows/bookkeeping survive a reopen.
func TestStateFixtureMigrationOrder(t *testing.T) {
	fx := loadSchemaFixture(t)
	temp := t.TempDir()
	path := filepath.Join(temp, "legacy.db")

	legacy, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open legacy DB: %v", err)
	}
	if _, err := legacy.Exec(`
CREATE TABLE nodes (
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
CREATE TABLE transfers (transfer_id TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK (kind IN ('upload','download')), local_path TEXT, node_uid TEXT, bytes INTEGER NOT NULL DEFAULT 0, total INTEGER, state TEXT NOT NULL, error TEXT, updated_at INTEGER NOT NULL);
CREATE TABLE event_cursor (scope_id TEXT PRIMARY KEY, event_id TEXT NOT NULL);
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
INSERT INTO nodes (local_path,node_uid,name,kind,sync_state) VALUES ('legacy.txt','uid-legacy','legacy.txt','file','synced');
`); err != nil {
		legacy.Close()
		t.Fatalf("legacy schema: %v", err)
	}
	legacy.Close()

	d, err := Open(path)
	if err != nil {
		t.Fatalf("Open migrated DB: %v", err)
	}
	got := tableInfo(t, d.conn, "nodes")
	appended := got[len(got)-len(fx.Migrations):]
	var wantColumns []string
	for i, migration := range fx.Migrations {
		if migration.Order != i+1 || migration.Table != "nodes" {
			t.Errorf("migration %d = %+v", i, migration)
		}
		wantColumns = append(wantColumns, migration.Column)
		if appended[i].name != migration.Column {
			t.Errorf("appended column %d = %q, want %q", i, appended[i].name, migration.Column)
		}
	}
	var gotColumns []string
	for _, col := range appended {
		gotColumns = append(gotColumns, col.name)
	}
	if !reflect.DeepEqual(gotColumns, wantColumns) {
		t.Errorf("migration order = %v, want %v", gotColumns, wantColumns)
	}
	if appended[1].dflt == nil || *appended[1].dflt != "0" || appended[3].dflt == nil || *appended[3].dflt != "0" {
		t.Errorf("migration defaults = %+v", appended)
	}

	if row, _ := d.NodeByPath("legacy.txt"); row == nil || row.NodeUID != "uid-legacy" {
		t.Fatalf("legacy row lost: %+v", row)
	}
	if n, err := d.RecordRetryableFailure("legacy.txt"); err != nil || n != 1 {
		t.Fatalf("migrated retry_count = (%d, %v), want (1, nil)", n, err)
	}
	d.Close()

	reopened, err := Open(path)
	if err != nil {
		t.Fatalf("reopen migrated DB: %v", err)
	}
	defer reopened.Close()
	if n, _ := reopened.RecordRetryableFailure("legacy.txt"); n != 2 {
		t.Errorf("reopen retry_count = %d, want 2", n)
	}
	if got := tableInfo(t, reopened.conn, "nodes"); len(got) != 15 {
		t.Errorf("reopen column count = %d, want 15", len(got))
	}
}
