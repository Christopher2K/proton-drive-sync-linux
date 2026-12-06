package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"pds.dev/engine-go/internal/db"
	"pds.dev/engine-go/internal/sidecar"
)

// writeOverflowRow inserts a mirror-mode file/folder row with the supplied
// on-disk content hash recorded as both local and synced head.
func writeOverflowRow(t *testing.T, e *Engine, rel string, kind db.Kind, sha string) {
	t.Helper()
	sz := int64(1)
	mt := int64(1700000000)
	row := &db.NodeRow{
		LocalPath: rel,
		NodeUID:   "node-" + rel,
		Name:      filepath.Base(rel),
		Kind:      kind,
		SyncState: db.StateSynced,
		Mtime:     &mt,
	}
	if kind == db.KindFile {
		row.Size = &sz
		row.SHA1 = &sha
		row.SyncedSHA1 = &sha
	}
	if err := e.db.UpsertNode(row); err != nil {
		t.Fatal(err)
	}
}

// The explicit overflow fallback must rebuild watcher work from disk: new
// and changed files become dirty, vanished tracked paths become tombstones,
// unchanged files are left alone, and a missing folder covers its subtree.
func TestWatcherOverflowReconcilesLocalTree(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "sync")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(rel, content string) {
		abs := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sha := func(content string) string {
		abs := filepath.Join(root, "sha-probe")
		if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		h, _, err := sha1File(abs)
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(abs)
		return h
	}

	oldSHA := sha("old")
	newSHA := sha("new")
	sameSHA := sha("same")
	write("changed.txt", "new")
	write("edit.txt", "brand new")
	write("unchanged.txt", "same")

	mock := sidecar.NewMock()
	client, _ := mock.Connect()
	defer client.Close()
	cfg := DefaultConfig()
	cfg.Root = root
	cfg.DBPath = filepath.Join(root, StateDir, "state.db")
	cfg.RetryBase = time.Millisecond
	e, _, err := New(client, client.Notifications(), nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer e.db.Close()
	if err := e.db.SetMeta("root_uid", "root"); err != nil {
		t.Fatal(err)
	}

	writeOverflowRow(t, e, "changed.txt", db.KindFile, oldSHA)
	writeOverflowRow(t, e, "unchanged.txt", db.KindFile, sameSHA)
	writeOverflowRow(t, e, "gone.txt", db.KindFile, newSHA)
	writeOverflowRow(t, e, "gone-dir", db.KindFolder, "")
	writeOverflowRow(t, e, "gone-dir/child.txt", db.KindFile, newSHA)

	// Paused: reconciliation resolves local state without contacting the
	// uploader, exactly like an F4 pause window.
	e.state = StatePaused
	if err := e.handleFsBatch([]fsEvent{{Op: fsOverflowOp}}); err != nil {
		t.Fatalf("overflow reconcile: %v", err)
	}

	row, err := e.db.NodeByPath("changed.txt")
	if err != nil || row == nil || row.SyncState != db.StateDirty {
		t.Fatalf("changed.txt not marked dirty: row=%+v err=%v", row, err)
	}
	if row.SHA1 == nil || *row.SHA1 != newSHA {
		t.Fatalf("changed.txt hash not refreshed: %v", row.SHA1)
	}
	row, err = e.db.NodeByPath("edit.txt")
	if err != nil || row == nil || row.SyncState != db.StateDirty {
		t.Fatalf("edit.txt not adopted as dirty: row=%+v err=%v", row, err)
	}
	row, err = e.db.NodeByPath("unchanged.txt")
	if err != nil || row == nil || row.SyncState != db.StateSynced {
		t.Fatalf("unchanged.txt must stay synced: row=%+v err=%v", row, err)
	}

	tombs, err := e.db.Tombstones()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, tb := range tombs {
		got[tb.LocalPath] = true
	}
	if !got["gone.txt"] || !got["gone-dir"] {
		t.Fatalf("missing tombstones: %v", got)
	}
	if got["gone-dir/child.txt"] {
		t.Fatalf("child must be covered by the folder tombstone: %v", got)
	}
}
