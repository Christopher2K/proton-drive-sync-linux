package engine

// Conservative-delete regressions for local reconciliation when the
// filesystem cannot answer (EACCES/EIO/ENOTCONN) instead of answering ENOENT.
//
// The watcher-overflow fallback rebuilds work from the live tree. Before these
// tests, a failed read_dir was skipped and a failed lstat was classified as
// "missing", so an unreadable subtree could be reported as deleted and its
// tracked remote nodes trashed. Only ENOENT may mean absence; everything else
// must leave the subtree unknown and suppress removal reconciliation beneath
// it.

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"pds.dev/engine-go/internal/db"
	"pds.dev/engine-go/internal/sidecar"
)

func newOverflowErrorEngine(t *testing.T, root string) *Engine {
	t.Helper()
	mock := sidecar.NewMock()
	client, _ := mock.Connect()
	t.Cleanup(client.Close)
	cfg := DefaultConfig()
	cfg.Root = root
	cfg.DBPath = filepath.Join(root, StateDir, "state.db")
	cfg.RetryBase = time.Millisecond
	e, _, err := New(client, client.Notifications(), nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.db.Close() })
	if err := e.db.SetMeta("root_uid", "root"); err != nil {
		t.Fatal(err)
	}
	// Paused means tombstones stay inspectable; the mass-delete guard only
	// records on drain, so a passing suppression here cannot be guard luck.
	e.state = StatePaused
	return e
}

func writeOverflowTestFile(t *testing.T, root, rel, content string) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func tombstonePaths(t *testing.T, e *Engine) map[string]bool {
	t.Helper()
	tombs, err := e.db.Tombstones()
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]bool, len(tombs))
	for _, tb := range tombs {
		got[tb.LocalPath] = true
	}
	return got
}

func withInjectedLstatClassify(t *testing.T, fn func(string) (os.FileInfo, error)) {
	t.Helper()
	old := lstatClassify
	lstatClassify = fn
	t.Cleanup(func() { lstatClassify = old })
}

func withInjectedReadDir(t *testing.T, fn func(string) ([]os.DirEntry, error)) {
	t.Helper()
	old := readDirScan
	readDirScan = fn
	t.Cleanup(func() { readDirScan = old })
}

// Only ENOENT is evidence of absence. Permission, I/O and transport failures
// are indeterminate and must classify as entryUnknown.
func TestClassifyLocalEntryOnlyENOENTIsMissing(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want localEntry
	}{
		{"enoent", syscall.ENOENT, entryMissing},
		{"eacces", syscall.EACCES, entryUnknown},
		{"eio", syscall.EIO, entryUnknown},
		{"enotconn", syscall.ENOTCONN, entryUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pathErr := &os.PathError{Op: "lstat", Path: "/probe", Err: tc.err}
			withInjectedLstatClassify(t, func(string) (os.FileInfo, error) {
				return nil, pathErr
			})
			kind, special := classifyLocalEntry("/probe")
			if kind != tc.want {
				t.Fatalf("classify(%v) = %v, want %v", tc.err, kind, tc.want)
			}
			if special != "" {
				t.Fatalf("classify(%v) special = %q, want empty", tc.err, special)
			}
		})
	}
}

// An unreadable directory must not expose its tracked descendants as missing.
// A genuinely vanished sibling still tombstones exactly once (highest
// ancestor), proving the suppression is targeted rather than a blanket pause.
func TestWatcherOverflowUnreadableDirSuppressesDescendants(t *testing.T) {
	root := t.TempDir()
	writeOverflowTestFile(t, root, "locked/child.txt", "child")
	e := newOverflowErrorEngine(t, root)

	writeOverflowRow(t, e, "locked", db.KindFolder, "")
	writeOverflowRow(t, e, "locked/child.txt", db.KindFile, "child-sha")
	writeOverflowRow(t, e, "gone.txt", db.KindFile, "gone-sha")
	writeOverflowRow(t, e, "gone-dir", db.KindFolder, "")
	writeOverflowRow(t, e, "gone-dir/child.txt", db.KindFile, "gone-child-sha")

	lockedAbs := filepath.Join(root, "locked")
	withInjectedReadDir(t, func(dir string) ([]os.DirEntry, error) {
		if dir == lockedAbs {
			return nil, &os.PathError{Op: "readdir", Path: dir, Err: syscall.EACCES}
		}
		return os.ReadDir(dir)
	})

	if err := e.handleFsBatch([]fsEvent{{Op: fsOverflowOp}}); err != nil {
		t.Fatalf("overflow reconcile: %v", err)
	}

	got := tombstonePaths(t, e)
	if got["locked"] || got["locked/child.txt"] {
		t.Fatalf("unreadable dir exposed deletions: %v", got)
	}
	if !got["gone.txt"] || !got["gone-dir"] {
		t.Fatalf("genuine deletions missing from tombstones: %v", got)
	}
	if got["gone-dir/child.txt"] {
		t.Fatalf("child must stay covered by its folder tombstone: %v", got)
	}
	if len(got) != 2 {
		t.Fatalf("tombstones = %v, want only gone.txt and gone-dir", got)
	}
	for _, rel := range []string{"locked", "locked/child.txt"} {
		row, err := e.db.NodeByPath(rel)
		if err != nil || row == nil {
			t.Fatalf("%s row lost during unreadable-dir reconcile: row=%+v err=%v", rel, row, err)
		}
		if row.SyncState != db.StateSynced {
			t.Fatalf("%s state = %v, want synced", rel, row.SyncState)
		}
	}
}

// A non-ENOENT stat failure on a single entry makes that entry (and any
// subtree below it) unknown, even though its parent directory was readable.
func TestWatcherOverflowLstatErrorSuppressesEntryAndSubtree(t *testing.T) {
	root := t.TempDir()
	writeOverflowTestFile(t, root, "locked/child.txt", "child")
	writeOverflowTestFile(t, root, "denied.txt", "denied")
	e := newOverflowErrorEngine(t, root)

	writeOverflowRow(t, e, "locked", db.KindFolder, "")
	writeOverflowRow(t, e, "locked/child.txt", db.KindFile, "child-sha")
	writeOverflowRow(t, e, "denied.txt", db.KindFile, "denied-sha")
	writeOverflowRow(t, e, "gone.txt", db.KindFile, "gone-sha")

	lockedAbs := filepath.Join(root, "locked")
	deniedAbs := filepath.Join(root, "denied.txt")
	withInjectedLstatClassify(t, func(path string) (os.FileInfo, error) {
		if path == lockedAbs || path == deniedAbs {
			return nil, &os.PathError{Op: "lstat", Path: path, Err: syscall.EIO}
		}
		return os.Lstat(path)
	})

	if err := e.handleFsBatch([]fsEvent{{Op: fsOverflowOp}}); err != nil {
		t.Fatalf("overflow reconcile: %v", err)
	}

	got := tombstonePaths(t, e)
	for _, rel := range []string{"locked", "locked/child.txt", "denied.txt"} {
		if got[rel] {
			t.Fatalf("unstatable entry %s was tombstoned: %v", rel, got)
		}
		row, err := e.db.NodeByPath(rel)
		if err != nil || row == nil {
			t.Fatalf("%s row lost: row=%+v err=%v", rel, row, err)
		}
	}
	if !got["gone.txt"] || len(got) != 1 {
		t.Fatalf("tombstones = %v, want only gone.txt", got)
	}
}

// The final liveness check immediately before the durable tombstone is the
// last line of defence: a transient stat error seen after classification must
// not trash remote content, while a true ENOENT still queues the delete.
func TestLocalDeleteFinalRecheck(t *testing.T) {
	cases := []struct {
		name     string
		onDisk   bool
		lstatErr error
		wantTomb bool
	}{
		{name: "genuine-enoent-queues", onDisk: false, wantTomb: true},
		{name: "reappeared-file-suppresses", onDisk: true, wantTomb: false},
		{name: "eacces-suppresses", onDisk: false, lstatErr: syscall.EACCES, wantTomb: false},
		{name: "eio-suppresses", onDisk: false, lstatErr: syscall.EIO, wantTomb: false},
		{name: "enotconn-suppresses", onDisk: false, lstatErr: syscall.ENOTCONN, wantTomb: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			e := newOverflowErrorEngine(t, root)
			writeOverflowRow(t, e, "victim.txt", db.KindFile, "victim-sha")
			if tc.onDisk {
				writeOverflowTestFile(t, root, "victim.txt", "still here")
			}
			if tc.lstatErr != nil {
				old := lstatDelete
				lstatDelete = func(path string) (os.FileInfo, error) {
					return nil, &os.PathError{Op: "lstat", Path: path, Err: tc.lstatErr}
				}
				t.Cleanup(func() { lstatDelete = old })
			}

			if err := e.handleLocalDelete("victim.txt"); err != nil {
				t.Fatal(err)
			}

			got := tombstonePaths(t, e)
			if tc.wantTomb {
				if len(got) != 1 || !got["victim.txt"] {
					t.Fatalf("tombstones = %v, want victim.txt", got)
				}
			} else if len(got) != 0 {
				t.Fatalf("tombstones = %v, want none (delete must be suppressed)", got)
			}
			row, err := e.db.NodeByPath("victim.txt")
			if err != nil || row == nil {
				t.Fatalf("victim row lost: row=%+v err=%v", row, err)
			}
			if e.state != StatePaused {
				t.Fatalf("engine state = %v, want paused (no guard involvement)", e.state)
			}
			if v, _ := e.db.Meta(metaGuardPaused); v != "" {
				t.Fatalf("guard pause set: suppression must not depend on the guard")
			}
		})
	}
}

// End-to-end through the watcher batch: classification sees ENOENT, so the
// delete is queued, but the final re-check hits EACCES and must cancel it.
func TestWatcherDeleteFinalRecheckBlocksTransientStatError(t *testing.T) {
	root := t.TempDir()
	e := newOverflowErrorEngine(t, root)
	writeOverflowRow(t, e, "victim.txt", db.KindFile, "victim-sha")

	old := lstatDelete
	lstatDelete = func(path string) (os.FileInfo, error) {
		return nil, &os.PathError{Op: "lstat", Path: path, Err: syscall.EACCES}
	}
	t.Cleanup(func() { lstatDelete = old })

	events := []fsEvent{{Path: filepath.Join(root, "victim.txt"), Op: "remove"}}
	if err := e.handleFsBatch(events); err != nil {
		t.Fatalf("handle remove batch: %v", err)
	}
	if got := tombstonePaths(t, e); len(got) != 0 {
		t.Fatalf("transient final stat error still tombstoned: %v", got)
	}
}

// Crash recovery queues a pre-approved tombstone (it bypasses the guard), so
// it needs the same ENOENT-only rule: an unstatable path must not trash the
// remote node. Genuine vanished files still queue and approve the delete.
func TestCrashRecoveryTombstoneRequiresENOENT(t *testing.T) {
	cases := []struct {
		name     string
		makeDisk func(t *testing.T, abs string)
		lstatErr error
		wantTomb bool
	}{
		{
			name:     "vanished queues",
			makeDisk: func(*testing.T, string) {},
			wantTomb: true,
		},
		{
			name: "path-exists-non-regular-suppresses",
			makeDisk: func(t *testing.T, abs string) {
				if err := os.Mkdir(abs, 0o755); err != nil {
					t.Fatal(err)
				}
			},
			wantTomb: false,
		},
		{
			name:     "eacces-suppresses",
			makeDisk: func(*testing.T, string) {},
			lstatErr: syscall.EACCES,
			wantTomb: false,
		},
		{
			name:     "eio-suppresses",
			makeDisk: func(*testing.T, string) {},
			lstatErr: syscall.EIO,
			wantTomb: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			e := newOverflowErrorEngine(t, root)
			writeOverflowRow(t, e, "victim.txt", db.KindFile, "victim-sha")
			if err := e.db.SetSyncState("victim.txt", db.StateUploading); err != nil {
				t.Fatal(err)
			}
			abs := filepath.Join(root, "victim.txt")
			tc.makeDisk(t, abs)
			if tc.lstatErr != nil {
				old := lstatDelete
				lstatDelete = func(path string) (os.FileInfo, error) {
					return nil, &os.PathError{Op: "lstat", Path: path, Err: tc.lstatErr}
				}
				t.Cleanup(func() { lstatDelete = old })
			}

			if err := e.recoverInterruptedTransfers(); err != nil {
				t.Fatal(err)
			}

			got := tombstonePaths(t, e)
			if tc.wantTomb {
				if len(got) != 1 || !got["victim.txt"] {
					t.Fatalf("tombstones = %v, want victim.txt", got)
				}
				if !e.approvedTombstones["victim.txt"] {
					t.Fatal("recovery tombstone must be pre-approved")
				}
			} else {
				if len(got) != 0 {
					t.Fatalf("tombstones = %v, want none", got)
				}
				if e.approvedTombstones["victim.txt"] {
					t.Fatal("suppressed recovery must not approve a tombstone")
				}
				row, err := e.db.NodeByPath("victim.txt")
				if err != nil || row == nil {
					t.Fatalf("victim row lost: row=%+v err=%v", row, err)
				}
				if row.SyncState != db.StateDirty {
					t.Fatalf("row state = %v, want dirty for a later pass", row.SyncState)
				}
			}
		})
	}
}

// Live filesystem evidence: a real chmod-000 directory (when the OS actually
// enforces it and the test is not root) must behave exactly like the injected
// EACCES case.
func TestWatcherOverflowUnreadableDirLive(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}
	root := t.TempDir()
	writeOverflowTestFile(t, root, "locked/child.txt", "child")
	lockedAbs := filepath.Join(root, "locked")
	if err := os.Chmod(lockedAbs, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(lockedAbs, 0o755) })
	if _, err := os.ReadDir(lockedAbs); err == nil {
		t.Skip("filesystem grants read access despite mode 000")
	} else if !errors.Is(err, os.ErrPermission) {
		t.Skipf("filesystem did not return EACCES for mode 000: %v", err)
	}

	e := newOverflowErrorEngine(t, root)
	writeOverflowRow(t, e, "locked", db.KindFolder, "")
	writeOverflowRow(t, e, "locked/child.txt", db.KindFile, "child-sha")
	writeOverflowRow(t, e, "gone.txt", db.KindFile, "gone-sha")

	if err := e.handleFsBatch([]fsEvent{{Op: fsOverflowOp}}); err != nil {
		t.Fatalf("overflow reconcile: %v", err)
	}
	got := tombstonePaths(t, e)
	if got["locked"] || got["locked/child.txt"] {
		t.Fatalf("live unreadable dir exposed deletions: %v", got)
	}
	if !got["gone.txt"] || len(got) != 1 {
		t.Fatalf("tombstones = %v, want only gone.txt", got)
	}
}
