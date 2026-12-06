// Deterministic regressions for W6 self-event coalescing: a remote event
// that echoes an upload this engine just made must not be treated as a
// remote conflict while a newer local revision is pending.
package engine_test

import (
	"os"
	"path/filepath"
	"testing"

	"pds.dev/engine-go/internal/db"
	"pds.dev/engine-go/internal/engine"
	"pds.dev/engine-go/internal/sidecar"
)

// emitSelfEcho injects the three event forms the sidecar uses to report an
// upload back to its owner. The engine must converge on the pending local
// revision for every form.
func emitSelfEcho(handle *sidecar.MockHandle, kind sidecar.EventKind, uid, eventID string) {
	ev := &sidecar.DriveEvent{ScopeID: "scope-1", EventID: eventID, Kind: kind}
	if kind != sidecar.EventTreeRefresh {
		nodeUID := uid
		ev.NodeUID = &nodeUID
	}
	handle.EmitEvent(ev)
}

func TestSelfEchoPreservesPendingLocalRevision(t *testing.T) {
	forms := []struct {
		name string
		kind sidecar.EventKind
	}{
		{"node_created", sidecar.EventNodeCreated},
		{"node_updated", sidecar.EventNodeUpdated},
		{"tree_refresh", sidecar.EventTreeRefresh},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			fx := start(t)
			fx.write("self.txt", []byte("v1"))
			waitFor(t, func() bool { return contains(fx.uploadedNames(), "self.txt") })
			uid, ok := fx.mock.FindUID("root", "self.txt")
			if !ok {
				t.Fatal("self.txt missing remotely after create")
			}
			waitForSynced(t, fx.db, "self.txt")
			downloadsBefore := len(fx.mock.DownloadedUIDs())

			// Newer local bytes reach the disk while the echo of the first
			// upload is delivered.
			fx.write("self.txt", []byte("v2"))
			emitSelfEcho(fx.mock, form.kind, uid, "evt-self-"+form.name)

			waitFor(t, func() bool {
				content, err := os.ReadFile(filepath.Join(fx.root, "self.txt"))
				if err != nil || string(content) != "v2" {
					return false
				}
				row, err := fx.db.NodeByPath("self.txt")
				if err != nil || row == nil || row.SyncState != db.StateSynced {
					return false
				}
				if row.NodeUID != uid {
					return false
				}
				remote, ok := fx.mock.FileContent(uid)
				return ok && string(remote) == "v2"
			})

			if conflict, ok := conflictEntry(fx.root, "self"); ok {
				t.Fatalf("self echo created a conflict copy: %s", conflict)
			}
			if got := len(fx.mock.DownloadedUIDs()); got != downloadsBefore {
				t.Fatalf("self echo re-downloaded: %v (before %d)", fx.mock.DownloadedUIDs(), downloadsBefore)
			}
			rows, err := fx.db.AllNodes()
			if err != nil {
				t.Fatal(err)
			}
			if got := countRowsAt(rows, "self.txt"); got != 1 {
				t.Fatalf("self.txt rows = %d, want 1", got)
			}
		})
	}
}

// The echo can also arrive after the follow-up revision already uploaded: a
// stale self head must be ignored rather than downloaded over the newer head.
func TestStaleSelfEchoAfterNewerUploadIsIgnored(t *testing.T) {
	forms := []struct {
		name string
		kind sidecar.EventKind
	}{
		{"node_created", sidecar.EventNodeCreated},
		{"node_updated", sidecar.EventNodeUpdated},
		{"tree_refresh", sidecar.EventTreeRefresh},
	}
	for _, form := range forms {
		t.Run(form.name, func(t *testing.T) {
			fx := start(t)
			fx.write("self.txt", []byte("v1"))
			waitFor(t, func() bool { return contains(fx.uploadedNames(), "self.txt") })
			uid, ok := fx.mock.FindUID("root", "self.txt")
			if !ok {
				t.Fatal("self.txt missing remotely after create")
			}
			waitForSynced(t, fx.db, "self.txt")

			fx.write("self.txt", []byte("v2"))
			waitFor(t, func() bool {
				row, err := fx.db.NodeByPath("self.txt")
				if err != nil || row == nil || row.SyncState != db.StateSynced {
					return false
				}
				remote, ok := fx.mock.FileContent(uid)
				return ok && string(remote) == "v2"
			})
			downloadsBefore := len(fx.mock.DownloadedUIDs())

			// Delayed echo of the first upload, after the replacement upload
			// landed.
			fx.mock.RemoteUpdateFileSilent(uid, []byte("v1"))
			emitSelfEcho(fx.mock, form.kind, uid, "evt-stale-self-"+form.name)
			// A marker behind it guarantees the stale event was fully processed.
			fx.mock.EmitEvent(&sidecar.DriveEvent{
				ScopeID: "scope-1", EventID: "evt-after-stale-" + form.name, Kind: sidecar.EventFastForward,
			})
			waitFor(t, func() bool {
				cursor, _ := fx.db.EventCursor("scope-1")
				return cursor == "evt-after-stale-"+form.name
			})

			content, err := os.ReadFile(filepath.Join(fx.root, "self.txt"))
			if err != nil || string(content) != "v2" {
				t.Fatalf("stale self echo changed local content: %q (%v)", content, err)
			}
			row, err := fx.db.NodeByPath("self.txt")
			if err != nil || row == nil || row.SyncState != db.StateSynced || row.NodeUID != uid {
				t.Fatalf("row after stale echo = %+v (%v)", row, err)
			}
			if got := len(fx.mock.DownloadedUIDs()); got != downloadsBefore {
				t.Fatalf("stale self echo re-downloaded: %v", fx.mock.DownloadedUIDs())
			}
			if conflict, ok := conflictEntry(fx.root, "self"); ok {
				t.Fatalf("stale self echo created a conflict copy: %s", conflict)
			}
		})
	}
}

// A genuine remote change beyond the upload baseline must still keep both.
func TestRemoteChangeBeyondSelfBaselineKeepsBoth(t *testing.T) {
	fx := start(t)
	fx.write("self.txt", []byte("v1"))
	waitFor(t, func() bool { return contains(fx.uploadedNames(), "self.txt") })
	uid, ok := fx.mock.FindUID("root", "self.txt")
	if !ok {
		t.Fatal("self.txt missing remotely after create")
	}
	waitForSynced(t, fx.db, "self.txt")

	fx.handle.Pause()
	waitFor(t, func() bool {
		status, err := fx.handle.Status()
		return err == nil && status.State == engine.StatePaused
	})
	fx.write("self.txt", []byte("v2"))
	waitFor(t, func() bool {
		row, err := fx.db.NodeByPath("self.txt")
		return err == nil && row != nil && row.SyncState == db.StateDirty
	})

	// A different writer changes the same node past the local baseline.
	fx.mock.RemoteUpdateFile(uid, []byte("v3"))
	fx.handle.Resume()

	waitFor(t, func() bool {
		content, err := os.ReadFile(filepath.Join(fx.root, "self.txt"))
		if err != nil {
			return false
		}
		conflict, ok := conflictEntry(fx.root, "self")
		if !ok {
			return false
		}
		kept, err := os.ReadFile(filepath.Join(fx.root, conflict))
		if err != nil {
			return false
		}
		contents := []string{string(content), string(kept)}
		return contains(contents, "v2") && contains(contents, "v3")
	})
	conflict, ok := conflictEntry(fx.root, "self")
	if !ok {
		t.Fatalf("remote change beyond baseline lost a copy (root: %v)", mustReadDir(t, fx.root))
	}
	kept, err := os.ReadFile(filepath.Join(fx.root, conflict))
	if err != nil {
		t.Fatal(err)
	}
	local, err := os.ReadFile(filepath.Join(fx.root, "self.txt"))
	if err != nil {
		t.Fatal(err)
	}
	contents := []string{string(local), string(kept)}
	if !contains(contents, "v2") || !contains(contents, "v3") {
		t.Fatalf("keep-both lost a version: self=%q conflict=%q", local, kept)
	}
}

func countRowsAt(rows []*db.NodeRow, rel string) int {
	n := 0
	for _, row := range rows {
		if row.LocalPath == rel {
			n++
		}
	}
	return n
}

func mustReadDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}
