// Rollback-safety regressions for the serialized transfer model: a held
// upload (runTransfer does not service the main loop) must not cause the
// watcher to drop local edits or deletes. These tests deterministically stop
// an upload between capturing its content and returning its transfer id, so
// every mutation below happens while the engine is genuinely blocked.
package engine_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"pds.dev/engine-go/internal/db"
	"pds.dev/engine-go/internal/engine"
	"pds.dev/engine-go/internal/sidecar"
)

// heldUploadSidecar delegates to the real mock, but parks the Upload call
// after the mock captured the file bytes and queued transfer.done. The engine
// is therefore inside runTransfer (blocked in start) for the whole hold.
type heldUploadSidecar struct {
	sidecar.API
	startedOnce sync.Once
	startedCh   chan struct{}
	releaseCh   chan struct{}
}

func (h *heldUploadSidecar) Upload(ctx context.Context, params *sidecar.UploadParams) (string, error) {
	id, err := h.API.Upload(ctx, params)
	if err != nil {
		return id, err
	}
	h.startedOnce.Do(func() { close(h.startedCh) })
	select {
	case <-h.releaseCh:
		return id, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// startHeldFixture boots an engine whose first upload is held. Seeding four
// remote files keeps the single delete below the mass-deletion ratio guard
// (hello.txt, Documents, and the seeds are synced).
func startHeldFixture(t *testing.T) (*fixture, *heldUploadSidecar, func()) {
	t.Helper()
	dir := t.TempDir()
	root := filepath.Join(dir, "sync")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	mock := sidecar.NewMock()
	client, handle := mock.Connect()
	for i := 0; i < 4; i++ {
		handle.RemoteCreateFile("root", fmt.Sprintf("seed%d.txt", i), []byte("x"))
	}
	gated := &heldUploadSidecar{
		API:       client,
		startedCh: make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
	dbPath := filepath.Join(root, engine.StateDir, "state.db")
	cfg := engine.DefaultConfig()
	cfg.Root = root
	cfg.DBPath = dbPath
	eng, h, err := engine.New(gated, client.Notifications(), nil, cfg)
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	d, err := db.Open(dbPath)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	fx := &fixture{
		t: t, root: root, handle: h, mock: handle, db: d,
		done: make(chan error, 1), client: client,
	}
	go func() { fx.done <- eng.Run() }()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gated.releaseCh) }) }
	t.Cleanup(func() {
		release()
		fx.shutdown()
	})
	if !h.WaitForWatcher(10 * time.Second) {
		t.Fatal("watcher never attached")
	}
	waitFor(t, func() bool {
		fi, err := os.Stat(filepath.Join(root, "hello.txt"))
		return err == nil && fi.Mode().IsRegular()
	})
	return fx, gated, release
}

func waitUploadStarted(t *testing.T, gated *heldUploadSidecar) {
	t.Helper()
	select {
	case <-gated.startedCh:
	case <-time.After(15 * time.Second):
		t.Fatal("upload never started")
	}
}

// An edit (and a new file) made while an upload is in flight must still be
// uploaded after the held transfer completes. The old watcher dropped the
// batch once its nonblocking send found the engine channel full.
func TestHeldUploadKeepsMidUploadEditAndCreate(t *testing.T) {
	fx, gated, release := startHeldFixture(t)

	fx.write("held.txt", []byte("v1"))
	waitUploadStarted(t, gated)

	// The engine is blocked inside Upload; these events are watcher work
	// that must survive the hold.
	fx.write("held.txt", []byte("v2"))
	fx.write("mid-upload-new.txt", []byte("new"))
	time.Sleep(1200 * time.Millisecond) // let the debounce flush while held
	release()

	waitFor(t, func() bool {
		uid, ok := fx.mock.FindUID("root", "held.txt")
		if !ok {
			return false
		}
		content, _ := fx.mock.FileContent(uid)
		return string(content) == "v2"
	})
	waitForSynced(t, fx.db, "held.txt")
	waitForSynced(t, fx.db, "mid-upload-new.txt")
}

// A delete of another synced file while an upload is held must still become
// a conservative remote trash after the transfer completes.
func TestHeldUploadKeepsMidUploadDelete(t *testing.T) {
	fx, gated, release := startHeldFixture(t)

	fx.write("held.txt", []byte("v1"))
	waitUploadStarted(t, gated)

	if err := os.Remove(filepath.Join(fx.root, "hello.txt")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond) // debounce flush while the engine is held
	release()

	waitFor(t, func() bool {
		return contains(fx.mock.TrashedUIDs(), "node-hello")
	})
	waitForDeletesAccounted(t, fx, 1)
	waitFor(t, func() bool {
		row, err := fx.db.NodeByPath("hello.txt")
		return err == nil && row == nil
	})
}

// Deleting the very file being uploaded while its transfer is held must be
// replayed after completion: the upload lands, then the watcher delete
// trashes that node. No local or remote copy is left behind.
func TestHeldUploadOfDeletedFileTrashesAfterCompletion(t *testing.T) {
	fx, gated, release := startHeldFixture(t)

	fx.write("held-del.txt", []byte("v1"))
	waitUploadStarted(t, gated)

	abs := filepath.Join(fx.root, "held-del.txt")
	if err := os.Remove(abs); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1200 * time.Millisecond)
	release()

	waitForDeletesAccounted(t, fx, 1)
	waitFor(t, func() bool {
		row, err := fx.db.NodeByPath("held-del.txt")
		return err == nil && row == nil
	})
	waitFor(t, func() bool {
		return len(fx.mock.TrashedUIDs()) == 1
	})
	if _, ok := fx.mock.FindUID("root", "held-del.txt"); ok {
		t.Fatal("held-del.txt still present remotely after delete replay")
	}
}
