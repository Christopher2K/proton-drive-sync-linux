// Per-root advisory lock tests. Every test uses a private XDG_DATA_HOME and a
// temp sync root; nothing touches a production root, socket, or account.
package engine_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"pds.dev/engine-go/internal/engine"
	"pds.dev/engine-go/internal/mode"
)

// TestAcquireRootLockRejectsSameRoot proves a second engine cannot take the
// same root, reports an actionable ErrRootLocked (with holder PID and lock
// path), and that Close releases the lock for a later process.
func TestAcquireRootLockRejectsSameRoot(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	root := filepath.Join(t.TempDir(), "sync-root")

	first, err := engine.AcquireRootLock(root)
	if err != nil {
		t.Fatalf("first AcquireRootLock(%q): %v", root, err)
	}
	t.Cleanup(func() { _ = first.Close() })

	// The lock must live in the canonical external state dir used by both
	// modes, not next to the socket or inside the root.
	wantPath := filepath.Join(mode.EngineStateDir(first.Root()), "engine.lock")
	if first.Path() != wantPath {
		t.Fatalf("lock path = %q, want %q", first.Path(), wantPath)
	}

	second, err := engine.AcquireRootLock(root)
	if err == nil {
		_ = second.Close()
		t.Fatal("second AcquireRootLock succeeded; same root must be rejected")
	}
	if !errors.Is(err, engine.ErrRootLocked) {
		t.Fatalf("second AcquireRootLock error = %v, want ErrRootLocked", err)
	}
	if !strings.Contains(err.Error(), first.Path()) {
		t.Fatalf("error %q does not name the lock path %q", err, first.Path())
	}
	if !strings.Contains(err.Error(), "pid=") {
		t.Fatalf("error %q does not identify the owning process", err)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("release first lock: %v", err)
	}
	third, err := engine.AcquireRootLock(root)
	if err != nil {
		t.Fatalf("AcquireRootLock after release: %v", err)
	}
	if err := third.Close(); err != nil {
		t.Fatalf("release third lock: %v", err)
	}
}

// TestAcquireRootLockDifferentRootsIndependent proves the lock is per root:
// distinct roots under the same XDG_DATA_HOME do not contend.
func TestAcquireRootLockDifferentRootsIndependent(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	base := t.TempDir()

	a, err := engine.AcquireRootLock(filepath.Join(base, "root-a"))
	if err != nil {
		t.Fatalf("acquire root-a: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })

	b, err := engine.AcquireRootLock(filepath.Join(base, "root-b"))
	if err != nil {
		t.Fatalf("acquire root-b while root-a is locked: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })

	if a.Path() == b.Path() {
		t.Fatalf("different roots share lock path %q", a.Path())
	}
	if a.Root() == b.Root() {
		t.Fatalf("different roots canonicalized to the same path %q", a.Root())
	}
}

// TestAcquireRootLockCanonicalizesSymlinkAlias proves a symlink to an already
// locked root cannot be used to bypass the lock under a different spelling.
func TestAcquireRootLockCanonicalizesSymlinkAlias(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	base := t.TempDir()
	real := filepath.Join(base, "real-root")
	if err := os.MkdirAll(real, 0o755); err != nil {
		t.Fatalf("create real root: %v", err)
	}
	alias := filepath.Join(base, "alias-root")
	if err := os.Symlink(real, alias); err != nil {
		t.Fatalf("symlink alias: %v", err)
	}

	locked, err := engine.AcquireRootLock(real)
	if err != nil {
		t.Fatalf("acquire real root: %v", err)
	}
	t.Cleanup(func() { _ = locked.Close() })

	aliasLock, err := engine.AcquireRootLock(alias)
	if err == nil {
		_ = aliasLock.Close()
		t.Fatal("AcquireRootLock through a symlink alias succeeded; want ErrRootLocked")
	}
	if !errors.Is(err, engine.ErrRootLocked) {
		t.Fatalf("alias AcquireRootLock error = %v, want ErrRootLocked", err)
	}
}
