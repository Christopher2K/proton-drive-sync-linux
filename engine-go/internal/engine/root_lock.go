// Process-lifetime per-root advisory locking.
//
// The desktop app already prevents two UI processes through its single-instance
// lock, and engine sessions themselves are serialized by the backend loop. The
// remaining duplicate-engine risk is a second pds-engine-go launched with a
// different socket (or a stale/supervised engine that did not exit): both could
// open the same SQLite state DB and, in placeholder mode, mount over the same
// root. This lock closes that gap at the canonical per-root external state
// directory, independently of the socket path.
//
// The lock file lives next to state.db/backing/ so every mode (placeholder and
// mirror) and every engine implementation that shares the external layout uses
// the same identity for a root. The path and root key come from mode
// (EngineStateDir/RootKey); this file deliberately does not reimplement the
// root-key algorithm.
//
// Semantics:
//   - flock(2) LOCK_EX|LOCK_NB on <state-dir>/engine.lock, so acquisition never
//     blocks and a conflict is reported immediately.
//   - The descriptor is held for the process lifetime; Close releases it.
//     The kernel also releases the flock when the process exits, including
//     fatal exits that skip deferred Close calls.
//   - The lock file is never removed. Removing it would let a second process
//     lock a fresh inode while another still holds the old one.
//   - The descriptor is close-on-exec (Go's default), so the Node sidecar child
//     does not inherit the lock.
package engine

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"pds.dev/engine-go/internal/mode"
)

// ErrRootLocked reports that another engine process already holds the advisory
// lock for a sync root. Callers can use errors.Is to distinguish this expected
// duplicate-process outcome from an I/O failure.
var ErrRootLocked = errors.New("sync root is already in use by another engine")

// rootLockFileName is the advisory lock file inside the canonical per-root
// external state directory ($XDG_DATA_HOME/proton-drive-sync/roots/<key>/).
const rootLockFileName = "engine.lock"

// RootLock is a held per-root advisory lock. It must stay referenced for as
// long as the engine uses the root; closing it releases the lock.
type RootLock struct {
	file *os.File
	root string
	path string
}

// AcquireRootLock takes the non-blocking advisory lock for root.
//
// The root is canonicalized the same way mode.PrepareLayout does (create, then
// resolve symlinks) so a symlinked path and its target map to the same state
// directory. AcquireRootLock intentionally does not call PrepareLayout: that
// helper may adopt a legacy DB (a write) before the lock is held.
//
// A conflicting live engine returns an error wrapping ErrRootLocked, including
// the lock path and the holder metadata written by the owning process so the
// failure is actionable. Any other open/flock error is returned as-is.
func AcquireRootLock(root string) (*RootLock, error) {
	canonical, err := canonicalRoot(root)
	if err != nil {
		return nil, err
	}
	stateDir := mode.EngineStateDir(canonical)
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		return nil, fmt.Errorf("create engine state dir %s: %w", stateDir, err)
	}
	lockPath := filepath.Join(stateDir, rootLockFileName)

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open root lock %s: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		holder := describeLockHolder(f)
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf(
				"%w: root %s (lock %s; %s); stop the other engine or use a different --root",
				ErrRootLocked, canonical, lockPath, holder,
			)
		}
		return nil, fmt.Errorf("lock sync root %s at %s: %w", canonical, lockPath, err)
	}

	// Best-effort holder metadata for the next process's error message. A
	// write failure does not weaken the lock itself.
	_ = f.Truncate(0)
	_, _ = f.Seek(0, io.SeekStart)
	_, _ = fmt.Fprintf(f, "pid=%d\nroot=%s\n", os.Getpid(), canonical)
	_ = f.Sync()

	return &RootLock{file: f, root: canonical, path: lockPath}, nil
}

// Root returns the canonical sync root the lock belongs to.
func (l *RootLock) Root() string {
	if l == nil {
		return ""
	}
	return l.root
}

// Path returns the lock file path (inside the per-root external state dir).
func (l *RootLock) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Close releases the advisory lock and closes the descriptor. It is safe to
// call more than once. The lock file itself is intentionally left in place.
func (l *RootLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	// Closing the descriptor releases the flock; the explicit unlock keeps
	// the intent obvious and avoids relying on close ordering.
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if err := f.Close(); err != nil {
		return fmt.Errorf("close root lock %s: %w", l.path, err)
	}
	return nil
}

// canonicalRoot resolves the same path mode.PrepareLayout keys the state
// directory off: symlinks resolved, relative paths made absolute, and
// first-launch roots created before resolution.
//
// Root-creation/resolution failures do not abort the lock: an existing but
// unreachable root (for example a stale FUSE mount answering ENOTCONN) must
// reach the backend's mount preflight so it can emit the specific
// MountUnavailable/Failed updates instead of an opaque pre-start exit. The
// backend's layout step reports the real error either way.
func canonicalRoot(root string) (string, error) {
	lexical := func() (string, error) {
		abs, err := filepath.Abs(root)
		if err != nil {
			return "", fmt.Errorf("resolve sync root %s: %w", root, err)
		}
		return abs, nil
	}

	resolved, err := filepath.EvalSymlinks(root)
	if err == nil {
		return resolved, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return lexical()
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return lexical()
	}
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		return resolved, nil
	}
	return lexical()
}

// describeLockHolder summarizes the metadata written by the lock owner. The
// descriptor is unlocked here, so the file may be mid-write; a partial or empty
// read just yields a generic description rather than hiding the conflict.
func describeLockHolder(f *os.File) string {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "holder unknown"
	}
	data, err := io.ReadAll(io.LimitReader(f, 512))
	if err != nil {
		return "holder unknown"
	}
	fields := strings.Fields(string(data))
	if len(fields) == 0 {
		return "holder unknown"
	}
	return "held by " + strings.Join(fields, " ")
}
