package session

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"
	"time"

	"pds.dev/engine-go/internal/protocol"
)

// newInstanceID identifies one engine process. Snapshot-capable clients clear
// protocol state whenever the instance changes.
func newInstanceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
}

func newSnapshotState() protocol.Update {
	return protocol.Update{
		Update:   protocol.UpdSnapshot,
		Protocol: protocol.ProtocolVersion,
		Phase:    protocol.PhaseStarting,
		Auth:     &protocol.AuthSnapshot{State: protocol.AuthStateUnknown},
		// Status remains null until the engine produces a real Status.
		StatusSnapshot: nil,
		InboxSnapshot: &protocol.InboxSnapshot{
			Conflicts: []string{},
			Errored:   []protocol.ErroredItem{},
		},
		Lifecycle: &protocol.LifecycleSnapshot{},
	}
}

func strPtr(s string) *string { return &s }

func copyStrPtr(p *string) *string {
	if p == nil {
		return nil
	}
	return strPtr(*p)
}

func itoa(n int) string { return strconv.Itoa(n) }

func (s *Session) resetStatusLocked() {
	s.snapshot.StatusSnapshot = nil
}

func (s *Session) resetInboxLocked() {
	s.snapshot.InboxSnapshot = &protocol.InboxSnapshot{
		Conflicts: []string{},
		Errored:   []protocol.ErroredItem{},
	}
}

func (s *Session) resetLifecycleLocked() {
	s.snapshot.Lifecycle = &protocol.LifecycleSnapshot{}
}

// applyUpdateLocked folds one broadcast update into the authoritative cache
// that backs later Snapshots. It is called with s.mu held.
func (s *Session) applyUpdateLocked(u protocol.Update) {
	snap := &s.snapshot
	if snap.Auth == nil {
		snap.Auth = &protocol.AuthSnapshot{State: protocol.AuthStateUnknown}
	}
	auth := snap.Auth
	life := snap.Lifecycle
	if life == nil {
		life = &protocol.LifecycleSnapshot{}
		snap.Lifecycle = life
	}
	status := snap.StatusSnapshot
	inbox := snap.InboxSnapshot
	if inbox == nil {
		inbox = &protocol.InboxSnapshot{}
		snap.InboxSnapshot = inbox
	}

	switch u.Update {
	case protocol.UpdAuthRequired:
		auth.State = protocol.AuthStateSignedOut
		auth.Email = nil
		auth.LoginURL = nil
		auth.UserCode = nil
		auth.Error = nil
		snap.Phase = protocol.PhaseLogin
		s.resetStatusLocked()
		s.resetInboxLocked()
		s.resetLifecycleLocked()

	case protocol.UpdAuthOk:
		auth.State = protocol.AuthStateSignedIn
		auth.Email = strPtr(u.Email)
		auth.LoginURL = nil
		auth.UserCode = nil
		auth.Error = nil
		snap.Phase = protocol.PhaseStarting
		s.resetStatusLocked()
		s.resetInboxLocked()
		s.resetLifecycleLocked()

	case protocol.UpdLoginStarted:
		auth.State = protocol.AuthStateLoginPending
		auth.LoginURL = nil
		auth.UserCode = nil
		auth.Error = nil
		snap.Phase = protocol.PhaseLogin

	case protocol.UpdLoginUrl:
		auth.State = protocol.AuthStateLoginPending
		auth.LoginURL = strPtr(u.URL)
		if u.UserCode == "" {
			auth.UserCode = nil
		} else {
			auth.UserCode = strPtr(u.UserCode)
		}
		auth.Error = nil
		snap.Phase = protocol.PhaseLogin

	case protocol.UpdLoginFailed:
		auth.State = protocol.AuthStateLoginFailed
		auth.LoginURL = nil
		auth.UserCode = nil
		auth.Error = strPtr(u.Error)
		snap.Phase = protocol.PhaseLogin

	case protocol.UpdEngineStarted:
		snap.Phase = protocol.PhaseRunning
		life.EngineStarted = true
		life.Fatal = nil

	case protocol.UpdLayoutMigrated:
		life.LayoutMigrated = true

	case protocol.UpdMountUnavailable:
		life.MountError = strPtr(u.Error)

	case protocol.UpdModeSwitched:
		snap.Phase = protocol.PhaseStarting
		s.resetStatusLocked()
		s.resetInboxLocked()
		s.resetLifecycleLocked()

	case protocol.UpdStatus:
		if status == nil {
			status = &protocol.StatusSnapshot{}
			snap.StatusSnapshot = status
		}
		status.State = u.State
		status.Mode = u.Mode
		if u.CacheCap == nil {
			status.CacheCap = nil
		} else {
			status.CacheCap = strPtr(strconv.FormatUint(*u.CacheCap, 10))
		}
		status.CacheUsed = strconv.FormatUint(u.CacheUsed, 10)
		status.SyncedNodes = itoa(u.SyncedNodes)
		status.DirtyNodes = itoa(u.DirtyNodes)
		status.QueuedTombstones = itoa(u.QueuedTombstones)
		status.ErroredNodes = itoa(u.ErroredNodes)
		status.ConflictedNodes = itoa(u.ConflictedNodes)
		status.NeedsSignIn = u.NeedsSignIn
		status.SidecarUnavailable = u.SidecarUnavailable

	case protocol.UpdInbox:
		inbox.Conflicts = boundedStrings(u.Conflicts)
		inbox.Errored = boundedErrored(u.Errored)

	case protocol.UpdSignedOut:
		auth.State = protocol.AuthStateSignedOut
		auth.Email = nil
		auth.LoginURL = nil
		auth.UserCode = nil
		auth.Error = nil
		snap.Phase = protocol.PhaseLogin
		s.resetStatusLocked()
		s.resetInboxLocked()
		s.resetLifecycleLocked()

	case protocol.UpdFailed:
		snap.Phase = protocol.PhaseFailed
		life.Fatal = strPtr(u.Error)

	case protocol.UpdExited:
		snap.Phase = protocol.PhaseStopped
		life.EngineStarted = false
	}
}

func boundedStrings(in []string) []string {
	if len(in) > protocol.MaxInboxItems {
		in = in[:protocol.MaxInboxItems]
	}
	return append([]string{}, in...)
}

func boundedErrored(in []protocol.ErroredItem) []protocol.ErroredItem {
	if len(in) > protocol.MaxInboxItems {
		in = in[:protocol.MaxInboxItems]
	}
	return append([]protocol.ErroredItem{}, in...)
}

// snapshotLocked builds a detached Snapshot carrying the current instance and
// sequence. It is called with s.mu held.
func (s *Session) snapshotLocked() protocol.Update {
	snap := s.snapshot
	snap.Update = protocol.UpdSnapshot
	snap.Protocol = protocol.ProtocolVersion
	snap.Instance = s.instance
	snap.Seq = strconv.FormatUint(s.seq, 10)

	auth := *s.snapshot.Auth
	auth.Email = copyStrPtr(s.snapshot.Auth.Email)
	auth.LoginURL = copyStrPtr(s.snapshot.Auth.LoginURL)
	auth.UserCode = copyStrPtr(s.snapshot.Auth.UserCode)
	auth.Error = copyStrPtr(s.snapshot.Auth.Error)
	snap.Auth = &auth

	if s.snapshot.StatusSnapshot != nil {
		status := *s.snapshot.StatusSnapshot
		status.CacheCap = copyStrPtr(s.snapshot.StatusSnapshot.CacheCap)
		snap.StatusSnapshot = &status
	}

	snap.InboxSnapshot = &protocol.InboxSnapshot{
		Conflicts: boundedStrings(s.snapshot.InboxSnapshot.Conflicts),
		Errored:   boundedErrored(s.snapshot.InboxSnapshot.Errored),
	}

	life := *s.snapshot.Lifecycle
	life.MountError = copyStrPtr(s.snapshot.Lifecycle.MountError)
	life.Fatal = copyStrPtr(s.snapshot.Lifecycle.Fatal)
	snap.Lifecycle = &life

	return snap
}

// sendSnapshot atomically enqueues a replace-only Snapshot with respect to
// broadcast, so a newer update cannot overtake it on the client's own queue.
func (s *Session) sendSnapshot(out chan<- protocol.Update) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.snapshotLocked()
	select {
	case out <- snap:
	default:
		s.log.Printf("dropping snapshot for a slow client")
	}
}
