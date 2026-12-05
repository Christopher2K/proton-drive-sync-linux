package backend

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pds.dev/engine-go/internal/engine"
	"pds.dev/engine-go/internal/protocol"
)

type transientStatus struct {
	calls atomic.Int32
}

func (s *transientStatus) Status() (engine.Status, error) {
	if s.calls.Add(1) == 1 {
		return engine.Status{}, errors.New("engine busy")
	}
	return engine.Status{State: engine.StateRunning}, nil
}

func TestPumpStatusContinuesAfterTransientError(t *testing.T) {
	updates := make(chan protocol.Update, 4)
	b := &Backend{updating: func(u protocol.Update) { updates <- u }}
	status := &transientStatus{}
	done := make(chan struct{})
	defer close(done)

	go b.pumpStatusEvery(status, done, time.Millisecond)

	select {
	case got := <-updates:
		if got.Update != protocol.UpdStatus || got.State != string(engine.StateRunning) {
			t.Fatalf("update = %+v, want running Status", got)
		}
	case <-time.After(time.Second):
		t.Fatal("no Status update after the engine became responsive")
	}
	if calls := status.calls.Load(); calls < 2 {
		t.Fatalf("Status calls = %d, want at least 2", calls)
	}
}

func TestPumpStatusEmitsMachineMode(t *testing.T) {
	updates := make(chan protocol.Update, 4)
	b := &Backend{updating: func(u protocol.Update) {
		select {
		case updates <- u:
		default:
		}
	}}
	// Zero mode is placeholders; the regression emitted its display label.
	status := &oneShotStatus{st: engine.Status{State: engine.StateRunning}}
	done := make(chan struct{})
	defer close(done)

	go b.pumpStatusEvery(status, done, time.Millisecond)
	select {
	case got := <-updates:
		if got.Update != protocol.UpdStatus {
			t.Fatalf("update = %+v, want Status", got)
		}
		if got.Mode != protocol.ModePlaceholders {
			t.Fatalf("mode = %q, want machine value %q", got.Mode, protocol.ModePlaceholders)
		}
	case <-time.After(time.Second):
		t.Fatal("no Status update")
	}
}

type oneShotStatus struct {
	st   engine.Status
	once sync.Once
}

func (s *oneShotStatus) Status() (engine.Status, error) {
	var out engine.Status
	s.once.Do(func() { out = s.st })
	return out, nil
}

type fakeInbox struct {
	mu    sync.Mutex
	inbox engine.Inbox
}

func (f *fakeInbox) Inbox() (engine.Inbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return engine.Inbox{
		Conflicts: append([]string(nil), f.inbox.Conflicts...),
		Errored:   append([]engine.ErroredUpload(nil), f.inbox.Errored...),
	}, nil
}

func (f *fakeInbox) set(in engine.Inbox) {
	f.mu.Lock()
	f.inbox = in
	f.mu.Unlock()
}

func TestPumpInboxEmitsInitialEmptyThenChanges(t *testing.T) {
	updates := make(chan protocol.Update, 8)
	b := &Backend{updating: func(u protocol.Update) {
		select {
		case updates <- u:
		default:
		}
	}}
	inbox := &fakeInbox{}
	done := make(chan struct{})
	defer close(done)

	go b.pumpInboxEvery(inbox, done, time.Millisecond)

	select {
	case got := <-updates:
		if got.Update != protocol.UpdInbox || len(got.Conflicts) != 0 || len(got.Errored) != 0 {
			t.Fatalf("initial inbox = %+v, want empty Inbox", got)
		}
	case <-time.After(time.Second):
		t.Fatal("no initial Inbox update")
	}

	inbox.set(engine.Inbox{
		Conflicts: []string{"Docs/conflict.txt"},
		Errored:   []engine.ErroredUpload{{Path: "Docs/bad.txt", Error: "upload failed"}},
	})
	deadline := time.After(2 * time.Second)
	for {
		select {
		case got := <-updates:
			if got.Update != protocol.UpdInbox {
				continue
			}
			if len(got.Conflicts) == 1 && got.Conflicts[0] == "Docs/conflict.txt" &&
				len(got.Errored) == 1 && got.Errored[0].Path == "Docs/bad.txt" &&
				got.Errored[0].Error == "upload failed" {
				return
			}
		case <-deadline:
			t.Fatal("inbox change was never emitted")
		}
	}
}
