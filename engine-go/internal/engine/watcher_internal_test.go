package engine

import (
	"testing"
	"time"
)

// testWatcher builds a watcher skeleton that exercises the debounce
// coalescer and the asynchronous delivery path without fsnotify (the engine
// integration tests cover the real watcher). out is owned by the test.
func testWatcher(out chan []fsEvent) *watcher {
	return &watcher{
		root:          "/root",
		watched:       make(map[string]bool),
		out:           out,
		pending:       make(map[string]fsEvent),
		deferred:      make(map[string]fsEvent),
		deferredLimit: defaultWatcherDeferredLimit,
		wake:          make(chan struct{}, 1),
		closed:        make(chan struct{}),
		debounce:      10 * time.Millisecond,
	}
}

func stopTestWatcher(w *watcher) {
	w.closeOnce.Do(func() { close(w.closed) })
}

func addTestEvent(w *watcher, path, op string) {
	w.mu.Lock()
	w.pending[path] = fsEvent{Path: path, Op: op}
	w.mu.Unlock()
}

func drainUntil(t *testing.T, out <-chan []fsEvent, done func([]fsEvent) bool) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case batch := <-out:
			if done(batch) {
				return
			}
		case <-deadline:
			t.Fatal("timed out waiting for watcher batch")
		}
	}
}

// A held transfer blocks the engine's receive side. The watcher must keep
// accepting debounce flushes and deliver every path once the engine resumes;
// the old nonblocking send dropped batches as soon as out was full.
func TestWatcherDeliversAllBatchesWhileEngineBusy(t *testing.T) {
	out := make(chan []fsEvent, 1)
	w := testWatcher(out)
	go w.deliver()
	defer stopTestWatcher(w)

	paths := []string{"/root/a", "/root/b", "/root/c", "/root/d", "/root/e"}
	for _, p := range paths {
		addTestEvent(w, p, "write")
		w.flush()
	}
	// Read only after all flushes: the engine is "busy" for the whole burst.
	got := make(map[string]bool)
	deadline := time.After(5 * time.Second)
	for len(got) < len(paths) {
		select {
		case batch := <-out:
			for _, ev := range batch {
				if ev.Op == fsOverflowOp {
					t.Fatalf("unexpected overflow at %d paths", len(paths))
				}
				got[ev.Path] = true
			}
		case <-deadline:
			t.Fatalf("dropped watcher events: got %v, want all %v", got, paths)
		}
	}
	for _, p := range paths {
		if !got[p] {
			t.Fatalf("event for %s was dropped; got %v", p, got)
		}
	}
}

// Repeated edits of one path coalesce to the newest operation instead of
// being dropped while the engine is inside a transfer.
func TestWatcherCoalescesRepeatedEditsWhileEngineBusy(t *testing.T) {
	out := make(chan []fsEvent, 1)
	w := testWatcher(out)
	go w.deliver()
	defer stopTestWatcher(w)

	// Fill the single output slot so delivery is genuinely blocked.
	addTestEvent(w, "/root/blocker", "write")
	w.flush()
	addTestEvent(w, "/root/a", "create")
	w.flush()
	addTestEvent(w, "/root/a", "write")
	w.flush()
	addTestEvent(w, "/root/a", "remove")
	w.flush()

	lastOp := ""
	deadline := time.After(5 * time.Second)
	for {
		select {
		case batch := <-out:
			for _, ev := range batch {
				if ev.Path == "/root/a" {
					lastOp = ev.Op
				}
			}
		case <-time.After(150 * time.Millisecond):
			if lastOp != "remove" {
				t.Fatalf("coalesced op for /root/a = %q, want remove", lastOp)
			}
			return
		case <-deadline:
			t.Fatal("timed out draining watcher")
		}
	}
}

// Overflow is explicit: the bounded buffer discards its path set but the
// engine receives an fsOverflowOp marker to trigger a tree reconciliation.
func TestWatcherOverflowEmitsReconcileMarker(t *testing.T) {
	out := make(chan []fsEvent, 1)
	w := testWatcher(out)
	w.deferredLimit = 2
	go w.deliver()
	defer stopTestWatcher(w)

	// Occupy the output slot and then the delivery goroutine so later
	// flushes accumulate in deferred and can overflow.
	addTestEvent(w, "/root/first", "write")
	w.flush()
	addTestEvent(w, "/root/second", "write")
	w.flush()

	addTestEvent(w, "/root/x", "write")
	w.flush()
	addTestEvent(w, "/root/y", "write")
	w.flush()
	addTestEvent(w, "/root/z", "write")
	w.flush()

	sawOverflow := false
	deadline := time.After(5 * time.Second)
	for !sawOverflow {
		select {
		case batch := <-out:
			for _, ev := range batch {
				if ev.Op == fsOverflowOp {
					sawOverflow = true
				}
			}
		case <-deadline:
			t.Fatal("overflow marker was never delivered")
		}
	}
}
