package session

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"pds.dev/engine-go/internal/protocol"
)

func startSession(t *testing.T) (*Session, string, func()) {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "engine.sock")
	sess := New(Config{Root: t.TempDir(), SocketPath: socket}, newStubBackend())
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- sess.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(socket); err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("socket never appeared")
		}
		time.Sleep(10 * time.Millisecond)
	}
	stop := func() {
		cancel()
		select {
		case err := <-served:
			if err != nil {
				t.Errorf("session.Run: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("session did not stop")
		}
	}
	return sess, socket, stop
}

func dialSession(t *testing.T, socket string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	return conn, bufio.NewReader(conn)
}

func readUpdate(t *testing.T, r *bufio.Reader) protocol.Update {
	t.Helper()
	line, err := r.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read update: %v", err)
	}
	var u protocol.Update
	if err := json.Unmarshal(line, &u); err != nil {
		t.Fatalf("bad update line: %v", err)
	}
	return u
}

func writeCommand(t *testing.T, conn net.Conn, line string) {
	t.Helper()
	if _, err := conn.Write([]byte(line + "\n")); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotStatusIsNullUntilProduced(t *testing.T) {
	sess := New(Config{}, newStubBackend())
	if snap := sess.snapshotLocked(); snap.StatusSnapshot != nil {
		t.Fatalf("initial status = %+v, want null", snap.StatusSnapshot)
	}

	sess.broadcast(protocol.Update{
		Update: protocol.UpdStatus,
		State:  "running",
		Mode:   protocol.ModeMirror,
	})
	if snap := sess.snapshotLocked(); snap.StatusSnapshot == nil {
		t.Fatal("produced status is null")
	}

	sess.broadcast(protocol.Update{Update: protocol.UpdModeSwitched, Mode: protocol.ModePlaceholders})
	if snap := sess.snapshotLocked(); snap.StatusSnapshot != nil {
		t.Fatalf("status after session reset = %+v, want null", snap.StatusSnapshot)
	}
}

func TestHelloSnapshotCarriesCachedState(t *testing.T) {
	sess, socket, stop := startSession(t)
	defer stop()

	sess.broadcast(protocol.Update{Update: protocol.UpdAuthOk, Email: "a@b.c"})
	sess.broadcast(protocol.Update{
		Update:             protocol.UpdStatus,
		State:              "running",
		SyncedNodes:        3,
		DirtyNodes:         1,
		QueuedTombstones:   2,
		ErroredNodes:       4,
		ConflictedNodes:    5,
		Mode:               protocol.ModePlaceholders,
		CacheCap:           nil,
		CacheUsed:          10737418240,
		NeedsSignIn:        false,
		SidecarUnavailable: true,
	})
	sess.broadcast(protocol.Update{
		Update:    protocol.UpdInbox,
		Conflicts: []string{"Docs/conflict.txt"},
		Errored:   []protocol.ErroredItem{{Path: "Docs/bad.txt", Error: "upload failed"}},
	})
	sess.broadcast(protocol.Update{Update: protocol.UpdLayoutMigrated})
	sess.broadcast(protocol.Update{Update: protocol.UpdEngineStarted})

	conn, r := dialSession(t, socket)
	defer conn.Close()
	writeCommand(t, conn, `{"cmd":"Hello","protocol":1}`)

	snap := readUpdate(t, r)
	if snap.Update != protocol.UpdSnapshot || snap.Protocol != protocol.ProtocolVersion {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.Instance == "" || snap.Seq != "5" {
		t.Fatalf("instance=%q seq=%q, want non-empty instance and seq 5", snap.Instance, snap.Seq)
	}
	if snap.Phase != protocol.PhaseRunning {
		t.Errorf("phase = %q, want %q", snap.Phase, protocol.PhaseRunning)
	}
	if snap.Auth == nil || snap.Auth.State != protocol.AuthStateSignedIn ||
		snap.Auth.Email == nil || *snap.Auth.Email != "a@b.c" {
		t.Errorf("auth = %+v", snap.Auth)
	}
	st := snap.StatusSnapshot
	if st == nil {
		t.Fatal("snapshot has no status")
	}
	if st.Mode != protocol.ModePlaceholders {
		t.Errorf("mode = %q, want %q", st.Mode, protocol.ModePlaceholders)
	}
	if st.CacheCap != nil {
		t.Errorf("cache_cap = %v, want null (unlimited)", *st.CacheCap)
	}
	if st.CacheUsed != "10737418240" || st.SyncedNodes != "3" || st.DirtyNodes != "1" ||
		st.QueuedTombstones != "2" || st.ErroredNodes != "4" || st.ConflictedNodes != "5" {
		t.Errorf("status numeric strings = %+v", st)
	}
	if !st.SidecarUnavailable {
		t.Error("sidecar_unavailable lost")
	}
	in := snap.InboxSnapshot
	if in == nil || len(in.Conflicts) != 1 || in.Conflicts[0] != "Docs/conflict.txt" ||
		len(in.Errored) != 1 || in.Errored[0] != (protocol.ErroredItem{Path: "Docs/bad.txt", Error: "upload failed"}) {
		t.Errorf("inbox = %+v", in)
	}
	life := snap.Lifecycle
	if life == nil || !life.EngineStarted || !life.LayoutMigrated || life.MountError != nil || life.Fatal != nil {
		t.Errorf("lifecycle = %+v", life)
	}
}

func TestSnapshotCarriesMountAndFatalNotices(t *testing.T) {
	sess, socket, stop := startSession(t)
	defer stop()

	sess.broadcast(protocol.Update{Update: protocol.UpdAuthOk, Email: "a@b.c"})
	sess.broadcast(protocol.Update{Update: protocol.UpdMountUnavailable, Error: "FUSE is not available"})
	sess.broadcast(protocol.Update{Update: protocol.UpdFailed, Error: "mount failed"})

	conn, r := dialSession(t, socket)
	defer conn.Close()
	writeCommand(t, conn, `{"cmd":"Hello","protocol":1}`)
	snap := readUpdate(t, r)
	for snap.Update != protocol.UpdSnapshot {
		// The legacy early-failure replay may precede the requested Snapshot.
		snap = readUpdate(t, r)
	}
	if snap.Phase != protocol.PhaseFailed {
		t.Errorf("phase = %q, want %q", snap.Phase, protocol.PhaseFailed)
	}
	if snap.Lifecycle == nil || snap.Lifecycle.MountError == nil ||
		*snap.Lifecycle.MountError != "FUSE is not available" {
		t.Errorf("mount notice = %+v", snap.Lifecycle)
	}
	if snap.Lifecycle.Fatal == nil || *snap.Lifecycle.Fatal != "mount failed" {
		t.Errorf("fatal notice = %+v", snap.Lifecycle)
	}
}

func TestStartLoginUpdatesReachSnapshot(t *testing.T) {
	_, socket, stop := startSession(t)
	defer stop()

	conn, r := dialSession(t, socket)
	defer conn.Close()
	writeCommand(t, conn, `{"cmd":"StartLogin"}`)

	// Drain the live login updates first: that proves the cache was fed by the
	// same broadcast path the legacy shell uses.
	var loginURL protocol.Update
	for loginURL.Update != protocol.UpdLoginUrl {
		loginURL = readUpdate(t, r)
	}
	if loginURL.URL != "https://account.example/login" || loginURL.UserCode != "ABCD-EFGH" {
		t.Fatalf("login url update = %+v", loginURL)
	}

	writeCommand(t, conn, `{"cmd":"Hello","protocol":1}`)
	snap := readUpdate(t, r)
	if snap.Update != protocol.UpdSnapshot {
		t.Fatalf("update = %q, want Snapshot", snap.Update)
	}
	if snap.Auth == nil || snap.Auth.State != protocol.AuthStateLoginPending {
		t.Fatalf("auth = %+v", snap.Auth)
	}
	if snap.Auth.LoginURL == nil || *snap.Auth.LoginURL != loginURL.URL ||
		snap.Auth.UserCode == nil || *snap.Auth.UserCode != loginURL.UserCode {
		t.Errorf("snapshot login recovery fields = %+v", snap.Auth)
	}
	if snap.Phase != protocol.PhaseLogin {
		t.Errorf("phase = %q, want %q", snap.Phase, protocol.PhaseLogin)
	}
}

func TestSnapshotIsPerClientAndSequenceAdvances(t *testing.T) {
	sess, socket, stop := startSession(t)
	defer stop()

	c1, r1 := dialSession(t, socket)
	defer c1.Close()
	c2, r2 := dialSession(t, socket)
	defer c2.Close()

	writeCommand(t, c1, `{"cmd":"Hello","protocol":1}`)
	writeCommand(t, c2, `{"cmd":"Hello","protocol":1}`)
	s1 := readUpdate(t, r1)
	s2 := readUpdate(t, r2)
	if s1.Update != protocol.UpdSnapshot || s2.Update != protocol.UpdSnapshot {
		t.Fatalf("hello responses = %q, %q", s1.Update, s2.Update)
	}
	if s1.Instance != s2.Instance || s1.Seq != s2.Seq {
		t.Fatalf("instances/sequences differ: %+v vs %+v", s1, s2)
	}

	sess.broadcast(protocol.Update{Update: protocol.UpdStatus, State: "running", Mode: protocol.ModeMirror})
	u1 := readUpdate(t, r1)
	u2 := readUpdate(t, r2)
	if u1.Update != protocol.UpdStatus || u2.Update != protocol.UpdStatus {
		t.Fatalf("broadcast updates = %q, %q", u1.Update, u2.Update)
	}
	if u1.Instance != s1.Instance || u2.Instance != s1.Instance {
		t.Fatalf("broadcast instance = %q/%q, want %q", u1.Instance, u2.Instance, s1.Instance)
	}
	if u1.Seq == s1.Seq || u2.Seq != u1.Seq {
		t.Fatalf("sequences snapshot=%q updates=%q/%q, want one shared advance", s1.Seq, u1.Seq, u2.Seq)
	}
	if u1.Seq != "1" || s1.Seq != "0" {
		t.Fatalf("sequences = snapshot %q update %q, want 0 then 1", s1.Seq, u1.Seq)
	}
}

func TestSnapshotAndInboxLargeFraming(t *testing.T) {
	sess, socket, stop := startSession(t)
	defer stop()

	conn, r := dialSession(t, socket)
	defer conn.Close()
	writeCommand(t, conn, `{"cmd":"Hello","protocol":1}`)
	if got := readUpdate(t, r); got.Update != protocol.UpdSnapshot {
		t.Fatalf("first response = %q", got.Update)
	}

	// More than the old 64 KiB Scanner ceiling, bounded by MaxInboxItems.
	errText := strings.Repeat("x", 96)
	errored := make([]protocol.ErroredItem, 0, protocol.MaxInboxItems)
	for i := 0; i < protocol.MaxInboxItems; i++ {
		errored = append(errored, protocol.ErroredItem{
			Path:  "large/" + strings.Repeat("p", 12) + "-" + itoa(i) + ".txt",
			Error: errText,
		})
	}
	sess.broadcast(protocol.Update{Update: protocol.UpdInbox, Errored: errored})
	update := readUpdate(t, r)
	if update.Update != protocol.UpdInbox || len(update.Errored) != protocol.MaxInboxItems {
		t.Fatalf("large inbox update has %d items, want %d", len(update.Errored), protocol.MaxInboxItems)
	}

	writeCommand(t, conn, `{"cmd":"Hello","protocol":1}`)
	line, err := r.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read large snapshot: %v", err)
	}
	if len(line) <= 64*1024 {
		t.Fatalf("snapshot line = %d bytes, want > 64 KiB", len(line))
	}
	var snap protocol.Update
	if err := json.Unmarshal(line, &snap); err != nil {
		t.Fatalf("decode large snapshot: %v", err)
	}
	if snap.Update != protocol.UpdSnapshot || snap.InboxSnapshot == nil ||
		len(snap.InboxSnapshot.Errored) != protocol.MaxInboxItems {
		t.Fatalf("large snapshot inbox = %+v", snap.InboxSnapshot)
	}
}

// ---- Shared language-neutral fixtures (testkit/fixtures) -------------------

const snapshotFixtureRoot = "../../../testkit/fixtures/protocol/snapshots.json"

type snapshotFixture struct {
	Name string `json:"name"`
	Line string `json:"line"`
}

func loadSnapshotFixture(t *testing.T, name string) snapshotFixture {
	t.Helper()
	data, err := os.ReadFile(snapshotFixtureRoot)
	if err != nil {
		t.Fatalf("read snapshot fixtures: %v", err)
	}
	var file struct {
		Format string            `json:"format"`
		Kind   string            `json:"kind"`
		Cases  []snapshotFixture `json:"cases"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatalf("decode snapshot fixtures: %v", err)
	}
	if file.Format != "pds-fixture/v1" || file.Kind != "protocol-snapshots" {
		t.Fatalf("fixture envelope = %s/%s", file.Format, file.Kind)
	}
	for _, c := range file.Cases {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("snapshot fixture %q not found", name)
	return snapshotFixture{}
}

// assertSameSnapshotJSON compares two protocol lines as JSON values so key
// order is irrelevant but every present/absent key and value type matters.
func assertSameSnapshotJSON(t *testing.T, got []byte, want string) {
	t.Helper()
	var gotValue, wantValue any
	if err := json.Unmarshal(got, &gotValue); err != nil {
		t.Fatalf("decode produced snapshot: %v\n%s", err, got)
	}
	if err := json.Unmarshal([]byte(want), &wantValue); err != nil {
		t.Fatalf("decode fixture snapshot: %v\n%s", err, want)
	}
	gotJSON, _ := json.Marshal(gotValue)
	wantJSON, _ := json.Marshal(wantValue)
	if string(gotJSON) != string(wantJSON) {
		t.Errorf("snapshot mismatch:\n got %s\nwant %s", got, want)
	}
}

func marshalSnapshot(t *testing.T, sess *Session) []byte {
	t.Helper()
	line, err := json.Marshal(sess.snapshotLocked())
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	return line
}

// The Go producer must emit the shared initial Snapshot exactly: no status
// section until the first Status, and empty replace-only sections.
func TestInitialSnapshotMatchesSharedFixture(t *testing.T) {
	fixture := loadSnapshotFixture(t, "initial-no-status")
	sess := New(Config{}, newStubBackend())
	sess.instance = "fixture-instance"
	sess.seq = 0
	assertSameSnapshotJSON(t, marshalSnapshot(t, sess), fixture.Line)
}

// A pending LoginUrl folds into the Snapshot at the next sequence without a
// status section.
func TestLoginPendingSnapshotMatchesSharedFixture(t *testing.T) {
	fixture := loadSnapshotFixture(t, "login-pending")
	sess := New(Config{}, newStubBackend())
	sess.instance = "fixture-instance"
	sess.seq = 3
	sess.broadcast(protocol.Update{
		Update:   protocol.UpdLoginUrl,
		URL:      "https://account.proton.me/desktop/login?app=drive",
		UserCode: "ABCD-EFGH",
	})
	assertSameSnapshotJSON(t, marshalSnapshot(t, sess), fixture.Line)
}

// A running Snapshot mirrors the shared fixture: decimal-string counts/bytes,
// cache_cap null for unlimited, and populated lifecycle/auth sections.
func TestRunningSnapshotMatchesSharedFixture(t *testing.T) {
	fixture := loadSnapshotFixture(t, "running-unlimited-cache")
	sess := New(Config{}, newStubBackend())
	sess.instance = "fixture-instance"
	sess.seq = 812

	sess.mu.Lock()
	sess.applyUpdateLocked(protocol.Update{Update: protocol.UpdAuthOk, Email: "a@b.c"})
	sess.applyUpdateLocked(protocol.Update{Update: protocol.UpdEngineStarted})
	sess.applyUpdateLocked(protocol.Update{
		Update:             protocol.UpdStatus,
		State:              "running",
		SyncedNodes:        3,
		DirtyNodes:         0,
		QueuedTombstones:   0,
		ErroredNodes:       1,
		ConflictedNodes:    2,
		Mode:               protocol.ModePlaceholders,
		CacheCap:           nil,
		CacheUsed:          10737418240,
		NeedsSignIn:        false,
		SidecarUnavailable: false,
	})
	sess.applyUpdateLocked(protocol.Update{Update: protocol.UpdInbox})
	sess.mu.Unlock()

	assertSameSnapshotJSON(t, marshalSnapshot(t, sess), fixture.Line)
}
