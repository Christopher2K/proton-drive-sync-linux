package protocol

import (
	"encoding/json"
	"testing"
)

func TestDecodeShellCommands(t *testing.T) {
	cases := []struct {
		line string
		want Command
	}{
		{`{"cmd":"StartLogin"}`, Command{Cmd: CmdStartLogin}},
		{`{"cmd":"Pause"}`, Command{Cmd: CmdPause}},
		{`{"cmd":"Resume"}`, Command{Cmd: CmdResume}},
		{`{"cmd":"SignOut"}`, Command{Cmd: CmdSignOut}},
		{`{"cmd":"Shutdown"}`, Command{Cmd: CmdShutdown}},
		{`{"cmd":"SetMode","mode":"mirror"}`, Command{Cmd: CmdSetMode, Mode: "mirror"}},
		{`{"cmd":"SetCacheCap","cap":5}`, Command{Cmd: CmdSetCacheCap, Cap: u64ptr(5)}},
	}
	for _, tc := range cases {
		var got Command
		if err := json.Unmarshal([]byte(tc.line), &got); err != nil {
			t.Fatalf("decode %s: %v", tc.line, err)
		}
		if got.Cmd != tc.want.Cmd {
			t.Errorf("%s: cmd = %q, want %q", tc.line, got.Cmd, tc.want.Cmd)
		}
		if got.Mode != tc.want.Mode {
			t.Errorf("%s: mode = %q, want %q", tc.line, got.Mode, tc.want.Mode)
		}
		if (got.Cap == nil) != (tc.want.Cap == nil) || (got.Cap != nil && *got.Cap != *tc.want.Cap) {
			t.Errorf("%s: cap = %v, want %v", tc.line, got.Cap, tc.want.Cap)
		}
	}
}

// The serde tuple-variant indexed spelling must also be tolerated.
func TestDecodeIndexedCommands(t *testing.T) {
	var got Command
	if err := json.Unmarshal([]byte(`{"cmd":"SetMode","0":"placeholders"}`), &got); err != nil {
		t.Fatal(err)
	}
	if m := got.NormalizedMode(); m != "placeholders" {
		t.Errorf("NormalizedMode() = %q, want placeholders", m)
	}
	if err := json.Unmarshal([]byte(`{"cmd":"SetCacheCap","0":5}`), &got); err != nil {
		t.Fatal(err)
	}
	cap, ok := got.NormalizedCacheCap()
	if !ok || cap == nil || *cap != 5 {
		t.Errorf("NormalizedCacheCap() = %v, %v; want &5, true", cap, ok)
	}
}

// Update lines must match what mygo-shell's engineUpdate decodes, byte for
// byte against the Rust engine's serde output for the important variants.
func TestEncodeUpdatesGolden(t *testing.T) {
	cases := []struct {
		name string
		in   Update
		want string
	}{
		{"AuthRequired", Update{Update: UpdAuthRequired}, `{"update":"AuthRequired"}`},
		{"AuthOk", Update{Update: UpdAuthOk, Email: "a@b.c"}, `{"update":"AuthOk","email":"a@b.c"}`},
		{"LoginUrl", Update{Update: UpdLoginUrl, URL: "https://x", UserCode: "ABCD-EFGH"},
			`{"update":"LoginUrl","url":"https://x","user_code":"ABCD-EFGH"}`},
		{
			"Status",
			Update{Update: UpdStatus, State: "Running", SyncedNodes: 3, Mode: "placeholders", CacheCap: u64ptr(0), NeedsSignIn: true},
			// Some(0) serializes as 0 (serde omits only None), so a zero cap
			// is present on the wire — the shell distinguishes nil vs 0.
			`{"update":"Status","state":"Running","synced_nodes":3,"mode":"placeholders","cache_cap":0,"needs_sign_in":true}`,
		},
		{"Activity", Update{Update: UpdActivity, AtUnix: 1731000000, Kind: "Uploaded", Path: "a/b.txt"},
			`{"update":"Activity","at_unix":1731000000,"kind":"Uploaded","path":"a/b.txt"}`},
		{"Inbox", Update{Update: UpdInbox, Conflicts: []string{"x"}, Errored: []ErroredItem{{Path: "y", Error: "boom"}}},
			`{"update":"Inbox","conflicts":["x"],"errored":[{"path":"y","error":"boom"}]}`},
		{"Failed", Update{Update: UpdFailed, Error: "kaput"}, `{"update":"Failed","error":"kaput"}`},
		{"Exited", Update{Update: UpdExited, Reason: "shutdown"}, `{"update":"Exited","reason":"shutdown"}`},
	}
	for _, tc := range cases {
		got, err := MarshalUpdate(tc.in)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(got) != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.name, got, tc.want)
		}
	}
}

// cache_cap is Option<u64>: null must be expressible when present-but-null
// (unlimited), and omitted when never set.
func TestCacheCapNullVsAbsent(t *testing.T) {
	null := Update{Update: UpdStatus, CacheCap: nil}
	// Go cannot distinguish nil-pointer-set vs absent without a shadow flag,
	// so the protocol treats "field present with null" as simply omitted —
	// the shell reads both the same way (CacheCap *uint64 stays nil).
	b, _ := MarshalUpdate(null)
	if want := `{"update":"Status"}`; string(b) != want {
		t.Errorf("null cache_cap: got %s, want %s", b, want)
	}
	set := Update{Update: UpdStatus, CacheCap: u64ptr(1073741824)}
	b, _ = MarshalUpdate(set)
	if want := `{"update":"Status","cache_cap":1073741824}`; string(b) != want {
		t.Errorf("set cache_cap: got %s, want %s", b, want)
	}
}

func TestDecodeHelloCommand(t *testing.T) {
	var got Command
	if err := json.Unmarshal([]byte(`{"cmd":"Hello","protocol":1}`), &got); err != nil {
		t.Fatal(err)
	}
	if got.Cmd != CmdHello || got.Protocol != ProtocolVersion {
		t.Fatalf("Hello command = %+v, want cmd %q protocol %d", got, CmdHello, ProtocolVersion)
	}
}

// Snapshot is the additive protocol-1 contract. Byte/count/sequence values are
// decimal strings and cache_cap null means unlimited.
func TestSnapshotGolden(t *testing.T) {
	snap := Update{
		Update:   UpdSnapshot,
		Protocol: ProtocolVersion,
		Instance: "engine-instance-id",
		Seq:      "812",
		Phase:    PhaseRunning,
		Auth: &AuthSnapshot{
			State: AuthStateSignedIn,
			Email: strPtr("a@b.c"),
		},
		StatusSnapshot: &StatusSnapshot{
			State:            "running",
			Mode:             ModePlaceholders,
			CacheUsed:        "10737418240",
			SyncedNodes:      "3",
			QueuedTombstones: "0",
			NeedsSignIn:      false,
			CacheCap:         nil,
			DirtyNodes:       "0",
			ErroredNodes:     "1",
			ConflictedNodes:  "2",
		},
		InboxSnapshot: &InboxSnapshot{
			Conflicts: []string{},
			Errored:   []ErroredItem{},
		},
		Lifecycle: &LifecycleSnapshot{EngineStarted: true},
	}
	got, err := MarshalUpdate(snap)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"update":"Snapshot","protocol":1,"instance":"engine-instance-id","seq":"812","phase":"running","auth":{"state":"signed_in","email":"a@b.c","login_url":null,"user_code":null,"error":null},"status":{"state":"running","mode":"placeholders","cache_cap":null,"cache_used":"10737418240","synced_nodes":"3","dirty_nodes":"0","queued_tombstones":"0","errored_nodes":"1","conflicted_nodes":"2","needs_sign_in":false,"sidecar_unavailable":false},"inbox":{"conflicts":[],"errored":[]},"lifecycle":{"engine_started":true,"layout_migrated":false,"mount_error":null,"fatal":null}}`
	if string(got) != want {
		t.Errorf("Snapshot golden:\n got %s\nwant %s", got, want)
	}
}

func TestSnapshotCacheCapIsDecimalStringOrNull(t *testing.T) {
	cap := "18446744073709551615"
	snap := Update{Update: UpdSnapshot, StatusSnapshot: &StatusSnapshot{CacheCap: &cap}}
	b, err := MarshalUpdate(snap)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Status struct {
			CacheCap *string `json:"cache_cap"`
		} `json:"status"`
	}
	if err := json.Unmarshal(b, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Status.CacheCap == nil || *decoded.Status.CacheCap != cap {
		t.Fatalf("cache_cap = %v, want %q", decoded.Status.CacheCap, cap)
	}
}

func strPtr(v string) *string { return &v }

func u64ptr(v uint64) *uint64 { return &v }
