package protocol

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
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

// ---- Shared language-neutral fixtures (testkit/fixtures) -------------------

const fixtureRoot = "../../../testkit/fixtures"

type fixtureEnvelope struct {
	Format string `json:"format"`
	Kind   string `json:"kind"`
}

func loadFixtureJSON(t *testing.T, rel string, out any) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(fixtureRoot, rel))
	if err != nil {
		t.Fatalf("read fixture %s: %v", rel, err)
	}
	if err := json.Unmarshal(data, out); err != nil {
		t.Fatalf("decode fixture %s: %v", rel, err)
	}
}

func decodeFixtureValue(t *testing.T, raw []byte) any {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatalf("decode fixture JSON %s: %v", raw, err)
	}
	return v
}

func assertFixtureJSONEqual(t *testing.T, label string, got, want []byte) {
	t.Helper()
	if !reflect.DeepEqual(decodeFixtureValue(t, got), decodeFixtureValue(t, want)) {
		t.Errorf("%s:\n got %s\nwant %s", label, got, want)
	}
}

type commandFixtureFile struct {
	fixtureEnvelope
	Cases []struct {
		Name          string   `json:"name"`
		CanonicalLine string   `json:"canonical_line"`
		AcceptedLines []string `json:"accepted_lines"`
		Cmd           string   `json:"cmd"`
		Protocol      int      `json:"protocol"`
		Mode          *string  `json:"mode"`
		CapPresent    bool     `json:"cap_present"`
		Cap           *uint64  `json:"cap"`
	} `json:"cases"`
}

func TestCommandFixtures(t *testing.T) {
	var fx commandFixtureFile
	loadFixtureJSON(t, "protocol/commands.json", &fx)
	if fx.Format != "pds-fixture/v1" || fx.Kind != "protocol-commands" {
		t.Fatalf("fixture envelope = %+v", fx.fixtureEnvelope)
	}
	seen := map[string]bool{}
	for _, c := range fx.Cases {
		if seen[c.Name] {
			t.Fatalf("duplicate command fixture %q", c.Name)
		}
		seen[c.Name] = true
		lines := append([]string{c.CanonicalLine}, c.AcceptedLines...)
		for _, line := range lines {
			var got Command
			if err := json.Unmarshal([]byte(line), &got); err != nil {
				t.Errorf("%s: decode %s: %v", c.Name, line, err)
				continue
			}
			if got.Cmd != c.Cmd {
				t.Errorf("%s: cmd = %q, want %q (line %s)", c.Name, got.Cmd, c.Cmd, line)
			}
			if got.Protocol != c.Protocol {
				t.Errorf("%s: protocol = %d, want %d (line %s)", c.Name, got.Protocol, c.Protocol, line)
			}
			if c.Mode == nil {
				if m := got.NormalizedMode(); m != "" {
					t.Errorf("%s: mode = %q, want empty (line %s)", c.Name, m, line)
				}
			} else if m := got.NormalizedMode(); m != *c.Mode {
				t.Errorf("%s: mode = %q, want %q (line %s)", c.Name, m, *c.Mode, line)
			}
			if c.CapPresent {
				if c.Cap == nil {
					if got.Cap != nil {
						t.Errorf("%s: cap = %d, want absent/null (line %s)", c.Name, *got.Cap, line)
					}
				} else if got.Cap == nil || *got.Cap != *c.Cap {
					t.Errorf("%s: cap = %v, want %d (line %s)", c.Name, got.Cap, *c.Cap, line)
				}
			} else if got.Cap != nil {
				t.Errorf("%s: unexpected cap %d (line %s)", c.Name, *got.Cap, line)
			}
		}
	}
}

type updateFixtureFile struct {
	fixtureEnvelope
	Cases []struct {
		Name   string `json:"name"`
		Line   string `json:"line"`
		Update string `json:"update"`
		Go     struct {
			Roundtrip bool           `json:"roundtrip"`
			Expect    map[string]any `json:"expect"`
			Absent    []string       `json:"absent"`
		} `json:"go"`
	} `json:"cases"`
}

func TestUpdateFixtures(t *testing.T) {
	var fx updateFixtureFile
	loadFixtureJSON(t, "protocol/updates.json", &fx)
	if fx.Format != "pds-fixture/v1" || fx.Kind != "protocol-updates" {
		t.Fatalf("fixture envelope = %+v", fx.fixtureEnvelope)
	}
	seen := map[string]bool{}
	for _, c := range fx.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if seen[c.Name] {
				t.Fatalf("duplicate update fixture %q", c.Name)
			}
			seen[c.Name] = true

			raw, ok := decodeFixtureValue(t, []byte(c.Line)).(map[string]any)
			if !ok {
				t.Fatalf("fixture line is not an object: %s", c.Line)
			}
			for key, want := range c.Go.Expect {
				got, present := raw[key]
				if !present || !reflect.DeepEqual(got, want) {
					t.Errorf("decoded %q = %v (present %v), want %v", key, got, present, want)
				}
			}
			for _, key := range c.Go.Absent {
				if _, present := raw[key]; present {
					t.Errorf("%q must be omitted from %s", key, c.Line)
				}
			}

			var u Update
			if err := json.Unmarshal([]byte(c.Line), &u); err != nil {
				t.Fatalf("decode update: %v", err)
			}
			if u.Update != c.Update {
				t.Errorf("update = %q, want %q", u.Update, c.Update)
			}
			if c.Go.Roundtrip {
				encoded, err := MarshalUpdate(u)
				if err != nil {
					t.Fatalf("marshal update: %v", err)
				}
				assertFixtureJSONEqual(t, "decode→marshal", encoded, []byte(c.Line))
			}
		})
	}
}

type snapshotFixtureFile struct {
	fixtureEnvelope
	Cases []struct {
		Name string `json:"name"`
		Line string `json:"line"`
		Go   struct {
			Roundtrip bool           `json:"roundtrip"`
			Expect    map[string]any `json:"expect"`
			Absent    []string       `json:"absent"`
		} `json:"go"`
	} `json:"cases"`
}

func loadSnapshotFixtures(t *testing.T) snapshotFixtureFile {
	t.Helper()
	var fx snapshotFixtureFile
	loadFixtureJSON(t, "protocol/snapshots.json", &fx)
	if fx.Format != "pds-fixture/v1" || fx.Kind != "protocol-snapshots" {
		t.Fatalf("fixture envelope = %+v", fx.fixtureEnvelope)
	}
	return fx
}

func TestSnapshotFixtures(t *testing.T) {
	fx := loadSnapshotFixtures(t)
	seen := map[string]bool{}
	for _, c := range fx.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if seen[c.Name] {
				t.Fatalf("duplicate snapshot fixture %q", c.Name)
			}
			seen[c.Name] = true

			raw, ok := decodeFixtureValue(t, []byte(c.Line)).(map[string]any)
			if !ok {
				t.Fatalf("fixture line is not an object: %s", c.Line)
			}
			for key, want := range c.Go.Expect {
				got, present := raw[key]
				if !present || !reflect.DeepEqual(got, want) {
					t.Errorf("decoded %q = %v (present %v), want %v", key, got, present, want)
				}
			}
			for _, key := range c.Go.Absent {
				if _, present := raw[key]; present {
					t.Errorf("%q must be omitted from %s", key, c.Line)
				}
			}

			var u Update
			if err := json.Unmarshal([]byte(c.Line), &u); err != nil {
				t.Fatalf("decode snapshot: %v", err)
			}
			if u.Update != UpdSnapshot || u.Protocol != ProtocolVersion {
				t.Errorf("update = %q protocol = %d", u.Update, u.Protocol)
			}
			if c.Go.Roundtrip {
				encoded, err := MarshalUpdate(u)
				if err != nil {
					t.Fatalf("marshal snapshot: %v", err)
				}
				assertFixtureJSONEqual(t, "decode→marshal", encoded, []byte(c.Line))
			}
		})
	}
}

// Typed checks pin the Go representation, not just the JSON value: Snapshot
// counts/bytes/seq are strings, cache_cap is nil for unlimited, and status is
// nil before the first Status.
func TestSnapshotFixtureTypedValues(t *testing.T) {
	fx := loadSnapshotFixtures(t)
	byName := map[string]string{}
	for _, c := range fx.Cases {
		byName[c.Name] = c.Line
	}

	decode := func(name string) Update {
		t.Helper()
		line, ok := byName[name]
		if !ok {
			t.Fatalf("missing snapshot fixture %q", name)
		}
		var u Update
		if err := json.Unmarshal([]byte(line), &u); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return u
	}

	if u := decode("initial-no-status"); u.StatusSnapshot != nil {
		t.Errorf("initial status = %+v, want nil", u.StatusSnapshot)
	}
	if u := decode("explicit-null-status-input"); u.StatusSnapshot != nil {
		t.Errorf("explicit null status = %+v, want nil", u.StatusSnapshot)
	}

	unlimited := decode("running-unlimited-cache").StatusSnapshot
	if unlimited == nil {
		t.Fatal("running-unlimited-cache has no status")
	}
	if unlimited.CacheCap != nil {
		t.Errorf("unlimited cache_cap = %q, want nil", *unlimited.CacheCap)
	}
	if unlimited.SyncedNodes != "3" || unlimited.CacheUsed != "10737418240" {
		t.Errorf("unlimited decimal strings = %+v", unlimited)
	}

	capped := decode("running-capped-cache-max-u64").StatusSnapshot
	if capped == nil || capped.CacheCap == nil || *capped.CacheCap != "18446744073709551615" {
		t.Errorf("capped cache_cap = %+v", capped)
	}
	if capped.SyncedNodes != "9007199254740993" || capped.CacheUsed != "12345678901234567890" {
		t.Errorf("capped decimal strings = %+v", capped)
	}

	stopped := decode("stopped-all-zero-strings").StatusSnapshot
	if stopped == nil {
		t.Fatal("stopped has no status")
	}
	for label, got := range map[string]string{
		"cache_used":        stopped.CacheUsed,
		"synced_nodes":      stopped.SyncedNodes,
		"dirty_nodes":       stopped.DirtyNodes,
		"queued_tombstones": stopped.QueuedTombstones,
		"errored_nodes":     stopped.ErroredNodes,
		"conflicted_nodes":  stopped.ConflictedNodes,
	} {
		if got != "0" {
			t.Errorf("%s = %q, want decimal string \"0\"", label, got)
		}
	}
}

// TestFixtureFilesParse keeps every shared fixture syntactically valid and
// tagged with the expected envelope, including the schema and root-key files
// consumed by other lanes.
func TestFixtureFilesParse(t *testing.T) {
	files := map[string]string{
		"protocol/commands.json":  "protocol-commands",
		"protocol/updates.json":   "protocol-updates",
		"protocol/snapshots.json": "protocol-snapshots",
		"root-key/vectors.json":   "root-key-vectors",
		"state/schema.json":       "state-schema",
	}
	for rel, kind := range files {
		var env fixtureEnvelope
		loadFixtureJSON(t, rel, &env)
		if env.Format != "pds-fixture/v1" || env.Kind != kind {
			t.Errorf("%s envelope = %+v, want kind %q", rel, env, kind)
		}
	}
}
