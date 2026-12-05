package engine_test

import (
	"testing"
)

// The Inbox is DB-backed: parked remote conflicts and terminally errored
// uploads (with their error text) come from the same rows Status counts.
func TestInboxReadsDBConflictsAndErroredUploads(t *testing.T) {
	fx := start(t)
	waitForSynced(t, fx.db, "hello.txt")

	if err := fx.db.SetRemoteConflicted("hello.txt", true); err != nil {
		t.Fatal(err)
	}
	if err := fx.db.MarkUploadErrored("hello.txt", "upload failed: disk on fire"); err != nil {
		t.Fatal(err)
	}

	in, err := fx.handle.Inbox()
	if err != nil {
		t.Fatalf("Inbox: %v", err)
	}
	if len(in.Conflicts) != 1 || in.Conflicts[0] != "hello.txt" {
		t.Fatalf("conflicts = %v, want [hello.txt]", in.Conflicts)
	}
	if len(in.Errored) != 1 || in.Errored[0].Path != "hello.txt" ||
		in.Errored[0].Error != "upload failed: disk on fire" {
		t.Fatalf("errored = %+v", in.Errored)
	}

	st, err := fx.handle.Status()
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.ConflictedNodes != len(in.Conflicts) || st.ErroredNodes != len(in.Errored) {
		t.Fatalf("status conflicts/errored = %d/%d, inbox = %d/%d",
			st.ConflictedNodes, st.ErroredNodes, len(in.Conflicts), len(in.Errored))
	}

	if err := fx.db.SetRemoteConflicted("hello.txt", false); err != nil {
		t.Fatal(err)
	}
	if err := fx.db.ClearUploadFailures("hello.txt"); err != nil {
		t.Fatal(err)
	}
	in, err = fx.handle.Inbox()
	if err != nil {
		t.Fatalf("Inbox after clear: %v", err)
	}
	if len(in.Conflicts) != 0 || len(in.Errored) != 0 {
		t.Fatalf("inbox after clear = %+v, want empty", in)
	}
}
