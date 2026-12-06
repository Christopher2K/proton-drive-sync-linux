package engine_test

import "testing"

// A user file that merely ends in `.pds-part` is not an engine temp: it must
// be uploaded and tracked like any other local file (regression for suffix
// matching suppressing real user content).
func TestUserPdsPartSuffixFilesSyncNormally(t *testing.T) {
	fx := start(t)
	for _, rel := range []string{
		"user.pds-part",
		"report.pds-part",
		".pds-notes.pds-part",
		"not-a-temp.pds-part.md",
	} {
		fx.write(rel, []byte("user file: "+rel))
	}
	for _, rel := range []string{
		"user.pds-part",
		"report.pds-part",
		".pds-notes.pds-part",
		"not-a-temp.pds-part.md",
	} {
		waitForSynced(t, fx.db, rel)
		if _, ok := fx.mock.FindUID("root", rel); !ok {
			t.Errorf("%s was not uploaded", rel)
		}
	}
}
