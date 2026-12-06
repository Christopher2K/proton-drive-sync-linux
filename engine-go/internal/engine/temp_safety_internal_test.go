package engine

import (
	"os"
	"path/filepath"
	"testing"
)

// hashedTemp is the exact engine-owned download sibling shape.
const hashedTemp = ".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709.pds-part"

func TestIsTempFileMatchesOnlyExactEngineShapes(t *testing.T) {
	for _, rel := range []string{
		hashedTemp,
		"docs/.pds-0123456789abcdef0123456789abcdef01234567.pds-part",
		"docs/report.pdstmp-123e4567-e89b-12d3-a456-426614174000",
		"report.pdstmp-123e4567-e89b-12d3-a456-426614174000",
	} {
		if !isTempFile(rel) {
			t.Errorf("isTempFile(%q) = false, want true", rel)
		}
	}
	// A bare `.pds-part` suffix is a user file, never a temp.
	for _, rel := range []string{
		"user.pds-part",
		"report.pds-part",
		"docs/user.pds-part",
		".pds-notes.pds-part",
		".pds-abc123.pds-part",
		".pds-.pds-part",
		".pds-da39a3ee5e6b4b0d3255bfef95601890afd8070.pds-part",
		".pds-da39a3ee5e6b4b0d3255bfef95601890afd80709a.pds-part",
		".pds-DA39A3EE5E6B4B0D3255BFEF95601890AFD80709.pds-part",
		".pds-da39a3ee5e6b4b0d3255bfef95601890afd8070g.pds-part",
		"not-a-temp.pds-part.md",
		"report.pds-part.bak",
		".pdstmp-123e4567-e89b-12d3-a456-426614174000",
	} {
		if isTempFile(rel) {
			t.Errorf("isTempFile(%q) = true, want false", rel)
		}
	}
}

func TestSweepTempsRemovesOnlyHashedEngineTemps(t *testing.T) {
	dir := t.TempDir()
	write := func(rel string) {
		t.Helper()
		abs := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(abs, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	swept := []string{
		hashedTemp,
		"docs/.pds-0123456789abcdef0123456789abcdef01234567.pds-part",
	}
	kept := []string{
		"user.pds-part",
		"report.pds-part",
		"docs/user.pds-part",
		".pds-notes.pds-part",
		".pds-abc123.pds-part",
		"not-a-temp.pds-part.md",
		"report.pds-part.bak",
		"docs/.pds-0123456789abcdef0123456789abcdef0123456.pds-part",
		"docs/report.pdstmp-123e4567-e89b-12d3-a456-426614174000",
	}
	for _, rel := range append(append([]string{}, swept...), kept...) {
		write(rel)
	}

	(&Engine{}).sweepTemps(dir)

	for _, rel := range swept {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(rel))); !os.IsNotExist(err) {
			t.Errorf("%s must be swept", rel)
		}
	}
	for _, rel := range kept {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(rel))); err != nil {
			t.Errorf("%s must be kept: %v", rel, err)
		}
	}
}
