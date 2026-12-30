package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCreatePagedArtifactExclusive(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "private")
	for _, cfg := range []StorageConfig{{Path: dir}, {Path: dir, Mode: ModePagedIndex, ReadOnly: true}, {Mode: ModePagedIndex}} {
		if _, err := cfg.CreatePagedArtifact(); err == nil {
			t.Fatalf("accepted invalid configuration %+v", cfg)
		}
	}
	cfg := StorageConfig{Mode: ModePagedIndex, Path: dir}
	db, err := cfg.CreatePagedArtifact()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cfg.CreatePagedArtifact(); !errors.Is(err, os.ErrExist) {
		t.Fatalf("reopened artifact: %v", err)
	}
}
