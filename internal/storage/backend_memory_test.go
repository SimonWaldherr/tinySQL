package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMemoryReadOnlyCloseLeavesSnapshotUntouched(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.gob")
	cfg := StorageConfig{Mode: ModeMemory, Path: path, ReadOnly: true}
	db, err := OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("closing a read-only database at a missing path left a file: %v", err)
	}

	if err := SaveToFile(NewDB(), path); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	db, err = OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
		t.Fatal("closing a read-only database rewrote its snapshot")
	}
}
