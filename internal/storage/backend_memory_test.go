package storage

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"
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

func TestMemoryCloseSnapshotEncodings(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "new-compact"
		if legacy {
			name = "existing-legacy"
		}
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.gob.gz")
			if legacy {
				if err := SaveToFile(NewDB(), path); err != nil {
					t.Fatal(err)
				}
			}
			cfg := StorageConfig{Mode: ModeMemory, Path: path}
			db, err := OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			table := NewTable("docs", []Column{
				{Name: "id", Type: IntType},
				{Name: "strict", Type: JsonType, StrictJSON: true},
				{Name: "flexible", Type: JsonType},
			}, false)
			live := [][]any{{1, map[string]any{"kind": "note"}, `{"kind":"note"}`}, {2, nil, nil}}
			table.Rows = [][]any{append([]any(nil), live[0]...), append([]any(nil), live[1]...)}
			if err := db.Put("default", table); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(table.Rows, live) {
				t.Fatalf("close mutated the live rows: %#v", table.Rows)
			}
			if err := withSnapshotFile(path, func(r io.Reader) error {
				snapshot, err := readSnapshot(r, nil, nil)
				if err == nil && snapshot.compact == legacy {
					t.Errorf("compact snapshot = %t, want %t", snapshot.compact, !legacy)
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
			cfg.ReadOnly = true
			reopened, err := OpenDB(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			got := ResidentTable(reopened, "default", "docs")
			if got == nil {
				t.Fatal("reopened database is missing docs")
			}
			want := [][]any{{1, map[string]any{"kind": "note"}, map[string]any{"kind": "note"}}, {2, nil, nil}}
			if !reflect.DeepEqual(got.Rows, want) {
				t.Fatalf("reopened rows: %#v", got.Rows)
			}
		})
	}
}

func TestMemoryCloseWaitsForActiveWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.gob")
	db, err := OpenDB(StorageConfig{Mode: ModeMemory, Path: path})
	if err != nil {
		t.Fatal(err)
	}
	table := NewTable("numbers", []Column{{Name: "value", Type: IntType}}, false)
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	db.LockContentForWrite()
	unlock := sync.OnceFunc(db.UnlockContentForWrite)
	defer unlock()
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	deadline := time.After(5 * time.Second)
	for !db.HealthCheck().Closing {
		select {
		case err := <-closed:
			t.Fatalf("close returned before the writer finished: %v", err)
		case <-deadline:
			t.Fatal("close did not enter shutdown")
		case <-time.After(time.Millisecond):
		}
	}
	if err := db.CheckOpenForWrite(); !errors.Is(err, ErrDatabaseClosing) {
		t.Fatalf("would admit a new write during shutdown: %v", err)
	}
	// This writer already entered the critical section before Close began.
	table.Rows = [][]any{{42}}
	unlock()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-deadline:
		t.Fatal("close did not finish after releasing the writer")
	}
	reopened, err := OpenDB(StorageConfig{Mode: ModeMemory, Path: path, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := ResidentTable(reopened, "default", "numbers"); got == nil || !reflect.DeepEqual(got.Rows, [][]any{{42}}) {
		t.Fatalf("last write missing from saved table: %#v", got)
	}
}

func TestMemoryCloseCanRetryAfterSnapshotError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db.gob")
	seed := NewDB()
	table := NewTable("numbers", []Column{{Name: "value", Type: IntType}}, false)
	table.Rows = [][]any{{1}}
	if err := seed.Put("default", table); err != nil {
		t.Fatal(err)
	}
	if err := SaveCompactToFile(seed, path); err != nil {
		t.Fatal(err)
	}
	old, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	db, err := OpenDB(StorageConfig{Mode: ModeMemory, Path: path})
	if err != nil {
		t.Fatal(err)
	}
	table = ResidentTable(db, "default", "numbers")
	table.Rows[0] = []any{make(chan int)}
	if err := db.Close(); err == nil || db.IsClosed() {
		t.Fatalf("close error = %v, closed = %t", err, db.IsClosed())
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, old) {
		t.Fatalf("failed close replaced the original snapshot: %v", err)
	}
	if files, err := filepath.Glob(path + ".tmp*"); err != nil || len(files) != 0 {
		t.Fatalf("temporary snapshot files: %v, err: %v", files, err)
	}
	table.Rows[0] = []any{2}
	if err := db.Close(); err != nil || !db.IsClosed() {
		t.Fatalf("close retry error = %v, closed = %t", err, db.IsClosed())
	}
	snapshot, err := readSnapshotFile(path, nil)
	if err != nil || len(snapshot.tables) != 1 || !reflect.DeepEqual(snapshot.tables[0].Rows, [][]any{{2}}) {
		t.Fatalf("snapshot after retry: %#v, error: %v", snapshot.tables, err)
	}
}
