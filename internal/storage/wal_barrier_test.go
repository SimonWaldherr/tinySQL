package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALSyncBoundary(t *testing.T) {
	f, err := os.Create(filepath.Join(t.TempDir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := &countingWriter{w: f}
	for range 2 {
		if _, err := w.Write([]byte("row")); err != nil {
			t.Fatal(err)
		}
		if w.synced {
			t.Fatal("write retained previous barrier")
		}
		if err := w.syncFile(f, WALSyncFull); err != nil {
			t.Fatal(err)
		}
		if !w.synced {
			t.Fatal("successful barrier lost")
		}
	}
	// A failed attempt can never cover bytes written since the last barrier.
	if _, err := w.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := w.syncFile(f, WALSyncFull); err == nil || w.synced {
			t.Fatal("failed sync counted as durable")
		}
	}
}
