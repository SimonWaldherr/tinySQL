package storage

import (
	"bytes"
	"compress/gzip"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSnapshotDuplicateTable(t *testing.T) {
	for _, compact := range []bool{false, true} {
		for _, tenant := range []string{"ACME", "other"} {
			var buf bytes.Buffer
			dump := []diskTable{{Tenant: "acme", Name: "events"}, {Tenant: tenant, Name: "Events"}}
			if err := encodeSnapshot(&buf, dump, diskCatalog{}, compact, false, nil); err != nil {
				t.Fatal(err)
			}
			db, err := LoadFromBytes(buf.Bytes())
			if tenant == "ACME" {
				if db != nil || err == nil || !strings.Contains(err.Error(), "already exists") {
					t.Fatalf("compact=%t: duplicate table returned db=%p, err=%v", compact, db, err)
				}
			} else if err != nil {
				t.Fatalf("compact=%t: separate tenants: %v", compact, err)
			}
		}
	}
}

// Opening a corrupt checkpoint must fail before WAL replay or a later
// save-on-close can replace it with a partial database.
func TestOpenRejectsDuplicateTablesBeforeRecovery(t *testing.T) {
	for _, mode := range []StorageMode{ModeMemory, ModeWAL} {
		t.Run(mode.String(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db.gob")
			var buf bytes.Buffer
			tables := []diskTable{{Tenant: "a", Name: "events"}, {Tenant: "A", Name: "EVENTS"}}
			if err := encodeSnapshot(&buf, tables, diskCatalog{}, true, false, nil); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			db, err := OpenDB(StorageConfig{Mode: mode, Path: path})
			if db != nil || err == nil || !strings.Contains(err.Error(), "already exists") {
				t.Fatalf("opening duplicate tables returned db=%p, err=%v", db, err)
			}
			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, buf.Bytes()) {
				t.Fatal("failed open changed checkpoint")
			}
			if _, err := os.Stat(walPathForCheckpoint(path)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected WAL after failed open: %v", err)
			}
		})
	}
}

func TestDiskTableIntegrity(t *testing.T) {
	for _, tc := range []struct {
		name               string
		open               func(string, bool) (*DiskBackend, error)
		compressed, blocks bool
	}{
		{"json", NewJSONBackend, false, false},
		{"json.gz", NewJSONBackend, true, false},
		{"gob", NewDiskBackend, false, false},
		{"gob.gz", NewDiskBackend, true, false},
		{"blocks", NewDiskBackend, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := tc.open(t.TempDir(), tc.compressed)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			b.SetRowBlockFiles(tc.blocks)
			table := NewTable("Events", []Column{{Name: "id", Type: IntType}}, false)
			table.Rows = [][]any{{42}}
			if err := b.SaveTable("Acme", table); err != nil {
				t.Fatal(err)
			}
			path, err := b.resolveTablePath(b.getMeta("acme", "events").FilePath)
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range [][2]string{{"other", "events"}, {"acme", "other"}} {
				if _, err := b.readTableFile(path, key[0], key[1]); err == nil {
					t.Errorf("accepted table for %v", key)
				}
			}
			appendData := func(data string) {
				t.Helper()
				f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				if tc.compressed && !tc.blocks {
					w := gzip.NewWriter(f)
					if _, err := w.Write([]byte(data)); err != nil {
						t.Fatal(err)
					}
					if err := w.Close(); err != nil {
						t.Fatal(err)
					}
				} else if _, err := f.WriteString(data); err != nil {
					t.Fatal(err)
				}
			}
			if b.format == diskFormatJSON {
				appendData(" \r\n\t")
			}
			if got, err := b.LoadTable("ACME", "EVENTS"); err != nil || got == nil {
				t.Fatalf("valid table: %v", err)
			}
			appendData("{}")
			if _, err := b.LoadTable("acme", "events"); err == nil {
				t.Fatal("accepted trailing data")
			}
			if err := os.Rename(path, path+".moved"); err != nil {
				t.Fatal(err)
			}
			if _, err := b.LoadTable("acme", "events"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("missing file: %v", err)
			}
		})
	}
}

func TestDuplicateManifestTable(t *testing.T) {
	dir := t.TempDir()
	data := `{"tenants":{"a":{"events":{"name":"Events","file_path":"a/events.tbl"}},"A":{"events":{"name":"events","file_path":"a/other.tbl"}}}}`
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewDiskBackend(dir, false); err == nil || !strings.Contains(err.Error(), "duplicate manifest table") {
		t.Fatalf("duplicate manifest table: %v", err)
	}
}
