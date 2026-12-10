package main

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func TestSQLiteSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	from := filepath.Join(dir, "from.sqlite")
	snapshot := filepath.Join(dir, "source.gob.gz")
	walPath := filepath.Join(dir, "source.gob.wal")
	src, err := sql.Open("sqlite", from)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	const amount = "12345678901234567890.123456789"
	if _, err := src.Exec(`CREATE TABLE readings (id INTEGER, label TEXT, payload BLOB, amount "TEXT DECIMAL")`); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Exec(`WITH RECURSIVE seq(id) AS (SELECT 1 UNION ALL SELECT id+1 FROM seq WHERE id < 300)
		INSERT INTO readings SELECT id, 'München', CASE WHEN id = 100 THEN NULL ELSE X'00FF80' END, ? FROM seq`, amount); err != nil {
		t.Fatal(err)
	}
	if err := runImportDB([]string{"-dsn", "sqlite://" + from, "-source-table", "readings", "-db-file", snapshot}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	db, err := openMigrationExportSource(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(walPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("opening a standalone export source created a WAL: %v", err)
	}
	db, err = tinysql.LoadFromFile(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	migrationExec(t, db, `INSERT INTO readings VALUES (301, 'WAL', X'0011', '`+amount+`')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	wal, err := os.ReadFile(walPath)
	if err != nil || len(wal) == 0 {
		t.Fatalf("expected a committed change in the WAL: %v", err)
	}

	for _, mode := range []string{"full", "incremental"} {
		t.Run(mode, func(t *testing.T) {
			to := filepath.Join(dir, mode+".sqlite")
			dst, err := sql.Open("sqlite", to)
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			if _, err := dst.Exec(`CREATE TABLE readings (id INTEGER PRIMARY KEY, label TEXT, payload BLOB, amount TEXT)`); err != nil {
				t.Fatal(err)
			}
			args := []string{"-dsn", "sqlite://" + to, "-db-file", snapshot, "-table", "readings", "-mode", mode}
			if mode == "incremental" {
				args = append(args, "-key-col", "id", "-state-file", filepath.Join(dir, "state.json"))
			}
			if err := runExportDB(args); err != nil {
				t.Fatal(err)
			}
			var count, nulls int
			if err := dst.QueryRow(`SELECT COUNT(*), COUNT(*) - COUNT(payload) FROM readings`).Scan(&count, &nulls); err != nil || count != 301 || nulls != 1 {
				t.Fatalf("got %d rows, %d NULL payloads: %v", count, nulls, err)
			}
			for _, want := range []struct {
				id      int
				label   string
				payload []byte
			}{{1, "München", []byte{0, 255, 128}}, {301, "WAL", []byte{0, 17}}} {
				var label string
				var payload []byte
				var decimal string
				if err := dst.QueryRow(`SELECT label, payload, amount FROM readings WHERE id = ?`, want.id).Scan(&label, &payload, &decimal); err != nil || label != want.label || !bytes.Equal(payload, want.payload) || decimal != amount {
					t.Fatalf("row %d: label=%q payload=%x amount=%s err=%v", want.id, label, payload, decimal, err)
				}
			}
		})
	}
	if after, err := os.ReadFile(snapshot); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("source snapshot was changed: %v", err)
	}
	if after, err := os.ReadFile(walPath); err != nil || !bytes.Equal(wal, after) {
		t.Fatalf("source WAL was changed: %v", err)
	}
}

func TestExportMissingSnapshotLeavesTargetUntouched(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "output.sqlite")
	err := runExportDB([]string{"-dsn", "sqlite://" + target, "-db-file", filepath.Join(dir, "missing.gob"), "-table", "readings"})
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing snapshot: %v", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("opened the target with a missing source: %v", err)
	}
}
