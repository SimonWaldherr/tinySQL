package storage

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPagedIndexCompactIntegerFileSize(t *testing.T) {
	const n = 32_768
	table := NewTable("readings", []Column{
		{Name: "id", Type: Int64Type},
		{Name: "recorded_at", Type: Int64Type},
		{Name: "sensor", Type: Int64Type},
		{Name: "value", Type: Int64Type},
	}, false)
	table.Rows = make([][]any, n)
	for i := range table.Rows {
		table.Rows[i] = []any{int64(i), int64(1_730_000_000 + i), int64(i % 24), int64(i%513 - 256)}
	}
	size := func(compact bool) int64 {
		t.Helper()
		dir := t.TempDir()
		db, err := OpenDB(StorageConfig{Mode: ModePagedIndex, Path: dir, CompactIntegerRows: compact})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(filepath.Join(dir, pagedIndexFilename))
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	legacy, compact := size(false), size(true)
	t.Logf("%d rows: %d bytes legacy, %d bytes compact", n, legacy, compact)
	if compact*100 > legacy*80 {
		t.Fatalf("compact file should save at least 20%%")
	}
}

func TestPagedIndexCompactIntegersAcrossReopen(t *testing.T) {
	const tenant, name = "default", "samples"
	cfg := StorageConfig{Mode: ModePagedIndex, Path: t.TempDir()}
	open := func(cfg StorageConfig) *DB {
		t.Helper()
		db, err := OpenDB(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	closeDB := func(db *DB) {
		t.Helper()
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	cfg.CompactIntegerRows = true
	db := open(cfg)
	table := NewTable(name, []Column{{Name: "id", Type: Int64Type}, {Name: "reading", Type: Float64Type}}, false)
	table.Rows = [][]any{{int64(math.MinInt64), float64(1)}, {int64(42), nil}}
	if err := table.CreateSecondaryIndex("samples_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	if err := db.Put(tenant, table); err != nil {
		t.Fatal(err)
	}
	closeDB(db)

	cfg.CompactIntegerRows = false
	db = open(cfg)
	loaded, err := db.Get(tenant, name)
	if err != nil || !reflect.DeepEqual(table.Rows, loaded.Rows) {
		t.Fatalf("loaded %v, error %v", loaded, err)
	}
	// Rewrite rows from a materialized table, then exercise the append path.
	if err := db.Replace(tenant, loaded); err != nil {
		t.Fatal(err)
	}
	appended := []any{int64(math.MaxInt64), float64(2)}
	if ok, err := db.AppendRowsFast(tenant, name, [][]any{appended}); err != nil || !ok {
		t.Fatalf("append handled=%t, error %v", ok, err)
	}
	if !db.DiscardCachedTable(tenant, name) {
		t.Fatal("expected to discard the pre-append table")
	}
	closeDB(db)

	cfg.ReadOnly = true
	db = open(cfg)
	cursor, ok, err := db.OpenPagedTableCursor(tenant, name)
	if !ok || err != nil {
		t.Fatalf("cursor available=%t, error %v", ok, err)
	}
	rows, err := cursor.NextBatch(3)
	want := append(table.Rows, appended)
	if err != nil || !reflect.DeepEqual(rows, want) {
		t.Fatalf("scan rows %v, want %v, error %v", rows, want, err)
	}
	indexed, ok, err := db.backend.(*PagedIndexBackend).LookupIndexRows(tenant, name, "samples_id", []any{int64(math.MaxInt64)})
	if !ok || err != nil || !reflect.DeepEqual(indexed, [][]any{appended}) {
		t.Fatalf("lookup rows %v, handled=%t, error %v", indexed, ok, err)
	}
}
