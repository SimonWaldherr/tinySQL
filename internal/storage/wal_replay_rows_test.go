package storage

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestWALManagerReplaysMixedRowDeltas(t *testing.T) {
	cfg := StorageConfig{Mode: ModeWAL, Path: filepath.Join(t.TempDir(), "readings"), WALSync: WALSyncNormal}
	db, err := OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	table := NewTable("readings", []Column{
		{Name: "id", Type: IntType}, {Name: "metadata", Type: JsonType},
		{Name: "vector", Type: VectorType}, {Name: "payload", Type: BlobType},
	}, false)
	original := []any{1, map[string]any{"state": "original"}, []float64{1, 2}, []byte("old")}
	added := []any{2, map[string]any{"state": "added"}, []float64{3, 4}, []byte("new")}
	updated := []any{1, map[string]any{"state": "updated"}, []float64{5, 6}, []byte("changed")}
	table.Rows = [][]any{original}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	other := NewTable("other", []Column{{Name: "name", Type: TextType}}, false)
	other.Rows = [][]any{{"same transaction"}}
	if err := db.Put("default", other); err != nil {
		t.Fatal(err)
	}
	change := WALChange{Tenant: "default", Name: table.Name, Table: table}
	wal := db.WAL()
	if _, err := wal.LogTransaction([]WALChange{change, {Tenant: "default", Name: other.Name, Table: other}}); err != nil {
		t.Fatal(err)
	}
	table.MarkDirtyFrom(len(table.Rows))
	table.Rows = append(table.Rows, added)
	table.Version++
	if _, err := wal.LogTransaction([]WALChange{change}); err != nil {
		t.Fatal(err)
	}
	table.Rows[0] = updated
	table.MarkRowUpdated(0)
	table.Version++
	if _, err := wal.LogTransaction([]WALChange{change}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if status := reopened.HealthCheck().Recovery; status.Truncated || status.RecoveredTransactions != 3 {
		t.Fatalf("recovery status = %+v, want three complete transactions", status)
	}
	got, err := reopened.Get("default", table.Name)
	if err != nil {
		t.Fatal(err)
	}
	if want := [][]any{updated, added}; !reflect.DeepEqual(got.Rows, want) || got.Version != table.Version {
		t.Fatalf("restored rows/version = %v/%d, want %v/%d", got.Rows, got.Version, want, table.Version)
	}
	got, err = reopened.Get("default", other.Name)
	if err != nil || !reflect.DeepEqual(got.Rows, other.Rows) {
		t.Fatalf("recovery of the second table in the first transaction failed: %v", err)
	}
}
