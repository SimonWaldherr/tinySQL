package storage

import (
	"path/filepath"
	"testing"
)

func TestSavepointRestoreWritesOnlyChangedPositions(t *testing.T) {
	db, err := OpenDB(StorageConfig{
		Mode: ModeAdvancedWAL, Path: filepath.Join(t.TempDir(), "db"), WALSync: WALSyncNormal,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	table := NewTable("items", []Column{
		{Name: "id", Type: IntType, Constraint: PrimaryKey},
		{Name: "label", Type: TextType},
	}, false)
	const rows = 4096
	for i := range rows {
		table.Rows = append(table.Rows, []any{i, "original"})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	saved := db.SnapshotForWriteTx()
	if opened, err := db.BeginAmbientWALTx(); !opened || err != nil {
		t.Fatalf("begin ambient WAL: opened=%v err=%v", opened, err)
	}
	defer db.AbortAmbientWALTx()
	table.Rows[0] = []any{0, "temporary"}
	table.Rows[rows-1] = []any{rows - 1, "temporary"}
	table.Rows = append(table.Rows, []any{rows, "extra"})

	wal := db.AdvancedWAL()
	begin := wal.GetNextLSN()
	if err := db.LogSavepointRestore(saved); err != nil {
		t.Fatal(err)
	}
	const want = 3 // two inverse UPDATEs and one trailing DELETE
	if got := wal.GetNextLSN() - begin; got != want {
		t.Fatalf("compensation records = %d, want %d", got, want)
	}
}
