package storage

import (
	"errors"
	"testing"
)

func TestAccessConfigValidation(t *testing.T) {
	for _, cfg := range []StorageConfig{
		{ReadOnly: true, AppendOnly: true},
		{TableAccess: map[TableRef]AccessMode{{"default", "t"}: 99}},
		{TableAccess: map[TableRef]AccessMode{{"default", "T"}: AccessAppendOnly, {"DEFAULT", "t"}: AccessReadOnly}},
	} {
		if db, err := OpenDB(cfg); err == nil {
			db.Close()
			t.Fatalf("invalid policy accepted: %+v", cfg)
		}
	}
}

func TestTableAccessPrecedence(t *testing.T) {
	db, err := OpenDB(StorageConfig{
		Mode:       ModeMemory,
		AppendOnly: true,
		TableAccess: map[TableRef]AccessMode{
			{"default", "tiles"}:  AccessReadOnly,
			{"default", "events"}: AccessReadWrite,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put("default", NewTable("tiles", nil, false)); !errors.Is(err, ErrReadOnlyStorage) {
		t.Fatalf("create protected table: %v", err)
	}
	for _, name := range []string{"events", "new_table"} {
		table := NewTable(name, []Column{{Name: "id", Type: IntType}}, false)
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
		if err := db.Replace("default", table); !errors.Is(err, ErrAppendOnly) {
			t.Fatalf("replace %s: %v", name, err)
		}
		if err := db.Drop("default", name); !errors.Is(err, ErrAppendOnly) {
			t.Fatalf("drop %s: %v", name, err)
		}
	}
}

func TestReadOnlyStatementSnapshot(t *testing.T) {
	db := NewDB()
	defer db.Close()
	for _, name := range []string{"tiles", "events"} {
		table := NewTable(name, []Column{{Name: "id", Type: IntType}}, false)
		table.Rows = [][]any{{1}}
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.RestrictTables("default", AccessReadOnly, "tiles"); err != nil {
		t.Fatal(err)
	}
	db.LockContentForWrite()
	defer db.UnlockContentForWrite()
	snapshot := db.SnapshotForStatement()
	defer db.ReleaseStatementSnapshot(snapshot)
	saved := snapshot.tables["default"]
	if saved["tiles"].state != nil || saved["events"].state == nil {
		t.Fatal("unexpected rollback copies")
	}
	events := saved["events"].table
	events.Rows[0][0] = 42
	db.RestoreStatementSnapshot(snapshot)
	tiles, err := db.Get("default", "tiles")
	if err != nil || tiles != saved["tiles"].table || events.Rows[0][0] != 1 {
		t.Fatalf("rollback: %v", err)
	}
}

func BenchmarkStaticTableRollback(b *testing.B) {
	for _, sealed := range []bool{false, true} {
		name := "writable"
		if sealed {
			name = "read-only"
		}
		b.Run(name, func(b *testing.B) {
			db := NewDB()
			defer db.Close()
			t := NewTable("tiles", []Column{{Name: "id", Type: IntType}, {Name: "data", Type: BlobType}}, false)
			for i := range 100000 {
				t.Rows = append(t.Rows, []any{i, make([]byte, 96)})
			}
			if err := db.Put("default", t); err != nil {
				b.Fatal(err)
			}
			if sealed {
				if err := db.RestrictTables("default", AccessReadOnly, "tiles"); err != nil {
					b.Fatal(err)
				}
			}
			db.LockContentForWrite()
			defer db.UnlockContentForWrite()
			b.ReportAllocs()
			for b.Loop() {
				snapshot := db.SnapshotForStatement()
				db.ReleaseStatementSnapshot(snapshot)
			}
		})
	}
}
