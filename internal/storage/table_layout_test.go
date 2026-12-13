package storage

import (
	"fmt"
	"testing"
)

func TestSnapshotColumnIsolation(t *testing.T) {
	src := NewTable("MÄRZ", []Column{
		{Name: "ID", Type: IntType, AutoIncrement: true, Constraint: PrimaryKey},
		{Name: "Ort", Type: TextType, ForeignKey: &ForeignKeyRef{Table: "places", Column: "city"}},
		{Name: "Data", Type: BlobType, HasDefault: true, DefaultValue: []byte{1}},
	}, false)
	src.AutoIncrementLast = 17
	original := src.ColumnBindings()
	meta := cloneTableMeta(src)
	tx := cloneTableForSharedTx(src)
	syncImage := takeTableSnapshot("default", src, snapshotToken{})
	defer syncImage.release()
	if err := tx.RenameColumn("ort", "Straße"); err != nil {
		t.Fatal(err)
	}
	if err := src.RenameColumn("Ort", "Stadt"); err != nil {
		t.Fatal(err)
	}
	if err := tx.AddColumn(Column{Name: "Zip", Type: IntType}); err != nil {
		t.Fatal(err)
	}
	tx.Cols[1].ForeignKey.Column = "new"
	tx.Cols[2].DefaultValue.([]byte)[0] = 2
	for _, tc := range []struct {
		table *Table
		name  string
	}{
		{src, "stadt"}, {meta, "ort"}, {syncImage.table, "ort"}, {tx, "straße"},
	} {
		table := tc.table
		if i, err := table.ColIndex(tc.name); err != nil || i != 1 {
			t.Fatalf("%s: index=%d, err=%v", tc.name, i, err)
		}
		if table.ColumnBindings()["märz."+tc.name] != 1 || table.AutoIncrementIndex() != 0 || table.AutoIncrementLast != 17 {
			t.Fatalf("incorrect schema for %s", tc.name)
		}
		if table != tx {
			if _, err := table.ColIndex("zip"); err == nil {
				t.Fatal("column leaked from transaction")
			}
			if table.Cols[1].ForeignKey.Column != "city" || table.Cols[2].DefaultValue.([]byte)[0] != 1 {
				t.Fatal("transaction mutated source metadata")
			}
		}
	}
	if original["märz.ort"] != 1 || tx.ColumnBindings()["märz.zip"] != 3 {
		t.Fatal("unexpected binding after schema change")
	}
}

func TestAddColumnRowIsolation(t *testing.T) {
	for _, width := range []int{1, 32, 1024} {
		cols := make([]Column, width)
		for i := range cols {
			cols[i] = Column{Name: fmt.Sprintf("n%d", i), Type: IntType}
		}
		table := NewTable("items", cols, false)
		for i := range 131 {
			row := make([]any, width+1)
			row[0], row[width] = i, "spare"
			table.Rows = append(table.Rows, row[:width])
		}
		old := cloneTableForRead(table)
		if err := table.AddColumn(Column{Name: "next", Type: IntType}); err != nil {
			t.Fatal(err)
		}
		for i, row := range table.Rows {
			if len(row) != width+1 || cap(row) != len(row) || row[0] != i || row[width] != nil {
				t.Fatalf("width %d, row %d: unexpected layout", width, i)
			}
			if prev := old.Rows[i]; len(prev) != width || prev[:width+1][width] != "spare" {
				t.Fatalf("width %d, row %d: changed snapshot", width, i)
			}
		}
	}
}

func TestStagedColumnIndexAcrossSchemaChanges(t *testing.T) {
	db := NewDB()
	defer db.Close()
	target := NewTable("orders", []Column{{Name: "id", Type: IntType, Constraint: PrimaryKey, AutoIncrement: true}}, false)
	db.LockContentForWrite()
	defer db.UnlockContentForWrite()
	if err := db.AppendStagedInsertRows("default", "owner", target, [][]any{{nil}}); err != nil {
		t.Fatal(err)
	}
	stage := db.StagedInsertTable("default", "orders", "owner")
	if err := target.RenameColumn("id", "number"); err != nil {
		t.Fatal(err)
	}
	if err := target.AddColumn(Column{Name: "state", Type: IntType}); err != nil {
		t.Fatal(err)
	}
	if i, err := stage.ColIndex("ID"); err != nil || i != 0 || stage.AutoIncrementIndex() != 0 {
		t.Fatalf("staging lost its key: %d, %v", i, err)
	}
	for _, name := range []string{"number", "state"} {
		if _, err := stage.ColIndex(name); err == nil {
			t.Fatalf("new column %s visible in staging", name)
		}
	}
}

func TestColumnIndexAcrossRepeatedEditsAndRollback(t *testing.T) {
	input := make([]Column, 1, 4)
	input[0] = Column{Name: "id", Type: IntType}
	table := NewTable("orders", input, false)
	if err := table.AddColumn(Column{Name: "state", Type: TextType}); err != nil {
		t.Fatal(err)
	}
	if err := table.RenameColumn("id", "key"); err != nil {
		t.Fatal(err)
	}
	if input[0].Name != "id" || input[:2][1].Name != "" {
		t.Fatal("modified caller's column slice")
	}

	saved := cloneTable(table)
	old := cloneTableMeta(table)
	if err := table.RenameColumn("key", "ref"); err != nil {
		t.Fatal(err)
	}
	if err := table.AddColumn(Column{Name: "flag", Type: BoolType}); err != nil {
		t.Fatal(err)
	}
	table.ColumnBindings()
	restoreTable(table, saved)
	if _, ok := table.ColumnBindings()["orders.ref"]; ok {
		t.Fatal("stale binding after rollback")
	}
	if err := table.RenameColumn("state", "status"); err != nil {
		t.Fatal(err)
	}
	if err := table.RenameColumn("key", "id"); err != nil {
		t.Fatal(err)
	}
	for _, snap := range []*Table{saved, old} {
		for i, name := range []string{"key", "state"} {
			if pos, err := snap.ColIndex(name); err != nil || pos != i || snap.Cols[i].Name != name {
				t.Fatalf("snapshot lost %s at %d: index %d, %v", name, i, pos, err)
			}
		}
		if _, err := snap.ColIndex("flag"); err == nil {
			t.Fatal("reverted column leaked into snapshot")
		}
	}
}

func TestColumnIndexConcurrentSnapshots(t *testing.T) {
	source := NewTable("items", nil, false)
	if err := source.AddColumn(Column{Name: "id", Type: IntType}); err != nil {
		t.Fatal(err)
	}
	const n = 16
	results := make(chan *Table, n)
	for range n {
		go func() {
			results <- cloneTableMeta(source)
		}()
	}
	snaps := make([]*Table, n)
	for i := range snaps {
		snaps[i] = <-results
	}
	if err := source.RenameColumn("id", "new_id"); err != nil {
		t.Fatal(err)
	}
	for _, snap := range snaps {
		if _, err := snap.ColIndex("id"); err != nil || snap.Cols[0].Name != "id" {
			t.Fatal("snapshot changed after rename")
		}
	}
}
