package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestEmptyIntegerBatchPublishesRowsAndConstraintIndexTogether(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, `CREATE TABLE ints (id INT PRIMARY KEY, amount INT NOT NULL)`)
	values := make([]string, 20)
	for i := range values {
		values[i] = fmt.Sprintf("(%d, %d)", i, 2*i)
	}
	const insert = `INSERT INTO ints VALUES `
	if _, err := Execute(t.Context(), db, "default", mustParse(insert+strings.Join(values, ",")+", (7, 42)")); err == nil || !strings.Contains(err.Error(), "duplicate PRIMARY KEY") {
		t.Fatalf("duplicate error = %v", err)
	}
	table, err := db.Get("default", "ints")
	if err != nil || len(table.Rows) != 0 || currentConstraintIndex(table, 0) != nil {
		t.Fatalf("failed batch published rows or a constraint index: %v", err)
	}
	execSQL(t, db, insert+strings.Join(values, ","))
	table, err = db.Get("default", "ints")
	if err != nil {
		t.Fatal(err)
	}
	// Inspect the published map before any lookup can fill in missing entries.
	table.DerivedLock()
	set := constraintIndexSetOf(table, false)
	if set == nil || set.cols[0] == nil {
		table.DerivedUnlock()
		t.Fatal("batch did not publish its primary key index")
	}
	index := set.cols[0]
	row, found := index.get(19)
	table.DerivedUnlock()
	if !found || row != 19 || index.rowCount != 20 || index.maxValue != 19 {
		t.Fatalf("published primary key index is incomplete: %+v", index)
	}
	if got := execSQL(t, db, `SELECT amount FROM ints WHERE id = 19`); len(got.Rows) != 1 || got.Rows[0]["amount"] != 38 {
		t.Fatalf("point lookup = %v", got)
	}
}
