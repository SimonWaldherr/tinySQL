package engine

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestUpdateInOwnsCandidates(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE jobs (id INT PRIMARY KEY, label TEXT, attempts INT)")
	execSQL(t, db, "CREATE INDEX by_label ON jobs(label)")
	execSQL(t, db, "INSERT INTO jobs VALUES (5,'x',0),(3,'y',0),(9,'x',0),(2,'z',0)")
	table, _ := db.Get("default", "jobs")
	stmt := mustParse("UPDATE jobs SET attempts = attempts + 1 WHERE id IN (9,5,9,NULL,100)").(*Update)
	in := stmt.Where.(*InExpr)
	param := in.Values[1].(*Literal)
	param.Parameter = true
	for _, test := range []struct {
		key any
		ids []int
	}{{5, []int{0, 2}}, {int64(2), []int{2, 3}}, {nil, []int{2}}} {
		param.Val = test.key
		ids, ok := selectUpdateRows(t.Context(), table, simpleColumnIndex(table, ""), stmt.Where)
		if !ok || !reflect.DeepEqual(ids, test.ids) {
			t.Fatalf("bound %v: candidates %v, want %v", test.key, ids, test.ids)
		}
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || rs.Rows[0]["updated"] != len(ids) {
			t.Fatalf("bound %v: got %v, %v", test.key, rs, err)
		}
	}
	got := execSQL(t, db, "UPDATE jobs SET label='done' WHERE label IN ('y','x','x') RETURNING id, attempts")
	want := []Row{{"id": 5, "attempts": 1}, {"id": 3, "attempts": 0}, {"id": 9, "attempts": 3}}
	if !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("RETURNING: got %v, want %v", got.Rows, want)
	}
	before := execSQL(t, db, "SELECT id, label FROM jobs")
	_, err := Execute(t.Context(), db, "default", mustParse("UPDATE jobs SET id=77, label='failed' WHERE id IN (2,5)"))
	if err == nil || !strings.Contains(err.Error(), "duplicate PRIMARY KEY") {
		t.Fatalf("expected duplicate key, got %v", err)
	}
	after := execSQL(t, db, "SELECT id, label FROM jobs WHERE id IN (2,3,5,9)")
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("rollback: got %v, want %v", after, before)
	}
	if rs := execSQL(t, db, "SELECT id FROM jobs WHERE label='done'"); len(rs.Rows) != 3 {
		t.Fatalf("secondary index after rollback: %v", rs)
	}
}

func TestUpdateInScanFallback(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE jobs (id INT PRIMARY KEY, label TEXT)")
	execSQL(t, db, "INSERT INTO jobs VALUES (1,'x'),(2,'y'),(2.5,'z')")
	table, _ := db.Get("default", "jobs")
	for _, predicate := range []string{"id IN (1,2)", "id NOT IN (1,2)", "id IN (1,2.5)", "id IN (1,id+1)", "label IN ('y')"} {
		stmt := mustParse("UPDATE jobs SET label='done' WHERE " + predicate).(*Update)
		if ids, ok := selectUpdateRows(t.Context(), table, simpleColumnIndex(table, ""), stmt.Where); ok {
			t.Fatalf("unexpected candidates for %s: %v", predicate, ids)
		}
	}
}

func TestInsertMixedBatch(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE readings (label TEXT NOT NULL, id INT PRIMARY KEY, weight FLOAT, note TEXT)")
	values := make([]string, 70)
	for i := range values {
		values[i] = fmt.Sprintf("('r',%d,0.75,NULL)", i)
	}
	const insert = "INSERT INTO readings VALUES "
	batch := insert + strings.Join(values, ",")
	for _, tail := range []string{"('r',1,1.0,NULL)", "(NULL,99,1.0,NULL)", "('r',NULL,1.0,NULL)"} {
		if _, err := Execute(t.Context(), db, "default", mustParse(batch+","+tail)); err == nil {
			t.Fatalf("accepted invalid final row %s", tail)
		}
		if rs := execSQL(t, db, "SELECT id FROM readings"); len(rs.Rows) != 0 {
			t.Fatal("partial batch visible after error")
		}
	}
	execSQL(t, db, batch)
	table, _ := db.Get("default", "readings")
	if index := currentConstraintIndex(table, 1); index == nil || index.rowCount != len(values) || index.maxValue != 69 {
		t.Fatalf("incomplete primary key index: %v", index)
	}
	if !reflect.DeepEqual(table.Rows[69], []any{"r", 69, 0.75, nil}) {
		t.Fatalf("last row: %v", table.Rows[69])
	}
	if _, err := Execute(t.Context(), db, "default", mustParse(insert+values[69])); err == nil {
		t.Fatal("accepted duplicate key after batch")
	}
}
