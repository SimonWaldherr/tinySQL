package engine

import (
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkInsertBatchReturning(b *testing.B) {
	db := storage.NewDB()
	defer db.Close()
	if _, err := Execute(b.Context(), db, "default", mustParse("CREATE TABLE batch_rows (id INT, label TEXT, amount INT, note TEXT)")); err != nil {
		b.Fatal(err)
	}
	table, _ := db.Get("default", "batch_rows")
	stmt := mustParse("INSERT INTO batch_rows VALUES " + strings.TrimSuffix(strings.Repeat("(1000,'abc',1234,'item'),", 1000), ",") + " RETURNING id,amount")
	b.ReportAllocs()
	for b.Loop() {
		rs, err := Execute(b.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 1000 || rs.Rows[999]["amount"] != 1234 {
			b.Fatalf("insert: %v", err)
		}
		table.Rows = nil
	}
}

func BenchmarkUpdateDense(b *testing.B) {
	db := setupPerfTable(b, 20000)
	defer db.Close()
	b.Run("Filtered", func(b *testing.B) { runBench(b, db, "UPDATE t SET val=val+1 WHERE id>=5000") })
	b.Run("Returning", func(b *testing.B) { runBench(b, db, "UPDATE t SET val=val+1 WHERE id>=5000 RETURNING id,val") })
}

func TestDirectReturningProjection(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE batch_rows (id INT PRIMARY KEY, label TEXT, amount INT DEFAULT 7)")
	rs := execSQL(t, db, "INSERT INTO batch_rows (label,id) VALUES ('abc',1),(NULL,2) RETURNING batch_rows.id AS k,label,amount")
	want := []Row{{"k": 1, "label": "abc", "amount": 7}, {"k": 2, "label": nil, "amount": 7}}
	if !reflect.DeepEqual(rs.Rows, want) {
		t.Fatal(rs)
	}
	// The first row is unchanged. Both matches must be reported in table order.
	rs = execSQL(t, db, "UPDATE batch_rows SET amount=id+6 RETURNING id,label,amount,amount AS id")
	if !reflect.DeepEqual(rs.Cols, []string{"id", "label", "amount"}) || !reflect.DeepEqual(rs.Rows, []Row{{"id": 7, "label": "abc", "amount": 7}, {"id": 8, "label": nil, "amount": 8}}) {
		t.Fatal(rs)
	}
	rs = execSQL(t, db, "UPDATE batch_rows SET amount=9 WHERE id=99 RETURNING batch_rows.id AS k")
	if len(rs.Rows) != 0 || !reflect.DeepEqual(rs.Cols, []string{"k"}) {
		t.Fatal(rs)
	}
	rs = execSQL(t, db, "INSERT INTO batch_rows VALUES (3,'c',10) RETURNING amount+1 AS n")
	if len(rs.Rows) != 1 || rs.Rows[0]["n"] != 11 {
		t.Fatal(rs)
	}
}

func TestFilteredUpdateOwnsPackedRows(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("items", []storage.Column{{Name: "id", Type: storage.IntType}, {Name: "qty", Type: storage.IntType}}, false)
	for i := range 160 {
		table.Rows = append(table.Rows, []any{i, 1})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	before := append([][]any(nil), table.Rows...)
	result := execSQL(t, db, "UPDATE items SET qty=qty+1 WHERE id>=10 RETURNING id,qty")
	if len(result.Rows) != 150 {
		t.Fatal(len(result.Rows))
	}
	for i, row := range table.Rows {
		if before[i][1] != 1 || row[0] != i || cap(row) != len(row) {
			t.Fatalf("row %d shares writable storage", i)
		}
		if i >= 10 && (row[1] != 2 || result.Rows[i-10]["id"] != i) {
			t.Fatalf("wrong result for row %d", i)
		}
	}
}
