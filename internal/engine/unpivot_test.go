package engine

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestUnpivot(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE wide (id INT, q1 INT, q2 INT)")
	const clause = " UNPIVOT (amount FOR quarter IN (q1, q2 AS 'Q2'))"
	const query = "SELECT * FROM wide" + clause
	if got := execSQL(t, db, query); len(got.Rows) != 0 || !reflect.DeepEqual(got.Cols, []string{"amount", "id", "quarter"}) {
		t.Fatalf("empty: %#v", got)
	}
	execSQL(t, db, "INSERT INTO wide VALUES (1,10,NULL),(2,20,30)")
	want := []Row{{"id": 1, "quarter": "q1", "amount": 10}, {"id": 2, "quarter": "q1", "amount": 20}, {"id": 2, "quarter": "Q2", "amount": 30}}
	expected := columnarFromRows(&ResultSet{Cols: []string{"amount", "id", "quarter"}, Rows: want})
	for _, sql := range []string{
		query, query + " WHERE 1=1",
		"WITH src AS (SELECT * FROM wide) SELECT * FROM src" + clause,
		"SELECT * FROM (SELECT * FROM wide) AS src" + clause,
		strings.Replace(query, "UNPIVOT", "UNPIVOT EXCLUDE NULLS", 1),
	} {
		got := execSQL(t, db, sql)
		if !reflect.DeepEqual(columnarFromRows(got), expected) {
			t.Fatalf("%s: %#v", sql, got)
		}
	}
	page := "SELECT quarter, amount FROM wide UNPIVOT INCLUDE NULLS (amount FOR quarter IN (q1,q2)) LIMIT 2 OFFSET 1"
	rs := execSQL(t, db, page)
	if !reflect.DeepEqual(rs.Rows, []Row{{"quarter": "q2", "amount": nil}, {"quarter": "q1", "amount": 20}}) {
		t.Fatal(rs)
	}
	for _, sql := range []string{page, query, query + " WHERE amount>10 ORDER BY amount DESC"} {
		cols, err := ExecuteColumnar(t.Context(), db, "default", mustParse(sql))
		if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(execSQL(t, db, sql))) {
			t.Fatalf("%s: %v %v", sql, cols, err)
		}
	}
	grouped := execSQL(t, db, "SELECT u.quarter AS q, SUM(u.amount) AS total FROM wide"+clause+" AS u WHERE u.amount>10 GROUP BY u.quarter ORDER BY total DESC")
	if !reflect.DeepEqual(grouped.Rows, []Row{{"q": "Q2", "total": 30}, {"q": "q1", "total": 20}}) {
		t.Fatal(grouped)
	}
	if got := execSQL(t, db, "SELECT unpivot.id AS i FROM wide unpivot LIMIT 1"); got.Rows[0]["i"] != 1 {
		t.Fatal(got)
	}
	roundTrip := execSQL(t, db, query+" PIVOT (SUM(amount) FOR quarter IN ('q1','Q2'))")
	if !reflect.DeepEqual(roundTrip.Rows, []Row{{"id": 1, "q1": 10, "q2": nil}, {"id": 2, "q1": 20, "q2": 30}}) {
		t.Fatal(roundTrip)
	}
	for _, spec := range []string{"amount FOR quarter IN (q1,q1)", "amount FOR quarter IN (missing)", "id FOR quarter IN (q1)"} {
		if _, err := Execute(t.Context(), db, "default", mustParse("SELECT * FROM wide UNPIVOT ("+spec+")")); err == nil {
			t.Errorf("accepted %s", spec)
		}
	}
}

func TestUnpivotTableFunction(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	const query = "SELECT label, v FROM STRING_SPLIT('a,b', ',', 1) UNPIVOT INCLUDE NULLS (v FOR label IN (ordinal, value))"
	rs := execSQL(t, db, query+" LIMIT 1 OFFSET 3")
	if !reflect.DeepEqual(rs.Rows, []Row{{"label": "value", "v": "b"}}) {
		t.Fatal(rs)
	}
}

func BenchmarkUnpivot(b *testing.B) {
	for _, width := range []int{2, 16} {
		db := storage.NewDB()
		b.Cleanup(func() { _ = db.Close() })
		cols := []storage.Column{{Name: "id", Type: storage.IntType}}
		var names, terms []string
		for j := range width {
			name := fmt.Sprintf("m%d", j)
			names = append(names, name)
			cols = append(cols, storage.Column{Name: name, Type: storage.IntType})
			terms = append(terms, fmt.Sprintf("SELECT id, '%[1]s' AS metric, %[1]s AS amount FROM wide WHERE %[1]s IS NOT NULL", name))
		}
		table := storage.NewTable("wide", cols, false)
		n := 0
		for i := range 1024 {
			row := make([]any, width+1)
			row[0] = i
			for j := range width {
				if (i+j)%4 != 0 {
					row[j+1] = i + j
					n++
				}
			}
			table.Rows = append(table.Rows, row)
		}
		if err := db.Put("default", table); err != nil {
			b.Fatal(err)
		}
		sql := "SELECT id, metric, amount FROM wide UNPIVOT (amount FOR metric IN (" + strings.Join(names, ",") + "))"
		for _, tc := range []struct {
			name, query string
			count       int
		}{
			{"UnionAll", strings.Join(terms, " UNION ALL "), n}, {"Rows", sql, n}, {"Columnar", sql, n}, {"Limit", sql + " LIMIT 10", 10},
			{"Filtered", sql + " WHERE metric = 'm1'", 768},
			{"FilteredColumnar", sql + " WHERE metric = 'm1'", 768},
		} {
			b.Run(fmt.Sprintf("%d/%s", width, tc.name), func(b *testing.B) {
				stmt := mustParse(tc.query)
				b.ReportAllocs()
				for b.Loop() {
					if strings.HasSuffix(tc.name, "Columnar") {
						result, err := ExecuteColumnar(b.Context(), db, "default", stmt)
						if err != nil || result.RowCount != tc.count {
							b.Fatal(err)
						}
					} else {
						result, err := Execute(b.Context(), db, "default", stmt)
						if err != nil || len(result.Rows) != tc.count {
							b.Fatalf("expected %d rows: %v", tc.count, err)
						}
					}
				}
			})
		}
	}
}

func TestUnpivotLabelFilter(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE wide (id INT, a INT, b INT, c INT)")
	execSQL(t, db, "INSERT INTO wide VALUES (1,10,20,NULL),(2,40,50,60)")
	for _, tc := range []struct {
		mode, where string
		want        []Row
	}{
		{"", "u.label = 'x' LIMIT 2 OFFSET 1", []Row{{"id": 2, "v": 40}, {"id": 2, "v": 60}}},
		{"INCLUDE NULLS", "label IN ('x','z') LIMIT 2 OFFSET 1", []Row{{"id": 1, "v": nil}, {"id": 2, "v": 40}}},
		{"INCLUDE NULLS", "label = 'z' LIMIT 1 OFFSET 2", []Row{}},
		{"INCLUDE NULLS", "u.label = 'x' AND (u.v IS NULL OR id IN (2,3)) LIMIT 2 OFFSET 1", []Row{{"id": 2, "v": 40}, {"id": 2, "v": 60}}},
		{"INCLUDE NULLS", "NOT (v < 30 OR label = 'y')", []Row{{"id": 2, "v": 40}, {"id": 2, "v": 60}}},
		{"", "label = 'x' AND v > 40", []Row{{"id": 2, "v": 60}}},
	} {
		sql := "SELECT id, v FROM wide UNPIVOT " + tc.mode + " (v FOR label IN (a AS 'x', b AS 'y', c AS 'x')) AS u WHERE " + tc.where
		want := &ResultSet{Cols: []string{"id", "v"}, Rows: tc.want}
		got := execSQL(t, db, sql)
		if !reflect.DeepEqual(got.Rows, want.Rows) || !reflect.DeepEqual(got.Cols, want.Cols) {
			t.Fatalf("%s: got %#v, want %#v", sql, got, want)
		}
		cols, err := ExecuteColumnar(t.Context(), db, "default", mustParse(sql))
		if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(want)) {
			t.Fatalf("%s: %v, %v", sql, cols, err)
		}
	}
}

func BenchmarkLargeFilteredReshape(b *testing.B) {
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("facts", []storage.Column{{Name: "grp", Type: storage.IntType}, {Name: "cat", Type: storage.IntType}, {Name: "v", Type: storage.IntType}}, false)
	for i := range 100000 {
		table.Rows = append(table.Rows, []any{i % 100, i / 100 % 4, i})
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name, query string
		n           int
	}{
		{"Pivot", "SELECT * FROM facts WHERE (cat IN (1,2) OR cat = 3) AND v >= 50000 PIVOT (SUM(v) FOR cat IN (1 AS a,2 AS b))", 100},
		{"Unpivot", "SELECT grp, amount FROM facts UNPIVOT (amount FOR metric IN (cat,v)) WHERE metric = 'v' AND (amount >= 99000 OR amount IS NULL)", 1000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt := mustParse(tc.query)
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != tc.n {
					b.Fatalf("expected %d rows: %v", tc.n, err)
				}
			}
		})
	}
}

func TestUnpivotLimitPreservesFilterErrors(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE mixed (title TEXT, price INT)")
	execSQL(t, db, "INSERT INTO mixed VALUES ('book', 12)")
	// The first measure fills the page. The second cannot be compared
	// with a non-numeric string, even when its row would be discarded.
	const query = "SELECT v FROM mixed UNPIVOT (v FOR metric IN (title,price)) WHERE v < 'z' LIMIT 1"
	_, err := Execute(t.Context(), db, "default", mustParse(query))
	if err == nil || !strings.Contains(err.Error(), "incomparable int and string") {
		t.Fatalf("expected comparison error after first match, got %v", err)
	}
}
