package engine

import (
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func setupPivotSalesTable(t *testing.T) *storage.DB {
	t.Helper()
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE sales (region TEXT, category TEXT, amount INT)`)
	rows := []string{
		`INSERT INTO sales VALUES ('East', 'Electronics', 100)`,
		`INSERT INTO sales VALUES ('East', 'Furniture', 50)`,
		`INSERT INTO sales VALUES ('East', 'Electronics', 25)`,
		`INSERT INTO sales VALUES ('West', 'Electronics', 200)`,
		`INSERT INTO sales VALUES ('West', 'Furniture', 75)`,
	}
	for _, r := range rows {
		execSQL(t, db, r)
	}
	return db
}

func TestPivotBasicSum(t *testing.T) {
	db := setupPivotSalesTable(t)
	rs := execSQL(t, db, `
		SELECT *
		FROM sales
		PIVOT (SUM(amount) FOR category IN ('Electronics', 'Furniture'))
	`)
	if len(rs.Rows) != 2 {
		t.Fatalf("expected 2 rows (East, West), got %d: %+v", len(rs.Rows), rs.Rows)
	}
	byRegion := map[string]Row{}
	for _, r := range rs.Rows {
		byRegion[r["region"].(string)] = r
	}
	east, ok := byRegion["East"]
	if !ok {
		t.Fatalf("missing East row: %+v", rs.Rows)
	}
	// Row map keys are always lowercased (putVal/getValLower convention),
	// including pivot output columns named after their literal value.
	expectInt(t, east["electronics"], 125, "East Electronics")
	expectInt(t, east["furniture"], 50, "East Furniture")

	west := byRegion["West"]
	expectInt(t, west["electronics"], 200, "West Electronics")
	expectInt(t, west["furniture"], 75, "West Furniture")
}

func TestPivotWithAliases(t *testing.T) {
	db := setupPivotSalesTable(t)
	rs := execSQL(t, db, `
		SELECT region, elec, furn
		FROM sales
		PIVOT (SUM(amount) FOR category IN ('Electronics' AS elec, 'Furniture' AS furn))
		ORDER BY region
	`)
	if len(rs.Rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rs.Rows))
	}
	expectInt(t, rs.Rows[0]["elec"], 125, "East elec (row0=East alphabetically)")
	expectInt(t, rs.Rows[0]["furn"], 50, "East furn")
	expectInt(t, rs.Rows[1]["elec"], 200, "West elec")
	expectInt(t, rs.Rows[1]["furn"], 75, "West furn")
}

func TestPivotCount(t *testing.T) {
	db := setupPivotSalesTable(t)
	rs := execSQL(t, db, `
		SELECT region, elec, furn
		FROM sales
		PIVOT (COUNT(amount) FOR category IN ('Electronics' AS elec, 'Furniture' AS furn))
		ORDER BY region
	`)
	// East has 2 Electronics rows, 1 Furniture row.
	expectInt(t, rs.Rows[0]["elec"], 2, "East elec count")
	expectInt(t, rs.Rows[0]["furn"], 1, "East furn count")
	// West has 1 Electronics row, 1 Furniture row.
	expectInt(t, rs.Rows[1]["elec"], 1, "West elec count")
	expectInt(t, rs.Rows[1]["furn"], 1, "West furn count")
}

func TestPivotMissingValueIsNullOrZero(t *testing.T) {
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE t (grp TEXT, cat TEXT, val INT)`)
	execSQL(t, db, `INSERT INTO t VALUES ('A', 'x', 10)`)
	// Group 'A' has no 'y' rows at all.
	rs := execSQL(t, db, `SELECT * FROM t PIVOT (MAX(val) FOR cat IN ('x', 'y'))`)
	if len(rs.Rows) != 1 {
		t.Fatalf("expected 1 group, got %d", len(rs.Rows))
	}
	// MAX/MIN return the raw stored value untouched (no float64 coercion,
	// unlike SUM/AVG), so it comes back as whatever type INSERT stored.
	expectInt(t, rs.Rows[0]["x"], 10, "x")
	if rs.Rows[0]["y"] != nil {
		t.Errorf("expected nil for unmatched pivot value (MAX), got %v", rs.Rows[0]["y"])
	}
}

func TestPivotMissingValueUsesEmptyAggregateSemantics(t *testing.T) {
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE t (grp TEXT, cat TEXT, val INT)`)
	execSQL(t, db, `INSERT INTO t VALUES ('A', 'x', 10)`)

	// A PIVOT output bucket with no matching rows is an empty aggregate input.
	// SQLite-style semantics are NULL for value aggregates and zero for COUNT.
	for _, agg := range []string{"SUM", "AVG", "MIN", "MAX"} {
		t.Run(agg, func(t *testing.T) {
			rs := execSQL(t, db, `SELECT * FROM t PIVOT (`+agg+`(val) FOR cat IN ('x' AS present, 'y' AS missing))`)
			if len(rs.Rows) != 1 {
				t.Fatalf("expected 1 group, got %d: %+v", len(rs.Rows), rs.Rows)
			}
			if got := rs.Rows[0]["missing"]; got != nil {
				t.Fatalf("%s over unmatched PIVOT value = %v, want NULL", agg, got)
			}
		})
	}

	rs := execSQL(t, db, `SELECT * FROM t PIVOT (COUNT(val) FOR cat IN ('x' AS present, 'y' AS missing))`)
	if len(rs.Rows) != 1 {
		t.Fatalf("expected 1 group, got %d: %+v", len(rs.Rows), rs.Rows)
	}
	expectInt(t, rs.Rows[0]["missing"], 0, "COUNT over unmatched PIVOT value")
}

func TestPivotWithWhereFiltersSourceRows(t *testing.T) {
	db := setupPivotSalesTable(t)
	// WHERE filters the source rows before pivoting.
	rs := execSQL(t, db, `
		SELECT region, elec
		FROM sales
		WHERE amount >= 100
		PIVOT (SUM(amount) FOR category IN ('Electronics' AS elec))
		ORDER BY region
	`)
	if len(rs.Rows) != 2 {
		t.Fatalf("expected 2 rows, got %d: %+v", len(rs.Rows), rs.Rows)
	}
	expectInt(t, rs.Rows[0]["elec"], 100, "East elec filtered")
	expectInt(t, rs.Rows[1]["elec"], 200, "West elec filtered")
}

func TestPivotSelectSpecificColumn(t *testing.T) {
	db := setupPivotSalesTable(t)
	// Selecting just one pivoted column (not *) must still work.
	rs := execSQL(t, db, `
		SELECT region
		FROM sales
		PIVOT (SUM(amount) FOR category IN ('Electronics' AS elec, 'Furniture' AS furn))
		ORDER BY region
	`)
	if len(rs.Cols) != 1 || rs.Cols[0] != "region" {
		t.Fatalf("expected only 'region' column selected, got %+v", rs.Cols)
	}
}

func TestPivotRequiresAtLeastOneValue(t *testing.T) {
	p := NewParser(`SELECT * FROM sales PIVOT (SUM(amount) FOR category IN ())`)
	if _, err := p.ParseStatement(); err == nil {
		t.Fatal("expected parse error for empty PIVOT IN-list")
	}
}

// TestTriggerForKeywordIsCaseInsensitive guards a bug found while adding the
// PIVOT clause's own "FOR" keyword: "FOR" was missing from the lexer's
// keyword table entirely, so tokenizeIdentOrKeyword never upcased it and
// parseTriggerForEachRow's `p.cur.Val != "FOR"` check only matched a
// trigger's "FOR EACH ROW" clause when typed in that exact uppercase form.
// This only checks that CREATE TRIGGER itself parses with a lowercase
// clause — firing the trigger hits a separate, pre-existing bug in trigger
// body re-serialization/re-parsing (triggers.go's stmtToSQL is explicitly
// documented as a non-round-trip-safe placeholder) unrelated to this fix.
func TestTriggerForKeywordIsCaseInsensitive(t *testing.T) {
	db := storage.NewDB()
	execSQL(t, db, `CREATE TABLE orders (id INT, status TEXT)`)
	execSQL(t, db, `CREATE TABLE audit_log (order_id INT, msg TEXT)`)
	p := NewParser(`
		CREATE TRIGGER orders_after_insert
		AFTER INSERT ON orders
		for each row
		BEGIN
		  INSERT INTO audit_log VALUES (1, 'created');
		END;
	`)
	if _, err := p.ParseStatement(); err != nil {
		t.Fatalf("lowercase 'for each row' should parse, got: %v", err)
	}
}

func BenchmarkPivot(b *testing.B) {
	for _, tc := range []struct {
		groups, width int
		filter        string
	}{
		{16, 4, ""}, {16, 64, ""}, {1024, 8, ""}, {16, 64, " WHERE amount >= 0"},
	} {
		name := fmt.Sprintf("groups%d/cols%d", tc.groups, tc.width)
		if tc.filter != "" {
			name += "/filtered"
		}
		b.Run(name, func(b *testing.B) {
			db := storage.NewDB()
			b.Cleanup(func() { _ = db.Close() })
			table := storage.NewTable("sales", []storage.Column{
				{Name: "region", Type: storage.IntType}, {Name: "category", Type: storage.TextType}, {Name: "amount", Type: storage.IntType},
			}, false)
			keys := make([]string, tc.width)
			for i := range keys {
				keys[i] = fmt.Sprintf("k%d", i)
			}
			for i := range 16384 {
				table.Rows = append(table.Rows, []any{i % tc.groups, keys[i/tc.groups%tc.width], 1})
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			stmt := mustParse("SELECT * FROM sales" + tc.filter + " PIVOT (SUM(amount) FOR category IN ('" + strings.Join(keys, "','") + "'))")
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != tc.groups || rs.Rows[0]["k0"] != 16384/tc.groups/tc.width {
					b.Fatalf("incorrect pivot: %v", err)
				}
			}
		})
	}
}

func TestPivotStoredRowsMatchFilteredInput(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("facts", []storage.Column{
		{Name: "grp", Type: storage.TextType}, {Name: "cat", Type: storage.IntType}, {Name: "v", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{
		{"b", 1, 2}, {"a", nil, 3}, {"b", int64(1), big.NewRat(1, 3)},
		{"b", 2.0, 5}, {"c", 7, 8}, {nil, 2, nil}, {"a", 1, 9},
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	for _, agg := range []string{"SUM", "AVG", "MIN", "MAX", "COUNT"} {
		for _, keys := range []string{"1 AS one, 1 AS again, 2 AS two", "1 AS one, 1.0 AS again, 2 AS two, NULL AS absent"} {
			tail := " PIVOT (" + agg + "(v) FOR cat IN (" + keys + "))"
			got := execSQL(t, db, "SELECT * FROM facts"+tail)
			want := execSQL(t, db, "SELECT * FROM facts WHERE 1=1"+tail)
			if !reflect.DeepEqual(got, want) || len(got.Rows) != 4 || got.Rows[0]["grp"] != "b" ||
				!reflect.DeepEqual(got.Rows[0]["one"], got.Rows[0]["again"]) {
				t.Fatalf("%s: got %#v, want %#v", tail, got, want)
			}
			if agg == "SUM" && (!reflect.DeepEqual(got.Rows[0]["one"], big.NewRat(7, 3)) || got.Rows[0]["two"] != 5 || got.Rows[2]["one"] != nil) {
				t.Fatalf("unexpected sums: %v", got.Rows)
			}
		}
	}
}

func TestPivotWithoutGroupColumns(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "CREATE TABLE facts (cat TEXT, v INT)")
	stmt := mustParse("SELECT * FROM facts PIVOT (SUM(v) FOR cat IN ('x', 'x' AS again, 'z'))")
	for _, want := range [][]Row{{}, {{"x": 3, "again": 3, "z": nil}}} {
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || !reflect.DeepEqual(rs.Rows, want) {
			t.Fatalf("got %v, %v, want %v", rs, err, want)
		}
		if len(want) == 0 {
			execSQL(t, db, "INSERT INTO facts VALUES ('x',1),('x',2),('y',3)")
		}
	}
}

func TestPivotSourceFilter(t *testing.T) {
	db := setupPivotSalesTable(t)
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, "INSERT INTO sales VALUES ('North','Other',NULL),('South','Other',180)")
	const tail = " PIVOT (COUNT(amount) FOR category IN ('Electronics' AS n)) ORDER BY region"
	for _, predicate := range []string{
		"amount >= 180", "amount IS NULL", "amount IS NOT NULL", "region = 'missing'",
		"(region IN ('East','South') OR amount IS NULL) AND NOT (amount < 50)",
		"NOT (amount < 100 OR region = 'East') OR amount IS NULL",
	} {
		got := execSQL(t, db, "SELECT region, n FROM sales WHERE "+predicate+tail)
		want := execSQL(t, db, "SELECT region, n FROM (SELECT * FROM sales WHERE "+predicate+") AS src"+tail)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %#v, want %#v", predicate, got, want)
		}
	}
}
