package engine

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Each x group spans multiple cursor batches. Duplicate (x,y) keys have
// nonadjacent physical rows, so reversing a posting changes the result.
func coordinateTable(t *testing.T, indexed bool) *storage.Table {
	t.Helper()
	table := storage.NewTable("cells", []storage.Column{
		{Name: "layer", Type: storage.TextType},
		{Name: "x", Type: storage.IntType},
		{Name: "y", Type: storage.IntType},
		{Name: "id", Type: storage.IntType},
	}, false)
	table.Rows = make([][]any, 8192)
	for i := range table.Rows {
		k := i * 73 % len(table.Rows)
		table.Rows[i] = []any{"base", int64(k / 2048), int64(k / 8 % 256), int64(i)}
	}
	if indexed {
		if err := table.CreateSecondaryIndex("coords", []string{"layer", "x", "y"}, false); err != nil {
			t.Fatal(err)
		}
	}
	return table
}

func coordinateDB(t *testing.T, table *storage.Table) *storage.DB {
	t.Helper()
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestCoordinateIndexPage(t *testing.T) {
	scan := coordinateDB(t, coordinateTable(t, false))
	table := coordinateTable(t, true)
	// Match the resident int64 representation when decoding the paged
	// table. The coordinate index itself still contains duplicate keys.
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	mem := coordinateDB(t, table)
	paged := openPagedSpatialFixture(t, table)
	const query = "SELECT id, x AS col, y FROM cells WHERE layer='base' AND "
	for _, tc := range []struct {
		tail                    string
		memoryPage, pagedPrefix bool
	}{
		{"x BETWEEN 1 AND 3 ORDER BY col, y LIMIT 9 OFFSET 4", true, true},
		{"x BETWEEN 1 AND 3 AND y BETWEEN 14 AND 219 ORDER BY col DESC, y DESC LIMIT 17 OFFSET 13", true, false},
		{"x BETWEEN 0 AND 3 ORDER BY col, y DESC LIMIT 6 OFFSET 3", false, true},
		{"x BETWEEN 0 AND 3 AND id > 7600 ORDER BY col, id DESC LIMIT 21 OFFSET 160", false, true},
		{"x BETWEEN 0 AND 3 ORDER BY col LIMIT 23 OFFSET 2041", false, true},
		{"x BETWEEN 0 AND 3 AND y IN (3,8) ORDER BY col, y LIMIT 14 OFFSET 42", true, true},
		{"x BETWEEN 2 AND 1 ORDER BY col, y LIMIT 3", true, true},
		{"x BETWEEN 1 AND 3 ORDER BY col, y LIMIT 4 OFFSET 7000", true, true},
		{"x > 0 ORDER BY col, y LIMIT 3", true, false},
		{"x BETWEEN 0 AND 3 AND id%2=0 ORDER BY col, y LIMIT 9", false, false},
		{"x BETWEEN 0 AND 3 ORDER BY y, col LIMIT 3", false, false},
	} {
		t.Run(tc.tail, func(t *testing.T) {
			sql := query + tc.tail
			want := rangeExec(t, scan, sql)
			stmt := mustParseSelect(t, sql)
			for _, db := range []*storage.DB{mem, paged} {
				plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, stmt)
				if err != nil || !ok {
					t.Fatalf("plan: %v, %v", ok, err)
				}
				if db == mem && plan.orderedIndexPage != tc.memoryPage {
					t.Fatalf("memory plan %s, expected ordered page %t", plan.scanType, tc.memoryPage)
				}
				if db == paged && (plan.pagedSource == nil || plan.pagedSource.orderedPrefix != tc.pagedPrefix) {
					t.Fatalf("paged source %+v, expected ordered prefix %t", plan.pagedSource, tc.pagedPrefix)
				}
				got, err := Execute(t.Context(), db, "default", stmt)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: got %v, error %v, want %v", plan.scanType, got, err, want)
				}
				cols, err := ExecuteColumnar(t.Context(), db, "default", stmt)
				if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(want)) {
					t.Fatalf("columnar result differs: %v, %v", cols, err)
				}
			}
		})
	}
	if stats := paged.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}

func TestCoordinateIndexPoint(t *testing.T) {
	table := coordinateTable(t, true)
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	db := coordinateDB(t, table)
	const query = "SELECT id FROM cells WHERE layer='base' AND x BETWEEN 0 AND 3 AND id=7369 ORDER BY x,y LIMIT 1"
	stmt := mustParseSelect(t, query)
	plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, stmt)
	if err != nil || !ok || plan.indexName != "by_id" || len(plan.rowIDs) != 1 {
		t.Fatalf("expected a unique lookup, got %+v, %v", plan, err)
	}
	if rows := rangeExec(t, db, query).Rows; len(rows) != 1 || rows[0]["id"] != int64(7369) {
		t.Fatalf("unexpected lookup result %v", rows)
	}
}

func TestCoordinateIndexRoundedTies(t *testing.T) {
	table := storage.NewTable("cells", []storage.Column{
		{Name: "x", Type: storage.IntType}, {Name: "y", Type: storage.IntType},
	}, false)
	table.Rows = [][]any{{int64(1 << 53), 2}, {int64(1<<53 + 1), 1}, {int64(1<<53 + 2), 0}}
	if err := table.CreateSecondaryIndex("by_x", []string{"x"}, false); err != nil {
		t.Fatal(err)
	}
	db := openPagedSpatialFixture(t, table)
	const query = "SELECT y FROM cells WHERE x BETWEEN 9007199254740991 AND 9007199254740995 ORDER BY x,y"
	all := rangeExec(t, db, query)
	page := rangeExec(t, db, query+" LIMIT 1")
	if len(all.Rows) != 3 || !reflect.DeepEqual(page.Rows, all.Rows[:1]) {
		t.Fatalf("page %v, full order %v", page.Rows, all.Rows)
	}
}

func TestCoordinateIndexRebind(t *testing.T) {
	db := coordinateDB(t, coordinateTable(t, true))
	scan := coordinateDB(t, coordinateTable(t, false))
	const query = "SELECT id FROM cells WHERE layer='base' AND x=%d ORDER BY x, y LIMIT 5 OFFSET 2"
	stmt := mustParseSelect(t, fmt.Sprintf(query, 1))
	bound := stmt.Where.(*Binary).Right.(*Binary).Right.(*Literal)
	bound.Parameter = true
	for i, x := range []int{1, 3, 5, 0} {
		if i == 1 {
			// A NULL in the trailing key invalidates the ordered walk.
			for _, handle := range []*storage.DB{db, scan} {
				rangeExec(t, handle, "INSERT INTO cells VALUES ('base', 3, NULL, 9999)")
			}
		}
		bound.BindValue(x, false)
		plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, stmt)
		if err != nil || !ok || plan.orderedIndexPage != (i == 0) {
			t.Fatalf("unexpected plan at %d: ok=%v, error %v", i, ok, err)
		}
		got, err := Execute(t.Context(), db, "default", stmt)
		want := rangeExec(t, scan, fmt.Sprintf(query, x))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("x=%d: %v, error %v, want %v", x, got, err, want)
		}
	}
}

func TestCoordinateIndexJoinPage(t *testing.T) {
	db := coordinateDB(t, coordinateTable(t, true))
	scan := coordinateDB(t, coordinateTable(t, false))
	for _, handle := range []*storage.DB{db, scan} {
		rangeExec(t, handle, "CREATE TABLE styles (layer TEXT, label TEXT)")
		rangeExec(t, handle, "INSERT INTO styles VALUES ('base','a'), ('base','b'), ('other','c')")
	}
	const sql = "SELECT c.id AS id,c.x AS col,c.y AS rowno,s.label AS label FROM cells c JOIN styles s ON c.layer=s.layer WHERE c.layer='base' AND c.x BETWEEN 1 AND 3 ORDER BY col DESC,rowno DESC LIMIT 17 OFFSET 7"
	stmt := mustParseSelect(t, sql)
	got, profile, err := ExecuteWithProfile(t.Context(), db, "default", stmt)
	want := rangeExec(t, scan, sql)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("join: got %v, error %v, want %v", got, err, want)
	}
	if stage := checkExecutionProfile(t, profile, 17)["JOIN INDEX PAGE"]; stage.Calls != 1 || stage.Rows != 24 {
		t.Fatalf("unexpected join stage: %+v", stage)
	}
}
