package engine

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkIndexedPlaceIDs(b *testing.B) {
	const size = 1_000_000
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("places", []storage.Column{
		{Name: "id", Type: storage.TextType, Constraint: storage.PrimaryKey},
		{Name: "expires", Type: storage.IntType},
	}, false)
	table.Rows = make([][]any, size)
	for i := range table.Rows {
		table.Rows[i] = []any{fmt.Sprintf("p%07d", i), nil}
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	// Model the hash index maintained during ingestion.
	getConstraintIndex(table, 0)
	for _, n := range []int{32, 512, 4096} {
		keys := make([]string, n)
		for i := range keys {
			keys[i] = fmt.Sprintf("'p%07d'", (i*7919)%size)
		}
		stmt := mustParse("SELECT id FROM places WHERE id IN (" + strings.Join(keys, ",") + ") AND (expires IS NULL OR expires > 10)").(*Select)
		for _, v := range stmt.Where.(*Binary).Left.(*InExpr).Values {
			v.(*Literal).Parameter = true
		}
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil {
					b.Fatal(err)
				}
				if len(rs.Rows) != n {
					b.Fatalf("got %d rows, want %d", len(rs.Rows), n)
				}
			}
		})
	}
}

func TestIndexedBatchMatchesScan(t *testing.T) {
	indexed := starChoicesFixture(t, 4096, true)
	scanned := starChoicesFixture(t, 4096, false)
	keys := []string{"NULL", "5", "5.0", "99999"}
	for i := 128; i > 0; i-- {
		keys = append(keys, fmt.Sprint(i*29))
	}
	for _, tail := range []string{"", " AND value>30 LIMIT 12 OFFSET 3", " ORDER BY id DESC LIMIT 50"} {
		query := "SELECT id FROM items WHERE id IN (" + strings.Join(keys, ",") + ")" + tail
		stmt := mustParseSelect(t, query)
		plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), db: indexed, tenant: "default"}, stmt)
		if err != nil || !ok || plan.scanType != "INDEX MULTI SEEK" || len(plan.rowIDs) != 129 {
			t.Fatalf("unexpected batch plan: %v, %v, %v", plan, ok, err)
		}
		if got, want := rangeExec(t, indexed, query), rangeExec(t, scanned, query); !reflect.DeepEqual(got, want) {
			t.Fatalf("indexed batch differs from table scan for %q", tail)
		}
	}
}

func TestIndexedBatchRebindsTextKeys(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	rangeExec(t, db, "CREATE TABLE places (id TEXT PRIMARY KEY, expires INT)")
	table, err := db.Get("default", "places")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2048 {
		table.Rows = append(table.Rows, []any{fmt.Sprint(i), i})
	}
	table.Version++
	stmt := mustParseSelect(t, "SELECT id FROM places WHERE id IN ("+strings.Repeat("'missing',", 79)+"NULL) AND (expires IS NULL OR expires > 10)")
	args := stmt.Where.(*Binary).Left.(*InExpr).Values
	for _, arg := range args {
		arg.(*Literal).Parameter = true
	}
	for _, tc := range []struct {
		keys []string
		want []string
	}{
		{[]string{"1000", "2", "20", "20"}, []string{"20", "1000"}},
		{[]string{"0", "1", "2", "3"}, nil},
		{[]string{"2047", "100", "100", "100"}, []string{"100", "2047"}},
	} {
		for i, k := range tc.keys {
			args[i].(*Literal).Val = k
		}
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, row := range rs.Rows {
			got = append(got, row["id"].(string))
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("got %v, want %v", got, tc.want)
		}
	}
}

func TestIndexedBatchAvoidsBroadSeeks(t *testing.T) {
	db := starChoicesFixture(t, 2048, true)
	for _, where := range []string{
		"id IN (" + strings.Repeat("1,", 128) + "2)",
		"tag IN ('tag1','tag2','tag3','tag4','tag5','tag6')",
		"id IN (1, 2, value)",
		"id NOT IN (1, 2, NULL)",
	} {
		stmt := mustParseSelect(t, "SELECT id FROM items WHERE "+where)
		plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), db: db, tenant: "default"}, stmt)
		if err != nil || !ok || plan.rowIDs != nil {
			t.Fatalf("expected a scan for %s: %v, %v", where, plan, err)
		}
	}
}
