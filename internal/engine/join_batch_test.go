package engine

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkJoinPlaceIDs(b *testing.B) {
	const size = 250_000
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	for _, name := range []string{"places", "details"} {
		table := storage.NewTable(name, []storage.Column{
			{Name: "id", Type: storage.TextType, Constraint: storage.PrimaryKey},
			{Name: "label", Type: storage.TextType},
		}, false)
		table.Rows = make([][]any, size)
		for i := range table.Rows {
			table.Rows[i] = []any{fmt.Sprintf("p%07d", i), "station"}
		}
		if err := db.Put("default", table); err != nil {
			b.Fatal(err)
		}
		getConstraintIndex(table, 0)
	}
	keys := make([]string, 128)
	for i := range keys {
		keys[i] = fmt.Sprintf("'p%07d'", (i*7919)%size)
	}
	stmt := mustParse("SELECT p.id, d.label FROM places p JOIN details d ON d.id=p.id WHERE p.id IN (" + strings.Join(keys, ",") + ")").(*Select)
	for _, v := range stmt.Where.(*InExpr).Values {
		v.(*Literal).Parameter = true
	}
	b.ReportAllocs()
	for b.Loop() {
		rs, err := Execute(b.Context(), db, "default", stmt)
		if err != nil {
			b.Fatal(err)
		}
		if len(rs.Rows) != len(keys) {
			b.Fatalf("got %d rows, want %d", len(rs.Rows), len(keys))
		}
	}
}

func joinBatchFixture(t *testing.T, indexed bool) *storage.DB {
	t.Helper()
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	key := ""
	if indexed {
		key = " PRIMARY KEY"
	}
	rangeExec(t, db, "CREATE TABLE places (id INT"+key+", ref TEXT)")
	rangeExec(t, db, "CREATE TABLE details (code TEXT"+key+", label TEXT)")
	rangeExec(t, db, "INSERT INTO places VALUES (5,'a'),(1,'b'),(3,NULL),(2,'a'),(4,'missing'),(6,'c')")
	rangeExec(t, db, "INSERT INTO details VALUES ('a','Café'),('b','Museum'),('c','Cafe')")
	vals := make([]string, 128)
	for i := range vals {
		vals[i] = fmt.Sprintf("('x%d','Other')", i)
	}
	rangeExec(t, db, "INSERT INTO details VALUES "+strings.Join(vals, ","))
	return db
}

func TestJoinIndexedInputs(t *testing.T) {
	indexed, scan := joinBatchFixture(t, true), joinBatchFixture(t, false)
	const from = " FROM places p JOIN details d ON d.code=p.ref WHERE "
	const project = "SELECT p.id AS id, d.label AS label"
	for _, query := range []string{
		project + from + "p.id IN (2,1,1,4,5,3,NULL) AND d.label ILIKE '%caf%'",
		project + from + "2=p.id",
		project + from + "p.id IN (3,4,NULL)",
		project + from + "p.id IN (42,43)",
		project + from + "p.id IN (1,2) OR d.label='Cafe'",
		"SELECT p.ref AS ref, COUNT(*) AS n" + from + "p.id IN (1,2,3,4,5) GROUP BY p.ref",
		"SELECT d.label AS label, SUM(p.id) AS total" + from + "p.id IN (1,2,3,4,5) GROUP BY d.label",
	} {
		want := rangeExec(t, scan, query)
		got := rangeExec(t, indexed, query)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v", query, got, want)
		}
		cols, err := ExecuteColumnar(t.Context(), indexed, "default", mustParse(query))
		expected := columnarFromRows(want)
		if err != nil || !reflect.DeepEqual(cols, &expected) {
			t.Fatalf("%s: columnar result %v, %v, want %v", query, cols, err, expected)
		}
	}
}

func TestJoinIndexedProbeRebinding(t *testing.T) {
	db := joinBatchFixture(t, true)
	stmt := mustParseSelect(t, "SELECT p.id AS id FROM places p JOIN details d ON p.ref=d.code WHERE p.id IN (1,2,5) AND d.label ILIKE '%caf%'")
	predicate := stmt.Where.(*Binary)
	first := predicate.Left.(*InExpr).Values[0].(*Literal)
	pattern := predicate.Right.(*LikeExpr).Pattern.(*Literal)
	first.Parameter, pattern.Parameter = true, true
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	plan, ok, err := buildSimpleJoinPlan(env, stmt)
	if err != nil || !ok || plan.where != nil {
		t.Fatalf("expected both side filters to be pushed: %v, %v", plan, err)
	}
	probe, err := plan.probeRows(t.Context(), stmt.Where)
	rows := probe.rows
	if err != nil || len(rows) != 3 {
		t.Fatalf("left candidates: %v, %v", rows, err)
	}
	lookup, err := plan.rightIndexForProbe(t.Context(), rows, stmt.Where)
	if err != nil || lookup.distinct != 1 || plan.rightLookup.index != nil {
		t.Fatalf("expected a single matching bucket without a cached full build: %v", err)
	}
	check := func(id any, pat string, want ...int) {
		t.Helper()
		first.Val, pattern.Val = id, pat
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		var got []int
		for _, row := range rs.Rows {
			got = append(got, expectAsInt(t, row["id"]))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("id=%v pattern=%q got %v, want %v", id, pat, got, want)
		}
	}
	check(1, "%caf%", 5, 2)
	check(1, "%museum%", 1)
	check(6, "%caf%", 5, 2, 6)
	rangeExec(t, db, "UPDATE details SET label='Park' WHERE code='a'")
	check(6, "%caf%", 6)
	rangeExec(t, db, "DELETE FROM details WHERE code='c'")
	check(6, "%caf%")
	rangeExec(t, db, "INSERT INTO details VALUES ('c','Cafe')")
	check(6, "%caf%", 6)
}

func TestJoinIndexedRightKeepsDuplicateOrder(t *testing.T) {
	db := joinBatchFixture(t, false)
	rangeExec(t, db, "INSERT INTO details VALUES ('a','Second'),('a','Third')")
	rangeExec(t, db, "CREATE INDEX by_code ON details(code)")
	stmt := mustParseSelect(t, "SELECT p.id AS id, d.label AS label FROM places p JOIN details d ON p.ref=d.code WHERE d.code IN ('a','a',NULL)")
	plan, ok, err := buildSimpleJoinPlan(ExecEnv{ctx: t.Context(), db: db, tenant: "default"}, stmt)
	if err != nil || !ok {
		t.Fatal(err)
	}
	lookup, err := plan.rightIndexForProbe(t.Context(), plan.left.Rows, stmt.Where)
	if err != nil || len(lookup.rows) != 3 {
		t.Fatalf("expected three indexed rows, error %v", err)
	}
	rs, err := Execute(t.Context(), db, "default", stmt)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, row := range rs.Rows {
		got = append(got, fmt.Sprint(row["id"], row["label"]))
	}
	want := []string{"5Café", "5Second", "5Third", "2Café", "2Second", "2Third"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
