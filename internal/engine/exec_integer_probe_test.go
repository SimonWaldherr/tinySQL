package engine

import (
	"context"
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func integerProbeFixture(tb testing.TB, size int) (*storage.DB, *storage.Table, *storage.Table) {
	tb.Helper()
	db := storage.NewDB()
	tb.Cleanup(func() { _ = db.Close() })
	newTable := func(name string) *storage.Table {
		table := storage.NewTable(name, []storage.Column{
			{Name: "id", Type: storage.IntType, Constraint: storage.PrimaryKey},
			{Name: "val", Type: storage.IntType},
		}, false)
		table.Rows = make([][]any, size)
		for i := range table.Rows {
			table.Rows[i] = []any{i * 7, i % 16}
		}
		if err := db.Put("default", table); err != nil {
			tb.Fatal(err)
		}
		return table
	}
	return db, newTable("samples"), newTable("details")
}

// Start each iteration with loaded rows but no derived indexes on either side.
func BenchmarkColdIntegerKeys(b *testing.B) {
	db, samples, details := integerProbeFixture(b, 100000)
	for _, test := range []struct {
		name, sql string
		want      int
	}{
		{"Point", "SELECT val FROM samples WHERE id=630000", 1},
		{"List", "SELECT val FROM samples WHERE id IN (21,630000,70,42,1,7,21)", 5},
		{"Join", "SELECT s.id, d.val FROM samples s JOIN details d ON s.id=d.id WHERE s.id BETWEEN 630000 AND 630217", 32},
		{"GroupedJoin", "SELECT s.val, COUNT(*) AS n FROM samples s JOIN details d ON s.id=d.id WHERE s.id BETWEEN 630000 AND 630217 GROUP BY s.val", 16},
	} {
		b.Run(test.name, func(b *testing.B) {
			stmt := mustParse(test.sql)
			b.ReportAllocs()
			for b.Loop() {
				db.LockContentForWrite()
				for _, table := range []*storage.Table{samples, details} {
					invalidateConstraintIndexes(table)
					table.Version++
				}
				db.UnlockContentForWrite()
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != test.want {
					b.Fatalf("got %v, %v", rs, err)
				}
			}
		})
	}
}

func BenchmarkIntegerPageAfterUpdate(b *testing.B) {
	db, samples, _ := integerProbeFixture(b, 100000)
	getConstraintIndex(samples, 0)
	page := mustParse("SELECT id, val FROM samples WHERE id >= 630000 ORDER BY id LIMIT 8")
	update := mustParse("UPDATE samples SET val=val+1 WHERE id=630000")
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Execute(b.Context(), db, "default", update); err != nil {
			b.Fatal(err)
		}
		rs, err := Execute(b.Context(), db, "default", page)
		if err != nil || len(rs.Rows) != 8 {
			b.Fatalf("got %v, %v", rs, err)
		}
	}
}

func TestColdIntegerLookups(t *testing.T) {
	db, samples, _ := integerProbeFixture(t, 2048)
	samples.Rows[0][0] = int64(math.MinInt64)
	samples.Rows[2][0] = int64(14)
	samples.Rows[2047][0] = int64(math.MaxInt64)
	for _, test := range []struct {
		predicate string
		want      []int
	}{
		{"id=14", []int{2}},
		{"14=id AND val=4", nil},
		{"id=15", nil},
		{"id IN (140,14,140,15,NULL,7)", []int{1, 2, 4}},
		{"id=14 OR id=21", []int{2, 3}},
		{"id IN (NULL,13,15)", nil},
	} {
		got := execSQL(t, db, "SELECT val FROM samples WHERE "+test.predicate)
		var values []int
		for _, row := range got.Rows {
			values = append(values, row["val"].(int))
		}
		if !reflect.DeepEqual(values, test.want) {
			t.Fatalf("%s: got %v, want %v", test.predicate, values, test.want)
		}
	}
	stmt := mustParse("SELECT COUNT(*) AS n FROM samples WHERE id=0").(*Select)
	key := stmt.Where.(*Binary).Right.(*Literal)
	key.Parameter = true
	for _, test := range []struct {
		key any
		n   int
	}{{int64(math.MinInt64), 1}, {int64(math.MaxInt64), 1}, {int64(8), 0}, {14, 1}} {
		key.Val = test.key
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || rs.Rows[0]["n"] != test.n {
			t.Fatalf("key %v: got %v, %v", test.key, rs, err)
		}
	}
	execSQL(t, db, "UPDATE samples SET val=val+1 WHERE id IN (7,14,7)")
	if rs := execSQL(t, db, "SELECT val FROM samples WHERE id=14"); rs.Rows[0]["val"] != 3 {
		t.Fatalf("update: %v", rs)
	}
	if currentConstraintIndex(samples, 0) != nil {
		t.Fatal("strict key lookup allocated a constraint hash")
	}
}

func TestColdIntegerLookupFallback(t *testing.T) {
	for _, value := range []any{int64(7), 7.0, nil, -1} {
		db, samples, _ := integerProbeFixture(t, 2048)
		samples.Rows[2][0] = value
		for _, predicate := range []string{"id = 7", "id IN (7, 7, NULL)"} {
			got := execSQL(t, db, "SELECT val FROM samples WHERE "+predicate)
			want := execSQL(t, db, "SELECT val FROM samples WHERE "+predicate+" OR FALSE")
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s with %v (%T): got %v, want %v", predicate, value, value, got, want)
			}
		}
		if currentConstraintIndex(samples, 0) == nil {
			t.Fatalf("missing fallback for %v (%T)", value, value)
		}
	}
}

func TestOrderedIntegerJoinMatchesHash(t *testing.T) {
	db, _, details := integerProbeFixture(t, 2048)
	// SQL numeric equality and a hash join use different key equivalence.
	details.Rows[2][0] = int64(14)
	const from = " FROM samples s JOIN details d ON s.id=d.id WHERE s.id BETWEEN 7 AND 140"
	for _, sql := range []string{
		"SELECT s.id AS id, d.val AS val" + from,
		"SELECT s.val AS v, COUNT(*) AS n" + from + " GROUP BY s.val",
		"SELECT d.val AS v, SUM(s.id) AS total" + from + " GROUP BY d.val",
	} {
		got := execSQL(t, db, sql)
		if cachedIntegerOrder(details, 0).kind != integerOrderStrict || currentConstraintIndex(details, 0) != nil {
			t.Fatalf("%s: expected ordered lookup", sql)
		}
		// Force a full right-side build by removing the key constraint.
		details.Cols[0].Constraint = storage.NoConstraint
		want := execSQL(t, db, sql)
		details.Cols[0].Constraint = storage.PrimaryKey
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v", sql, got, want)
		}
	}
}

func TestIntegerOrderFollowsLoggedChanges(t *testing.T) {
	db, samples, _ := integerProbeFixture(t, 2048)
	db.LockContentForWrite()
	defer db.UnlockContentForWrite()
	check := func(kind integerOrderKind, wantChecked int64) {
		t.Helper()
		env := ExecEnv{ctx: t.Context(), profile: newQueryProfile()}
		got, err := physicalIntegerOrder(env, samples, 0)
		if err != nil || got != kind || len(env.profile.nodes) != 1 || env.profile.nodes[0].rows != wantChecked {
			t.Fatalf("order %v, error %v, profile %v, want %v after %d rows", got, err, env.profile.nodes, kind, wantChecked)
		}
	}
	check(integerOrderStrict, 2048)
	samples.Rows[10][1] = 100
	samples.MarkRowUpdatedCols(10, storage.ColumnBit(1))
	samples.Version++
	check(integerOrderStrict, 0)
	samples.Rows[10][0] = 71
	samples.MarkRowUpdated(10)
	samples.Rows = append(samples.Rows[:2], samples.Rows[3:]...)
	samples.MarkRowsRemoved([]int{2})
	samples.Version++
	check(integerOrderStrict, 3)
	last := len(samples.Rows) - 1
	samples.Rows[last][0] = 15000
	samples.MarkRowUpdated(last)
	samples.Rows = append(samples.Rows, []any{15000, 1})
	samples.Version++
	check(integerOrderAscending, 4)
	samples.Rows[last][0] = 16000
	samples.MarkRowUpdated(last)
	samples.Version++
	check(integerOrderUnsorted, 2048)
	samples.Rows[last][0] = 14999
	samples.MarkDirtyFrom(-1)
	samples.Version++
	check(integerOrderStrict, 2048)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := physicalIntegerOrder(ExecEnv{ctx: ctx}, samples, 0); err != context.Canceled {
		t.Fatalf("cancelled lookup: %v", err)
	}
}

func TestColdIntegerCancellation(t *testing.T) {
	db, samples, _ := integerProbeFixture(t, 2048)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, query := range []string{
		"SELECT val FROM samples WHERE id=7",
		"SELECT COUNT(*) FROM samples WHERE id IN (7,14)",
		"UPDATE samples SET val=42 WHERE id IN (7,14)",
	} {
		if _, err := Execute(ctx, db, "default", mustParse(query)); err != context.Canceled {
			t.Fatalf("%s: got %v, want cancellation", query, err)
		}
		if samples.Rows[1][1] != 1 || samples.Rows[2][1] != 2 || cachedIntegerOrder(samples, 0).current(samples) {
			t.Fatal("canceled probe changed rows or published an order proof")
		}
	}
}
