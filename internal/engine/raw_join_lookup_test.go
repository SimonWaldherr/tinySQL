package engine

import (
	"context"
	"errors"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRawJoinLookupMatchesSliceBuckets(t *testing.T) {
	keys := []any{1, 2, 1, nil, int64(1), 1.0, "1", []byte("a"),
		1, 2, []byte("a"), math.NaN(), 0.0, math.Copysign(0, -1), true, true}
	// Build additional distinct keys and duplicates on both sides of the
	// filtered capacity sample boundary.
	for i := len(keys); i < 180; i++ {
		key := i
		if i%11 == 0 {
			key = 1
		}
		keys = append(keys, key)
	}
	rows := make([][]any, len(keys))
	want := make(map[any][][]any)
	for i, key := range keys {
		keep := i%3 != 2
		rows[i] = []any{key, i, keep}
		if key != nil && keep {
			canonical := comparableKeyPart(key)
			want[canonical] = append(want[canonical], rows[i])
		}
	}
	var visited []int
	plan := &simpleJoinPlan{right: &storage.Table{Rows: rows, Version: 1}, rightKey: 0,
		rightFilter: func(row []any) (bool, error) {
			visited = append(visited, row[1].(int))
			return row[2].(bool), nil
		}}
	index, err := plan.rightRowsByKey(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range append(keys, "missing") {
		canonical := comparableKeyPart(key)
		if got := collectRawJoinMatches(index, canonical); !reflect.DeepEqual(got, want[canonical]) {
			t.Fatalf("key %T(%v): got %#v, want %#v", key, key, got, want[canonical])
		}
	}
	for i := range rows {
		if len(visited) != len(rows) || visited[i] != i {
			t.Fatalf("right predicate changed evaluation count/order: %v", visited)
		}
	}
}

func TestRawJoinLookupVersionAndTableIdentity(t *testing.T) {
	plan := &simpleJoinPlan{right: &storage.Table{Rows: [][]any{{"k", 1}, {"k", 2}}, Version: 1}}
	first, err := plan.rightRowsByKey(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if again, err := plan.rightRowsByKey(t.Context()); err != nil || again != first {
		t.Fatalf("unchanged input did not reuse index: %v", err)
	}
	plan.right.Rows = [][]any{{"k", 3}, {"other", 4}, {"k", 5}}
	plan.right.Version++
	second, err := plan.rightRowsByKey(t.Context())
	if err != nil || second == first {
		t.Fatalf("version change did not rebuild index: %v", err)
	}
	if got := collectRawJoinMatches(first, "k"); !reflect.DeepEqual(got, [][]any{{"k", 1}, {"k", 2}}) {
		t.Fatalf("rebuild changed an old index: %v", got)
	}
	if got := collectRawJoinMatches(second, "k"); !reflect.DeepEqual(got, [][]any{{"k", 3}, {"k", 5}}) {
		t.Fatal(got)
	}
	plan.right = &storage.Table{Rows: [][]any{{"k", 6}}, Version: plan.right.Version}
	third, err := plan.rightRowsByKey(t.Context())
	if err != nil || third == second || third.next != nil {
		t.Fatalf("table replacement/unique-key index: %v", err)
	}
	if got := collectRawJoinMatches(third, "k"); !reflect.DeepEqual(got, [][]any{{"k", 6}}) {
		t.Fatal(got)
	}
}

func TestRawJoinLookupConcurrentColdBuild(t *testing.T) {
	const size = 20000
	rows := make([][]any, size)
	for i := range rows {
		rows[i] = []any{i}
	}
	var calls atomic.Int64
	plan := &simpleJoinPlan{right: &storage.Table{Rows: rows, Version: 1},
		rightFilter: func([]any) (bool, error) { calls.Add(1); return true, nil }}
	type outcome struct {
		index *simpleJoinRightIndex
		err   error
	}
	start := make(chan struct{})
	results := make(chan outcome, 8)
	var wg sync.WaitGroup
	for range cap(results) {
		wg.Go(func() {
			<-start
			index, err := plan.rightRowsByKey(t.Context())
			results <- outcome{index, err}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	var first *simpleJoinRightIndex
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if first == nil {
			first = result.index
		}
		if result.index != first || result.index.distinct != size || result.index.next != nil {
			t.Fatal("concurrent queries did not share a complete immutable unique-key index")
		}
	}
	if calls.Load() != size {
		t.Fatalf("right predicate evaluated %d times, want one build of %d rows", calls.Load(), size)
	}
}

func TestRawJoinLookupFailedBuildDoesNotPublish(t *testing.T) {
	plan := &simpleJoinPlan{right: &storage.Table{Rows: [][]any{{1}, {1}}, Version: 1}}
	first, err := plan.rightRowsByKey(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("right filter failed")
	plan.right.Version++
	plan.rightFilter = func([]any) (bool, error) { return false, wantErr }
	if index, err := plan.rightRowsByKey(t.Context()); index != nil || !errors.Is(err, wantErr) {
		t.Fatalf("failed build: index=%v, error=%v", index, err)
	}
	if plan.rightLookup.index != first || plan.rightLookup.version != 1 {
		t.Fatal("failed build published an incomplete index")
	}
	plan.rightFilter = nil
	if index, err := plan.rightRowsByKey(t.Context()); err != nil || index == first || len(collectRawJoinMatches(index, 1)) != 2 {
		t.Fatalf("retry did not rebuild: %v", err)
	}
}

func TestRawJoinLargeDuplicateOrderAndAggregates(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	left := storage.NewTable("lookup_left", []storage.Column{{Name: "id", Type: storage.IntType}}, false)
	left.Rows = [][]any{{1}, {2500}, {nil}}
	right := storage.NewTable("lookup_right", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "seq", Type: storage.IntType},
		{Name: "keep", Type: storage.BoolType}, {Name: "amount", Type: storage.Float64Type},
	}, false)
	for i := 0; i < 5000; i++ {
		right.Rows = append(right.Rows, []any{i, i, i%3 != 0, float64(i + 1)})
	}
	right.Rows = append(right.Rows, []any{1, 5001, true, 3.0}, []any{1, 5002, false, 4.0},
		[]any{2500, 5003, true, 5.0}, []any{nil, 5004, true, 99.0})
	for _, table := range []*storage.Table{left, right} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}
	tail := " FROM lookup_left l JOIN lookup_right r ON l.id = r.id WHERE r.keep = TRUE"
	stmt := mustParse("SELECT l.id AS id, r.seq AS seq" + tail)
	want := []Row{{"id": 1, "seq": 1}, {"id": 1, "seq": 5001}, {"id": 2500, "seq": 2500}, {"id": 2500, "seq": 5003}}
	for range 2 {
		got, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || !reflect.DeepEqual(got.Rows, want) {
			t.Fatalf("duplicate encounter order: %#v, %v", got, err)
		}
	}
	for _, query := range []string{
		"SELECT r.id AS g, COUNT(*) AS n" + tail + " GROUP BY r.id",
		"SELECT r.id AS g, COUNT(*) AS n, SUM(r.amount) AS total" + tail + " GROUP BY r.id",
	} {
		got := execSQL(t, db, query)
		if len(got.Rows) != 2 || got.Rows[0]["g"] != 1 || got.Rows[1]["g"] != 2500 || got.Rows[0]["n"] != 2 || got.Rows[1]["n"] != 2 {
			t.Fatal(got.Rows)
		}
		if len(got.Cols) == 3 && (got.Rows[0]["total"] != 5.0 || got.Rows[1]["total"] != 2506.0) {
			t.Fatal(got.Rows)
		}
	}
	execSQL(t, db, "INSERT INTO lookup_right VALUES (1, 6000, TRUE, 7.0)")
	execSQL(t, db, "UPDATE lookup_right SET keep = FALSE WHERE seq = 5001")
	execSQL(t, db, "DELETE FROM lookup_right WHERE seq = 1")
	got, err := Execute(t.Context(), db, "default", stmt)
	want = []Row{{"id": 1, "seq": 6000}, {"id": 2500, "seq": 2500}, {"id": 2500, "seq": 5003}}
	if err != nil || !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("DML did not invalidate cached row IDs: %#v, %v", got, err)
	}
}

func TestRawJoinCountGroupsWithDuplicateKeys(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	execSQL(t, db, `CREATE TABLE lhs (id INT, grp TEXT)`)
	execSQL(t, db, `CREATE TABLE rhs (id INT, seq INT, grp TEXT, keep BOOL)`)
	execSQL(t, db, `INSERT INTO lhs VALUES (1,'a'), (2,NULL), (1,'b'), (3,'unmatched'), (NULL,'null key'), (1,'a')`)
	execSQL(t, db, `INSERT INTO rhs VALUES (1,1,'x',TRUE), (1,2,'y',TRUE), (1,3,'skip',FALSE), (2,4,'y',TRUE), (NULL,5,'null key',TRUE)`)
	for _, tc := range []struct {
		columns string
		where   string
		want    []Row
	}{
		{"l.grp", "r.keep = TRUE", []Row{{"g": "a", "n": 4}, {"g": nil, "n": 1}, {"g": "b", "n": 2}}},
		{"l.grp", "r.keep = TRUE AND l.id < r.seq", []Row{{"g": "a", "n": 2}, {"g": nil, "n": 1}, {"g": "b", "n": 1}}},
		{"r.grp", "r.keep = TRUE", []Row{{"g": "x", "n": 3}, {"g": "y", "n": 4}}},
	} {
		query := "SELECT " + tc.columns + " AS g, COUNT(*) AS n FROM lhs l JOIN rhs r ON l.id = r.id WHERE " + tc.where + " GROUP BY " + tc.columns
		if got := execSQL(t, db, query); !reflect.DeepEqual(got.Rows, tc.want) {
			t.Fatalf("%s: got %#v, want %#v", query, got.Rows, tc.want)
		}
	}
}

func collectRawJoinMatches(index *simpleJoinRightIndex, key any) [][]any {
	var rows [][]any
	for rowID := index.lookup(key); rowID != 0; rowID = index.after(rowID) {
		rows = append(rows, index.rows[rowID-1])
	}
	return rows
}

func TestRawJoinDenseLookup(t *testing.T) {
	for _, first := range []int{math.MinInt, -16, math.MaxInt - 30} {
		rows := make([][]any, 257)
		var want [][]any
		for i := range rows {
			rows[i] = []any{first + 2*(i%16), i}
			if i%16 == 0 {
				want = append(want, rows[i])
			}
		}
		plan := &simpleJoinPlan{right: &storage.Table{Rows: rows}}
		index, err := plan.rightRowsByKey(t.Context())
		if err != nil || len(index.dense) != 31 || index.distinct != 16 {
			t.Fatalf("first %d: unexpected index %+v, error %v", first, index, err)
		}
		if got := collectRawJoinMatches(index, first); !reflect.DeepEqual(got, want) {
			t.Fatalf("first %d: duplicate order %v, want %v", first, got, want)
		}
		for _, miss := range []any{nil, first - 1, first + 1, first + 31, int64(first), float64(first)} {
			if index.lookup(miss) != 0 {
				t.Fatalf("first %d: unexpected match for %T(%v)", first, miss, miss)
			}
		}
		plan.right.Version++
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := plan.rightRowsByKey(ctx); !errors.Is(err, context.Canceled) || plan.rightLookup.index != index {
			t.Fatalf("cancelled rebuild changed the published index or returned %v", err)
		}
		rows[len(rows)-1][0] = int64(first)
		mixed, err := plan.rightRowsByKey(t.Context())
		if err != nil || mixed.dense != nil || mixed.lookup(int64(first)) != len(rows) {
			t.Fatalf("mixed keys: unexpected index %+v, error %v", mixed, err)
		}
	}
}

func TestRawJoinCountPreparedGroups(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	left := storage.NewTable("lhs", []storage.Column{{Name: "id", Type: storage.IntType}, {Name: "grp", Type: storage.TextType}}, false)
	right := storage.NewTable("rhs", []storage.Column{{Name: "id", Type: storage.IntType}}, false)
	keys := []any{0, int64(0), 0.0, math.Copysign(0, -1), math.NaN(), nil, []byte("a"), fmtKeyPart([]byte("a"))}
	for _, key := range keys {
		left.Rows = append(left.Rows, []any{1, key}, []any{2, key})
	}
	left.Rows = append(left.Rows, []any{1, math.Float64frombits(0x7ff8000000000002)}, []any{nil, "miss"})
	for i := range 300 {
		right.Rows = append(right.Rows, []any{i % 3})
	}
	for _, table := range []*storage.Table{left, right} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}
	stmt := mustParse("SELECT l.grp AS g, COUNT(*) AS n FROM lhs l JOIN rhs r ON l.id=r.id GROUP BY l.grp")
	for _, extra := range []int{0, 1} {
		if extra != 0 {
			execSQL(t, db, "INSERT INTO rhs VALUES (2), (NULL)")
		}
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != len(keys) {
			t.Fatalf("grouped counts: %+v, error %v", rs, err)
		}
		for i, key := range keys {
			want := 200 + extra
			if f, ok := key.(float64); ok && math.IsNaN(f) {
				want += 100
			}
			if row := rs.Rows[i]; fmtKeyPart(row["g"]) != fmtKeyPart(key) || row["n"] != want {
				t.Fatalf("group %d: got %v, want %T(%v) count %d", i, row, key, key, want)
			}
		}
	}
}
