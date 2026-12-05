package engine

import (
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestJoinIntegerBoundsMatchCompiledFilter(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	left := storage.NewTable("range_source", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "join_key", Type: storage.IntType},
		{Name: "weight", Type: storage.InterfaceType},
	}, false)
	for i, value := range []any{int64(math.MinInt64), int(-2), nil, 1.5, 0, math.NaN(), math.Inf(-1), math.Inf(1),
		int64(1 << 53), int64(1<<53) + 1, int64(math.MaxInt64)} {
		left.Rows = append(left.Rows, []any{i, i % 2, value})
	}
	right := storage.NewTable("range_dimension", []storage.Column{
		{Name: "join_key", Type: storage.IntType},
		{Name: "label", Type: storage.TextType},
	}, false)
	right.Rows = [][]any{{0, "first"}, {1, "second"}, {0, "repeat"}}
	for _, table := range []*storage.Table{left, right} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}

	const query = `SELECT l.id AS id, r.label AS label
		FROM range_source AS l JOIN range_dimension AS r ON l.join_key = r.join_key WHERE `
	for _, predicate := range []string{"l.weight < 0", "l.weight <= 0", "0 < l.weight", "0 <= l.weight"} {
		t.Run(predicate, func(t *testing.T) {
			parsed, err := NewParser(query + predicate).ParseStatement()
			if err != nil {
				t.Fatal(err)
			}
			stmt := parsed.(*Select)
			comparison := stmt.Where.(*Binary)
			literal, ok := comparison.Right.(*Literal)
			if !ok {
				literal = comparison.Left.(*Literal)
			}
			literal.Parameter = true
			// An additional true term leaves the same pushed filter in place
			// and disables direct integer comparison in the probe.
			fallback := *stmt
			fallback.Where = &Binary{Op: "AND", Left: stmt.Where, Right: &Literal{Val: true}}
			index := simpleColumnIndex(left, "l")
			for _, bound := range []any{int64(math.MinInt64), 0, int64(1<<53) + 1, int64(math.MaxInt64), 1.25, nil} {
				literal.Val = bound
				_, usingBounds := bindJoinIntegerBounds(stmt.Where, index)
				if usingBounds != isIntegerSQLValue(bound) {
					t.Fatalf("direct bounds for %v (%T) = %t", bound, bound, usingBounds)
				}
				got, gotErr := Execute(t.Context(), db, "default", stmt)
				want, wantErr := Execute(t.Context(), db, "default", &fallback)
				if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) || !reflect.DeepEqual(got, want) {
					t.Fatalf("bound %v (%T): got %v, %v, want %v, %v", bound, bound, got, gotErr, want, wantErr)
				}
			}
		})
	}
}

func TestJoinOrderedPrimaryKeyRangeFollowsMutations(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	left := storage.NewTable("ordered_facts", []storage.Column{
		{Name: "id", Type: storage.IntType, Constraint: storage.PrimaryKey},
		{Name: "join_key", Type: storage.IntType},
	}, false)
	for i := range 1100 {
		left.Rows = append(left.Rows, []any{2 * i, i % 2})
	}
	right := storage.NewTable("ordered_dimension", []storage.Column{
		{Name: "join_key", Type: storage.IntType},
		{Name: "label", Type: storage.TextType},
	}, false)
	right.Rows = [][]any{{0, "first"}, {1, "second"}, {0, "repeat"}}
	for _, table := range []*storage.Table{left, right} {
		if err := db.Put("default", table); err != nil {
			t.Fatal(err)
		}
	}

	const query = `SELECT l.id AS id, r.label AS label
		FROM ordered_facts AS l JOIN ordered_dimension AS r ON l.join_key = r.join_key WHERE `
	parse := func(sql string) Statement {
		t.Helper()
		stmt, err := NewParser(sql).ParseStatement()
		if err != nil {
			t.Fatal(err)
		}
		return stmt
	}
	check := func(predicate string, bound joinIntegerBounds, wantOrdered bool, wantCandidates int) {
		t.Helper()
		db.LockContentForRead()
		candidates, ordered, err := bound.orderedPrimaryKeyRows(t.Context(), left)
		db.UnlockContentForRead()
		if err != nil || ordered != wantOrdered || len(candidates) != wantCandidates {
			t.Fatalf("%s: %d candidates, ordered=%t, err=%v", predicate, len(candidates), ordered, err)
		}
		got, gotErr := Execute(t.Context(), db, "default", parse(query+predicate))
		want, wantErr := Execute(t.Context(), db, "default", parse(query+predicate+" AND TRUE"))
		if gotErr != nil || wantErr != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, %v, want %v, %v", predicate, got, gotErr, want, wantErr)
		}
	}
	// This range straddles the middle of the left table and has duplicate
	// matches on the right, so both bounded access and tie order matter.
	orderedRange := query + "l.id >= 1098 AND l.id < 1104"
	stmt := parse(orderedRange + " ORDER BY id").(*Select)
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	fast, used, err := executeSimpleJoinFastPath(env, stmt, nil)
	if err != nil || !used {
		t.Fatalf("ordered join range handled=%t, err=%v", used, err)
	}
	want := execSQL(t, db, orderedRange+" AND TRUE ORDER BY id")
	if !reflect.DeepEqual(fast, want) || len(fast.Rows) != 4 {
		t.Fatalf("ordered join range = %v, want %v", fast, want)
	}
	upper := joinIntegerBounds{minimum: math.MinInt64, maximum: 4}
	check("l.id < 5", upper, true, 3)

	func() {
		db.LockContentForWrite()
		defer db.UnlockContentForWrite()
		var snapshot storage.StatementSnapshot
		db.CaptureInsertTableStatement(&snapshot, "default", left)
		defer db.ReleaseStatementSnapshot(&snapshot)
		left.Rows = append(left.Rows, []any{2200, 0})
		left.Version++
		if _, ordered, err := upper.orderedPrimaryKeyRows(t.Context(), left); err != nil || !ordered {
			t.Fatalf("ordered append: ordered=%t, err=%v", ordered, err)
		}
		db.RestoreStatementSnapshot(&snapshot)
		// Reuse the pre-rollback version and length with a different last row.
		left.Rows = append(left.Rows, []any{-3, 0})
		left.Version++
	}()
	check("l.id < 5", upper, false, 0)
	if _, err := Execute(t.Context(), db, "default", parse(`UPDATE ordered_facts SET id=2200 WHERE id=-3`)); err != nil {
		t.Fatal(err)
	}
	check("l.id >= 2194", joinIntegerBounds{minimum: 2194, maximum: math.MaxInt64}, true, 4)
	check("l.id < 5", upper, true, 3)

	db.LockContentForWrite()
	left.Rows[3] = []any{3.5, 1}
	left.MarkRowUpdated(3)
	left.Version++
	db.UnlockContentForWrite()
	check("l.id < 5", upper, false, 0)
}
