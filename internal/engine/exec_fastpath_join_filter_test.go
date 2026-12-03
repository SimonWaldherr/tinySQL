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
