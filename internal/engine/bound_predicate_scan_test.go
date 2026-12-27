package engine

import "testing"

func BenchmarkBoundPredicateScan(b *testing.B) {
	db := setupPerfTable(b, 100000)
	b.Cleanup(func() { _ = db.Close() })
	for _, tc := range []struct {
		name, predicate string
		want            int
	}{
		{"Like", "grp LIKE 'group-2%'", 22000},
		{"In", "grp IN ('group-3','group-8','group-13','group-18','group-23','group-28','group-33','group-38')", 16000},
		{"Between", "val BETWEEN 15000.0 AND 75000.0", 40001},
	} {
		stmt := mustParse("SELECT COUNT(*) AS n FROM t WHERE " + tc.predicate).(*Select)
		switch e := stmt.Where.(type) {
		case *LikeExpr:
			e.Pattern.(*Literal).Parameter = true
		case *InExpr:
			for _, x := range e.Values {
				x.(*Literal).Parameter = true
			}
		case *Binary:
			e.Right.(*Binary).Right.(*Literal).Parameter = true
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || rs.Rows[0]["n"] != tc.want {
					b.Fatalf("result %v error %v", rs, err)
				}
			}
		})
	}
}

func TestIntegerMaskMembership(t *testing.T) {
	for _, list := range [][]any{
		{60, 0, int64(-3), -3, 1}, {0, 0, 1, 2, 63}, {63, 1, 0, 2, -1},
		{int64(1 << 53), int64(1<<53 + 1), 1, 2, 3}, {1, 2, nil, 3, 4},
	} {
		for _, negate := range []bool{false, true} {
			test := buildInFilter(0, list, negate)
			ex := &InExpr{Expr: &VarRef{Name: "v"}, Negate: negate}
			for _, x := range list {
				ex.Values = append(ex.Values, &Literal{Val: x})
			}
			plan := &simpleSelectPlan{colIndex: map[string]int{"v": 0}}
			values := []any{nil, "1", float64(1 << 53), int64(1<<53 + 1), int64(1<<53 + 2), int64(-1 << 63), int64(1<<63 - 1)}
			for i := -5; i < 70; i++ {
				values = append(values, i, int64(i), float64(i), float64(i)+0.5)
			}
			for _, v := range values {
				row := []any{v}
				want, err := evalRawIn(plan, row, ex)
				got, e := test(row)
				if err != nil || e != nil || got != (toTri(want) == tvTrue) {
					t.Fatalf("%v in %v negate=%v: got %v want %v", v, list, negate, got, want)
				}
			}
		}
	}
}
