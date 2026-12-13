package engine

import (
	"math"
	"math/big"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkPredicateMembership(b *testing.B) {
	db := setupPerfTable(b, 20000)
	defer db.Close()
	const list = "(1,3,5,7,9,11,13,15,17,19,21,23,25,27,29,31,33,35,37,39)"
	for _, tc := range []struct {
		name, sql string
		rows      int
	}{
		{"WhereColumn", "SELECT id FROM t WHERE id IN " + list, 20},
		{"WhereComputed", "SELECT id FROM t WHERE id+1 IN " + list, 20},
		{"WhereCTE", "WITH c AS (SELECT id FROM t) SELECT q.id FROM c q WHERE q.id IN " + list, 20},
		{"HavingIn", "SELECT grp,COUNT(*) AS n FROM t GROUP BY grp HAVING COUNT(*) IN (300,400,500)", 50},
		{"HavingBetween", "SELECT grp,COUNT(*) AS n FROM t GROUP BY grp HAVING COUNT(*) BETWEEN 390 AND 410", 50},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt := mustParse(tc.sql)
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != tc.rows {
					b.Fatalf("expected %d rows: %v", tc.rows, err)
				}
			}
		})
	}
}

func TestHavingMembershipAndBounds(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE facts (g INT, v INT)")
	execSQL(t, db, "INSERT INTO facts VALUES (1,NULL),(2,2),(2,3),(3,7)")
	for _, tc := range []struct {
		predicate string
		groups    []int
	}{
		{"SUM(v) IN (5, NULL)", []int{2}},
		{"SUM(v) NOT IN (5, NULL)", nil},
		{"NOT (SUM(v) IN (5, NULL)) OR SUM(v) IS NULL", []int{1}},
		{"SUM(v) BETWEEN 5 AND 7", []int{2, 3}},
		{"SUM(v) NOT BETWEEN 1 AND 5", []int{3}},
		{"SUM(v) BETWEEN NULL AND 7", nil},
		{"SUM(v) BETWEEN g AND g+3", []int{2}},
		{"SUM(v) IN (7) OR SUM(v) BETWEEN 5 AND 5", []int{2, 3}},
	} {
		sql := "SELECT g,SUM(v) AS total FROM facts GROUP BY g HAVING " + tc.predicate + " ORDER BY g"
		stmt := mustParse(sql).(*Select)
		if _, ok, err := buildSimpleAggregatePlan(ExecEnv{db: db, tenant: "default"}, stmt); err != nil || !ok {
			t.Fatalf("%s not compiled: %v", sql, err)
		}
		rs := execSQL(t, db, sql)
		var got []int
		for _, row := range rs.Rows {
			got = append(got, row["g"].(int))
		}
		if !reflect.DeepEqual(got, tc.groups) {
			t.Fatalf("%s: got %v, want %v", sql, got, tc.groups)
		}
	}
	if rs := execSQL(t, db, "SELECT COUNT(*) AS n FROM facts WHERE g<0 HAVING COUNT(*) IN (0,1)"); len(rs.Rows) != 1 || rs.Rows[0]["n"] != 0 {
		t.Fatal(rs)
	}
}

func TestLiteralMembershipMatchesEvaluator(t *testing.T) {
	const list = "(1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,9007199254740993,0.5,'x',NULL)"
	for _, op := range []string{" IN ", " NOT IN "} {
		expr := mustParse("SELECT v FROM t WHERE v" + op + list).(*Select).Where
		filter := buildRowWhereFilter(expr)
		if filter == nil {
			t.Fatal("missing row filter")
		}
		for _, v := range []any{nil, 0, 1, int64(9007199254740992), int64(9007199254740993), float64(9007199254740992), 0.5, math.NaN(), "x", true, big.NewRat(1, 2)} {
			r := Row{"v": v}
			want, err := evalExpr(ExecEnv{}, expr, r)
			got, filterErr := filter(r)
			if err != nil || filterErr != nil || got != toTri(want) {
				t.Fatalf("%v%s: got %v (%v), want %v (%v)", v, op, got, filterErr, want, err)
			}
		}
		rawExpr := mustParse("SELECT v FROM t WHERE v+1" + op + list).(*Select).Where.(*InExpr)
		plan := &simpleSelectPlan{colIndex: map[string]int{"v": 0}}
		compiled := compileNumericInFilter(plan.colIndex, rawExpr)
		if compiled == nil {
			t.Fatal("missing numeric filter")
		}
		for _, v := range []any{nil, -1, 0, 1, 16, 0.5, math.NaN(), big.NewRat(1, 2), "x", int64(9007199254740992)} {
			raw := []any{v}
			want, err := evalRawIn(plan, raw, rawExpr)
			got, filterErr := compiled(raw)
			if (err == nil) != (filterErr == nil) || got != (toTri(want) == tvTrue) {
				t.Fatalf("%v%s: got %v (%v), want %v (%v)", v, op, got, filterErr, want, err)
			}
		}
		rawExpr.Values[0].(*Literal).Parameter = true
		if literalInSet(rawExpr) != nil || compileNumericInFilter(plan.colIndex, rawExpr) != nil {
			t.Fatal("cached a parameter as a constant")
		}
	}
}

func TestMembershipParameterRebinding(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE facts (v INT)")
	execSQL(t, db, "INSERT INTO facts VALUES (1),(2),(NULL)")
	for _, sql := range []string{
		"SELECT v FROM facts WHERE v+1 IN (2,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18)",
		"WITH c AS (SELECT v FROM facts) SELECT q.v AS v FROM c q WHERE q.v IN (2,4)",
		"SELECT COUNT(v) AS v FROM facts HAVING COUNT(v) IN (2,4)",
	} {
		stmt := mustParse(sql).(*Select)
		expr := stmt.Where
		if expr == nil {
			expr = stmt.Having
		}
		param := expr.(*InExpr).Values[0].(*Literal)
		param.Parameter = true
		for _, value := range []any{2, nil, 99, 2} {
			param.Val = value
			rs, err := Execute(t.Context(), db, "default", stmt)
			want := 0
			if value == 2 {
				want = 1
			}
			if err != nil || len(rs.Rows) != want {
				t.Fatalf("%s with %v: got %v, %v", sql, value, rs, err)
			}
		}
	}
}
