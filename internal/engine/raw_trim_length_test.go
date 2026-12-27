package engine

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"
)

func TestBoundTrimLengthMatchesInterpreter(t *testing.T) {
	columns := map[string]int{"value": 0, "cut": 1}
	plan := &simpleSelectPlan{colIndex: columns}
	for _, length := range []string{"LENGTH", "LEN", "CHAR_LENGTH"} {
		for _, trim := range []string{"TRIM", "LTRIM", "RTRIM"} {
			for _, suffix := range []string{"", ",cut"} {
				sql := length + "(" + trim + "(value" + suffix + "))"
				expr := mustParse("SELECT " + sql).(*Select).Projs[0].Expr
				bound := compileRawValue(columns, expr)
				if bound == nil {
					t.Fatal("trim length did not bind", sql)
				}
				for _, value := range []any{nil, "", " \tα🙂\u2003", "xxα🙂xx", "\xffx\x80", 123, false, []byte(nil), []byte{255, 0}, json.RawMessage(`{"x":1}`), (*big.Rat)(nil)} {
					for _, cut := range []any{nil, "", " x", "α🙂", "\ufffd", "\xff", 0, false, []byte("x")} {
						raw := []any{value, cut}
						want, wantErr := evalRawExpr(plan, raw, expr)
						got, err := bound(raw)
						if !conversionValuesEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
							t.Fatalf("%s (%#v): %v/%v, want %v/%v", sql, raw, got, err, want, wantErr)
						}
					}
				}
				for _, raw := range [][]any{nil, {nil}, {"x"}} {
					want, wantErr := evalRawExpr(plan, raw, expr)
					got, err := bound(raw)
					if !conversionValuesEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
						t.Fatalf("short row %s: %v/%v, want %v/%v", sql, got, err, want, wantErr)
					}
				}
			}
		}
	}
}

type trimLengthCoercionProbe struct{ cut *Literal }

func (value trimLengthCoercionProbe) String() string {
	value.cut.Val = "x"
	return "xxα🙂xx"
}

func TestBoundTrimLengthPreservesCoercionOrderAndParameters(t *testing.T) {
	cut := &Literal{Parameter: true}
	trim := &FuncCall{Name: "TRIM", Args: []Expr{newVarRef("value"), cut}}
	expr := &FuncCall{Name: "LENGTH", Args: []Expr{trim}}
	columns := map[string]int{"value": 0}
	bound := compileRawValue(columns, expr)
	plan := &simpleSelectPlan{colIndex: columns}
	raw := []any{trimLengthCoercionProbe{cut}}
	for _, initial := range []any{nil, 123} {
		cut.Val = initial
		got, err := bound(raw)
		if err != nil || got != 2 {
			t.Fatalf("coercion must precede cutset evaluation: %v / %v", got, err)
		}
	}
	for _, value := range []any{nil, "", "x", "α🙂", 123} {
		cut.Val = value
		for _, raw := range [][]any{{nil}, {"xxα🙂xx"}} {
			want, wantErr := evalRawExpr(plan, raw, expr)
			got, err := bound(raw)
			if !conversionValuesEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
				t.Fatalf("parameter %v: %v/%v, want %v/%v", value, got, err, want, wantErr)
			}
		}
	}
}

func TestBoundTrimLengthAvoidsIntermediateStringBox(t *testing.T) {
	expr := mustParse("SELECT LENGTH(TRIM(value,'x'))").(*Select).Projs[0].Expr
	bound := compileRawValue(map[string]int{"value": 0}, expr)
	raw := []any{"xxα🙂xx"}
	if allocations := testing.AllocsPerRun(100, func() {
		got, err := bound(raw)
		if err != nil || got != 2 {
			t.Fatalf("unexpected value: %v / %v", got, err)
		}
	}); allocations != 0 {
		t.Fatalf("trim length allocated %v objects per row", allocations)
	}
}

func TestBoundTextAndTrimMatchInterpreter(t *testing.T) {
	columns := map[string]int{"v": 0, "cut": 1}
	plan := &simpleSelectPlan{colIndex: columns}
	rows := [][]any{
		nil, {nil}, {" _- "}, {"-aBc_ ", " -_"}, {" \tKıßİ🙂\u2003", "K🙂"}, {"abc🙂"},
		{"\xffé\x80", ""}, {"\x00\x7f", 0}, {[]byte("é"), nil}, {123, "13"}, {false, "e"},
	}
	for _, sql := range []string{
		"UPPER(TRIM(v,' -_'))", "LOWER(LTRIM(v,' -_'))", "UPPER(RTRIM(v,cut))",
		"LENGTH(UPPER(v))", "CHAR_LENGTH(LOWER(UPPER(v)))", "LEN(LOWER(TRIM(v,'')))",
		"LENGTH(UPPER(LTRIM(v,cut)))", "LENGTH(LOWER(TRIM(COALESCE(v,' x '))))",
	} {
		expr := mustParse("SELECT " + sql).(*Select).Projs[0].Expr
		bound := compileRawValue(columns, expr)
		if bound == nil {
			t.Fatal("expression did not bind", sql)
		}
		for _, raw := range rows {
			want, wantErr := evalRawExpr(plan, raw, expr)
			got, err := bound(raw)
			if !conversionValuesEqual(got, want) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
				t.Fatalf("%s (%#v): %v/%v, want %v/%v", sql, raw, got, err, want, wantErr)
			}
		}
	}
	for _, sql := range []string{
		"UPPER(TRIM(v,' -_')) = 'ABC'", "'abc' <> LOWER(RTRIM(v,cut))",
		"SUBSTR(v,-1) = '🙂'", "'�' != SUBSTRING(v,1,1)", "SUBSTR(TRIM(v),-2,1) = 'İ'",
		"LEFT(v,1) = '�'", "'🙂' <> RIGHT(v,1)", "LEFT(v,0) = ''", "RIGHT(TRIM(v),2) = 'İ🙂'",
		"SPLIT_PART(v,'_',2) = ' '", "'🙂' <> SPLIT_PART(v,'',7)", "SPLIT_PART(v,':',0) = ''",
		"SUBSTR(CAST(v AS INT),-2) = '23'",
	} {
		expr := mustParse("SELECT 1 WHERE " + sql).(*Select).Where
		filter := buildRawTextLiteralFilter(columns, expr)
		if filter == nil {
			t.Fatal("filter did not bind", sql)
		}
		for _, raw := range rows {
			want, wantErr := evalRawExpr(plan, raw, expr)
			got, err := filter(raw)
			if got != (toTri(want) == tvTrue) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
				t.Fatalf("%s (%#v): %v/%v, want %v/%v", sql, raw, got, err, want, wantErr)
			}
		}
	}
}

func TestTextFilterKeepsBoundArguments(t *testing.T) {
	columns := map[string]int{"v": 0}
	for _, tc := range []struct {
		sql  string
		arg  int
		next any
	}{
		{"SUBSTR(v,-1) = 'b'", 1, 2},
		{"LEFT(v,1) = 'a'", 1, 2},
		{"RIGHT(v,1) = 'b'", 1, 2},
		{"SUBSTRING(v,1,1) = 'a'", 2, 2},
		{"SPLIT_PART(v,':',1) = 'a'", 1, ","},
		{"SPLIT_PART(v,':',1) = 'a'", 2, 2},
	} {
		expr := mustParse("SELECT 1 WHERE " + tc.sql).(*Select).Where.(*Binary)
		arg := expr.Left.(*FuncCall).Args[tc.arg]
		if signed, ok := arg.(*Unary); ok {
			arg = signed.Expr
		}
		param := arg.(*Literal)
		param.Parameter = true
		filter := buildRawExprFilter(columns, expr)
		raw := []any{"a:b"}
		if got, err := filter(raw); !got || err != nil {
			t.Fatalf("%s: expected match, got %v, %v", tc.sql, got, err)
		}
		param.Val = tc.next
		if got, err := filter(raw); got || err != nil {
			t.Fatalf("%s: unexpected match after rebinding: %v, %v", tc.sql, got, err)
		}
	}
}

func TestRawLengthFilterMatchesInterpreter(t *testing.T) {
	columns := map[string]int{"v": 0, "cut": 1}
	plan := &simpleSelectPlan{colIndex: columns}
	rows := [][]any{
		nil, {nil, "x"}, {"", ""}, {"xxabxx", "x"}, {"🙂🙂", "x"}, {"🙂🙂z", "z"},
		{"İı", nil}, {"\xff\x80", 42}, {[]byte{0, 255}, ""}, {[]byte(nil), ""},
		{json.RawMessage(`"é"`), ""}, {123, "3"}, {true, "e"},
	}
	for _, fn := range []string{"LENGTH(v)", "LEN(v)", "CHAR_LENGTH(UPPER(v))", "LENGTH(TRIM(v,cut))",
		"OCTET_LENGTH(v)", "OCTET_LENGTH(LOWER(v))", "OCTET_LENGTH(TRIM(v,cut))"} {
		for _, predicate := range []string{"%s = 0", "%s != 2", "2 <> %s", "%s > 2", "2 >= %s", "%s >= 3", "3 < %s", "%s < 1", "%s <= 2"} {
			sql := fmt.Sprintf(predicate, fn)
			expr := mustParse("SELECT 1 WHERE " + sql).(*Select).Where
			filter := buildRawTextLiteralFilter(columns, expr)
			if filter == nil {
				t.Fatal("filter did not bind", sql)
			}
			for _, row := range rows {
				want, wantErr := evalRawExpr(plan, row, expr)
				got, err := filter(row)
				if got != (toTri(want) == tvTrue) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
					t.Fatalf("%s (%#v): %v/%v, want %v/%v", sql, row, got, err, want, wantErr)
				}
			}
		}
	}
}

func TestRawLengthFilterKeepsBoundLimit(t *testing.T) {
	columns := map[string]int{"v": 0}
	plan := &simpleSelectPlan{colIndex: columns}
	for _, sql := range []string{"LENGTH(v) > 1", "1 <= LEN(v)", "CHAR_LENGTH(UPPER(TRIM(v))) = 1", "1 <> OCTET_LENGTH(v)"} {
		expr := mustParse("SELECT 1 WHERE " + sql).(*Select).Where.(*Binary)
		limit, ok := expr.Right.(*Literal)
		if !ok {
			limit = expr.Left.(*Literal)
		}
		limit.Parameter, limit.Val = true, nil
		filter := buildRawTextLiteralFilter(columns, expr)
		if filter == nil {
			t.Fatal("filter did not bind", sql)
		}
		for _, bound := range []any{1, int64(2), nil, 1.5, "2", int64(1<<63 - 1), int64(-1 << 63), 0} {
			limit.Val = bound
			for _, row := range [][]any{{"é🙂"}, {" x "}, {[]byte("é")}, {nil}, {""}} {
				want, wantErr := evalRawExpr(plan, row, expr)
				got, err := filter(row)
				if got != (toTri(want) == tvTrue) || fmt.Sprint(err) != fmt.Sprint(wantErr) {
					t.Fatalf("%s bound %v (%#v): %v/%v, want %v/%v", sql, bound, row, got, err, want, wantErr)
				}
			}
		}
	}
}

func TestRawLengthFilterAvoidsBoxingLargeCounts(t *testing.T) {
	columns := map[string]int{"v": 0}
	row := []any{strings.Repeat("🙂", 1024)}
	for _, sql := range []string{"LENGTH(v) > 100", "LENGTH(v) = 1024", "4096 = OCTET_LENGTH(v)"} {
		expr := mustParse("SELECT 1 WHERE " + sql).(*Select).Where
		filter := buildRawExprFilter(columns, expr)
		if allocs := testing.AllocsPerRun(100, func() {
			if ok, err := filter(row); err != nil || !ok {
				t.Fatalf("%s: got %v, %v", sql, ok, err)
			}
		}); allocs != 0 {
			t.Errorf("%s: %v allocations per row", sql, allocs)
		}
	}
}
