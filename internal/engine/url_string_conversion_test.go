package engine

import (
	"net/url"
	"slices"
	"strings"
	"testing"
)

func BenchmarkURLStringConversion(b *testing.B) {
	queries := []struct {
		name, expr string
		input      any
	}{
		{"query", "URL_QUERY_GET(v,'q')", "https://example.org/items?src=abc&q=red+blue&sort=date&lang=en"},
		{"query-many", "URL_QUERY_GET(v,'q')", "https://example.org/items?q=red+blue" + strings.Repeat("&x=a%20b", 80)},
		{"resolve", "URL_RESOLVE('https://example.org/media/images/', v)", "../audio/song.ogg"},
		{"reverse", "REVERSE(v)", strings.Repeat("aä🌍", 1024)},
		{"reverse-ascii", "REVERSE(v)", strings.Repeat("abcd", 1024)},
		{"concat", "CONCAT('https://',v,'/assets/',v,'?download=1')", "example.org"},
		{"cast", "CAST(v AS TEXT)", "example.org"},
		{"varchar", "CONVERT(VARCHAR(128), v)", "https://example.org/media/images/file.png"},
		{"bool", "CONVERT(BOOL,v)", " TRUE "},
		{"invalid-bool", "TRY_CONVERT(BOOL,v)", "invalid"},
	}
	for _, tc := range queries {
		b.Run(tc.name, func(b *testing.B) {
			expr := mustParse("SELECT " + tc.expr).(*Select).Projs[0].Expr
			plan := &simpleSelectPlan{colIndex: map[string]int{"v": 0}}
			run := compileRawValue(plan.colIndex, expr)
			if run == nil {
				run = func(row []any) (any, error) { return evalRawExpr(plan, row, expr) }
			}
			row := []any{tc.input}
			b.ReportAllocs()
			for b.Loop() {
				_, err := run(row)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestFirstQueryValueMatchesURL(t *testing.T) {
	queries := []string{
		"", "key", "key=&key=b", "a=1&key=a=b", "key=a+b&key=c", "=empty&&x",
		"k%65y=%2B%26%3B", "ke%y=bad&key=ok", "key=%zz&key=ok", "key=a;b&key=ok",
		"a+b=1&a%20b=2", "k=3&%C3%A4=2", "key=%00%ff",
		"key=x" + strings.Repeat("&x=2", 256), "key=x" + strings.Repeat("&x=2", 257),
		"key=x" + strings.Repeat("&", 10000),
	}
	for _, limit := range []string{"", "3", "0"} {
		t.Setenv("GODEBUG", "urlmaxqueryparams="+limit)
		for _, query := range queries {
			u := &url.URL{RawQuery: query}
			values := u.Query()
			for _, key := range []string{"key", "", "a b", "ä", "missing"} {
				got, ok := firstQueryValue(u, key)
				if ok != (len(values[key]) > 0) || got != values.Get(key) {
					t.Fatalf("limit %q, query %.60q, key %q: got %q/%t, want %v", limit, query, key, got, ok, values[key])
				}
			}
		}
	}
}

func TestBoundURLResolve(t *testing.T) {
	cols := map[string]int{"v": 0}
	base := &Literal{Val: "https://example.org/a/b/"}
	call := &FuncCall{Name: "URL_RESOLVE", Args: []Expr{base, &VarRef{Name: "v"}}}
	resolve := compileRawValue(cols, call)
	if resolve == nil {
		t.Fatal("literal base not bound")
	}
	for _, input := range []any{nil, "", "../x%20y?key=a+b#f", "//other.test/a", "?a=%20", "%zz"} {
		got, err := resolve([]any{input})
		want, refErr := evalURLResolve(ExecEnv{}, call, Row{"v": input})
		if got != want || (err != nil) != (refErr != nil) || err != nil && err.Error() != refErr.Error() {
			t.Fatalf("reference %v: got %v/%v, want %v/%v", input, got, err, want, refErr)
		}
	}
	base.Parameter = true
	if compileRawValue(cols, call) != nil {
		t.Fatal("bound a prepared base URL")
	}
	base.Parameter = false
	base.Val = "%zz"
	if compileRawValue(cols, call) != nil {
		t.Fatal("bound an invalid base URL")
	}
}

func TestReverseTextMatchesRunes(t *testing.T) {
	for _, s := range []string{"", "a", "a\x00b", "é\u0301🦊", "a\xffb\xc3", "\xed\xa0\x80", strings.Repeat("aä🌍", 1024)} {
		runes := []rune(s)
		slices.Reverse(runes)
		if got := reverseText(s); got != string(runes) {
			t.Fatalf("REVERSE(%q) = %q", s, got)
		}
	}
}

func TestStringConversionEdges(t *testing.T) {
	for _, s := range []string{"true", " T ", "1", "\tYES", "FALSE", " nO ", "0", "F", "yeſ", "falſe", "", "xyz", "true!"} {
		token := strings.ToLower(strings.TrimSpace(s))
		yes := slices.Contains([]string{"true", "t", "yes", "1"}, token)
		no := slices.Contains([]string{"false", "f", "no", "0"}, token)
		var want any
		if yes || no {
			want = yes
		}
		got, err := convertCallValue("TRY_CONVERT", s, conversionTarget{name: "BOOL"}, -1)
		if err != nil || got != want {
			t.Errorf("TRY_CONVERT(BOOL,%q)=%v/%v, want %v", s, got, err, want)
		}
		if v, err := coerceToBool(s); err != nil || v != yes {
			t.Errorf("coerceToBool(%q)=%v/%v", s, v, err)
		}
		if v, err := castValue(s, "BOOL"); err != nil || v != (s == "1" || strings.ToLower(s) == "true") {
			t.Errorf("CAST(%q AS BOOL)=%v/%v", s, v, err)
		}
	}
	for _, tc := range []struct{ target, input, want string }{
		{"CHAR", "ä", "ä  "}, {"NCHAR", "🦊", "🦊  "}, {"VARCHAR", "aä", "aä"}, {"NVARCHAR", "ä🦊ab", "ä🦊a"},
	} {
		got, err := convertValue(tc.input, conversionTarget{name: tc.target, length: 3}, -1)
		if err != nil || got != tc.want {
			t.Errorf("%s(%q)=%v/%v, want %q", tc.target, tc.input, got, err, tc.want)
		}
	}
}

func TestJoinedTextFields(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{"CONCAT(NULL, 'abc', NULL, 42, '')", "abc42"},
		{"CONCAT_WS('-', 'a', NULL, '', 'b')", "a--b"},
		{"CONCAT_WS('/', 'a','b','c','d','e','f','g','h','i')", "a/b/c/d/e/f/g/h/i"},
	} {
		expr := mustParse("SELECT " + tc.sql).(*Select).Projs[0].Expr
		got, err := evalRawExpr(&simpleSelectPlan{}, nil, expr)
		want, refErr := evalExpr(ExecEnv{}, expr, nil)
		if err != nil || refErr != nil || got != tc.want || want != tc.want {
			t.Fatalf("%s: raw %v/%v, general %v/%v", tc.sql, got, err, want, refErr)
		}
	}
}
