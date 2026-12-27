package engine

import (
	"strings"
	"testing"
)

func BenchmarkPlaceSearch(b *testing.B) {
	for _, tc := range []struct{ name, sql string }{
		{"Normalized", "address ILIKE '%strasse%'"},
		{"Address", "address ILIKE '%straße%'"},
		{"Aliases", "address ILIKE '%coffee%' OR address ILIKE '%cafe%' OR address ILIKE '%café%' OR address ILIKE '%kaffee%'"},
		{"Category", "LOWER(address) LIKE '%parking%'"},
	} {
		stmt := mustParse("SELECT address FROM places WHERE " + tc.sql).(*Select)
		var bind func(Expr)
		bind = func(expr Expr) {
			switch e := expr.(type) {
			case *Binary:
				bind(e.Left)
				bind(e.Right)
			case *LikeExpr:
				e.Pattern.(*Literal).Parameter = true
			}
		}
		bind(stmt.Where)
		filter := buildRawFilter(map[string]int{"address": 0}, stmt.Where)
		rows := [][]any{
			{"Marktplatz 10, Altstadt, Nürnberg, Deutschland"},
			{"Café am See, Uferweg 5, München"},
			{"PARKING Hauptbahnhof Süd, Bahnhofplatz 1"},
			{"Hauptstraße 23, Würzburg, Unterfranken"},
		}
		if tc.name == "Normalized" {
			rows = [][]any{
				{"altstadt markt marktplatz 10 nurnberg deutschland"},
				{"cafe am see uferweg 5 munchen"},
				{"parking hauptbahnhof sud bahnhofplatz 1"},
				{"hauptstrasse 23 wurzburg unterfranken"},
			}
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				n := 0
				for _, row := range rows {
					ok, err := filter(row)
					if err != nil {
						b.Fatal(err)
					}
					if ok {
						n++
					}
				}
				if n != 1 {
					b.Fatal(n)
				}
			}
		})
	}
}

func TestLowerSearch(t *testing.T) {
	for _, terms := range [][]string{{"abac", "bab", "baaa"}, {"straße", "kaffee", "σ", "i", "é"}, {"aba", "ababa", "aab"}, {strings.Repeat("ü", 63), "x"}} {
		var search lowerSearch
		for _, term := range terms {
			if !search.add(term) {
				t.Fatal(term)
			}
		}
		for _, s := range []string{"", "x", "aababac", "bbaba", "Baaa", "Straẞe", "KAFFEE", "İ", "ς", "Σ", "Café", "\xffAbAc", strings.Repeat("Ü", 62), strings.Repeat("Ü", 63)} {
			want := false
			for _, term := range terms {
				want = want || strings.Contains(strings.ToLower(s), term)
			}
			if search.contains(s) != want {
				t.Fatalf("%q in %q: want %v", terms, s, want)
			}
		}
	}
}

func TestSubstringAlternatives(t *testing.T) {
	columns := map[string]int{"a": 0, "b": 1}
	for _, tc := range []struct {
		predicate string
		fused     bool
	}{
		{"a ILIKE '%cafe%' OR a ILIKE '%café%' OR a ILIKE '%coffee%'", true},
		{"a ILIKE '%x%' OR a ILIKE '%" + strings.Repeat("ü", 63) + "%'", true},
		{"a ILIKE '%x%' OR a ILIKE '%" + strings.Repeat("ü", 64) + "%'", false},
		{"a ILIKE '%x%' OR b ILIKE '%café%'", false},
		{"a ILIKE '%x%' OR a NOT ILIKE '%café%'", false},
		{"a ILIKE '%x%' OR a ILIKE '%ca_é%'", false},
		{"a ILIKE '%x%' OR a ILIKE '%ca%é%'", false},
		{"a ILIKE '%x%' OR a LIKE '%café%'", false},
	} {
		expr := mustParse("SELECT a FROM places WHERE " + tc.predicate).(*Select).Where.(*Binary)
		if (bindSubstringAlternatives(columns, expr.Left, expr.Right) != nil) != tc.fused {
			t.Fatal(tc.predicate)
		}
		filter := buildRawFilter(columns, expr)
		for _, s := range []any{nil, 5, "", "CAFÉ", "Cafe", "Coffee", "x", strings.Repeat("Ü", 64)} {
			row := []any{s, "café"}
			got, err := filter(row)
			want, e := evalRawExpr(&simpleSelectPlan{colIndex: columns}, row, expr)
			if err != nil || e != nil || got != (toTri(want) == tvTrue) {
				t.Fatalf("%s %v: got %v/%v want %v/%v", tc.predicate, s, got, err, want, e)
			}
		}
	}
}

func TestLowerASCIIText(t *testing.T) {
	for n := 0; n < 24; n++ {
		s := []byte(strings.Repeat("a", n))
		if !isLowerASCIIText(string(s)) {
			t.Fatal(n)
		}
		for i := range s {
			for b := 0; b < 256; b++ {
				s[i] = byte(b)
				want := b < 128 && (b < 'A' || b > 'Z')
				if isLowerASCIIText(string(s)) != want {
					t.Fatalf("length %d index %d byte %d", n, i, b)
				}
			}
			s[i] = 'a'
		}
	}
}
