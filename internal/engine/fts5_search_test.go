package engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFTS5IndexLifecycle(t *testing.T) {
	db, cfg := cpuModeFixture(t, storage.ModeDisk)
	table := storage.NewTable("topics", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for range ftsParallelBuildMinRows {
		table.Rows = append(table.Rows, []any{"a tree"})
	}
	table.Rows[42][0] = "Hôtel"
	table.Version++
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	check := func(db *storage.DB, fn, q string, want int) {
		t.Helper()
		stmt := fmt.Sprintf("SELECT body FROM %s('topics', '%s', 5, 'body')", fn, q)
		if got := executeIndexSQL(t, db, stmt).Rows; len(got) != want {
			t.Fatalf("%s: %v", stmt, got)
		}
	}
	check(db, "FTS_SEARCH", "hotel", 0)
	check(db, "FTS5_SEARCH", "hôt*", 1)
	check(db, "FTS5_SEARCH", "a", 5)
	check(db, "FTS_SEARCH", "hotel", 0)
	executeIndexSQL(t, db, "UPDATE topics SET body='Hütte' WHERE body='Hôtel'")
	check(db, "FTS5_SEARCH", "hütt*", 1)
	check(db, "FTS5_SEARCH", "hot*", 0)
	executeIndexSQL(t, db, "INSERT INTO topics VALUES ('Hüttenweg')")
	check(db, "FTS5_SEARCH", "hut*", 2)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	loaded, err := reopened.Get("default", "topics")
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.FTSIndexes) != 2 {
		t.Fatalf("expected separate persisted indexes, got %d", len(loaded.FTSIndexes))
	}
	check(reopened, "FTS5_SEARCH", "hut*", 2)
	check(reopened, "FTS_SEARCH", "hut*", 0)
	executeIndexSQL(t, reopened, "DELETE FROM topics WHERE body='Hütte'")
	check(reopened, "FTS5_SEARCH", "hut*", 1)
}

func TestFTSUnclosedQuote(t *testing.T) {
	// Native FTS accepts a phrase through end of input. The migration
	// dialect reports a syntax error instead.
	if got := ftsLexQuery(`"two words`); len(got) != 1 || got[0] != `"two words` {
		t.Fatal(got)
	}
	if _, err := parseFTS5(`"two words`); err == nil {
		t.Fatal("expected syntax error")
	}
}

func TestFTS5QueryLimits(t *testing.T) {
	for _, query := range []string{strings.Repeat("(", 65) + "one" + strings.Repeat(")", 65), strings.Repeat("two ", 257)} {
		if _, err := parseFTS5(query); err == nil {
			t.Fatal("unbounded expression")
		}
	}
}

func BenchmarkFTS5Prefix(b *testing.B) {
	table := storage.NewTable("places", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for i := range 20000 {
		table.Rows = append(table.Rows, []any{fmt.Sprintf("Café platz%d museum%d", i%1000, i)})
	}
	cache := ftsUnicode.docCache("bench", table, "0", []int{0})
	b.Cleanup(func() { purgeFTSCachesFor("bench", table.Name) })
	for _, q := range []string{"platz9*", "museum1234*", "platz*"} {
		b.Run(q, func(b *testing.B) {
			cache.prefixTerms("platz")
			b.ReportAllocs()
			for b.Loop() {
				e, err := parseFTS5(q)
				if err != nil {
					b.Fatal(err)
				}
				hits, err := fts5TopK(b.Context(), &cache, []int{0}, e, 10, nil)
				if err != nil || len(hits) != 10 {
					b.Fatalf("hits=%d error=%v", len(hits), err)
				}
			}
		})
	}
}

func TestFTS5PhrasePostings(t *testing.T) {
	table := storage.NewTable("phrases", []storage.Column{
		{Name: "body", Type: storage.TextType},
		{Name: "extra", Type: storage.TextType},
	}, false)
	table.Rows = [][]any{
		{"Café cafe cafe", "cafe"},
		{"cafe", "north cafe north"},
		{"Cafe\u0301 north east cafe northeast", nil},
		{"north cafe", "north east"},
		{nil, "cafe north east"},
	}
	t.Cleanup(func() { purgeFTSCachesFor("phrases", table.Name) })
	for _, tc := range []struct {
		query        string
		cols         []int
		filter       *ragRowFilter
		rows, counts []int32
	}{
		{`"cafe cafe"`, []int{0}, nil, []int32{0}, []int32{2}},
		{`"cafe cafe"`, []int{0, 1}, nil, []int32{0}, []int32{2}},
		{`"cafe north east"`, []int{0}, nil, []int32{2}, []int32{1}},
		{`"cafe north east"`, []int{0, 1}, nil, []int32{2, 4}, []int32{1, 1}},
		{`"café nor"*`, []int{0}, nil, []int32{2}, []int32{2}},
		{`"café nor"*`, []int{0, 1}, nil, []int32{1, 2, 4}, []int32{1, 2, 1}},
		{`"cafe north"`, []int{0, 1}, &ragRowFilter{rows: []int{0, 1, 3}}, []int32{1}, []int32{1}},
		{`"cafe missing"`, []int{0}, nil, nil, nil},
	} {
		cache := ftsUnicode.docCache("phrases", table, ftsColsCacheKey(tc.cols), tc.cols)
		c := fts5Corpus{ctx: t.Context(), cache: &cache, cols: tc.cols, filter: tc.filter, n: len(table.Rows)}
		expr, err := parseFTS5(tc.query)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := c.bind(expr)
		if err != nil || !slices.Equal(rows, tc.rows) || !slices.Equal(expr.counts, tc.counts) {
			t.Errorf("%s cols=%v: got rows %v counts %v err=%v, want %v %v", tc.query, tc.cols, rows, expr.counts, err, tc.rows, tc.counts)
		}
	}
}

func TestFTS5TermBlockRanking(t *testing.T) {
	const block = storage.FTSPostingBlockSize
	table := storage.NewTable("term_blocks", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	for i := range 12*block + 17 {
		body := "route " + strings.Repeat("north ", i%7)
		switch {
		case i%11 == 0:
			body = ""
		case i%47 == 0:
			body += "route route"
		case i == 12*block+16:
			body = "route route route route"
		}
		table.Rows = append(table.Rows, []any{body})
	}
	cols := []int{0}
	cache := ftsUnicode.docCache("blocks", table, "0", cols)
	t.Cleanup(func() { purgeFTSCachesFor("blocks", table.Name) })
	// A one-word prefix resolves to the same posting list through the
	// general FTS5 scorer. Compare scores as well as deterministic ties.
	for _, term := range []string{"route", "north"} {
		for _, k := range []int{1, 10, block - 1, block, block + 1, len(table.Rows)} {
			run := func(query string) []ftsScored {
				t.Helper()
				expr, err := parseFTS5(query)
				if err != nil {
					t.Fatal(err)
				}
				hits, err := fts5TopK(t.Context(), &cache, cols, expr, k, nil)
				if err != nil {
					t.Fatal(err)
				}
				return hits
			}
			got, want := run(term), run(term+"*")
			if len(got) == 0 || !slices.Equal(got, want) {
				t.Fatalf("posting block ranking differs for %q at k=%d", term, k)
			}
		}
	}
}

func TestFTSBlockBoundTie(t *testing.T) {
	block := storage.FTSPostingBlock{MinDocLen: 3, MaxFrequency: 1}
	worst := ftsScored{rowIdx: 42, score: 1}
	if ftsSkipBlock(block, 3, 1, 41, worst) || !ftsSkipBlock(block, 3, 1, 43, worst) {
		t.Fatal("an equal score must prefer the earlier physical row")
	}
}

func TestFTS5TermUnionRanking(t *testing.T) {
	table := storage.NewTable("union_rank", []storage.Column{{Name: "body", Type: storage.TextType}}, false)
	texts := []string{"forest lake lake", "forest", "lake", "lake forest", "", "forest forest trail", "trail"}
	for i := range 4301 {
		table.Rows = append(table.Rows, []any{texts[i%len(texts)]})
	}
	cols := []int{0}
	cache := ftsUnicode.docCache("union", table, "0", cols)
	t.Cleanup(func() { purgeFTSCachesFor("union", table.Name) })
	for _, pair := range [][2]string{{"forest", "lake"}, {"lake", "lake"}, {"trail", "absent"}, {"absent", "forest"}, {"absent", "unknown"}} {
		for _, k := range []int{1, 23, len(table.Rows)} {
			run := func(suffix string) []ftsScored {
				t.Helper()
				expr, err := parseFTS5(pair[0] + suffix + " OR " + pair[1] + suffix)
				if err != nil {
					t.Fatal(err)
				}
				hits, err := fts5TopK(t.Context(), &cache, cols, expr, k, nil)
				if err != nil {
					t.Fatal(err)
				}
				return hits
			}
			// Each prefix resolves to exactly the same vocabulary as its
			// literal term, but uses the general expression scorer.
			if got, want := run(""), run("*"); !slices.Equal(got, want) {
				for i := range min(len(got), len(want)) {
					if got[i] != want[i] {
						t.Fatalf("%v k=%d at %d: got %v, want %v", pair, k, i, got[i], want[i])
					}
				}
				t.Fatalf("%v k=%d: got %d hits, want %d", pair, k, len(got), len(want))
			}
		}
	}
}

func BenchmarkFTS5UnicodeTokens(b *testing.B) {
	for _, tc := range []struct{ name, text string }{
		{"Latin", "München Köln Rhône-Alpes École São Paulo "},
		{"Mixed", "Hôtel ΕΛΛΆΔΑ 東京 제주도 한글 Ко́фе "},
		{"Decomposed", "Cafe\u0301 re\u0301sume\u0301 Ha\u0308user "},
	} {
		b.Run(tc.name, func(b *testing.B) {
			text := strings.Repeat(tc.text, 200)
			b.SetBytes(int64(len(text)))
			b.ReportAllocs()
			count := 0
			for b.Loop() {
				ftsUnicodeTokens(text, func(token string) { count += len(token) })
			}
			if count == 0 {
				b.Fatal("no tokens")
			}
		})
	}
}
