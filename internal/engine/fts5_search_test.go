package engine

import (
	"fmt"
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
