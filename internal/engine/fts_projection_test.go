package engine

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFTSSearchProjectedSQLMatchesGeneralPath(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("fts_project", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "body", Type: storage.TextType},
		{Name: "tag", Type: storage.TextType},
		{Name: "_fts_rank", Type: storage.IntType},
		{Name: "notes", Type: storage.TextType},
	}, false)
	table.Rows = [][]any{
		{1, "alpha beta alpha", "z", 700, "optional notes"},
		{2, "alpha gamma", "y", 701, nil},
		{3, "alpha delta", "x", 702},
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { purgeFTSCachesFor("default", table.Name) })
	const call = "FTS_SEARCH('fts_project', 'alpha', 3, 'body') AS hits"
	for _, tc := range []struct{ projection, source, tail string }{
		{"hits.id AS item, _fts_score", call, "ORDER BY tag DESC LIMIT 2 OFFSET 1"},
		{"id, hits._fts_rank, hits._fts_score", call, "ORDER BY hits._fts_score DESC"},
		{"id, _fts_rank AS tag", call, "ORDER BY tag DESC"},
		{"DISTINCT id, hits.id AS duplicate", call, ""},
		{"id, notes", call, ""}, // The last row lacks a stored cell.
		{"_fts_rnak", call, ""},
		{"wrong.id", call, ""},
		{"id, _fts_rank", "FTS_SEARCH('fts_project', 'unmatched', 3, 'body')", ""},
	} {
		prefix := fmt.Sprintf("SELECT %s FROM %s", tc.projection, tc.source)
		query := prefix + " " + tc.tail
		got, err := Execute(t.Context(), db, "default", mustParse(query))
		want, refErr := Execute(t.Context(), db, "default", mustParse(prefix+" WHERE 1 = 1 "+tc.tail))
		if fmt.Sprint(err) != fmt.Sprint(refErr) || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v/%v, want %v/%v", query, got, err, want, refErr)
		}
	}

	stmt := mustParse("SELECT hits.id AS item, _fts_rank FROM " + call + " ORDER BY item, tag DESC").(*Select)
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	rows, err := resolveTableFunc(env, stmt)
	if err != nil || len(rows) != 3 || !reflect.DeepEqual(rows[0], Row{"hits.id": 1, "_fts_rank": 1, "tag": "z"}) {
		t.Fatalf("projected source returned %v/%v", rows, err)
	}
}

func BenchmarkFTSSearchSQLProjection(b *testing.B) {
	for _, tc := range []struct{ width, k int }{{4, 20}, {36, 200}} {
		b.Run(fmt.Sprintf("columns=%d/k=%d", tc.width, tc.k), func(b *testing.B) {
			db := storage.NewDB()
			b.Cleanup(func() { _ = db.Close() })
			cols := []storage.Column{{Name: "id", Type: storage.IntType}, {Name: "body", Type: storage.TextType}}
			for i := len(cols); i < tc.width; i++ {
				cols = append(cols, storage.Column{Name: fmt.Sprintf("attribute_%d", i), Type: storage.TextType})
			}
			table := storage.NewTable("fts_projection", cols, false)
			b.Cleanup(func() { purgeFTSCachesFor("default", table.Name) })
			for i := range 2048 {
				row := make([]any, len(cols))
				row[0], row[1] = i, "alpha beta gamma"
				for col := 2; col < len(cols); col++ {
					row[col] = "document metadata"
				}
				table.Rows = append(table.Rows, row)
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			stmt := mustParse(fmt.Sprintf("SELECT hits.id, _fts_score FROM FTS_SEARCH('fts_projection', 'alpha', %d, 'body') hits ORDER BY _fts_rank", tc.k))
			if _, err := Execute(b.Context(), db, "default", stmt); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != tc.k {
					b.Fatalf("unexpected result: %v", err)
				}
			}
		})
	}
}
