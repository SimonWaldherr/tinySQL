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
	t.Cleanup(func() { purgeRAGPreFilterCachesFor(table.Name) })
	const call = "FTS_SEARCH('fts_project', 'alpha', 3, 'body') AS hits"
	const filtered = `FTS_SEARCH_FILTERED('fts_project','alpha',3,'{"pre_filter":{"allowed_row_ids":[1,3],"id_column":"id"}}','body') hits`
	for _, tc := range []struct{ projection, source, tail string }{
		{"id, _fts_rank AS position", call, "ORDER BY position LIMIT 1 OFFSET 1"},
		{"hits.id AS item", call, "ORDER BY hits._fts_score DESC LIMIT 1 OFFSET 2"},
		{"id, _fts_score AS relevance", call, "ORDER BY relevance DESC LIMIT 0"},
		{"id, _fts_score", call, "ORDER BY _fts_rank OFFSET 9"},
		{"hits.id AS doc, _fts_rank AS position, _fts_score", filtered, "ORDER BY position LIMIT 1 OFFSET 1"},
		{"hits.id", filtered, "ORDER BY _fts_score DESC LIMIT 1"},
		{"tag AS _fts_rank", call, "ORDER BY _fts_rank"},
		{"id, _fts_score AS id", call, "ORDER BY id"},
		{"hits.id AS item, _fts_score", call, "ORDER BY tag DESC LIMIT 2 OFFSET 1"},
		{"id, hits._fts_rank, hits._fts_score", call, "ORDER BY hits._fts_score DESC"},
		{"id, _fts_rank AS tag", call, "ORDER BY tag DESC"},
		{"DISTINCT id, hits.id AS duplicate", call, ""},
		{"id, notes", call, ""}, // The last row lacks a stored cell.
		{"id, notes", call, "ORDER BY _fts_rank LIMIT 1"},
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
		columns, err := ExecuteColumnar(t.Context(), db, "default", mustParse(query))
		if fmt.Sprint(err) != fmt.Sprint(refErr) || err == nil && !reflect.DeepEqual(*columns, columnarFromRows(want)) {
			t.Fatalf("%s: columnar result %v/%v differs from rows %v/%v", query, columns, err, want, refErr)
		}
	}

	stmt := mustParse("SELECT hits.id AS item, _fts_rank FROM " + call + " ORDER BY item, tag DESC").(*Select)
	env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
	rows, err := resolveTableFunc(env, stmt)
	if err != nil || len(rows) != 3 || !reflect.DeepEqual(rows[0], Row{"hits.id": 1, "_fts_rank": 1, "tag": "z"}) {
		t.Fatalf("projected source returned %v/%v", rows, err)
	}
}

func BenchmarkFilteredFTSPage(b *testing.B) {
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("fts_pages", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "body", Type: storage.TextType},
		{Name: "region", Type: storage.IntType},
	}, false)
	for i := range 4096 {
		table.Rows = append(table.Rows, []any{i, "alpha beta", i % 4})
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		purgeFTSCachesFor("default", table.Name)
		purgeRAGPreFilterCachesFor(table.Name)
	})
	stmt := mustParse(`SELECT id, _fts_rank, _fts_score FROM FTS_SEARCH_FILTERED(
		'fts_pages', 'alpha', 512, '{"pre_filter":{"equals":{"region":1}}}', 'body')
		ORDER BY _fts_score DESC LIMIT 10 OFFSET 200`)
	first, err := Execute(b.Context(), db, "default", stmt)
	if err != nil || len(first.Rows) != 10 || first.Rows[0]["id"] != 801 || first.Rows[0]["_fts_rank"] != 201 {
		b.Fatalf("unexpected page: %v, %v", first, err)
	}
	b.Run("rows", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rows, err := Execute(b.Context(), db, "default", stmt)
			if err != nil || len(rows.Rows) != 10 {
				b.Fatalf("page: %v, %v", rows, err)
			}
		}
	})
	b.Run("columns", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cols, err := ExecuteColumnar(b.Context(), db, "default", stmt)
			if err != nil || cols.RowCount != 10 {
				b.Fatalf("page: %v, %v", cols, err)
			}
		}
	})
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
