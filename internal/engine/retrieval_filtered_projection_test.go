package engine

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestFilteredRetrievalProjectionMatchesGeneralPath(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("projected_acl", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "region", Type: storage.IntType},
		{Name: "body", Type: storage.TextType}, {Name: "embedding", Type: storage.VectorType},
		{Name: "notes", Type: storage.TextType},
	}, false)
	table.Rows = [][]any{
		{1, 0, "alpha alpha alpha", []float64{1, 0}, "private"},
		{2, 1, "alpha alpha", []float64{1, 1}, "visible"},
		{3, 1, "alpha", []float64{0, 1}},
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		purgeFTSCachesFor("default", table.Name)
		purgeVectorCachesFor("default", table.Name)
		purgeRAGPreFilterCachesFor(table.Name)
	})
	for _, tc := range []struct {
		source, rank string
		wantIDs      []int
	}{
		{`FTS_SEARCH_FILTERED('projected_acl', 'alpha', 3, '{"pre_filter":{"equals":{"region":1}}}', 'body')`, "_fts_rank", []int{2, 3}},
		{`VEC_SEARCH_FILTERED('projected_acl', 'embedding', '[1,0]', 3, '{"pre_filter":{"equals":{"region":1}}}')`, "_vec_rank", []int{2, 3}},
		{`VEC_SEARCH_FILTERED('projected_acl', 'embedding', '[1,0]', 3, '{"pre_filter":{"equals":{"region":1}},"max_distance":0.5}')`, "_vec_rank", []int{2}},
		{`FTS_SEARCH_FILTERED('projected_acl', 'alpha', 3, '{"pre_filter":{"equals":{"region":99}}}', 'body')`, "_fts_rank", nil},
	} {
		base := fmt.Sprintf("SELECT hits.id AS item, hits.%s AS rank FROM %s AS hits", tc.rank, tc.source)
		got, err := Execute(t.Context(), db, "default", mustParse(base+" ORDER BY rank, region"))
		want, refErr := Execute(t.Context(), db, "default", mustParse(base+" WHERE 1 = 1 ORDER BY rank, region"))
		if err != nil || refErr != nil || !reflect.DeepEqual(got, want) || len(got.Rows) != len(tc.wantIDs) {
			t.Fatalf("%s: got %v/%v, want %v/%v", base, got, err, want, refErr)
		}
		for i, id := range tc.wantIDs {
			if got.Rows[i]["item"] != id || got.Rows[i]["rank"] != i+1 {
				t.Fatalf("%s: unexpected authorized hit %v", base, got.Rows[i])
			}
		}
		stmt := mustParse(base + " ORDER BY rank, region").(*Select)
		env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
		rows, err := resolveTableFunc(env, stmt)
		if err != nil || len(rows) != len(tc.wantIDs) {
			t.Fatalf("projected source returned %v/%v", rows, err)
		}
		for i, id := range tc.wantIDs {
			if want := (Row{"hits.id": id, "hits." + tc.rank: i + 1, "region": 1}); !reflect.DeepEqual(rows[i], want) {
				t.Fatalf("projected source row = %v, want %v", rows[i], want)
			}
		}
	}
}

func BenchmarkFilteredRetrievalSQLProjection(b *testing.B) {
	for _, tc := range []struct{ width, k int }{{4, 20}, {36, 200}} {
		b.Run(fmt.Sprintf("columns=%d/k=%d", tc.width, tc.k), func(b *testing.B) {
			db := storage.NewDB()
			b.Cleanup(func() { _ = db.Close() })
			cols := []storage.Column{
				{Name: "id", Type: storage.IntType}, {Name: "region", Type: storage.IntType},
				{Name: "body", Type: storage.TextType}, {Name: "embedding", Type: storage.VectorType},
			}
			for i := len(cols); i < tc.width; i++ {
				cols = append(cols, storage.Column{Name: fmt.Sprintf("attribute_%d", i), Type: storage.TextType})
			}
			table := storage.NewTable("filtered_projection", cols, false)
			b.Cleanup(func() {
				purgeFTSCachesFor("default", table.Name)
				purgeVectorCachesFor("default", table.Name)
				purgeRAGPreFilterCachesFor(table.Name)
			})
			for i := range 2048 {
				row := make([]any, len(cols))
				row[0], row[1], row[2], row[3] = i, i%4, "alpha beta gamma", []float64{1, float64(i)}
				for col := 4; col < len(cols); col++ {
					row[col] = "document metadata"
				}
				table.Rows = append(table.Rows, row)
			}
			if err := db.Put("default", table); err != nil {
				b.Fatal(err)
			}
			for _, query := range []struct{ name, sql string }{
				{"fts", `SELECT hits.id, _fts_score FROM FTS_SEARCH_FILTERED('filtered_projection', 'alpha', %d, '{"pre_filter":{"equals":{"region":1}}}', 'body') hits ORDER BY _fts_rank`},
				{"vector", `SELECT hits.id, _vec_distance FROM VEC_SEARCH_FILTERED('filtered_projection', 'embedding', '[1,0]', %d, '{"pre_filter":{"equals":{"region":1}}}') hits ORDER BY _vec_rank`},
			} {
				b.Run(query.name, func(b *testing.B) {
					stmt := mustParse(fmt.Sprintf(query.sql, tc.k))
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
		})
	}
}
