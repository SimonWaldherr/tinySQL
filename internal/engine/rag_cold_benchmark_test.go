package engine

import (
	"fmt"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Called between completed queries, outside benchmark timing. Table data and
// parsed SQL remain available; all corpus-specific FTS structures are cold.
func resetColdFTSBenchmark(table *storage.Table) {
	purgeFTSCachesFor("default", table.Name)
	purgeRAGPreFilterCachesFor(table.Name)
	table.DerivedLock()
	table.FTSIndexes = nil
	table.DerivedUnlock()
}

func BenchmarkRAGAuthorizedFTS(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { resetColdFTSBenchmark(table) })
	if err := table.AddColumn(storage.Column{Name: "acl_region", Type: storage.IntType}); err != nil {
		b.Fatal(err)
	}
	for i, row := range table.Rows {
		row[len(row)-1] = i % 32
	}
	for _, col := range []string{"doc_id", "acl_region", "document_type"} {
		if err := table.CreateSecondaryIndex("fts_acl_"+col, []string{col}, false); err != nil {
			b.Fatal(err)
		}
	}
	const narrow = `'{"pre_filter":{"equals":{"doc_id":"doc-10"}}}'`
	const medium = `'{"pre_filter":{"equals":{"acl_region":1}}}'`
	const broad = `'{"pre_filter":{"equals":{"document_type":"guide"}}}'`
	for _, tc := range []struct {
		name, options string
		cold, shared  bool
		queries       int
	}{
		{name: "cold_narrow", options: narrow, cold: true, queries: 1},
		{name: "cold_narrow_eight_queries", options: narrow, cold: true, queries: 8},
		{name: "cold_medium", options: medium, cold: true, queries: 1},
		{name: "cold_medium_eight_queries", options: medium, cold: true, queries: 8},
		{name: "warm_narrow", options: narrow, queries: 1},
		{name: "warm_medium", options: medium, queries: 1},
		{name: "warm_shared_index", options: narrow, shared: true, queries: 1},
		{name: "warm_medium_shared_index", options: medium, shared: true, queries: 1},
		{name: "cold_broad", options: broad, cold: true, queries: 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			resetColdFTSBenchmark(table)
			statements := make([]Statement, tc.queries)
			for i := range statements {
				statements[i] = mustParse(fmt.Sprintf(`SELECT chunk_id, _fts_score FROM FTS_SEARCH_FILTERED(
 'rag_chunks', 'term0 OR term%d OR needle42', 6, %s, 'search_text')`, 20+i, tc.options))
			}
			if tc.shared {
				getFTSDocCache("default", table, []int{5})
			}
			run := func() {
				for _, stmt := range statements {
					rows, err := Execute(b.Context(), db, "default", stmt)
					if err != nil {
						b.Fatal(err)
					}
					if len(rows.Rows) != 6 {
						b.Fatalf("got %d hits, want 6", len(rows.Rows))
					}
				}
			}
			if !tc.cold {
				run()
			}
			b.ReportAllocs()
			for b.Loop() {
				if tc.cold {
					b.StopTimer()
					resetColdFTSBenchmark(table)
					b.StartTimer()
				}
				run()
			}
		})
	}
}

func BenchmarkRAGHybridColdCache(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	qv := ragBenchQueryVector(b)
	stmt := mustParse(`SELECT chunk_id, _rrf_rank FROM HYBRID_SEARCH('rag_chunks', 'embedding', 'search_text',
 'term7 term23 term180 needle42', '` + qv + `',6,'{"candidate_k":24,"index":"flat"}')`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		resetColdFTSBenchmark(table)
		purgeVectorCachesFor("default", table.Name)
		purgeVecQueryCacheFor("default", table.Name)
		b.StartTimer()
		rows, err := Execute(b.Context(), db, "default", stmt)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows.Rows) != 6 {
			b.Fatalf("got %d hits, want 6", len(rows.Rows))
		}
	}
}

// Isolates cold process-local FTS state with an already loaded persistent
// index. Database file I/O is outside this benchmark.
func BenchmarkRAGFTSRehydrate(b *testing.B) {
	db := ragBenchCorpus(b)
	b.Cleanup(func() { _ = db.Close() })
	table, err := db.Get("default", "rag_chunks")
	if err != nil {
		b.Fatal(err)
	}
	stmt := mustParse(`SELECT chunk_id FROM FTS_SEARCH('rag_chunks','needle42',10,'search_text')`)
	if _, err := Execute(b.Context(), db, "default", stmt); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		purgeFTSCachesFor("default", table.Name)
		b.StartTimer()
		rows, err := Execute(b.Context(), db, "default", stmt)
		if err != nil {
			b.Fatal(err)
		}
		if len(rows.Rows) != 3 {
			b.Fatalf("got %d hits, want 3", len(rows.Rows))
		}
	}
}
