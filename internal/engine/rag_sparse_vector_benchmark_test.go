package engine

import (
	"encoding/json"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Warm the row filter independently of the embedding column: switching
// between map/text and vector retrieval need not populate both caches.
func BenchmarkRAGSparseVectorSQL(b *testing.B) {
	const rows, dims = 8192, 128
	table := storage.NewTable("rag_sparse", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "region", Type: storage.IntType},
		{Name: "embedding", Type: storage.VectorType},
	}, false)
	table.Rows = make([][]any, rows)
	for i := range rows {
		v := make([]float64, dims)
		for d := range v {
			v[d] = float64((i+d*7)%127 - 63)
		}
		table.Rows[i] = []any{i, i % 256, v}
	}
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	b.Cleanup(func() {
		purgeVectorCachesFor("default", table.Name)
		purgeRAGPreFilterCachesFor(table.Name)
	})
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	if err := table.CreateSecondaryIndex("ix_region", []string{"region"}, false); err != nil {
		b.Fatal(err)
	}
	query, err := json.Marshal(table.Rows[1][2])
	if err != nil {
		b.Fatal(err)
	}
	stmt := mustParse(`SELECT id, _vec_distance FROM RAG_SEARCH('rag_sparse','embedding','` + string(query) + `',6,'{"pre_filter":{"equals":{"region":1}}}')`)
	run := func(b *testing.B) {
		rs, err := Execute(b.Context(), db, "default", stmt)
		if err != nil || rs == nil || len(rs.Rows) != 6 {
			b.Fatal("RAG_SEARCH result", rs, err)
		}
	}
	run(b)
	key := vecSearchColumnCacheKey{source: table, tenant: "default", table: table.Name, colIdx: 2}
	b.Run("ColdVectorColumn", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			vecSearchColumnCacheMu.Lock()
			if entry, ok := vecSearchColumnCache[key]; ok {
				deleteVecColumnCacheEntryLocked(key, entry)
				publishVecSearchColumnCacheSnapshotLocked()
			}
			vecSearchColumnCacheMu.Unlock()
			b.StartTimer()
			run(b)
		}
	})
	b.Run("Repeated", func(b *testing.B) {
		run(b)
		b.ReportAllocs()
		for b.Loop() {
			run(b)
		}
	})
	b.Run("WarmedVectorColumn", func(b *testing.B) {
		getVecColumnCache("default", table, 2, true)
		b.ReportAllocs()
		for b.Loop() {
			run(b)
		}
	})
}

func BenchmarkRAGAuthorizedVectorSQL(b *testing.B) {
	const tenant, name = "default", "rag_authorized_vectors"
	const rows, dims = 16384, 128
	table := storage.NewTable(name, []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "small_scope", Type: storage.IntType},
		{Name: "medium_scope", Type: storage.IntType},
		{Name: "broad_scope", Type: storage.IntType},
		{Name: "embedding", Type: storage.VectorType},
	}, false)
	table.Rows = make([][]any, rows)
	for i := range rows {
		v := make([]float64, dims)
		for d := range v {
			v[d] = float64((i+d*7)%127 - 63)
		}
		table.Rows[i] = []any{i, i % 512, i % 16, i % 4, v}
	}
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	reset := func() {
		purgeVectorCachesFor(tenant, name)
		purgeRAGPreFilterCachesFor(name)
	}
	b.Cleanup(reset)
	if err := db.Put(tenant, table); err != nil {
		b.Fatal(err)
	}
	for _, col := range []string{"small_scope", "medium_scope", "broad_scope"} {
		if err := table.CreateSecondaryIndex("vec_acl_"+col, []string{col}, false); err != nil {
			b.Fatal(err)
		}
	}
	query, err := json.Marshal(table.Rows[1][4])
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name, column string
		cold, shared bool
		modulus      int
	}{
		{name: "cold_small", column: "small_scope", cold: true, modulus: 512},
		{name: "cold_medium", column: "medium_scope", cold: true, modulus: 16},
		{name: "warm_medium", column: "medium_scope", modulus: 16},
		{name: "warm_shared", column: "medium_scope", shared: true, modulus: 16},
		{name: "cold_broad", column: "broad_scope", cold: true, modulus: 4},
		{name: "warm_broad", column: "broad_scope", modulus: 4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			reset()
			stmt := mustParse(`SELECT id, _vec_distance FROM VEC_SEARCH_FILTERED('rag_authorized_vectors','embedding','` + string(query) + `',6,
 '{"pre_filter":{"equals":{"` + tc.column + `":1}}}')`)
			if tc.shared {
				getVecColumnCache(tenant, table, 4, true)
			}
			run := func() {
				rs, err := Execute(b.Context(), db, tenant, stmt)
				if err != nil || rs == nil || len(rs.Rows) != 6 {
					b.Fatal("filtered vector result", rs, err)
				}
				for _, row := range rs.Rows {
					id, ok := row["id"].(int)
					if !ok || id%tc.modulus != 1 {
						b.Fatalf("unauthorized result %v", row)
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
					reset()
					b.StartTimer()
				}
				run()
			}
		})
	}
}
