package engine

import (
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// BenchmarkVecSearchRecallByIndex measures warm cosine searches and the share
// of exact top-k IDs returned by each index on the same held-out queries.
func BenchmarkVecSearchRecallByIndex(b *testing.B) {
	const rows, dims, queryCount, k = 12_000, 128, 64, 20
	const tenant = "default"
	if vecQueryCacheEnabled() || vecAnalyticsEnabled() {
		b.Fatal("run with vector result caching and analytics disabled")
	}
	table, queries := hnswRecallCorpus(rows, dims, queryCount)
	db := storage.NewDB()
	defer db.Close()
	if err := db.Put(tenant, table); err != nil {
		b.Fatal(err)
	}
	defer purgeVectorCachesFor(tenant, table.Name)
	fn := &VecSearchTableFunc{}
	query := &Literal{}
	index := &Literal{Val: vecIndexFlat}
	args := []Expr{
		&Literal{Val: table.Name}, &Literal{Val: "embedding"}, query,
		&Literal{Val: k}, &Literal{Val: "cosine"}, index,
	}
	search := func(b *testing.B, env ExecEnv, queryIndex int) []Row {
		query.Val = queries[queryIndex]
		result, err := fn.Execute(env.ctx, args, env, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != k {
			b.Fatalf("query %d: got %d rows, want %d", queryIndex, len(result.Rows), k)
		}
		return result.Rows
	}
	resultIDs := func(b *testing.B, result []Row) map[int]struct{} {
		ids := make(map[int]struct{}, k)
		for _, row := range result {
			id, ok := row["id"].(int)
			if !ok || id < 0 || id >= rows {
				b.Fatalf("invalid result ID %v", row["id"])
			}
			ids[id] = struct{}{}
		}
		if len(ids) != k {
			b.Fatalf("got %d distinct result IDs, want %d", len(ids), k)
		}
		return ids
	}

	exact := make([]map[int]struct{}, len(queries))
	env := ExecEnv{ctx: b.Context(), tenant: tenant, db: db}
	for i := range queries {
		exact[i] = resultIDs(b, search(b, env, i))
	}
	for _, mode := range []string{vecIndexFlat, vecIndexIVF, vecIndexHNSW} {
		b.Run(mode, func(b *testing.B) {
			index.Val = mode
			env := ExecEnv{ctx: b.Context(), tenant: tenant, db: db}
			hits := 0
			// The recall pass also warms the selected index before timing.
			for i, want := range exact {
				for id := range resultIDs(b, search(b, env, i)) {
					if _, ok := want[id]; ok {
						hits++
					}
				}
			}
			b.ReportAllocs()
			next := 0
			for b.Loop() {
				search(b, env, next)
				next = (next + 1) % len(queries)
			}
			b.ReportMetric(100*float64(hits)/float64(len(queries)*k), "recall@20_pct")
		})
	}
}
