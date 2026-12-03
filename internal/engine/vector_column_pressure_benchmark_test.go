package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkVecColumnCachePressure(b *testing.B) {
	const tenant, corpora, rows, dims = "column-pressure", 16, 4096, 64
	db := storage.NewDB()
	b.Cleanup(func() { _ = db.Close() })
	sourceRows := make([][]any, rows)
	for id := range sourceRows {
		vector := make([]float64, dims)
		vector[0] = float64(id)
		sourceRows[id] = []any{id, vector}
	}
	var corpusNames [corpora]string
	var statements [corpora]Statement
	query := "[" + strings.Repeat("0,", dims-1) + "0]"
	for i := range corpusNames {
		name := fmt.Sprintf("column_pressure_%d", i)
		table := storage.NewTable(name, []storage.Column{
			{Name: "id", Type: storage.IntType},
			{Name: "embedding", Type: storage.VectorType},
		}, false)
		table.Rows = sourceRows
		if err := db.Put(tenant, table); err != nil {
			b.Fatal(err)
		}
		corpusNames[i] = name
		stmt, err := NewParser(fmt.Sprintf(`SELECT id, _vec_distance FROM VEC_SEARCH('%s','embedding','%s',2,'l2','flat')`, name, query)).ParseStatement()
		if err != nil {
			b.Fatal(err)
		}
		statements[i] = stmt
	}
	purge := func() {
		for _, name := range corpusNames {
			purgeVectorCachesFor(tenant, name)
		}
	}
	b.Cleanup(purge)
	run := func(b *testing.B, stmt Statement) {
		b.Helper()
		result, err := Execute(b.Context(), db, tenant, stmt)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 2 || result.Rows[0]["id"] != 0 || result.Rows[1]["id"] != 1 || result.Rows[1]["_vec_distance"] != float64(1) {
			b.Fatalf("unexpected vector results: %v", result.Rows)
		}
	}
	b.Run("ColdBatch", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			purge()
			b.StartTimer()
			for _, stmt := range statements {
				run(b, stmt)
			}
		}
		var columns, packedBytes int
		for key, entry := range *vecSearchColumnCacheSnapshot.Load() {
			if key.tenant != tenant {
				continue
			}
			columns++
			for _, segment := range entry.segments {
				packedBytes += cap(segment.data) * 8
			}
		}
		b.ReportMetric(float64(columns), "retained_columns")
		b.ReportMetric(float64(packedBytes), "retained_packed_B")
	})
	b.Run("Warm", func(b *testing.B) {
		run(b, statements[0])
		b.ReportAllocs()
		for b.Loop() {
			run(b, statements[0])
		}
	})
}
