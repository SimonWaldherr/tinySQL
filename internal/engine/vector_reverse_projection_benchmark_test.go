package engine

import (
	"fmt"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func BenchmarkVecReverseProjection(b *testing.B) {
	const count = 8192
	db := storage.NewDB()
	b.Cleanup(func() {
		purgeVectorCachesFor("default", "reverse_hits")
		_ = db.Close()
	})
	table := storage.NewTable("reverse_hits", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "v", Type: storage.VectorType},
	}, false)
	for i := range count {
		table.Rows = append(table.Rows, []any{i, []float64{float64(i % 128), 0}})
	}
	if err := db.Put("default", table); err != nil {
		b.Fatal(err)
	}
	for _, key := range []string{"_vec_rank", "_vec_distance"} {
		b.Run(key, func(b *testing.B) {
			stmt := mustParse(fmt.Sprintf(`SELECT id, _vec_rank, _vec_distance
				FROM VEC_SEARCH('reverse_hits', 'v', '[0,0]', %d, 'l2')
				ORDER BY %s DESC LIMIT 20 OFFSET 2040`, count, key))
			search := func() {
				rs, err := Execute(b.Context(), db, "default", stmt)
				if err != nil || len(rs.Rows) != 20 {
					b.Fatalf("unexpected page: %v", err)
				}
			}
			search()
			b.ReportAllocs()
			for b.Loop() {
				search()
			}
		})
	}
}
