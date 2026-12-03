package benchmarks

import (
	"fmt"
	"testing"
)

func BenchmarkParityOrderedJoinPage(b *testing.B) {
	const limit, offset = 20, 100
	const query = `SELECT v.id AS id, k.label AS label, v.score AS score
		FROM bench AS v JOIN buckets AS k ON v.bucket = k.bucket
		ORDER BY score DESC, id LIMIT 20 OFFSET 100`
	var labels [64]string
	for i := range labels {
		labels[i] = fmt.Sprintf("b%d", i)
	}
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRows(b, db, e, parityRows)
			seedJoinBuckets(b, db, e)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(query)
				if err != nil {
					b.Fatal(err)
				}
				count := 0
				for rows.Next() {
					var id int
					var label string
					var score float64
					if err := rows.Scan(&id, &label, &score); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					wantID := parityRows - 1 - offset - count
					if count >= limit || id != wantID || label != labels[wantID%len(labels)] || score != float64(wantID)*1.5 {
						_ = rows.Close()
						b.Fatalf("row %d: unexpected id=%d label=%q score=%g, want id=%d", count, id, label, score, wantID)
					}
					count++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if count != limit {
					b.Fatalf("returned %d rows, want %d", count, limit)
				}
			}
		})
	}
}
