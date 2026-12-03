package benchmarks

import (
	"fmt"
	"testing"
)

func BenchmarkParityJoinProjection(b *testing.B) {
	const base = `SELECT v.id AS id, k.label AS label, v.score AS score
		FROM bench AS v JOIN buckets AS k ON v.bucket = k.bucket`
	var labels [64]string
	for i := range labels {
		labels[i] = fmt.Sprintf("b%d", i)
	}
	for _, fixture := range []struct {
		name, query string
		count       int
	}{
		{"Full", base, parityRows},
		{"Selective", base + ` WHERE v.id < 32`, 32},
	} {
		b.Run(fixture.name, func(b *testing.B) {
			for _, e := range parityEngines() {
				b.Run(e.name, func(b *testing.B) {
					db := e.open(b)
					seedRows(b, db, e, parityRows)
					seedJoinBuckets(b, db, e)
					b.ReportAllocs()
					for b.Loop() {
						rows, err := db.Query(fixture.query)
						if err != nil {
							b.Fatal(err)
						}
						count := 0
						var seen [(parityRows + 63) / 64]uint64
						var id int
						var label string
						var score float64
						for rows.Next() {
							if err := rows.Scan(&id, &label, &score); err != nil {
								_ = rows.Close()
								b.Fatal(err)
							}
							if id < 0 || id >= fixture.count || label != labels[id%len(labels)] || score != 1.5*float64(id) {
								_ = rows.Close()
								b.Fatalf("unexpected join row: id=%d label=%q score=%g", id, label, score)
							}
							bit := uint64(1) << (id % 64)
							if seen[id/64]&bit != 0 {
								_ = rows.Close()
								b.Fatalf("duplicate id %d", id)
							}
							seen[id/64] |= bit
							count++
						}
						if err := rows.Err(); err != nil {
							b.Fatal(err)
						}
						if count != fixture.count {
							b.Fatalf("got %d rows, want %d", count, fixture.count)
						}
					}
				})
			}
		})
	}
}
