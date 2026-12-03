package benchmarks

import (
	"fmt"
	"strings"
	"testing"
)

func BenchmarkParityUnionAllPage(b *testing.B) {
	const limit, offset = 20, 101
	const query = `SELECT id AS item, name AS label, score AS ranked FROM bench
		UNION ALL SELECT id AS archive_id, name AS archive_name, score AS archive_score FROM bench_archive
		ORDER BY archive_score DESC, item LIMIT 20 OFFSET 101`
	var labels [limit]string
	for i := range labels {
		labels[i] = fmt.Sprintf("row_%d", parityRows-1-(offset+i)/2)
	}
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			e.indexRows = ""
			seedRows(b, db, e, parityRows)
			mustExec(b, db, strings.Replace(e.createRows, "bench ", "bench_archive ", 1))
			mustExec(b, db, `INSERT INTO bench_archive (id, name, score, bucket)
				SELECT id + ?, name, score + 0.75, bucket FROM bench`, parityRows)
			b.ReportAllocs()
			for b.Loop() {
				rows, err := db.Query(query)
				if err != nil {
					b.Fatal(err)
				}
				read := 0
				for rows.Next() {
					var id int
					var label string
					var score float64
					if err := rows.Scan(&id, &label, &score); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					position := offset + read
					baseID := parityRows - 1 - position/2
					wantID, wantScore := baseID, 1.5*float64(baseID)
					if position%2 == 0 {
						wantID += parityRows
						wantScore += 0.75
					}
					if read >= limit || id != wantID || label != labels[read] || score != wantScore {
						_ = rows.Close()
						b.Fatalf("unexpected page row %d: id=%d label=%q score=%g", read, id, label, score)
					}
					read++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if read != limit {
					b.Fatalf("UNION ALL page returned %d rows, want %d", read, limit)
				}
			}
		})
	}
}
