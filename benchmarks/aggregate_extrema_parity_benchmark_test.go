package benchmarks

import (
	"fmt"
	"testing"
)

func BenchmarkParityAggregateExtremaPage(b *testing.B) {
	benchmarkParityAggregateExtremaPage(b, parityRows/4, 100)
}

func BenchmarkParityAggregateExtremaFewGroups(b *testing.B) {
	benchmarkParityAggregateExtremaPage(b, 64, 5)
}

func BenchmarkParityAggregateExtremaMediumGroups(b *testing.B) {
	benchmarkParityAggregateExtremaPage(b, 256, 5)
}

func benchmarkParityAggregateExtremaPage(b *testing.B, groupCount, offset int) {
	b.Helper()
	const limit = 20
	groupSize := parityRows / groupCount
	query := fmt.Sprintf(`SELECT name, COUNT(*) AS n, SUM(score) AS total,
		MIN(score) AS low, MAX(score) AS peak FROM bench
		GROUP BY name ORDER BY peak DESC, name LIMIT %d OFFSET %d`, limit, offset)
	peakDelta := float64(groupSize-1) * 0.25
	totalDelta := peakDelta * float64(groupSize) / 2
	labels := make([]string, groupCount)
	for i := range labels {
		labels[i] = fmt.Sprintf("device-%04d", i)
	}
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			mustExec(b, db, e.createRows)
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			for i := range groupCount * groupSize {
				group := (i * 1723) % groupCount
				score := float64(group) + float64(i/groupCount)*0.25
				if _, err := tx.Exec(`INSERT INTO bench (id, name, score, bucket) VALUES (?, ?, ?, ?)`,
					i, labels[group], score, group); err != nil {
					_ = tx.Rollback()
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := db.Query(query)
				if err != nil {
					b.Fatal(err)
				}
				read := 0
				for rows.Next() {
					var label string
					var count int
					var total, low, peak float64
					if err := rows.Scan(&label, &count, &total, &low, &peak); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					wantGroup := groupCount - 1 - offset - read
					wantLow := float64(wantGroup)
					if read >= limit || label != labels[wantGroup] || count != groupSize ||
						total != wantLow*float64(groupSize)+totalDelta || low != wantLow || peak != wantLow+peakDelta {
						_ = rows.Close()
						b.Fatalf("unexpected page row %d: %s %d %g %g %g", read, label, count, total, low, peak)
					}
					read++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if read != limit {
					b.Fatalf("aggregate page returned %d rows, want %d", read, limit)
				}
			}
		})
	}
}
