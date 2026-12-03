package benchmarks

import (
	"cmp"
	"fmt"
	"slices"
	"testing"
)

func BenchmarkParityOrderedProjection(b *testing.B) {
	benchmarkParityOrderedProjection(b, false)
}

func BenchmarkParityOrderedTextProjection(b *testing.B) {
	benchmarkParityOrderedProjection(b, true)
}

func benchmarkParityOrderedProjection(b *testing.B, orderByText bool) {
	query := `SELECT id AS item, name AS label, score AS ranked FROM bench ORDER BY ranked DESC, item`
	if orderByText {
		query = `SELECT id AS item, name AS label, score AS ranked FROM bench ORDER BY label DESC, item`
	}
	ids := make([]int, parityRows)
	labels := make([]string, parityRows)
	scores := make([]float64, parityRows)
	for i := range ids {
		ids[i] = i
		labels[i] = fmt.Sprintf("row_%d", i)
		if orderByText {
			scores[i] = 1.5 * float64(i)
		} else {
			// Four adjacent IDs share a score. Scramble rank across those groups.
			scores[i] = 1.5 * float64((i/4*1723)%(parityRows/4))
		}
	}
	slices.SortFunc(ids, func(a, b int) int {
		if orderByText {
			return cmp.Compare(labels[b], labels[a])
		}
		if ordered := cmp.Compare(scores[b], scores[a]); ordered != 0 {
			return ordered
		}
		return cmp.Compare(a, b)
	})
	for _, e := range parityEngines() {
		b.Run(e.name, func(b *testing.B) {
			db := e.open(b)
			seedRowsWithValues(b, db, e, parityRows, func(i int) (float64, int) {
				return scores[i], i % 64
			})
			b.ReportAllocs()
			for b.Loop() {
				rows, err := db.Query(query)
				if err != nil {
					b.Fatal(err)
				}
				read := 0
				var id int
				var label string
				var score float64
				for rows.Next() {
					if err := rows.Scan(&id, &label, &score); err != nil {
						_ = rows.Close()
						b.Fatal(err)
					}
					if read >= len(ids) || id != ids[read] || label != labels[id] || score != scores[id] {
						_ = rows.Close()
						b.Fatalf("unexpected result at row %d: id=%d label=%q score=%v", read, id, label, score)
					}
					read++
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
				if read != len(ids) {
					b.Fatalf("got %d rows, want %d", read, len(ids))
				}
			}
		})
	}
}
