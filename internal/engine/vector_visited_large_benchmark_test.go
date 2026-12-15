package engine

import (
	"fmt"
	"testing"
)

// Uses the existing visited API so the same workload can be copied to an
// earlier checkout. A traversal touches only a small fraction of the corpus.
func BenchmarkVecVisitedLargeCorpus(b *testing.B) {
	for _, rows := range []int{10_000, 3_000_000, 10_000_000, 100_000_000, 250_000_000} {
		b.Run(fmt.Sprint(rows), func(b *testing.B) {
			var nodes [1000]int
			for i := range nodes {
				nodes[i] = ((i + 1) * 7919) % rows
				if rows >= 100_000_000 {
					// Scatter the traversal over the full synthetic ID range.
					nodes[i] = (i * 7919 % len(nodes)) * (rows / len(nodes))
				}
			}
			visit := func() {
				visited := acquireVisited(rows)
				visited.reset()
				for _, row := range nodes {
					if !visited.visit(row) || visited.visit(row) {
						b.Fatal("visited set did not deduplicate a traversal")
					}
				}
				releaseVisited(visited)
			}
			visit()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				visit()
			}
		})
	}
}
