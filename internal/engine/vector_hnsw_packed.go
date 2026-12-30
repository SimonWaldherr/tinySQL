package engine

import (
	"math"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
)

// During construction, a packed column needs only borrowed BLOB headers
// and scalar norms for admitted nodes. The query stays live throughout an
// insertion. Neighbor selection holds at most M0 vectors at once. Reverse
// pruning starts only after selection has returned its IDs and scores.
type hnswPackedBuild struct {
	blobs   [][]byte
	norms   []float64
	vectors [vecHNSWM0 + 1][]float64
	scratch []float64
}

func (r *vecRowResolver) graphRow(row, slot int) ([]float64, float64, bool) {
	d := r.cache.direct
	if d == nil || d.build == nil || d.build.blobs[row] == nil {
		return r.resolve(row)
	}
	b := d.build
	data := b.blobs[row]
	vec := b.vectors[slot]
	if len(vec) != len(data)/4 {
		vec = make([]float64, len(data)/4)
		b.vectors[slot] = vec
	}
	search.WidenPackedVector(vec, data)
	if !r.needNorm {
		return vec, 0, true
	}
	if slot == vecHNSWM0 {
		// Every node is the insertion query before any link can reach it.
		b.norms[row] = vectorL2Norm(vec)
	}
	return vec, b.norms[row], true
}

// A beam expansion scores every unvisited neighbor before it pops the next
// candidate. Gather their BLOBs together so the CPU can overlap independent
// reads, then feed the heaps in the original adjacency order.
type hnswPackedNeighbors struct {
	ids       [vecHNSWM0]int
	distances [vecHNSWM0]float64
}

func (b *hnswPackedNeighbors) score(s *vecRowScorer, links []int, visited *vecVisitedSet) []int {
	n := 0
	for _, row := range links {
		var fresh bool
		if visited.marks != nil {
			fresh = visited.visitDense(row)
		} else {
			fresh = visited.visitBitmap(row)
		}
		if fresh {
			b.ids[n] = row
			n++
		}
	}
	ids := b.ids[:n]
	if n == 0 {
		return ids
	}
	var data [vecHNSWM0][]byte
	cache := s.rows.cache
	if build := cache.direct.build; build != nil {
		for i, row := range ids {
			data[i] = build.blobs[row]
		}
	} else {
		for i, row := range ids {
			data[i], _ = cache.directCell(row).([]byte)
		}
	}
	var sums [vecHNSWM0]search.PackedCosineSums
	count := 0
	if search.PackedCosineBatch(data[:n], s.query, sums[:n]) {
		for i, sum := range sums[:n] {
			if sum.Norm2 > 0 && sum.Norm2 <= math.MaxFloat64 {
				b.ids[count] = ids[i]
				b.distances[count] = 1 - sum.Dot/(math.Sqrt(sum.Norm2)*s.queryNorm)
				count++
			}
		}
	} else {
		// Mixed columns and portable builds use the same visited set.
		for _, row := range ids {
			if d, ok := s.distance(row); ok {
				b.ids[count], b.distances[count] = row, d
				count++
			}
		}
	}
	return b.ids[:count]
}
