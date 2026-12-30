package engine

import (
	"context"
	"math"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
)

// A direct scan visits all physical rows, a list of allowed rows, or the
// selected IVF cells. Keep row IDs alongside the borrowed BLOBs so that
// omitted cells and mixed representations cannot shift a result's ID.
type vecPackedSelection struct {
	allowed  []int
	labels   []uint8
	selected *[ivfMaxCells]uint8
}

func (s vecPackedSelection) scan(ctx context.Context, rows [][]any, col, start, end, k int, query []float64, norm float64) (vecScoredHeap, bool, error) {
	const batch = 64
	if end-start < 2*batch || k <= 0 || len(query) == 0 || len(query)%16 != 0 || !boundedCosineNorm(norm) {
		return nil, false, nil
	}
	first := start
	if s.allowed != nil {
		first = s.allowed[start]
	}
	if first < 0 || first >= len(rows) || col >= len(rows[first]) {
		return nil, false, nil
	}
	if _, ok := rows[first][col].([]byte); !ok {
		return nil, false, nil
	}

	var data [batch][]byte
	var ids [batch]int
	var sums [batch]search.PackedCosineSums
	h := newScoredHeap(k, end-start)
	for base := start; base < end; base += batch {
		if err := checkCtx(ctx); err != nil {
			return nil, true, err
		}
		count := min(batch, end-base)
		var input []int
		switch {
		case s.labels != nil:
			// Probe membership is unpredictable on scattered embeddings.
			// Advance the write position by the cell's zero-or-one flag.
			pos := 0
			for j, label := range s.labels[base : base+count] {
				ids[pos] = base + j
				pos += int(s.selected[label])
			}
			input, count = ids[:pos], pos
		case s.allowed != nil:
			input = s.allowed[base : base+count]
		}
		n := 0
		for i := range count {
			id := base + i
			if input != nil {
				id = input[i]
			}
			if id < 0 || id >= len(rows) || col >= len(rows[id]) {
				continue
			}
			cell := rows[id][col]
			if raw, ok := cell.([]byte); ok {
				if len(raw) == len(query)*4 {
					// n <= i, so compacting IDs never overwrites unread input.
					data[n], ids[n] = raw, id
					n++
				}
			} else if v, valid := vecRowValue(cell); valid && len(v) == len(query) {
				if d, ok := vecCosineRankingDistance(v, query, vectorL2Norm(v), norm); ok {
					pushTopK(h, id, d, k)
				}
			}
		}
		if n == 0 {
			continue
		}
		if !search.PackedCosineBatch(data[:n], query, sums[:n]) {
			return nil, false, nil
		}
		// Finite nonzero float32 rows and a bounded query norm always
		// give a normal denominator. Other rows cannot be cosine hits.
		for i, sum := range sums[:n] {
			if !(sum.Norm2 > 0 && sum.Norm2 <= math.MaxFloat64) {
				continue
			}
			d := 1 - sum.Dot/(math.Sqrt(sum.Norm2)*norm)
			if len(*h) < k || d <= (*h)[0].distance {
				// A tied packed row may precede an already scored native row.
				pushTopK(h, ids[i], d, k)
			}
		}
	}
	return *h, true, nil
}
