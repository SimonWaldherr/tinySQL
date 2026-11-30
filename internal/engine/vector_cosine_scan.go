package engine

import "context"

// scanVecCosineRange uses the cached norms aligned with each segment. Only
// complete, adjacent segments without overrides can take this path.
func scanVecCosineRange(ctx context.Context, segments []vecColumnSegment, query []float64, queryNorm float64, start, end, k int) (vecScoredHeap, error) {
	rows := make(vecScoredHeap, 0, min(k, end-start))
	for i := range segments {
		segment := &segments[i]
		if segment.start >= end {
			break
		}
		from := max(start-segment.start, 0)
		to := min(end-segment.start, len(segment.vectors))
		if from >= to {
			continue
		}
		base := segment.start + from
		valid := segment.valid[from:to]
		norms := segment.norms[from:to]
		for i, vector := range segment.vectors[from:to] {
			row := base + i
			if row&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			if !valid[i] || len(vector) != len(query) {
				continue
			}
			distance, ok := vecCosineRankingDistance(vector, query, norms[i], queryNorm)
			if !ok {
				continue
			}
			if len(rows) < k {
				rows = append(rows, vecScoredRow{rowIdx: row, distance: distance})
				if len(rows) == k {
					heapifyVecScoredRows(rows)
				}
			} else if distance < rows[0].distance {
				// Rows tied at the cutoff were visited earlier and win on ID.
				rows[0] = vecScoredRow{rowIdx: row, distance: distance}
				vecScoredHeapDown(rows, 0)
			}
		}
	}
	if len(rows) < k {
		heapifyVecScoredRows(rows)
	}
	return rows, nil
}
