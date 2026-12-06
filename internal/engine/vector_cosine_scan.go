package engine

import (
	"context"
	"math"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
)

// The product of two norms in this range is positive, finite and normal.
// Outside it the numeric scorer checks the denominator and can scale inputs.
func boundedCosineNorm(norm float64) bool {
	return norm >= 0x1p-256 && norm <= 0x1p256
}

// scanVecCosineRange uses the cached norms aligned with each segment. Only
// complete, adjacent segments without overrides can take this path.
func scanVecCosineRange(ctx context.Context, segments []vecColumnSegment, query []float64, queryNorm float64, start, end, k int) (vecScoredHeap, error) {
	rows := make(vecScoredHeap, 0, min(k, end-start))
	boundedQuery := boundedCosineNorm(queryNorm)
	similarityFloor := math.Inf(-1)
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
			norm := norms[i]
			var similarity float64
			var ok bool
			if boundedQuery && boundedCosineNorm(norm) {
				dot := search.VectorDotEqualLength(vector, query)
				if math.Abs(dot) <= math.MaxFloat64 {
					denom := norm * queryNorm
					// With positive denom and a representable dot, a strict
					// comparison against the rounded product also holds against
					// the exact product. The quotient then rounds to at most
					// similarityFloor and cannot beat the cutoff.
					if dot < similarityFloor*denom {
						continue
					}
					similarity, ok = dot/denom, true
				}
			}
			if !ok {
				similarity, ok = search.VectorCosineWithNormsEqualLength(vector, query, norm, queryNorm)
			}
			if !ok {
				continue
			}
			distance := 1.0 - similarity
			if len(rows) == k {
				// Rows tied at the cutoff were visited earlier and win on ID.
				if distance < rows[0].distance {
					rows[0] = vecScoredRow{rowIdx: row, distance: distance}
					vecScoredHeapDown(rows, 0)
					similarityFloor = vecCosineSimilarityFloor(rows[0].distance)
				}
			} else if !math.IsNaN(distance) {
				rows = append(rows, vecScoredRow{rowIdx: row, distance: distance})
				if len(rows) == k {
					heapifyVecScoredRows(rows)
					similarityFloor = vecCosineSimilarityFloor(rows[0].distance)
				}
			}
		}
	}
	if len(rows) < k {
		heapifyVecScoredRows(rows)
	}
	return rows, nil
}

func vecCosineSimilarityFloor(distance float64) float64 {
	// Round outward to account for the subtraction used to form distance.
	return math.Nextafter(1-distance, math.Inf(-1))
}
