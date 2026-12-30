package engine

import (
	"context"
	"math"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
)

func canScanPackedRows(metric string, query []float64, norm float64) bool {
	switch metric {
	case "cosine":
		return boundedCosineNorm(norm)
	case "dot":
		return true
	case "l2":
		// With bounded queries, squared differences can overflow only
		// for a non-finite BLOB. Preserve valid +Inf scores otherwise.
		for _, x := range query {
			if !(math.Abs(x) <= 0x1p256) {
				return false
			}
		}
		return true
	}
	return false
}

// scanPackedRows scores consecutive rows without gathering row IDs. On
// mixed columns the ordinary scan takes over at the first incomplete batch.
func (scan *vecFlatScan) scanPackedRows(ctx context.Context, rows [][]any, col, start, end, k int) (vecScoredHeap, error) {
	query, norm := scan.directQuery, scan.queryNorm
	var batch search.PackedRowBatch
	var hits *vecScoredHeap
	floor := math.Inf(-1)
	if end-start >= 2*len(batch.Sums) && k > 0 {
		for start < end {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
			n := min(len(batch.Sums), end-start)
			if !batch.Score(rows[start:start+n], col, query, scan.packedMetric == vecMetricL2) {
				break
			}
			if hits == nil {
				hits = newScoredHeap(k, end-start)
			}
			switch scan.packedMetric {
			case vecMetricCosine:
				for i, sum := range batch.Sums[:n] {
					if !(sum.Norm2 > 0 && sum.Norm2 <= math.MaxFloat64) {
						continue
					}
					denom := math.Sqrt(sum.Norm2) * norm
					// As in vecCosineTopK, a strict comparison against
					// the rounded product safely skips most divisions.
					if sum.Dot < floor*denom {
						continue
					}
					pushAscendingVecTopK(hits, start+i, 1-sum.Dot/denom, k)
					if len(*hits) == k {
						floor = vecCosineSimilarityFloor((*hits)[0].distance)
					}
				}
			case vecMetricDot:
				for i, sum := range batch.Sums[:n] {
					if sum.Norm2 <= math.MaxFloat64 && (len(*hits) < k || -sum.Dot < (*hits)[0].distance) {
						pushTopK(hits, start+i, -sum.Dot, k)
					}
				}
			case vecMetricL2:
				for i, d := range batch.L2[:n] {
					if d <= math.MaxFloat64 && (len(*hits) < k || d < (*hits)[0].distance) {
						pushTopK(hits, start+i, d, k)
					}
				}
			}
			start += n
		}
	}
	if hits != nil && start == end {
		return *hits, nil
	}
	opts := ragVecTableScanOptions{needNorm: scan.needNorm, query: query, queryNorm: norm}
	tail, err := ragVecTableRange(ctx, rows, col, nil, start, end, len(query), k, scan.distance, opts)
	if hits == nil || err != nil {
		return tail, err
	}
	for _, hit := range tail {
		pushTopK(hits, hit.rowIdx, hit.distance, k)
	}
	return *hits, nil
}
