package engine

import (
	"context"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const ragDirectFilteredVectorMaxRows = 2048

// Each cached row filter owns one immutable array in allowed-row order.
type ragFilteredVectorNormMemo struct {
	col, dims int
	values    []float64
}

// Source identity and version belong to the existing row-filter cache key.
// A detached filter can still rank rows directly, without using a memo.
func (filter *ragRowFilter) hasCachedSource(table *storage.Table, version int) bool {
	if filter.cacheSpec.canonical == "" {
		return false
	}
	key := ragRowFilterCacheKey{table: table, version: version, ragPreFilterCacheSpec: filter.cacheSpec}
	ragRowFilterCacheMu.RLock()
	bound := ragRowFilterCache[key] == filter
	ragRowFilterCacheMu.RUnlock()
	return bound
}

func ragVecTopKWithAllowedNorms(ctx context.Context, table *storage.Table, col int, filter *ragRowFilter, dims, k int, distance vecDistanceFunc, needNorm bool) ([]vecScoredRow, bool, error) {
	opts := ragVecTableScanOptions{needNorm: needNorm, nativeOnly: true}
	version := table.Version
	if !needNorm || !filter.hasCachedSource(table, version) {
		return ragVecTopKTableRows(ctx, table, col, filter.rows, dims, k, distance, opts)
	}
	prior := filter.vectorNorms.Load()
	if prior != nil && prior.col == col && prior.dims == dims {
		opts.cachedNorms = prior.values
	} else {
		opts.newNorms = make([]float64, len(filter.rows))
	}
	rows, handled, err := ragVecTopKTableRows(ctx, table, col, filter.rows, dims, k, distance, opts)
	if !handled || err != nil || opts.newNorms == nil {
		return rows, handled, err
	}
	if err := checkCtx(ctx); err != nil {
		return nil, true, err
	}
	if table.Version == version && filter.mayRetain() {
		memo := &ragFilteredVectorNormMemo{col: col, dims: dims, values: opts.newNorms}
		if filter.vectorNorms.CompareAndSwap(prior, memo) && !filter.mayRetain() {
			filter.vectorNorms.CompareAndSwap(memo, nil)
		}
	}
	return rows, true, nil
}

type ragVecTableScanOptions struct {
	needNorm, nativeOnly  bool
	cachedNorms, newNorms []float64
}

func ragVecTopKTableRows(ctx context.Context, table *storage.Table, col int, allowed []int, dims, k int, distance vecDistanceFunc, opts ragVecTableScanOptions) ([]vecScoredRow, bool, error) {
	h := newScoredHeap(k, len(allowed))
	rows := table.Rows
	for i, id := range allowed {
		if i&1023 == 0 || !opts.nativeOnly {
			if err := checkCtx(ctx); err != nil {
				return nil, true, err
			}
		}
		if id < 0 || id >= len(rows) || col >= len(rows[id]) {
			continue
		}
		cell := rows[id][col]
		v, ok := cell.([]float64)
		if !ok {
			if _, legacy := cell.(string); !legacy {
				continue
			}
			if opts.nativeOnly {
				return nil, false, nil
			}
			v, ok = vecRowValue(cell)
		}
		if !ok || len(v) != dims {
			continue
		}
		var norm float64
		if opts.needNorm {
			if opts.cachedNorms != nil {
				norm = opts.cachedNorms[i]
			} else {
				norm = vectorL2Norm(v)
				if opts.newNorms != nil {
					opts.newNorms[i] = norm
				}
			}
		}
		if d, ok := distance(v, norm); ok {
			pushTopK(h, id, d, k)
		}
	}
	return topKFromHeap(h, k), true, nil
}
