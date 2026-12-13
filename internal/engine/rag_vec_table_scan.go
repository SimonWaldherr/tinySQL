package engine

import (
	"context"
	"errors"
	"runtime"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Keep at most 64 KiB of norms per filter. Use the same cutoff when
// reserving cache space and when choosing whether to scan native cells.
func ragDirectVectorScope(allowed, total int) bool {
	return allowed > 64 && allowed <= min(8192, total/4)
}

var errLegacyVectorCell = errors.New("legacy vector cell requires column cache")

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
	var hits []vecScoredRow
	var err error
	workers := vecSearchWorkerCount(len(allowed), dims)
	// Native rows require chasing cell pointers across the table. Use
	// shorter ranges than a packed scan for wide embeddings.
	if workers > 1 && dims >= 64 {
		workers = min(runtime.GOMAXPROCS(0), (len(allowed)+1023)/1024)
	}
	if workers > 1 {
		hits, err = ragParallelVectorScan(len(allowed), k, workers, func(start, end int) (vecScoredHeap, error) {
			return ragVecTableRange(ctx, table.Rows, col, allowed, start, end, dims, k, distance, opts)
		})
	} else {
		var h vecScoredHeap
		h, err = ragVecTableRange(ctx, table.Rows, col, allowed, 0, len(allowed), dims, k, distance, opts)
		if err == nil {
			hits = topKFromHeap(&h, k)
		}
	}
	if err == errLegacyVectorCell {
		return nil, false, nil
	}
	return hits, true, err
}

// Use positions in the full filter for both memo reads and writes. Workers
// fill disjoint ranges of newNorms, published only after a successful scan.
func ragVecTableRange(ctx context.Context, rows [][]any, col int, allowed []int, start, end, dims, k int, distance vecDistanceFunc, opts ragVecTableScanOptions) (vecScoredHeap, error) {
	h := newScoredHeap(k, end-start)
	if opts.cachedNorms != nil && dims >= 64 && end-start >= 128 {
		err := ragScanCachedCosine(ctx, rows, col, allowed[start:end], opts.cachedNorms[start:end], distance, k, h)
		return *h, err
	}
	for i := start; i < end; i++ {
		id := allowed[i]
		if i&1023 == 0 || !opts.nativeOnly {
			if err := checkCtx(ctx); err != nil {
				return nil, err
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
				return nil, errLegacyVectorCell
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
	return *h, nil
}

// Resolve a short run of cell pointers before reading the embeddings.
// A nonzero memo entry was computed from a native vector of the requested
// dimension on this exact table version. Zero covers missing, wrong-sized
// and zero-length vectors, all excluded by cosine scoring.
func ragScanCachedCosine(ctx context.Context, rows [][]any, col int, ids []int, norms []float64, distance vecDistanceFunc, k int, h *vecScoredHeap) error {
	var batch [32][]float64
	for start := 0; start < len(ids); start += len(batch) {
		if start&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return err
			}
		}
		end := min(start+len(batch), len(ids))
		for j, id := range ids[start:end] {
			if norms[start+j] == 0 {
				continue
			}
			v, ok := rows[id][col].([]float64)
			if !ok {
				return errLegacyVectorCell
			}
			batch[j] = v
		}
		for j, norm := range norms[start:end] {
			if norm == 0 {
				continue
			}
			if d, ok := distance(batch[j], norm); ok {
				pushTopK(h, ids[start+j], d, k)
			}
		}
	}
	return nil
}
