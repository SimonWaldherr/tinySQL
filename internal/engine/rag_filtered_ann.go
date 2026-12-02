package engine

import (
	"context"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Filter-local HNSW graphs are intentionally process-local. They model an ACL
// or tenant slice and must be built before searching, never by filtering a
// global ANN frontier afterwards. That preserves both isolation and recall
// within the allowed set.
const (
	maxRAGFilteredANNCaches      = 64
	ragFilteredANNCompactDivisor = 4
)

type ragFilteredANNKey struct {
	tenant  string
	table   *storage.Table
	version int
	colIdx  int
	metric  string
	filter  *ragRowFilter
}

type ragFilteredANNBuildCall struct {
	done chan struct{}
	idx  *vecHNSWIndex
	err  error
}

var ragFilteredANNCache = struct {
	sync.RWMutex
	entries map[ragFilteredANNKey]*vecHNSWIndex
	builds  map[ragFilteredANNKey]*ragFilteredANNBuildCall
}{
	entries: make(map[ragFilteredANNKey]*vecHNSWIndex),
	builds:  make(map[ragFilteredANNKey]*ragFilteredANNBuildCall),
}

func getRAGFilteredANNIndex(ctx context.Context, tenant string, table *storage.Table, colIdx int, metric string, dims int, filter *ragRowFilter, cache vecSearchColumnCacheEntry) (*vecHNSWIndex, error) {
	key := ragFilteredANNKey{tenant: tenant, table: table, version: table.Version, colIdx: colIdx, metric: metric, filter: filter}
	ragFilteredANNCache.RLock()
	idx := ragFilteredANNCache.entries[key]
	ragFilteredANNCache.RUnlock()
	if idx != nil {
		return idx, nil
	}

	ragFilteredANNCache.Lock()
	if idx = ragFilteredANNCache.entries[key]; idx != nil {
		ragFilteredANNCache.Unlock()
		return idx, nil
	}
	if call := ragFilteredANNCache.builds[key]; call != nil {
		ragFilteredANNCache.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-call.done:
			return call.idx, call.err
		}
	}
	call := &ragFilteredANNBuildCall{done: make(chan struct{})}
	ragFilteredANNCache.builds[key] = call
	ragFilteredANNCache.Unlock()

	if cache.table == nil {
		call.idx, call.err = buildColdRAGFilteredANNIndex(ctx, tenant, table, colIdx, metric, dims, filter)
	} else {
		call.idx, call.err = buildRAGFilteredANNIndex(ctx, table, metric, dims, cache, filter)
	}

	ragFilteredANNCache.Lock()
	delete(ragFilteredANNCache.builds, key)
	if call.err == nil && call.idx != nil && table.Version == key.version {
		// Compact graphs retain immutable packed vectors. Retire older
		// generations so the ACL cache cannot pin obsolete payloads.
		for stale := range ragFilteredANNCache.entries {
			if stale.tenant == key.tenant && stale.table == key.table && stale.version != key.version {
				delete(ragFilteredANNCache.entries, stale)
			}
		}
		if len(ragFilteredANNCache.entries) >= maxRAGFilteredANNCaches {
			for stale := range ragFilteredANNCache.entries {
				delete(ragFilteredANNCache.entries, stale)
				break
			}
		}
		ragFilteredANNCache.entries[key] = call.idx
	}
	close(call.done)
	ragFilteredANNCache.Unlock()
	return call.idx, call.err
}

func buildRAGFilteredANNIndex(ctx context.Context, table *storage.Table, metric string, dims int, cache vecSearchColumnCacheEntry, filter *ragRowFilter) (*vecHNSWIndex, error) {
	idx := newRAGFilteredANNIndex(table, metric, dims)
	local, err := compactRAGFilterCache(ctx, cache, filter.rows, metricNeedsNorms(metric))
	if err != nil {
		return nil, err
	}
	idx.filteredCache = local
	return idx.buildFilteredGraph(ctx, cache, filter.rows)
}

func buildColdRAGFilteredANNIndex(ctx context.Context, tenant string, table *storage.Table, colIdx int, metric string, dims int, filter *ragRowFilter) (*vecHNSWIndex, error) {
	idx := newRAGFilteredANNIndex(table, metric, dims)
	compact, err := canCompactRAGFilter(ctx, filter.rows, len(table.Rows))
	if err != nil {
		return nil, err
	}
	needNorm := metricNeedsNorms(metric)
	if !compact {
		cache := getVecColumnCache(tenant, table, colIdx, needNorm)
		return buildRAGFilteredANNIndex(ctx, table, metric, dims, cache, filter)
	}
	// Gather row headers only. The usual segment builder then owns its packed
	// vector payloads and computes norms only for the allowed rows.
	rows := make([][]any, len(filter.rows))
	for i, row := range filter.rows {
		rows[i] = table.Rows[row]
	}
	idx.filteredCache = &vecSearchColumnCacheEntry{
		table: table, version: idx.version, structVersion: idx.structVersion,
		rows: len(rows), segments: appendVecColumnSegments(nil, rows, colIdx, needNorm, 0), normsReady: needNorm,
	}
	return idx.buildFilteredGraph(ctx, vecSearchColumnCacheEntry{}, filter.rows)
}

func newRAGFilteredANNIndex(table *storage.Table, metric string, dims int) *vecHNSWIndex {
	return &vecHNSWIndex{
		table: table, version: table.Version, structVersion: table.StructVersion(),
		metric: metric, dims: dims, entry: -1, maxLevel: -1,
	}
}

func (idx *vecHNSWIndex) buildFilteredGraph(ctx context.Context, buildCache vecSearchColumnCacheEntry, rows []int) (*vecHNSWIndex, error) {
	compact := idx.filteredCache != nil
	var arena *hnswBuildArena
	if compact {
		buildCache = *idx.filteredCache
		idx.filteredRows = append([]int(nil), rows...)
		arena = &hnswBuildArena{}
	}
	idx.levels = make([]int, buildCache.rowCount())
	idx.neighbors = make([][][]int, buildCache.rowCount())
	visited := acquireVisited(buildCache.rowCount())
	defer releaseVisited(visited)
	scratch := acquireHNSWScratch()
	defer releaseHNSWScratch(scratch)
	for pos, rowIdx := range rows {
		if pos&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if compact {
			rowIdx = pos
		}
		if validCacheRow(buildCache, rowIdx, idx.dims) {
			idx.insertHNSWNodeWithArena(rowIdx, buildCache, visited, scratch, arena)
		}
	}
	return idx, nil
}

// Broad filters keep the original physical-ID layout. A compact graph requires
// sorted, unique physical IDs to preserve distance ties when it uses local IDs.
func canCompactRAGFilter(ctx context.Context, rows []int, rowCount int) (bool, error) {
	if len(rows) > rowCount/ragFilteredANNCompactDivisor {
		return false, nil
	}
	previous := -1
	for pos, row := range rows {
		if pos&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return false, err
			}
		}
		if row <= previous || row >= rowCount {
			return false, nil
		}
		previous = row
	}
	return true, nil
}

// A warm column's immutable payloads can be reused by copying just the vector
// headers and norms for the allowed rows.
func compactRAGFilterCache(ctx context.Context, cache vecSearchColumnCacheEntry, rows []int, needNorm bool) (*vecSearchColumnCacheEntry, error) {
	compact, err := canCompactRAGFilter(ctx, rows, cache.rowCount())
	if !compact || err != nil {
		return nil, err
	}
	segment := vecColumnSegment{vectors: make([][]float64, len(rows)), valid: make([]bool, len(rows))}
	if needNorm {
		segment.norms = make([]float64, len(rows))
	}
	for pos, row := range rows {
		if pos&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		vec, norm, valid := cache.resolveRow(row, needNorm && cache.normsReady)
		segment.vectors[pos], segment.valid[pos] = vec, valid
		if needNorm {
			// A column warmed by a non-cosine query has no cached norms,
			// including for rows represented by update overrides.
			if valid && !cache.normsReady {
				norm = vectorL2Norm(vec)
			}
			segment.norms[pos] = norm
		}
	}
	local := &vecSearchColumnCacheEntry{
		table: cache.table, version: cache.version, structVersion: cache.structVersion,
		rows: len(rows), segments: []vecColumnSegment{segment}, normsReady: needNorm,
	}
	return local, nil
}

// searchFiltered traverses a graph containing only allowed rows. The exact
// fallback is restricted to the same rows, so a filtered ANN search cannot
// expose candidates from a different tenant or ACL scope.
func (idx *vecHNSWIndex) searchFiltered(ctx context.Context, query []float64, queryNorm float64, k int, cache vecSearchColumnCacheEntry, allowed *ragRowFilter) ([]vecScoredRow, error) {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.entry < 0 || k <= 0 {
		return nil, nil
	}
	searchCache := cache
	if idx.filteredCache != nil {
		searchCache = *idx.filteredCache
	}
	visited := acquireVisited(searchCache.rowCount())
	defer releaseVisited(visited)
	scratch := acquireHNSWScratch()
	defer releaseHNSWScratch(scratch)
	scorer := newVecRowScorer(idx.metric, query, queryNorm, newVecRowResolver(&searchCache, metricNeedsNorms(idx.metric)))
	candidates, err := idx.searchCandidates(ctx, &scorer, chooseHNSWEfSearch(k), k, visited, scratch)
	if err != nil {
		return nil, err
	}
	var result []vecScoredRow
	if len(candidates) >= k {
		// Filter-local graphs have no delta rows. The traversal already sorts
		// candidates nearest first; copy the prefix out of pooled scratch.
		result = append([]vecScoredRow(nil), candidates[:k]...)
	} else {
		distFn := buildVecDistanceFunc(idx.metric, query, queryNorm)
		needNorm := vecDistanceFuncNeedsNorm(idx.metric)
		if idx.filteredCache == nil {
			return ragVecTopKAllowed(ctx, allowed.rows, len(query), k, cache, distFn, needNorm)
		}
		scan := vecFlatScan{cache: searchCache, needNorm: needNorm, distance: distFn}
		result, err = scan.topK(ctx, searchCache.rowCount(), len(query), k)
		if err != nil {
			return nil, err
		}
	}
	if idx.filteredCache != nil {
		for i := range result {
			result[i].rowIdx = idx.filteredRows[result[i].rowIdx]
		}
	}
	return result, nil
}

func purgeRAGFilteredANNCachesFor(tenant, table string) {
	ragFilteredANNCache.Lock()
	for key := range ragFilteredANNCache.entries {
		if key.table.Name == table && (tenant == "" || key.tenant == tenant) {
			delete(ragFilteredANNCache.entries, key)
		}
	}
	ragFilteredANNCache.Unlock()
}
