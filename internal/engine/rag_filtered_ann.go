package engine

import (
	"context"
	"os"
	"strconv"
	"sync"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Filter-local HNSW graphs are intentionally process-local. They model an ACL
// or tenant slice and must be built before searching, never by filtering a
// global ANN frontier afterwards. That preserves both isolation and recall
// within the allowed set.
const (
	maxRAGFilteredANNCaches      = 64
	ragFilteredANNCompactDivisor = 4
	ragFilteredANNDefaultBytes   = 256 << 20
)

type ragFilteredANNKey struct {
	tenant  string
	table   *storage.Table
	version int
	colIdx  int
	dims    int
	metric  string
	filter  *ragRowFilter
}

type ragFilteredANNBuildCall struct {
	done chan struct{}
	idx  *vecHNSWIndex
	err  error
}

type ragFilteredANNCacheEntry struct {
	idx   *vecHNSWIndex
	bytes uint64
}

var ragFilteredANNCache = struct {
	sync.RWMutex
	entries  map[ragFilteredANNKey]ragFilteredANNCacheEntry
	builds   map[ragFilteredANNKey]*ragFilteredANNBuildCall
	bytes    uint64
	maxBytes uint64
}{
	entries:  make(map[ragFilteredANNKey]ragFilteredANNCacheEntry),
	builds:   make(map[ragFilteredANNKey]*ragFilteredANNBuildCall),
	maxBytes: ragFilteredANNCacheLimit(),
}

func ragFilteredANNCacheLimit() uint64 {
	if bytes, err := strconv.ParseUint(os.Getenv("TINYSQL_RAG_CACHE_FILTERED_ANN_BYTES"), 10, 64); err == nil {
		return bytes
	}
	return ragFilteredANNDefaultBytes
}

func getRAGFilteredANNIndex(ctx context.Context, tenant string, table *storage.Table, colIdx int, metric string, dims int, filter *ragRowFilter, cache vecSearchColumnCacheEntry) (*vecHNSWIndex, error) {
	key := ragFilteredANNKey{tenant: tenant, table: table, version: table.Version, colIdx: colIdx, dims: dims, metric: metric, filter: filter}
	ragFilteredANNCache.RLock()
	idx := ragFilteredANNCache.entries[key].idx
	ragFilteredANNCache.RUnlock()
	if idx != nil {
		return idx, nil
	}

	ragFilteredANNCache.Lock()
	if idx = ragFilteredANNCache.entries[key].idx; idx != nil {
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
	record := ragFilteredANNCacheEntry{idx: call.idx}
	if call.err == nil && call.idx != nil && filter.mayRetain() {
		record.bytes = ragFilteredANNBytes(key, call.idx, cache)
	}

	ragFilteredANNCache.Lock()
	delete(ragFilteredANNCache.builds, key)
	if call.err == nil && call.idx != nil && table.Version == key.version {
		putRAGFilteredANNEntryLocked(key, record)
	}
	close(call.done)
	ragFilteredANNCache.Unlock()
	return call.idx, call.err
}

func putRAGFilteredANNEntryLocked(key ragFilteredANNKey, record ragFilteredANNCacheEntry) {
	if !key.filter.mayRetainIn(ragANNFilterDependent) {
		return
	}
	// Retire obsolete generations even when a new graph cannot be retained.
	for stale, previous := range ragFilteredANNCache.entries {
		if stale.tenant == key.tenant && stale.table == key.table && stale.version != key.version {
			deleteRAGFilteredANNEntryLocked(stale, previous)
		}
	}
	if record.bytes > ragFilteredANNCache.maxBytes {
		return
	}
	if previous, ok := ragFilteredANNCache.entries[key]; ok {
		deleteRAGFilteredANNEntryLocked(key, previous)
	}
	limit := ragFilteredANNCache.maxBytes - record.bytes
	if len(ragFilteredANNCache.entries) >= maxRAGFilteredANNCaches || ragFilteredANNCache.bytes > limit {
		for oldKey, old := range ragFilteredANNCache.entries {
			deleteRAGFilteredANNEntryLocked(oldKey, old)
			if len(ragFilteredANNCache.entries) < maxRAGFilteredANNCaches && ragFilteredANNCache.bytes <= limit {
				break
			}
		}
	}
	ragFilteredANNCache.entries[key] = record
	ragFilteredANNCache.bytes += record.bytes
}

func deleteRAGFilteredANNEntryLocked(key ragFilteredANNKey, record ragFilteredANNCacheEntry) {
	delete(ragFilteredANNCache.entries, key)
	ragFilteredANNCache.bytes -= record.bytes
}

func purgeRAGFilteredANNIndexesForFilters(filters map[*ragRowFilter]struct{}) {
	ragFilteredANNCache.Lock()
	for key, entry := range ragFilteredANNCache.entries {
		if _, evicted := filters[key.filter]; evicted {
			deleteRAGFilteredANNEntryLocked(key, entry)
		}
	}
	ragFilteredANNCache.Unlock()
}

// Account the unpublished graph once. Estimate filter storage without reading
// the mutable lazy int32 view, which other searches may be populating.
func ragFilteredANNBytes(key ragFilteredANNKey, idx *vecHNSWIndex, source vecSearchColumnCacheEntry) uint64 {
	const mapSlot = uint64(unsafe.Sizeof(key) + unsafe.Sizeof(ragFilteredANNCacheEntry{}) + 32)
	const intBytes = uint64(unsafe.Sizeof(int(0)))
	const layerBytes = uint64(unsafe.Sizeof([]int(nil)))
	bytes := mapSlot + uint64(unsafe.Sizeof(*idx)) + uint64(len(key.tenant)) + uint64(len(key.metric))
	if key.filter != nil {
		bytes += uint64(unsafe.Sizeof(*key.filter)) + uint64(cap(key.filter.rows))*intBytes + uint64(len(key.filter.rows))*4
	}
	bytes += uint64(cap(idx.levels)+cap(idx.filteredRows))*intBytes + uint64(cap(idx.neighbors))*uint64(unsafe.Sizeof([][]int(nil)))
	remainingLayers := 0
	for _, layers := range idx.neighbors {
		if idx.filteredCache == nil {
			bytes += uint64(cap(layers)) * layerBytes
		} else {
			// Compact builds allocate header batches in node order, clamping
			// each node's slice. Replay that packing to count their spare slots.
			if len(layers) > remainingLayers {
				bytes += vecHNSWLayerBatchSlots * layerBytes
				remainingLayers = vecHNSWLayerBatchSlots
			}
			remainingLayers -= len(layers)
		}
		for _, links := range layers {
			bytes += uint64(cap(links)) * intBytes
		}
	}
	if local := idx.filteredCache; local != nil {
		bytes += uint64(unsafe.Sizeof(*local)) + uint64(cap(local.segments))*uint64(unsafe.Sizeof(vecColumnSegment{}))
		for _, segment := range local.segments {
			bytes += uint64(cap(segment.data))*8 + uint64(cap(segment.vectors))*uint64(unsafe.Sizeof([]float64(nil))) +
				uint64(cap(segment.norms))*8 + uint64(cap(segment.valid))
		}
		if local.direct != nil {
			bytes += uint64(unsafe.Sizeof(*local.direct))
		} else if source.table != nil {
			bytes += ragFilteredANNBorrowedBytes(source, idx.filteredRows)
		}
	}
	return bytes
}

func ragFilteredANNBorrowedBytes(source vecSearchColumnCacheEntry, rows []int) uint64 {
	var bytes uint64
	var lastPacked *vecColumnSegment
	for _, row := range rows {
		if override, ok := source.overrides[row]; ok {
			bytes += uint64(cap(override.vector)) * 8
			continue
		}
		segment := source.segmentFor(row)
		if segment == nil {
			continue
		}
		vector := segment.vectors[row-segment.start]
		if vector == nil {
			continue
		}
		if cap(segment.data) == 0 {
			bytes += uint64(cap(vector)) * 8
		} else if segment != lastPacked {
			// The allowed IDs are sorted. Charge each touched packed segment
			// once, including any removed rows its backing array still holds.
			bytes += uint64(cap(segment.data)) * 8
			lastPacked = segment
		}
	}
	return bytes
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
		cache := vecColumnForSearch(tenant, table, colIdx, dims, needNorm)
		return buildRAGFilteredANNIndex(ctx, table, metric, dims, cache, filter)
	}
	if vecColumnOverBudget(table, colIdx, dims, needNorm, filter.rows) {
		local := directVecColumn(table, colIdx, len(filter.rows))
		idx.filteredCache = &local
		return idx.buildFilteredGraph(ctx, vecSearchColumnCacheEntry{}, filter.rows)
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
		if buildCache.direct != nil {
			buildCache.direct.ids = idx.filteredRows
		}
		arena = &hnswBuildArena{batchLayers: true}
	}
	build := buildCache.forGraphBuild(idx.metric)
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
		if build.loadGraphRow(&buildCache, rowIdx, idx.dims) {
			idx.insertHNSWNodeWithArena(rowIdx, build, visited, scratch, arena)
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
	if cache.direct != nil {
		local := directVecColumn(cache.table, cache.direct.col, len(rows))
		return &local, nil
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
	for key, record := range ragFilteredANNCache.entries {
		if key.table.Name == table && (tenant == "" || key.tenant == tenant) {
			deleteRAGFilteredANNEntryLocked(key, record)
		}
	}
	ragFilteredANNCache.Unlock()
}
