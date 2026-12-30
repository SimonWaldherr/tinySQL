package engine

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	vecIndexFlat = "flat"
	vecIndexIVF  = "ivf"
	vecIndexHNSW = "hnsw"

	vecIVFKMeansIters = 3

	// vecHNSWM is the number of links each inserted node selects, and the
	// degree cap on layers >= 1; layer 0 allows vecHNSWM0 (see
	// hnswMaxNeighbors). Together with vecHNSWEfConstruction and
	// vecHNSWEfSearchMin these match pgvector's HNSW defaults.
	vecHNSWM              = 16
	vecHNSWM0             = 2 * vecHNSWM
	vecHNSWEfConstruction = 64
	vecHNSWEfSearchMin    = 40
	vecHNSWMaxLevel       = 8

	// vecIndexCacheMaxEntries bounds the IVF and HNSW caches — see the
	// vecColumnCacheMaxEntries comment in vector_search.go for rationale.
	// Lower than the column-cache cap because index entries are larger
	// (centroids/graph) and each also pins its *storage.Table.
	vecIndexCacheMaxEntries  = 64
	vecIVFCacheDefaultBytes  = 64 << 20
	vecHNSWCacheDefaultBytes = 256 << 20
)

type vecIndexCacheKey struct {
	source *storage.Table
	tenant string
	table  string
	colIdx int
	metric string
}

type vecHNSWBuildCall struct {
	done  chan struct{}
	index *vecHNSWIndex
}

// IVF can share a completed immutable index with existing waiters even when
// the cache cannot retain it.
type vecIVFBuildCall struct {
	done  chan struct{}
	index *vecIVFIndex
}

// A waiting request owns neither the build nor its lifetime. It may leave
// without canceling the builder or other waiters.
func waitVecIndexBuild(ctx context.Context, done <-chan struct{}) error {
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

type vecIVFIndex struct {
	table         *storage.Table
	version       int
	columnShape   *vecColumnShapeCache
	metric        string
	dims          int
	centroids     [][]float64
	centroidNorms []float64
	lists         [][]int
	cellCounts    []int
	labels        ivfLabels // physical slots for large, mostly dense columns
	valid         []uint64  // absent for fully populated columns
	cacheBytes    uint64
}

func (idx *vecIVFIndex) matches(table *storage.Table, dims int, cache *vecSearchColumnCacheEntry) bool {
	if idx == nil || idx.table != table || idx.dims != dims {
		return false
	}
	// A matching column shape identity also vouches for the vector values
	// and physical row IDs used to train this immutable index.
	return idx.version == table.Version ||
		idx.columnShape != nil && idx.columnShape == cache.shape && cache.table == table && cache.version == table.Version
}

type vecHNSWIndex struct {
	table   *storage.Table
	version int
	// structVersion is the table's StructVersion() as of the last time this
	// graph was fully built or incrementally extended. Equal to the table's
	// current StructVersion() proves every row this graph already indexes
	// (rows [0, len(levels))) is unchanged, so the only possible reason
	// idx.version can be behind table.Version is that rows were appended —
	// see canExtendVecHNSWIndex.
	structVersion int
	metric        string
	dims          int
	entry         int
	maxLevel      int
	levels        []int
	neighbors     [][][]int
	// Selective filter-local graphs use dense node IDs and a compact view of
	// their allowed vectors. Global and persisted graphs keep physical row IDs.
	filteredRows  []int
	filteredCache *vecSearchColumnCacheEntry
	// deltaRows are UPDATE-only vectors whose old graph placement may no
	// longer make them reachable with good recall. Search scores this bounded
	// set exactly and merges it into the ANN top-k. A full rebuild clears it.
	deltaRows []int
	deltaSet  map[int]struct{}
	// removed counts the graph nodes dropped by followed removals since the graph
	// was last built from scratch (stored with the topology, so a reopened graph
	// continues the count). It bounds how far a graph may drift from a fresh build,
	// see followVecHNSWIndex.
	removed int
	// Track nested storage across appends without walking the whole graph.
	// Loaded graphs keep a conservative charge for their packed arenas.
	topologyBytes  uint64
	trackTopology  bool
	packedTopology bool
	sharedRows     int // immutable snapshot prefix, except nodes marked in privateNodes
	privateNodes   []uint64
	// mu guards every field above against extendVecHNSWIndex mutating an
	// already-published graph (see getVecHNSWIndex) while a concurrent
	// search() call is reading it. A freshly built graph (buildVecHNSWIndex)
	// needs no locking: it is not reachable through the cache, and therefore
	// not visible to any other goroutine, until after it is fully built.
	mu sync.RWMutex
	// The admitted charge belongs to vecHNSWCacheMu, separately from mu.
	cacheBytes uint64
}

type vecMinScoredHeap []vecScoredRow

func (h vecMinScoredHeap) Len() int { return len(h) }
func (h vecMinScoredHeap) Less(i, j int) bool {
	return vecScoredRowLess(h[i], h[j])
}
func (h vecMinScoredHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

// vecMinHeapPush/Pop mirror vecScoredHeapPush/Pop (see vector_search.go) for
// the candidates frontier — direct concrete-type push/pop instead of
// heap.Push/heap.Pop, which box every vecScoredRow into an `any` and
// allocate. searchLayer calls this once per neighbor considered during graph
// traversal, so this was the largest remaining allocation source in HNSW
// build/search.
func vecMinHeapPush(h *vecMinScoredHeap, v vecScoredRow) {
	*h = append(*h, v)
	vecMinHeapUp(*h, len(*h)-1)
}

func vecMinHeapPop(h *vecMinScoredHeap) vecScoredRow {
	old := *h
	n := len(old) - 1
	old.Swap(0, n)
	vecMinHeapDown(old[:n], 0)
	v := old[n]
	*h = old[:n]
	return v
}

func vecMinHeapUp(h vecMinScoredHeap, j int) {
	for {
		i := (j - 1) / 2
		if i == j || !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		j = i
	}
}

func vecMinHeapDown(h vecMinScoredHeap, i0 int) {
	n := len(h)
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
}

var (
	vecIVFCacheMu       sync.RWMutex
	vecIVFCache         = make(map[vecIndexCacheKey]*vecIVFIndex)
	vecIVFCacheBytes    uint64
	vecIVFCacheMaxBytes = retrievalCacheLimit("TINYSQL_RAG_CACHE_IVF_BYTES", vecIVFCacheDefaultBytes)
	// vecIVFBuilds coalesces concurrent cold IVF builds for the same
	// (tenant, table, colIdx, metric) key, mirroring vecSearchColumnBuilds in
	// vector_search.go. Keying the in-flight-build map by the same cache key
	// (rather than one global mutex) lets concurrent builds for DIFFERENT
	// keys proceed in parallel — e.g. VEC_WARM warming several tables at
	// startup takes max(build_i) instead of sum(build_i) — while concurrent
	// requests for the SAME key still coalesce onto a single build.
	vecIVFBuilds = make(map[vecIndexCacheKey]*vecIVFBuildCall)
	// vecIVFCacheSnapshot mirrors vecIVFCache for lock-free reads, the same
	// way vecSearchColumnCacheSnapshot mirrors the column cache
	// (vector_search.go) — every *vecIVFIndex is fully built before it is
	// ever published (no in-place extend exists for IVF, unlike HNSW), so a
	// snapshot read without vecIVFCacheMu is always safe.
	vecIVFCacheSnapshot atomic.Pointer[map[vecIndexCacheKey]*vecIVFIndex]

	vecHNSWCacheMu       sync.RWMutex
	vecHNSWCache         = make(map[vecIndexCacheKey]*vecHNSWIndex)
	vecHNSWCacheBytes    uint64
	vecHNSWCacheMaxBytes = retrievalCacheLimit("TINYSQL_RAG_CACHE_HNSW_BYTES", vecHNSWCacheDefaultBytes)
	vecHNSWBuilds        = make(map[vecIndexCacheKey]*vecHNSWBuildCall)
)

func init() {
	empty := make(map[vecIndexCacheKey]*vecIVFIndex)
	vecIVFCacheSnapshot.Store(&empty)
}

// publishVecIVFCacheSnapshotLocked refreshes the lock-free snapshot from the
// authoritative vecIVFCache. Callers must already hold vecIVFCacheMu and
// must call this immediately after every mutation (insert or delete —
// including purgeVectorCachesFor's deletes), so a lock-free reader never
// observes a snapshot older than what the mutex-protected map already
// reflects. Mirrors publishVecSearchColumnCacheSnapshotLocked
// (vector_search.go); capped at vecIndexCacheMaxEntries, so the copy is
// cheap relative to the k-means build that triggered it.
func publishVecIVFCacheSnapshotLocked() {
	snap := make(map[vecIndexCacheKey]*vecIVFIndex, len(vecIVFCache))
	for k, v := range vecIVFCache {
		snap[k] = v
	}
	vecIVFCacheSnapshot.Store(&snap)
}

// vecHNSWScratch holds the reusable candidate/result heaps for one HNSW
// traversal (one search() call, or the whole sequential build loop).
// searchLayer runs once per graph layer visited during a traversal and
// insertHNSWNode prunes neighbor lists on nearly every insertion, so reusing
// the backing arrays (reset to length 0, capacity retained) across calls,
// and across pooled instances between queries, converges to zero
// steady-state allocations for the traversal's own bookkeeping.
//
// results is also what searchLayer returns: the slice stays owned by the
// scratch and is only valid until the next searchLayer call on it.
type vecHNSWScratch struct {
	candidates vecMinScoredHeap
	results    vecScoredHeap
	// selected backs insertHNSWNode's neighbor selection for the node being
	// inserted; pruneScored/pruneSelected back the reverse-link pruning that
	// runs while that selection is still being iterated, so they must stay
	// separate buffers.
	selected      []vecScoredRow
	pruneScored   []vecScoredRow
	pruneSelected []vecScoredRow
}

// These are per-instance retained-capacity limits, not query-size limits.
// Ordinary ef=40/64 traversals are far smaller; large one-off searches should
// not leave their full candidate heaps or node marks in the pools.
const (
	vecHNSWScratchMaxBytes = 8 << 20
	vecVisitedMaxBytes     = 16 << 20
	// Sparse maps have implementation-dependent overhead. Keep only the
	// small traversals normally produced by the search and construction beams.
	vecVisitedSparseMaxWords = 16 << 10
)

var vecHNSWScratchPool = sync.Pool{
	New: func() any { return new(vecHNSWScratch) },
}

func acquireHNSWScratch() *vecHNSWScratch {
	return vecHNSWScratchPool.Get().(*vecHNSWScratch)
}

func releaseHNSWScratch(s *vecHNSWScratch) {
	s.resetForPool()
	vecHNSWScratchPool.Put(s)
}

func (s *vecHNSWScratch) resetForPool() {
	const rowBytes = uint64(unsafe.Sizeof(vecScoredRow{}))
	retained := uint64(cap(s.candidates))*rowBytes + uint64(cap(s.results))*rowBytes +
		uint64(cap(s.selected))*rowBytes + uint64(cap(s.pruneScored))*rowBytes + uint64(cap(s.pruneSelected))*rowBytes
	if retained > vecHNSWScratchMaxBytes {
		*s = vecHNSWScratch{}
		return
	}
	// These arrays contain only row numbers and scores, so shortening them is
	// sufficient; no pointer values need clearing.
	s.candidates = s.candidates[:0]
	s.results = s.results[:0]
	s.selected = s.selected[:0]
	s.pruneScored = s.pruneScored[:0]
	s.pruneSelected = s.pruneSelected[:0]
}

// vecVisitedSet marks the rows one HNSW layer traversal has already scored.
// Dense epoch marks make starting a traversal a single increment. Once that
// array would exceed the retention budget, a bitmap plus dirty-word list
// makes reset work proportional to the traversal. When even the bitmap
// would fill the pool budget, store only the words actually visited.
type vecVisitedSet struct {
	marks []uint32
	epoch uint32
	// A bitmap avoids allocating a full epoch array for very large corpora.
	// Record only words changed by a traversal, so reset remains proportional
	// to its visited nodes rather than the size of the corpus.
	words   []uint64
	touched []int
	sparse  map[int]uint64
	rows    int
}

var vecVisitedPool = sync.Pool{
	New: func() any { return new(vecVisitedSet) },
}

func acquireVisited(n int) *vecVisitedSet {
	v := vecVisitedPool.Get().(*vecVisitedSet)
	v.ensure(n)
	return v
}

func releaseVisited(v *vecVisitedSet) {
	v.resetForPool()
	vecVisitedPool.Put(v)
}

func (v *vecVisitedSet) resetForPool() {
	retained := uint64(cap(v.marks))*4 + uint64(cap(v.words))*8 +
		uint64(cap(v.touched))*uint64(unsafe.Sizeof(int(0)))
	if retained > vecVisitedMaxBytes || len(v.sparse) > vecVisitedSparseMaxWords {
		*v = vecVisitedSet{}
	}
}

// ensure makes rows [0, n) addressable. Growing within capacity is safe
// without clearing: marks beyond the old length were written in earlier
// epochs, and epochs only increase. Allocation grows with slack (like
// append's own doubling) because extendVecHNSWIndex, called once per
// single-row INSERT, asks for one more row on every call.
func (v *vecVisitedSet) ensure(n int) {
	if n > vecVisitedMaxBytes/4 {
		v.ensureBitmap(n)
		return
	}
	if v.words != nil || v.sparse != nil {
		*v = vecVisitedSet{}
	}
	if n <= len(v.marks) {
		return
	}
	if n <= cap(v.marks) {
		v.marks = v.marks[:n]
		return
	}
	capacity := min(n+n/2+64, vecVisitedMaxBytes/4)
	v.marks = make([]uint32, n, capacity)
	v.epoch = 0
}

func (v *vecVisitedSet) ensureBitmap(n int) {
	needed := (n-1)/64 + 1
	capacity := needed + needed/2 + 64
	// A bitmap that consumes the whole budget gets discarded on release
	// after just one visit, because the dirty-word list needs space too.
	if capacity >= vecVisitedMaxBytes/8 {
		v.ensureSparse(n)
		return
	}
	if v.sparse != nil {
		*v = vecVisitedSet{}
	}
	v.marks = nil
	v.epoch = 0
	if needed > len(v.words) {
		if needed <= cap(v.words) {
			v.words = v.words[:needed]
		} else {
			v.words = make([]uint64, needed, capacity)
			v.touched = v.touched[:0]
		}
	}
	v.rows = max(v.rows, n)
}

func (v *vecVisitedSet) ensureSparse(n int) {
	if v.sparse == nil {
		*v = vecVisitedSet{sparse: make(map[int]uint64)}
	}
	v.rows = n
}

// reset starts a new traversal in which every row reads as unvisited.
func (v *vecVisitedSet) reset() {
	if v.sparse != nil {
		// clear keeps map storage. Drop a wide traversal before a later,
		// smaller layer can hide its size from resetForPool.
		if len(v.sparse) > vecVisitedSparseMaxWords {
			v.sparse = make(map[int]uint64)
		} else {
			clear(v.sparse)
		}
		return
	}
	if v.words != nil {
		for _, word := range v.touched {
			v.words[word] = 0
		}
		v.touched = v.touched[:0]
		return
	}
	v.epoch++
	if v.epoch == 0 {
		clear(v.marks[:cap(v.marks)])
		v.epoch = 1
	}
}

// visit marks row and reports whether it was unvisited in this traversal.
func (v *vecVisitedSet) visit(row int) bool {
	if v.marks != nil {
		return v.visitDense(row)
	}
	return v.visitBitmap(row)
}

func (v *vecVisitedSet) visitDense(row int) bool {
	if uint(row) >= uint(len(v.marks)) || v.marks[row] == v.epoch {
		return false
	}
	v.marks[row] = v.epoch
	return true
}

func (v *vecVisitedSet) visitBitmap(row int) bool {
	if uint(row) >= uint(v.rows) {
		return false
	}
	word := row / 64
	mask := uint64(1) << uint(row%64)
	if v.sparse != nil {
		old := v.sparse[word]
		if old&mask != 0 {
			return false
		}
		v.sparse[word] = old | mask
		return true
	}
	old := v.words[word]
	if old&mask != 0 {
		return false
	}
	if old == 0 {
		v.touched = append(v.touched, word)
	}
	v.words[word] = old | mask
	return true
}

func normalizeVecIndexMode(mode string) string {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "flat", "exact", "scan":
		return vecIndexFlat
	case "ivf":
		return vecIndexIVF
	case "hnsw":
		return vecIndexHNSW
	default:
		return ""
	}
}

// vecSearchTopKWithIndex is the single choke point every index mode's
// search funnels through before a result ever reaches a caller. Internally,
// flat/IVF/HNSW all rank candidates using search.VectorRankingDistance (skipping
// l2's sqrt until it's actually needed); finalizeVecScoredRows converts the
// (at most k) surviving rows back to real distances exactly once here,
// rather than every candidate the scan/traversal considered paying for it.
func vecSearchTopKWithIndex(
	ctx context.Context,
	tenant string,
	table *storage.Table,
	colIdx int,
	args vecSearchArgs,
	queryNorm float64,
	cache vecSearchColumnCacheEntry,
) ([]vecScoredRow, error) {
	queryLen := len(args.queryVec)
	var rows []vecScoredRow
	var err error
	switch args.indexMode {
	case vecIndexIVF:
		var idx *vecIVFIndex
		idx, err = getVecIVFIndex(ctx, tenant, table, colIdx, args.metric, queryLen, cache)
		if err == nil {
			rows, err = idx.search(ctx, args.queryVec, queryNorm, args.k, cache)
		}
	case vecIndexHNSW:
		var idx *vecHNSWIndex
		idx, err = getVecHNSWIndex(ctx, tenant, table, colIdx, args.metric, queryLen, cache)
		if err == nil {
			rows, err = idx.search(ctx, args.queryVec, queryNorm, args.k, cache)
		}
	default:
		rows, err = vecSearchFlat(ctx, table.Rows, args.metric, args.queryVec, queryNorm, args.k, cache)
	}
	if err != nil {
		return nil, err
	}
	finalizeVecScoredRows(args.metric, rows)
	return rows, nil
}

// finalizeVecScoredRows converts every row's ranking-only distance (see
// search.VectorRankingDistance) into the real distance search.VectorDistance would have
// returned, in place. Cheap to call unconditionally: for every metric
// except l2 search.VectorFinalizeDistance is already a no-op, and rows is bounded
// to k (or fewer) entries regardless of how many candidates the scan or
// graph traversal that produced it considered.
func finalizeVecScoredRows(metric string, rows []vecScoredRow) {
	if metric != "l2" {
		return
	}
	for i := range rows {
		rows[i].distance = search.VectorFinalizeDistance(metric, rows[i].distance)
	}
}

func getVecIVFIndex(ctx context.Context, tenant string, table *storage.Table, colIdx int, metric string, dims int, cache vecSearchColumnCacheEntry) (*vecIVFIndex, error) {
	key := vecIndexCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: colIdx, metric: metric}

	// Lock-free fast path — see publishVecIVFCacheSnapshotLocked.
	if snap := vecIVFCacheSnapshot.Load(); snap != nil {
		if idx := (*snap)[key]; idx.matches(table, dims, &cache) {
			return idx, nil
		}
	}

	for {
		vecIVFCacheMu.RLock()
		if idx := vecIVFCache[key]; idx.matches(table, dims, &cache) {
			vecIVFCacheMu.RUnlock()
			return idx, nil
		}
		vecIVFCacheMu.RUnlock()

		vecIVFCacheMu.Lock()
		if idx := vecIVFCache[key]; idx.matches(table, dims, &cache) {
			vecIVFCacheMu.Unlock()
			return idx, nil
		}
		if call := vecIVFBuilds[key]; call != nil {
			vecIVFCacheMu.Unlock()
			if err := waitVecIndexBuild(ctx, call.done); err != nil {
				return nil, err
			}
			if call.index.matches(table, dims, &cache) {
				return call.index, nil
			}
			continue
		}
		call := &vecIVFBuildCall{done: make(chan struct{})}
		vecIVFBuilds[key] = call
		vecIVFCacheMu.Unlock()

		idx, err := buildVecIVFIndex(ctx, table, metric, dims, cache)
		if err == nil {
			idx.cacheBytes = vecIVFIndexBytes(key, idx)
		}

		vecIVFCacheMu.Lock()
		finishVecIVFBuildLocked(key, call, idx, &cache)
		vecIVFCacheMu.Unlock()
		return idx, err
	}
}

func finishVecIVFBuildLocked(key vecIndexCacheKey, call *vecIVFBuildCall, idx *vecIVFIndex, cache *vecSearchColumnCacheEntry) {
	if idx != nil && idx.matches(key.source, idx.dims, cache) {
		putVecIVFIndexLocked(key, idx, cache)
		call.index = idx
	}
	delete(vecIVFBuilds, key)
	close(call.done)
}

func putVecIVFIndexLocked(key vecIndexCacheKey, idx *vecIVFIndex, cache *vecSearchColumnCacheEntry) {
	prior := vecIVFCache[key]
	if idx.cacheBytes > vecIVFCacheMaxBytes {
		// Different dimensions can share the same key. Keep a prior index
		// that still serves its own dimension on the current column shape.
		if prior != nil && !prior.matches(key.source, prior.dims, cache) {
			deleteVecIVFIndexLocked(key, prior)
			publishVecIVFCacheSnapshotLocked()
		}
		return
	}
	if prior != nil {
		deleteVecIVFIndexLocked(key, prior)
	}
	trimVecIVFCacheLocked(vecIndexCacheMaxEntries-1, vecIVFCacheMaxBytes-idx.cacheBytes)
	vecIVFCache[key] = idx
	vecIVFCacheBytes += idx.cacheBytes
	publishVecIVFCacheSnapshotLocked()
}

func trimVecIVFCacheLocked(maxEntries int, maxBytes uint64) {
	if len(vecIVFCache) <= maxEntries && vecIVFCacheBytes <= maxBytes {
		return
	}
	for key, idx := range vecIVFCache {
		deleteVecIVFIndexLocked(key, idx)
		if len(vecIVFCache) <= maxEntries && vecIVFCacheBytes <= maxBytes {
			break
		}
	}
}

func deleteVecIVFIndexLocked(key vecIndexCacheKey, idx *vecIVFIndex) {
	delete(vecIVFCache, key)
	vecIVFCacheBytes -= idx.cacheBytes
}

// Charge the IVF-owned buffers and two map slots. The packed centroid and
// list slices partition their backing arenas without overlapping capacities.
// The table and vector column own their data independently of this index.
func vecIVFIndexBytes(key vecIndexCacheKey, idx *vecIVFIndex) uint64 {
	const mapSlots = 2 * uint64(unsafe.Sizeof(key)+unsafe.Sizeof(idx)+16)
	bytes := mapSlots + uint64(unsafe.Sizeof(*idx)) + uint64(len(key.tenant)) + uint64(len(key.table)) + uint64(len(key.metric))
	if idx.columnShape != nil {
		bytes += uint64(unsafe.Sizeof(vecColumnShapeCache{}))
	}
	bytes += uint64(cap(idx.centroids))*uint64(unsafe.Sizeof([]float64(nil))) + uint64(cap(idx.centroidNorms))*8
	bytes += uint64(cap(idx.labels))*uint64(unsafe.Sizeof(idx.labels[0])) + uint64(cap(idx.valid))*8
	bytes += uint64(cap(idx.cellCounts)) * uint64(unsafe.Sizeof(int(0)))
	bytes += uint64(cap(idx.lists)) * uint64(unsafe.Sizeof([]int(nil)))
	for _, centroid := range idx.centroids {
		bytes += uint64(cap(centroid)) * 8
	}
	for _, list := range idx.lists {
		bytes += uint64(cap(list)) * uint64(unsafe.Sizeof(int(0)))
	}
	return bytes
}

func buildVecIVFIndex(ctx context.Context, table *storage.Table, metric string, dims int, cache vecSearchColumnCacheEntry) (*vecIVFIndex, error) {
	rows, err := validVectorRows(ctx, cache, dims)
	if err != nil {
		return nil, err
	}
	nlist := chooseIVFListCount(rows.count)
	idx := &vecIVFIndex{table: table, version: table.Version, columnShape: cache.shape, metric: metric, dims: dims}
	if rows.count == 0 || nlist == 0 {
		return idx, nil
	}

	idx.centroids = seedIVFCentroids(rows, nlist, dims, cache)
	// Reuse the accumulation buffers across k-means iterations instead of
	// reallocating nlist*dims floats per pass.
	sums := make([]float64, nlist*dims)
	counts := make([]int, nlist)
	// Work in physical order when holes fit in a validity mask. For
	// sparse columns each training slot maps to an explicit physical ID.
	slots := rows.count
	if rows.valid != nil {
		slots = cache.rows
	}
	assignments := newIVFLabels(slots)
	converged := false
	// Resolve the metric and cache layout once for every training pass and
	// final assignment. Contiguous caches can index vectors directly.
	needNorm := metricNeedsNorms(metric)
	resolver := newVecRowResolver(&cache, needNorm)
	pruneL2 := metric == "l2" && dims >= ivfL2PruneMinDims && nlist >= ivfL2PruneMinCentroids
	workers := min(8, vecBuildWorkerCount(rows.count))
	boundedCentroids := false
	assign := func(i int, vec []float64, norm float64, prune bool) int {
		if prune {
			return nearestCentroidL2Pruned(vec, idx.centroids, int(assignments.at(i)))
		}
		if boundedCentroids && boundedCosineNorm(norm) {
			return nearestBoundedCosineCentroid(vec, norm, idx.centroids, idx.centroidNorms)
		}
		return nearestCentroid(metric, vec, norm, idx.centroids, idx.centroidNorms)
	}
	assignParallel := func(prune bool) error {
		return assignIVFCentroidsParallel(ctx, workers, slots, func(i int, scratch *[]float64) {
			if ivfRowPresent(rows.valid, i) {
				vec, norm, _ := resolver.transient(rows.physical(i), dims, scratch)
				assignments.set(i, assign(i, vec, norm, prune))
			}
		})
	}
	var serialScratch []float64
	for iter := 0; iter < vecIVFKMeansIters; iter++ {
		if err := checkCtx(ctx); err != nil {
			return nil, err
		}
		if iter == 0 {
			idx.centroidNorms = centroidNormsFor(metric, idx.centroids)
		} else if needNorm {
			fillCentroidNorms(idx.centroidNorms, idx.centroids)
		}
		boundedCentroids = needNorm && boundedIVFNorms(idx.centroidNorms)
		clear(sums)
		clear(counts)
		prune := pruneL2 && iter > 0
		if workers > 1 {
			if err := assignParallel(prune); err != nil {
				return nil, err
			}
		}
		// Parallel assignment already consumed the norms. Accumulation
		// only needs coordinates and should not recompute them.
		accumulator := resolver
		accumulator.needNorm = needNorm && workers == 1
		// Accumulate in physical row order regardless of the worker count.
		// Combining partial sums would change centroid rounding and training.
		for i := range slots {
			if i&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			if !ivfRowPresent(rows.valid, i) {
				continue
			}
			vec, norm, _ := accumulator.transient(rows.physical(i), dims, &serialScratch)
			if workers == 1 {
				assignments.set(i, assign(i, vec, norm, prune))
			}
			c := int(assignments.at(i))
			counts[c]++
			base := c * dims
			search.VectorAccumulate(sums[base:base+dims], vec)
		}
		converged = true
		for c := range idx.centroids {
			// A centroid can end up with zero assigned rows this iteration
			// (every row happened to be closer to some other centroid) —
			// a normal k-means edge case, more likely with unlucky seeding
			// or nlist close to the number of distinct clusters actually
			// present. Leave it at its previous position rather than
			// dividing by zero; it may pick up members in a later
			// iteration as other centroids move, or simply stay unused.
			if counts[c] == 0 {
				continue
			}
			inv := 1.0 / float64(counts[c])
			base := c * dims
			for d := 0; d < dims; d++ {
				next := sums[base+d] * inv
				if math.Float64bits(next) != math.Float64bits(idx.centroids[c][d]) {
					converged = false
				}
				idx.centroids[c][d] = next
			}
		}
		if converged {
			break
		}
	}

	fillCentroidNorms(idx.centroidNorms, idx.centroids)
	// A moving final centroid invalidates its pass's labels; reassign unless
	// the centroids stayed bit-identical. Convergence retains that pass's
	// counts too, so the packed-list sizes always match the captured labels.
	if !converged {
		boundedCentroids = needNorm && boundedIVFNorms(idx.centroidNorms)
		clear(counts)
		if workers > 1 {
			if err := assignParallel(pruneL2); err != nil {
				return nil, err
			}
		}
		for i := range slots {
			if i&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			if !ivfRowPresent(rows.valid, i) {
				continue
			}
			if workers == 1 {
				vec, norm, _ := resolver.transient(rows.physical(i), dims, &serialScratch)
				assignments.set(i, assign(i, vec, norm, pruneL2))
			}
			counts[assignments.at(i)]++
		}
	}
	// With one assignment per physical row the training labels already
	// encode the entire index. Sparse columns still need explicit row IDs.
	if rows.ids == nil && cache.rows >= ivfLargeRows {
		idx.labels = assignments
		idx.valid = rows.valid
		idx.cellCounts = counts
		return idx, nil
	}
	idx.lists = make([][]int, nlist)
	listRows := make([]int, rows.count)
	offset := 0
	for c, count := range counts {
		end := offset + count
		if count != 0 {
			idx.lists[c] = listRows[offset:end:end]
		}
		offset = end
		counts[c] = 0
	}
	for i := range rows.count {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		c := assignments.at(i)
		idx.lists[c][counts[c]] = rows.at(i)
		counts[c]++
	}
	return idx, nil
}

func assignIVFCentroidsParallel(ctx context.Context, workers, slots int, assign func(int, *[]float64)) error {
	var group sync.WaitGroup
	// Adjacent assignments share bytes. Split only between groups.
	chunk := ((slots+workers-1)/workers + 3) &^ 3
	for start := 0; start < slots; start += chunk {
		end := min(start+chunk, slots)
		run := func() {
			var scratch []float64
			for i := start; i < end; i++ {
				if (i-start)&1023 == 0 && checkCtx(ctx) != nil {
					return
				}
				assign(i, &scratch)
			}
		}
		if end == slots {
			run()
		} else {
			group.Go(run)
		}
	}
	group.Wait()
	return checkCtx(ctx)
}

func (idx *vecIVFIndex) search(ctx context.Context, query []float64, queryNorm float64, k int, cache vecSearchColumnCacheEntry) ([]vecScoredRow, error) {
	if len(idx.centroids) == 0 {
		return nil, nil
	}
	probes := chooseIVFNProbe(len(idx.centroids), k)
	// On large columns, cover at least half the cells for better recall.
	if cache.rows >= ivfLargeRows {
		probes = max(probes, len(idx.centroids)/2)
	}
	// Rank every centroid, not just the first `probes`. The probe budget is a
	// recall/latency trade, but it must not cap the result *count*: if the
	// probed lists between them hold fewer than k rows, the scan continues
	// down the ranking. Without that, VEC_SEARCH with an ivf index silently
	// returned fewer rows than asked for -- 7 of 10 on a 10-row table -- while
	// flat and hnsw returned k.
	// Only the nearest probes are normally consumed. Heapify all candidates
	// once, then pop them as needed instead of fully sorting every centroid.
	// Production indexes have at most 64 centroids. Their per-query frontier
	// fits on the stack; larger hand-built indexes keep the dynamic path.
	var centroidScratch [ivfMaxCells]vecScoredRow
	centroidHeap := vecMinScoredHeap(centroidScratch[:0])
	if len(idx.centroids) > len(centroidScratch) {
		centroidHeap = make(vecMinScoredHeap, 0, len(idx.centroids))
	}
	kind := vecMetricKind(idx.metric)
	for i, c := range idx.centroids {
		// Selecting which centroids to probe, not a value ever exposed to a
		// caller — ranking-only distance is enough (vecRowScorer uses the same
		// for rows).
		dist, ok := vecRankingDistanceKind(kind, c, query, idx.centroidNorms[i], queryNorm)
		if !ok {
			continue
		}
		centroidHeap = append(centroidHeap, vecScoredRow{rowIdx: i, distance: dist})
	}
	if len(centroidHeap) == 0 {
		return nil, nil
	}
	for i := len(centroidHeap)/2 - 1; i >= 0; i-- {
		vecMinHeapDown(centroidHeap, i)
	}

	scorer := newVecRowScorer(idx.metric, query, queryNorm, newVecRowResolver(&cache, metricNeedsNorms(idx.metric)))
	if idx.labels != nil {
		return idx.searchLabels(ctx, centroidHeap, probes, k, scorer)
	}
	capHint := min(k, cache.rowCount())
	if capHint > len(centroidScratch) {
		// A sparse vector column may index far fewer rows than the table
		// contains. Bound large reservations by the scorable probes, without
		// changing k or the point at which the search stops probing.
		remaining := capHint
		for _, c := range centroidHeap {
			remaining -= min(remaining, len(idx.lists[c.rowIdx]))
			if remaining == 0 {
				break
			}
		}
		capHint -= remaining
	}
	segmented := len(cache.segments) > 1 && cache.directScanSegments(0, cache.rows)
	resultHeap := newScoredHeap(k, capHint)
	probed := 0
	if cache.rows >= ivfLargeRows && k > 0 && k <= 256 && cache.direct != nil {
		// The first probes are mandatory. Split only these lists, then
		// resume the ordinary frontier if too few rows could be scored.
		probed = min(probes, len(centroidHeap))
		hits, err := idx.scoreIVFProbes(ctx, &centroidHeap, probed, k, scorer)
		if err != nil || len(hits) == k {
			return hits, err
		}
		for _, hit := range hits {
			pushTopK(resultHeap, hit.rowIdx, hit.distance, k)
		}
	}
	for ; len(centroidHeap) > 0; probed++ {
		// Past the probe budget, keep going only while short of k.
		if probed >= probes && resultHeap.Len() >= k {
			break
		}
		list := idx.popIVFList(&centroidHeap)
		if segmented {
			if err := scoreSegmentedIVFList(ctx, list, &scorer, resultHeap, k); err != nil {
				return nil, err
			}
			continue
		}
		for i, rowIdx := range list {
			if i&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			dist, ok := scorer.distance(rowIdx)
			if ok {
				pushTopK(resultHeap, rowIdx, dist, k)
			}
		}
	}
	return topKFromHeap(resultHeap, k), nil
}

const (
	ivfLargeRows = 1 << 16
	ivfMaxCells  = 1 << 6 // one six-bit assignment in ivfLabels
)

// Read selected cells in row order, even when many clusters overlap.
// The label stream is immutable and shared. Each worker owns its heap
// and decoder, and equal distances prefer the earlier physical row.
func (idx *vecIVFIndex) searchLabels(ctx context.Context, frontier vecMinScoredHeap, probes, k int, scorer vecRowScorer) ([]vecScoredRow, error) {
	var selected [ivfMaxCells]uint8
	// Include enough cells for large pages before scanning the labels.
	// Only unscorable rows can then require a second pass.
	candidates := 0
	for len(frontier) > 0 && (probes > 0 || candidates < k) {
		cell := vecMinHeapPop(&frontier).rowIdx
		selected[cell] = 1
		candidates += idx.cellCounts[cell]
		probes--
	}
	rowCount := scorer.rows.cache.rows
	workers := vecSearchWorkerCount(rowCount, len(scorer.query))
	hits, err := ragParallelVectorScan(rowCount, k, workers, func(start, end int) (vecScoredHeap, error) {
		cache := scorer.rows.cache
		if d := cache.direct; scorer.kind == vecMetricCosine && d != nil && d.ids == nil {
			selection := vecPackedSelection{labels: idx.labels, valid: idx.valid, selected: &selected}
			if h, handled, err := selection.scan(ctx, cache.table.Rows, d.col, start, end, k, scorer.query, scorer.queryNorm); handled {
				return h, err
			}
		}
		local := scorer
		h := newScoredHeap(k, end-start)
		for row := start; row < end; row++ {
			if (row-start)&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			if ivfRowPresent(idx.valid, row) && selected[idx.labels.at(row)] != 0 {
				if d, ok := local.distance(row); ok {
					pushAscendingVecTopK(h, row, d, k)
				}
			}
		}
		return *h, nil
	})
	if err != nil || len(hits) >= k || len(frontier) == 0 {
		return hits, err
	}

	// A short page must extend one centroid at a time, just like list
	// probing. Keep the existing hits eligible for replacement.
	h := newScoredHeap(k, rowCount)
	for _, hit := range hits {
		pushTopK(h, hit.rowIdx, hit.distance, k)
	}
	for len(frontier) > 0 && h.Len() < k {
		next := vecMinHeapPop(&frontier).rowIdx
		for row := range rowCount {
			if row&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			if ivfRowPresent(idx.valid, row) && int(idx.labels.at(row)) == next {
				if d, ok := scorer.distance(row); ok {
					pushTopK(h, row, d, k)
				}
			}
		}
	}
	return topKFromHeap(h, k), nil
}

func (idx *vecIVFIndex) popIVFList(frontier *vecMinScoredHeap) []int {
	return idx.lists[vecMinHeapPop(frontier).rowIdx]
}

// Partition the concatenated posting lists by row count without copying
// their IDs. List sizes can differ substantially on clustered embeddings.
func (idx *vecIVFIndex) scoreIVFProbes(ctx context.Context, frontier *vecMinScoredHeap, probes, k int, scorer vecRowScorer) ([]vecScoredRow, error) {
	lists := make([][]int, probes)
	count := 0
	for i := range lists {
		lists[i] = idx.popIVFList(frontier)
		count += len(lists[i])
	}
	if count == 0 {
		return nil, nil
	}
	workers := vecSearchWorkerCount(count, len(scorer.query))
	return ragParallelVectorScan(count, k, workers, func(start, end int) (vecScoredHeap, error) {
		local := scorer
		h := newScoredHeap(k, end-start)
		for _, list := range lists {
			for i := start; i < min(end, len(list)); i++ {
				if (i-start)&1023 == 0 {
					if err := checkCtx(ctx); err != nil {
						return nil, err
					}
				}
				row := list[i]
				if d, ok := local.distance(row); ok {
					pushTopK(h, row, d, k)
				}
			}
			if end <= len(list) {
				break
			}
			start = max(0, start-len(list))
			end -= len(list)
		}
		return *h, nil
	})
}

// IVF lists hold physical row IDs in order. Keep the last segment for the
// next row and look it up again only at segment boundaries. Only complete
// caches without UPDATE overrides can use this direct scan.
func scoreSegmentedIVFList(ctx context.Context, list []int, scorer *vecRowScorer, heap *vecScoredHeap, k int) error {
	cache := scorer.rows.cache
	var segment *vecColumnSegment
	for i, row := range list {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return err
			}
		}
		if segment == nil || uint(row-segment.start) >= uint(len(segment.vectors)) {
			segment = cache.segmentFor(row)
			if segment == nil {
				continue
			}
		}
		local := row - segment.start
		if !segment.valid[local] {
			continue
		}
		vector := segment.vectors[local]
		var norm float64
		if scorer.rows.needNorm {
			if cache.normsReady {
				norm = segment.norms[local]
			} else {
				norm = vectorL2Norm(vector)
			}
		}
		if distance, ok := vecRankingDistanceKind(scorer.kind, vector, scorer.query, norm, scorer.queryNorm); ok {
			pushTopK(heap, row, distance, k)
		}
	}
	return nil
}

func getVecHNSWIndex(ctx context.Context, tenant string, table *storage.Table, colIdx int, metric string, dims int, cache vecSearchColumnCacheEntry) (*vecHNSWIndex, error) {
	key := vecIndexCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: colIdx, metric: metric}

	for {
		vecHNSWCacheMu.RLock()
		idx := vecHNSWCache[key]
		vecHNSWCacheMu.RUnlock()
		if idx != nil && idx.table == table && idx.dims == dims && idx.versionMatches(table.Version) {
			return idx, nil
		}

		vecHNSWCacheMu.Lock()
		idx = vecHNSWCache[key]
		// A build in flight is looked at first: it holds idx.mu for writing while it
		// edits the graph, and waiting for that lock with the cache lock held would
		// stall the lookups of every other table.
		if call := vecHNSWBuilds[key]; call != nil {
			vecHNSWCacheMu.Unlock()
			if err := waitVecIndexBuild(ctx, call.done); err != nil {
				return nil, err
			}
			if idx := call.index; idx != nil && idx.table == table && idx.dims == dims && idx.versionMatches(table.Version) {
				return idx, nil
			}
			continue
		}
		if idx != nil && idx.table == table && idx.dims == dims && idx.versionMatches(table.Version) {
			vecHNSWCacheMu.Unlock()
			return idx, nil
		}

		call := &vecHNSWBuildCall{done: make(chan struct{})}
		vecHNSWBuilds[key] = call
		vecHNSWCacheMu.Unlock()
		return loadOrBuildVecHNSWIndex(ctx, key, call, idx, dims, cache)
	}
}

func loadOrBuildVecHNSWIndex(ctx context.Context, key vecIndexCacheKey, call *vecHNSWBuildCall, idx *vecHNSWIndex, dims int, cache vecSearchColumnCacheEntry) (*vecHNSWIndex, error) {
	table := key.source
	wasCached := idx != nil && idx.table == table
	// Validate the persisted topology outside the global lock. One
	// call handles hydration and any append replay needed to reach this version.
	if !wasCached {
		idx = loadPersistentVecHNSWIndex(table, key.colIdx, key.metric, dims, cache)
		if idx != nil {
			if idx.version == table.Version {
				finishVecHNSWBuild(key, call, idx, vecHNSWIndexBytes(key, idx), false, true)
				return idx, nil
			}
		}
	}

	updatedRows, canRefresh, canRestamp := vecHNSWRefreshRows(idx, table, key.colIdx, dims)
	if canExtendVecHNSWIndex(idx, table, dims) || canRefresh || canRestamp {
		return extendVecHNSWPass(ctx, key, call, idx, cache, updatedRows, canRefresh, canRestamp, wasCached)
	}

	// Follow small removals in place before falling back to fresh training.
	if changes, ok := vecHNSWRemovalChanges(idx, table, key.colIdx, dims); ok {
		if len(changes.Dead) == 0 {
			// The deleted rows were appended after the indexed prefix.
			return extendVecHNSWPass(ctx, key, call, idx, cache, changes.Updated, len(changes.Updated) > 0, len(changes.Updated) == 0, wasCached)
		}
		followed, err := followVecHNSWIndex(ctx, idx, table, cache, changes)
		if followed {
			idx.mu.RLock()
			hasDeltas := len(idx.deltaRows) != 0
			bytes := vecHNSWIndexBytes(key, idx)
			idx.mu.RUnlock()
			// Persist the new node numbers once all vectors are linked.
			if err == nil && !hasDeltas {
				persistVecHNSWIndex(table, key.colIdx, key.metric, idx)
			}
			finishVecHNSWBuild(key, call, idx, bytes, wasCached, err == nil)
			if err != nil {
				return nil, err
			}
			return idx, nil
		}
		// The failed follow invalidated the graph. Rebuild under the same call.
		vecHNSWCacheMu.Lock()
		if vecHNSWCache[key] == idx {
			deleteVecHNSWIndexLocked(key, idx)
		}
		vecHNSWCacheMu.Unlock()
	}

	newIdx, err := buildVecHNSWIndex(ctx, table, key.metric, dims, cache)
	if err != nil {
		finishVecHNSWBuild(key, call, nil, 0, false, false)
		return nil, err
	}
	snapshot := persistVecHNSWIndex(table, key.colIdx, key.metric, newIdx)
	if len(newIdx.levels) >= vecHNSWShareMinRows {
		// Still unpublished. Drop the mutable build arenas in favor of
		// the compact snapshot, whose adjacency lists have no spare slots.
		newIdx.levels, newIdx.neighbors = snapshot.Levels, snapshot.Neighbors
		newIdx.sharedRows, newIdx.packedTopology = len(snapshot.Levels), true
	}
	newIdx.initTopologyCharge()
	finishVecHNSWBuild(key, call, newIdx, vecHNSWIndexBytes(key, newIdx), false, true)
	return newIdx, nil
}

// extendVecHNSWPass grows idx over the rows appended since it was stamped,
// registers the rows whose vectors were updated as delta rows, stamps it current
// and settles the persisted topology. call is the build registered under key; it
// is released here. The caller has dropped the cache lock.
func extendVecHNSWPass(ctx context.Context, key vecIndexCacheKey, call *vecHNSWBuildCall, idx *vecHNSWIndex, cache vecSearchColumnCacheEntry, updatedRows []int, canRefresh, canRestamp, wasCached bool) (*vecHNSWIndex, error) {
	table := key.source
	idx.mu.Lock()
	err := extendVecHNSWIndex(ctx, idx, cache)
	restampFrom := -1
	if err == nil {
		if canRefresh {
			idx.addDeltaRows(updatedRows)
		}
		if canRestamp && len(idx.deltaRows) == 0 {
			restampFrom = idx.structVersion
		}
		idx.version = table.Version
		idx.structVersion = table.StructVersion()
	}
	hasDeltas := len(idx.deltaRows) != 0
	bytes := vecHNSWIndexBytes(key, idx)
	idx.mu.Unlock()
	if restampFrom >= 0 {
		// Keep the persisted topology usable: it is stamped with the
		// structVersion it was current at, and a reopen only accepts a
		// graph stamped with the table's present one.
		restampPersistedVecHNSW(table, key.colIdx, key.metric, restampFrom, table.StructVersion())
	}
	// A delta graph is correct at runtime because search merges deltaRows
	// exactly. Persisting only its stale topology would lose that merge
	// after reopen, so persistence resumes after the next compact rebuild.
	if err == nil && !hasDeltas {
		persistExtendedVecHNSWIndex(table, key.colIdx, key.metric, idx)
	}

	finishVecHNSWBuild(key, call, idx, bytes, wasCached, err == nil)
	if err != nil {
		return nil, err
	}
	return idx, nil
}

// A partially extended graph can stay cached for a retry, but only completed
// graphs can be shared directly with waiters. An in-place refresh doesn't
// reinsert a graph removed by a purge or eviction during the refresh.
func finishVecHNSWBuild(key vecIndexCacheKey, call *vecHNSWBuildCall, idx *vecHNSWIndex, bytes uint64, wasCached, completed bool) {
	vecHNSWCacheMu.Lock()
	if idx != nil && (!wasCached || vecHNSWCache[key] == idx) {
		putVecHNSWIndexLocked(key, idx, bytes)
	}
	if completed {
		call.index = idx
	}
	delete(vecHNSWBuilds, key)
	close(call.done)
	vecHNSWCacheMu.Unlock()
}

func putVecHNSWIndexLocked(key vecIndexCacheKey, idx *vecHNSWIndex, bytes uint64) {
	prior := vecHNSWCache[key]
	if bytes > vecHNSWCacheMaxBytes {
		if prior != nil && (prior == idx || !prior.versionMatches(key.source.Version)) {
			deleteVecHNSWIndexLocked(key, prior)
		}
		return
	}
	if prior != nil {
		deleteVecHNSWIndexLocked(key, prior)
	}
	trimVecHNSWCacheLocked(vecIndexCacheMaxEntries-1, vecHNSWCacheMaxBytes-bytes)
	vecHNSWCache[key] = idx
	idx.cacheBytes = bytes
	vecHNSWCacheBytes += bytes
}

func trimVecHNSWCacheLocked(maxEntries int, maxBytes uint64) {
	if len(vecHNSWCache) <= maxEntries && vecHNSWCacheBytes <= maxBytes {
		return
	}
	for key, idx := range vecHNSWCache {
		deleteVecHNSWIndexLocked(key, idx)
		if len(vecHNSWCache) <= maxEntries && vecHNSWCacheBytes <= maxBytes {
			break
		}
	}
}

func deleteVecHNSWIndexLocked(key vecIndexCacheKey, idx *vecHNSWIndex) {
	delete(vecHNSWCache, key)
	vecHNSWCacheBytes -= idx.cacheBytes
}

const (
	vecHNSWLinkBytes  = uint64(unsafe.Sizeof(int(0)))
	vecHNSWLayerBytes = uint64(unsafe.Sizeof([]int(nil)))
)

func vecHNSWNodeBytes(layers [][]int) uint64 {
	bytes := uint64(cap(layers)) * vecHNSWLayerBytes
	for _, links := range layers {
		bytes += uint64(cap(links)) * vecHNSWLinkBytes
	}
	return bytes
}

// Called for a newly built global graph before publication.
func (idx *vecHNSWIndex) initTopologyCharge() {
	idx.trackTopology = true
	for _, layers := range idx.neighbors {
		idx.topologyBytes += vecHNSWNodeBytes(layers)
	}
}

// The caller owns the graph or holds idx.mu. Outer capacities reflect even a
// canceled append that reserved more rows than it finished inserting.
func vecHNSWIndexBytes(key vecIndexCacheKey, idx *vecHNSWIndex) uint64 {
	const mapSlot = uint64(unsafe.Sizeof(key) + unsafe.Sizeof(idx) + 32)
	bytes := mapSlot + uint64(unsafe.Sizeof(*idx)) + uint64(len(key.tenant)) + uint64(len(key.table)) + uint64(len(key.metric))
	bytes += uint64(cap(idx.levels))*vecHNSWLinkBytes + uint64(cap(idx.neighbors))*uint64(unsafe.Sizeof([][]int(nil)))
	// Use the delta slice's capacity to include slack in the related map.
	bytes += uint64(cap(idx.deltaRows)) * (vecHNSWLinkBytes + 32)
	return bytes + idx.topologyBytes + uint64(cap(idx.privateNodes))*8
}

// versionMatches reports whether idx.version equals v, under idx.mu.
//
// idx.version is written by getVecHNSWIndex's extend path (idx.version =
// table.Version) under idx.mu.Lock() only — vecHNSWCacheMu is deliberately
// released before that write starts, so a slow extend doesn't stall lookups
// for other cache keys. A caller that instead read idx.version guarded only
// by vecHNSWCacheMu (as this and the two functions below used to) raced with
// that write: two different mutexes protecting the same memory is not
// synchronization. See canExtendVecHNSWIndex/vecHNSWRefreshRows for the same
// fix applied to idx.structVersion/idx.levels/idx.deltaRows/idx.deltaSet.
func (idx *vecHNSWIndex) versionMatches(v int) bool {
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.version == v
}

// canExtendVecHNSWIndex reports whether idx can grow in place to cover
// table's current rows instead of being rebuilt from scratch. This is safe
// exactly when table.StructVersion() has not moved since idx was last built
// or extended: that counter only advances on UPDATE, DELETE, or a schema
// change (see Table.noteStructuralChange), never on INSERT, so an unchanged
// value proves every row idx already indexes still holds exactly what it did
// then — the table can only have grown by appending. The row-count check is
// a second, independent guard against the same conclusion reached unsafely
// (e.g. a table rolled back to fewer rows than idx has already indexed,
// which would otherwise still show an unchanged StructVersion).
//
// idx.structVersion/idx.levels are read under idx.mu: extendVecHNSWIndex
// appends to idx.levels and bumps idx.structVersion under idx.mu.Lock() only
// (see versionMatches), so reading them under vecHNSWCacheMu alone — as this
// used to — is a data race whenever this runs concurrently with an extend of
// the same *vecHNSWIndex for a different cache key's lookup.
func canExtendVecHNSWIndex(idx *vecHNSWIndex, table *storage.Table, dims int) bool {
	if idx == nil || idx.table != table || idx.dims != dims {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	return idx.structVersion == table.StructVersion() && len(idx.levels) <= len(table.Rows)
}

// vecHNSWRefreshRows admits bounded UPDATE-only deltas. The graph topology stays
// intact while search reads the vector-column cache's row overrides, so the
// changed embeddings are immediately visible without rebuilding every edge.
// This is still ANN (topology may be less ideal after many moves); DELETE and
// schema changes are rejected by UpdatedRowsSince because row positions shift.
//
// Every read of idx's mutable fields below holds idx.mu (see versionMatches
// for why): table.UpdatedRowsSince between the two RLock sections touches
// only table, never idx, so it is safe to run without idx.mu held.
//
// Only an UPDATE of the indexed vector column (colIdx) counts. restamp reports
// that the table's structVersion moved solely through updates of other columns
// since idx was stamped: the graph is exactly as valid as before and only needs
// its stamps (and the rows appended in between) brought forward.
func vecHNSWRefreshRows(idx *vecHNSWIndex, table *storage.Table, colIdx, dims int) (rows []int, ok, restamp bool) {
	if idx == nil || idx.table != table || idx.dims != dims {
		return nil, false, false
	}
	idx.mu.RLock()
	levelsFit := len(idx.levels) <= len(table.Rows)
	structVersion := idx.structVersion
	idx.mu.RUnlock()
	if !levelsFit {
		return nil, false, false
	}

	rows, valid := table.UpdatedRowsSinceCols(structVersion, storage.ColumnBit(colIdx))
	if !valid {
		return nil, false, false
	}
	if len(rows) == 0 {
		return nil, false, structVersion != table.StructVersion()
	}

	idx.mu.RLock()
	defer idx.mu.RUnlock()
	unique := len(idx.deltaRows)
	for _, row := range rows {
		if _, exists := idx.deltaSet[row]; !exists {
			unique++
		}
	}
	limit := len(table.Rows) / 8
	if limit < 32 {
		limit = 32
	}
	if limit > 1024 {
		limit = 1024
	}
	if unique > limit {
		return nil, false, false
	}
	return rows, true, false
}

func (idx *vecHNSWIndex) addDeltaRows(rows []int) {
	if len(rows) == 0 {
		return
	}
	if idx.deltaSet == nil {
		idx.deltaSet = make(map[int]struct{}, len(rows))
	}
	for _, row := range rows {
		if _, exists := idx.deltaSet[row]; exists {
			continue
		}
		idx.deltaSet[row] = struct{}{}
		idx.deltaRows = append(idx.deltaRows, row)
	}
}

func buildVecHNSWIndex(ctx context.Context, table *storage.Table, metric string, dims int, cache vecSearchColumnCacheEntry) (*vecHNSWIndex, error) {
	idx := &vecHNSWIndex{
		table:         table,
		version:       table.Version,
		structVersion: table.StructVersion(),
		metric:        metric,
		dims:          dims,
		entry:         -1,
		maxLevel:      -1,
		levels:        make([]int, cache.rowCount()),
		neighbors:     make([][][]int, cache.rowCount()),
	}

	visited := acquireVisited(cache.rowCount())
	defer releaseVisited(visited)
	// The build loop is strictly sequential (single goroutine inserting one
	// row at a time), so a single scratch instance can be reused across all
	// insertions instead of round-tripping through the pool per row.
	scratch := acquireHNSWScratch()
	defer releaseHNSWScratch(scratch)
	build := cache.forGraphBuild(metric)
	// A large build publishes only its compact snapshot. Its temporary
	// layer headers can share arenas without pinning them after deletes.
	arena := hnswBuildArena{batchLayers: cache.rowCount() >= vecHNSWShareMinRows}
	for rowIdx := 0; rowIdx < cache.rowCount(); rowIdx++ {
		if rowIdx&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if !build.loadGraphRow(&cache, rowIdx, dims) {
			continue
		}
		idx.insertHNSWNodeWithArena(rowIdx, build, visited, scratch, &arena)
	}
	return idx, nil
}

// extendVecHNSWIndex grows an already-built HNSW graph in place by inserting
// every row appended to the table since idx was last built or extended,
// using insertHNSWNode — the exact same per-row insert logic
// buildVecHNSWIndex uses for a from-scratch build. The resulting graph is
// therefore structurally identical to one built from scratch on the same
// final data (same neighbor selection, same pruning, same entry-point
// evolution), not merely "a working graph".
//
// Callers must already have established, via canExtendVecHNSWIndex, that
// only appends — never an UPDATE, DELETE, or schema change — happened to
// the table since idx.version; this function does not re-check that and
// trusts idx's existing rows [0, len(idx.levels)) to still be exactly what
// they were.
//
// idx is the same object already published in vecHNSWCache, so the caller
// must hold idx.mu for writing for the duration of this call — a concurrent
// search() call may be reading idx through a reference obtained earlier.
//
// If ctx is cancelled partway through, idx.levels/idx.neighbors are
// truncated back to the last row fully inserted (every link created so far
// only ever points at rows below that point, since a node can only link to
// something already reachable in the graph) so idx is left in exactly the
// state a shorter, successful extend would have produced — never partially
// linked. idx.version/structVersion are left untouched on error, so the next
// getVecHNSWIndex call sees it as still eligible for (and resumes) an
// incremental extend from that point, rather than paying for a full rebuild.
func extendVecHNSWIndex(ctx context.Context, idx *vecHNSWIndex, cache vecSearchColumnCacheEntry) error {
	oldRows := len(idx.levels)
	newRows := cache.rowCount()
	if newRows <= oldRows {
		return nil
	}
	if idx.sharedRows == oldRows && oldRows != 0 && idx.privateNodes == nil {
		// Force fresh outer arrays even if the snapshot has spare capacity.
		// Only the reverse links touched below need private storage.
		idx.levels = idx.levels[:oldRows:oldRows]
		idx.neighbors = idx.neighbors[:oldRows:oldRows]
		idx.privateNodes = make([]uint64, (oldRows+63)/64)
	}
	idx.levels = append(idx.levels, make([]int, newRows-oldRows)...)
	idx.neighbors = append(idx.neighbors, make([][][]int, newRows-oldRows)...)

	// Sized to the final row count up front, exactly like buildVecHNSWIndex's
	// visited array, since traversal while inserting a new row can touch any
	// row already linked into the graph, old or newly inserted earlier in
	// this same call. Pooled (see acquireVisited/search) rather than a plain
	// make(): a from-scratch build pays one allocation for the whole build,
	// but every single-row INSERT that reaches this function would otherwise
	// pay a fresh O(existing rows) allocation of its own on every call — an
	// allocation cost that grows with table size defeating the entire point
	// of extending in place instead of rebuilding.
	visited := acquireVisited(newRows)
	defer releaseVisited(visited)
	scratch := acquireHNSWScratch()
	defer releaseHNSWScratch(scratch)
	for rowIdx := oldRows; rowIdx < newRows; rowIdx++ {
		if rowIdx&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				idx.levels = idx.levels[:rowIdx]
				idx.neighbors = idx.neighbors[:rowIdx]
				return err
			}
		}
		if !validCacheRow(cache, rowIdx, idx.dims) {
			continue
		}
		idx.insertHNSWNode(rowIdx, cache, visited, scratch)
	}
	return nil
}

// insertHNSWNode inserts rowIdx into idx's graph. It assumes idx.levels and
// idx.neighbors already have a slot allocated for every index up to rowIdx
// (as both buildVecHNSWIndex and extendVecHNSWIndex arrange before calling
// this), and that rows below rowIdx are already fully inserted. Shared by
// both, so a from-scratch build and an incremental extend grow the exact
// same graph structure via the exact same logic.
//
// This is Algorithm 1 of Malkov & Yashunin's HNSW paper: greedy descent to
// the node's own top layer, then an efConstruction-wide beam search per
// layer whose result is thinned by the neighbor-selection heuristic
// (selectHNSWNeighbors) before the node is linked in both directions.
func (idx *vecHNSWIndex) insertHNSWNode(rowIdx int, cache vecSearchColumnCacheEntry, visited *vecVisitedSet, scratch *vecHNSWScratch) {
	idx.insertHNSWNodeWithArena(rowIdx, cache, visited, scratch, nil)
}

const (
	vecHNSWSmallForward    = vecHNSWM / 4
	vecHNSWMediumForward   = vecHNSWM / 2
	vecHNSWLayerBatchSlots = 256
)

// hnswBuildArena is local to one unpublished graph. It keeps one released
// link buffer of each forward capacity for the next node. Batch layer headers
// only for temporary builds or graphs that never remove individual nodes.
type hnswBuildArena struct {
	batchLayers bool
	layers      [][]int
	freeForward [vecHNSWM + 1][]int
}

func (a *hnswBuildArena) nodeLayers(count int) [][]int {
	if a == nil || !a.batchLayers {
		return make([][]int, count)
	}
	if len(a.layers) < count {
		a.layers = make([][]int, vecHNSWLayerBatchSlots)
	}
	layers := a.layers[:count:count]
	a.layers = a.layers[count:]
	return layers
}

func (a *hnswBuildArena) forwardLinks(count, capacity int) []int {
	if a != nil {
		links := a.freeForward[capacity]
		if links != nil {
			a.freeForward[capacity] = nil
			return links[:count]
		}
	}
	return make([]int, count, capacity)
}

func (idx *vecHNSWIndex) insertHNSWNodeWithArena(rowIdx int, cache vecSearchColumnCacheEntry, visited *vecVisitedSet, scratch *vecHNSWScratch, arena *hnswBuildArena) {
	levelRow := rowIdx
	if idx.filteredCache != nil {
		// Preserve the original graph's deterministic levels and topology.
		levelRow = idx.filteredRows[rowIdx]
	}
	level := hnswLevel(levelRow)
	idx.levels[rowIdx] = level
	idx.neighbors[rowIdx] = arena.nodeLayers(level + 1)
	if idx.trackTopology {
		idx.topologyBytes += uint64(cap(idx.neighbors[rowIdx])) * vecHNSWLayerBytes
	}
	rows := newVecRowResolver(&cache, metricNeedsNorms(idx.metric))
	query, queryNorm, ok := rows.graphRow(rowIdx, vecHNSWM0)
	if !ok || (rows.needNorm && queryNorm == 0) {
		// A zero vector has no cosine distance to anything. Linking it would
		// only add dead edges, and making it the entry point would leave
		// every later insert and search unable to score its starting node.
		return
	}
	if idx.entry < 0 {
		idx.entry = rowIdx
		idx.maxLevel = level
		return
	}
	scorer := newVecRowScorer(idx.metric, query, queryNorm, rows)
	if d := cache.direct; d != nil && d.build != nil {
		scorer.scratch = d.build.scratch
		defer func() { d.build.scratch = scorer.scratch }()
	}
	current := idx.entry
	currentDist, ok := scorer.distance(current)
	if !ok {
		return
	}
	visited.reset()
	visited.visit(current)
	for layer := idx.maxLevel; layer > level; layer-- {
		current, currentDist = idx.greedyClosest(&scorer, current, currentDist, layer, visited)
	}
	for layer := min(level, idx.maxLevel); layer >= 0; layer-- {
		candidates := idx.searchLayer(&scorer, current, currentDist, vecHNSWEfConstruction, layer, vecHNSWEfConstruction, visited, scratch)
		if len(candidates) == 0 {
			continue
		}
		current, currentDist = candidates[0].rowIdx, candidates[0].distance
		selected := selectHNSWNeighbors(&scorer, candidates, vecHNSWM, &scratch.selected)
		// Start at the forward-link limit. Layer 0 grows to its higher
		// degree limit only if reverse links need the space. Pruning a
		// full list stages its extra candidate in scratch.
		capacity := vecHNSWM
		if arena != nil && len(candidates) >= vecHNSWM && len(selected) <= vecHNSWMediumForward {
			// A strongly clustered node can start with just a few neighbors.
			// Reserve the other slots only when reverse links need them.
			capacity = vecHNSWMediumForward
			if len(selected) <= vecHNSWSmallForward {
				capacity = vecHNSWSmallForward
			}
		}
		links := arena.forwardLinks(len(selected), capacity)
		for i, nb := range selected {
			links[i] = nb.rowIdx
		}
		idx.neighbors[rowIdx][layer] = links
		if idx.trackTopology {
			idx.topologyBytes += uint64(cap(links)) * vecHNSWLinkBytes
		}
		for _, nb := range selected {
			idx.addHNSWReverseLink(&scorer, nb.rowIdx, rowIdx, nb.distance, layer, scratch, arena)
		}
	}
	if level > idx.maxLevel {
		idx.entry = rowIdx
		idx.maxLevel = level
	}
}

// addHNSWReverseLink links from -> to on layer, where dist is their distance
// (every supported metric is symmetric, so the inserting node's distance to
// from is reused). A list already at its cap is re-thinned with the same
// heuristic that selected it, over its current members plus the new one.
func (idx *vecHNSWIndex) addHNSWReverseLink(s *vecRowScorer, from, to int, dist float64, layer int, scratch *vecHNSWScratch, arena *hnswBuildArena) {
	if from == to || !idx.hasLayer(from, layer) {
		return
	}
	if from < idx.sharedRows {
		idx.ownNode(from, layer)
	}
	nbs := idx.neighbors[from][layer]
	maxNeighbors := hnswMaxNeighbors(layer)
	if len(nbs) < maxNeighbors {
		var links []int
		if arena != nil && len(nbs) == cap(nbs) && cap(nbs) < vecHNSWM {
			links = arena.forwardLinks(len(nbs)+1, max(1, 2*cap(nbs)))
			copy(links, nbs)
			links[len(nbs)] = to
		} else {
			links = append(nbs, to)
		}
		idx.neighbors[from][layer] = links
		if capacity := cap(nbs); len(nbs) == capacity {
			if idx.trackTopology {
				if idx.packedTopology {
					// Detaching one list can leave the old packed arena live.
					capacity = 0
				}
				idx.topologyBytes += uint64(cap(links)-capacity) * vecHNSWLinkBytes
			} else if arena != nil && (capacity == vecHNSWSmallForward || capacity == vecHNSWMediumForward || capacity == vecHNSWM) {
				// A later forward list can reuse the replaced backing array.
				arena.freeForward[capacity] = nbs
			}
		}
		return
	}
	fromVec, fromNorm, ok := s.rows.graphRow(from, 0)
	if !ok {
		return
	}
	scored := append(scratch.pruneScored[:0], vecScoredRow{rowIdx: to, distance: dist})
	for _, nb := range nbs {
		d, ok := s.distanceBetween(fromVec, fromNorm, nb)
		if !ok {
			d = math.Inf(1)
		}
		scored = append(scored, vecScoredRow{rowIdx: nb, distance: d})
	}
	// At most maxNeighbors+1 rows: insertion sort beats sort.Slice here.
	for i := 1; i < len(scored); i++ {
		v := scored[i]
		j := i - 1
		for j >= 0 && vecScoredRowLess(v, scored[j]) {
			scored[j+1] = scored[j]
			j--
		}
		scored[j+1] = v
	}
	scratch.pruneScored = scored
	selected := selectHNSWNeighbors(s, scored, maxNeighbors, &scratch.pruneSelected)
	nbs = nbs[:0]
	for _, sr := range selected {
		nbs = append(nbs, sr.rowIdx)
	}
	idx.neighbors[from][layer] = nbs
}

// selectHNSWNeighbors is the neighbor-selection heuristic of the HNSW paper
// (Algorithm 4, as used by hnswlib and Faiss). candidates must be sorted
// nearest first. A candidate is kept only if it is closer to the base node
// than to every neighbor already kept, so a dense cluster contributes a few
// representatives instead of all limit slots. Keeping the plain nearest
// limit rows instead leaves clustered data as islands without edges between
// them, where search cannot leave the cluster it entered.
func selectHNSWNeighbors(s *vecRowScorer, candidates []vecScoredRow, limit int, buf *[]vecScoredRow) []vecScoredRow {
	if len(candidates) <= limit {
		return candidates
	}
	selected := (*buf)[:0]
	// Each accepted neighbor is compared with every later candidate. Keep its
	// resolved vector here instead of resolving the same row on every pair.
	var vectorBuf [vecHNSWM0][]float64
	var normBuf [vecHNSWM0]float64
	vectors, norms := vectorBuf[:0], normBuf[:0]
	if limit > len(vectorBuf) {
		vectors = make([][]float64, 0, limit)
		norms = make([]float64, 0, limit)
	}
	for _, c := range candidates {
		if len(selected) >= limit {
			break
		}
		vec, norm, ok := s.rows.graphRow(c.rowIdx, len(selected))
		if !ok {
			continue
		}
		keep := true
		for i := range selected {
			d, ok := vecRankingDistanceKind(s.kind, vectors[i], vec, norms[i], norm)
			if ok && d < c.distance {
				keep = false
				break
			}
		}
		if keep {
			selected = append(selected, c)
			vectors = append(vectors, vec)
			norms = append(norms, norm)
		}
	}
	*buf = selected
	return selected
}

func (idx *vecHNSWIndex) search(ctx context.Context, query []float64, queryNorm float64, k int, cache vecSearchColumnCacheEntry) ([]vecScoredRow, error) {
	// extendVecHNSWIndex can mutate this same, already-published object in
	// place (see getVecHNSWIndex); a plain full rebuild never touches an
	// object once published, so this read lock costs nothing extra in that
	// (still far more common) case beyond an uncontended RWMutex RLock.
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.entry < 0 {
		if len(idx.deltaRows) == 0 {
			return nil, nil
		}
		// No node can start a graph search, but rows UPDATEd since the build may hold
		// vectors the graph never linked (their rows were NULL, or the last node was
		// removed): only the exact scan finds them.
		return idx.searchFlat(ctx, query, queryNorm, k, cache)
	}
	// Each physical row contributes at most one hit. This request would
	// always fall back to a flat scan after traversing the graph.
	if k > cache.rowCount() {
		return idx.searchFlat(ctx, query, queryNorm, k, cache)
	}
	visited := acquireVisited(cache.rowCount())
	defer releaseVisited(visited)
	scratch := acquireHNSWScratch()
	defer releaseHNSWScratch(scratch)
	scorer := newVecRowScorer(idx.metric, query, queryNorm, newVecRowResolver(&cache, metricNeedsNorms(idx.metric)))
	ef := chooseHNSWEfSearch(k)
	candidates, err := idx.searchCandidates(ctx, &scorer, ef, k, visited, scratch)
	if err != nil {
		return nil, err
	}
	if len(idx.deltaRows) == 0 && len(candidates) >= k {
		// candidates is sorted nearest first and owned by scratch.
		return append([]vecScoredRow(nil), candidates[:k]...), nil
	}
	// A graph that found no row at all (its entry row cannot be scored) says nothing
	// about the table: with delta rows the merge below would answer from those alone,
	// so the exact scan answers instead.
	if len(idx.deltaRows) != 0 && len(candidates) > 0 {
		// Graph candidates are distinct and already scored against current
		// vectors. The best k graph rows suffice even after adding updates.
		// Reset visitation marks to record only those candidates, so updates
		// missed by the graph can still compete.
		visited.reset()
		resultHeap := newScoredHeap(k, len(candidates)+len(idx.deltaRows))
		for i := len(candidates) - 1; i >= 0; i-- {
			candidate := candidates[i]
			// Reversing nearest-first candidates produces a valid max heap.
			*resultHeap = append(*resultHeap, candidate)
			visited.visit(candidate.rowIdx)
		}
		for _, rowIdx := range idx.deltaRows {
			if !visited.visit(rowIdx) {
				continue
			}
			if distance, ok := scorer.distance(rowIdx); ok {
				pushTopK(resultHeap, rowIdx, distance, k)
			}
		}
		if resultHeap.Len() >= k {
			return topKFromHeap(resultHeap, k), nil
		}
	}
	return idx.searchFlat(ctx, query, queryNorm, k, cache)
}

func (idx *vecHNSWIndex) searchFlat(ctx context.Context, query []float64, queryNorm float64, k int, cache vecSearchColumnCacheEntry) ([]vecScoredRow, error) {
	distance := buildVecDistanceFunc(idx.metric, query, queryNorm)
	return vecSearchTopK(ctx, idx.table.Rows, idx.dims, k, cache, distance, metricNeedsNorms(idx.metric))
}

// searchCandidates descends greedily from the entry point to layer 1 and
// returns up to limit rows from layer 0's beam of width ef, sorted nearest
// first and owned by scratch. Shared by search and searchFiltered.
func (idx *vecHNSWIndex) searchCandidates(ctx context.Context, s *vecRowScorer, ef, limit int, visited *vecVisitedSet, scratch *vecHNSWScratch) ([]vecScoredRow, error) {
	current := idx.entry
	currentDist, ok := s.distance(current)
	if !ok {
		return nil, nil
	}
	visited.ensure(len(idx.neighbors))
	visited.reset()
	visited.visit(current)
	for layer := idx.maxLevel; layer > 0; layer-- {
		if err := checkCtx(ctx); err != nil {
			return nil, err
		}
		current, currentDist = idx.greedyClosest(s, current, currentDist, layer, visited)
	}
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	return idx.searchLayer(s, current, currentDist, ef, 0, limit, visited, scratch), nil
}

// greedyClosest walks layer from current to the nearest node reachable by
// strictly improving moves. This is searchLayer with ef == 1, minus the
// heaps. A previously scored node cannot improve on a later best node: the
// distance/row-ID ordering only improves. Share visited across greedy layers
// to avoid computing the same distance again; searchLayer resets it before
// the subsequent beam search, which must still explore those nodes.
func (idx *vecHNSWIndex) greedyClosest(s *vecRowScorer, current int, currentDist float64, layer int, visited *vecVisitedSet) (int, float64) {
	for changed := true; changed; {
		changed = false
		for _, nb := range idx.neighborLayer(current, layer) {
			// Keep the dense helper inlinable in this neighbor loop; the full
			// dense/bitmap dispatcher exceeds the compiler's inline budget.
			var fresh bool
			if visited.marks != nil {
				fresh = visited.visitDense(nb)
			} else {
				fresh = visited.visitBitmap(nb)
			}
			if !fresh {
				continue
			}
			d, ok := s.distance(nb)
			if ok && vecScoredRowLess(vecScoredRow{rowIdx: nb, distance: d}, vecScoredRow{rowIdx: current, distance: currentDist}) {
				current, currentDist, changed = nb, d, true
			}
		}
	}
	return current, currentDist
}

// searchLayer is the HNSW beam search (Algorithm 2). It explores layer with
// beam width ef and returns up to limit nearest rows. The returned slice
// aliases scratch.results and is valid until the next call with scratch.
func (idx *vecHNSWIndex) searchLayer(s *vecRowScorer, entry int, entryDist float64, ef, layer, limit int, visited *vecVisitedSet, scratch *vecHNSWScratch) []vecScoredRow {
	if entry < 0 || ef <= 0 || !idx.hasLayer(entry, layer) {
		return nil
	}
	visited.ensure(len(idx.neighbors))
	visited.reset()
	visited.visit(entry)
	candidates := scratch.candidates[:0]
	results := scratch.results[:0]
	start := vecScoredRow{rowIdx: entry, distance: entryDist}
	vecMinHeapPush(&candidates, start)
	vecScoredHeapPush(&results, start)
	var batch hnswPackedNeighbors
	packed := s.kind == vecMetricCosine && s.rows.cache.direct != nil && len(s.query)%16 == 0 && boundedCosineNorm(s.queryNorm)
	for len(candidates) > 0 {
		nearest := vecMinHeapPop(&candidates)
		// Stop once the closest unexpanded candidate is farther than the
		// worst result. A candidate that *is* the worst result must still be
		// expanded: with ef == 1 the start node is both, and stopping on it
		// would never move off the entry point.
		if len(results) >= ef && vecScoredRowLess(results[0], nearest) {
			break
		}
		links := idx.neighborLayer(nearest.rowIdx, layer)
		batched := packed && len(links) >= 8 && len(links) <= len(batch.ids)
		if batched {
			links = batch.score(s, links, visited)
		}
		for i, nb := range links {
			var d float64
			if batched {
				d = batch.distances[i]
			} else {
				var fresh bool
				if visited.marks != nil {
					fresh = visited.visitDense(nb)
				} else {
					fresh = visited.visitBitmap(nb)
				}
				if !fresh {
					continue
				}
				var ok bool
				d, ok = s.distance(nb)
				if !ok {
					continue
				}
			}
			cand := vecScoredRow{rowIdx: nb, distance: d}
			if len(results) < ef {
				vecMinHeapPush(&candidates, cand)
				vecScoredHeapPush(&results, cand)
			} else if vecScoredRowLess(cand, results[0]) {
				vecMinHeapPush(&candidates, cand)
				results[0] = cand
				vecScoredHeapDown(results, 0)
			}
		}
	}
	scratch.candidates = candidates
	scratch.results = results
	return rankHNSWResults(results, limit)
}

func rankHNSWResults(rows vecScoredHeap, limit int) []vecScoredRow {
	limit = min(limit, len(rows))
	if limit == 1 {
		// A max heap's minimum is among its leaves. Find it directly
		// without changing the heap or sorting the rest of the beam.
		best := len(rows) / 2
		for i := best + 1; i < len(rows); i++ {
			if vecScoredRowLess(rows[i], rows[best]) {
				best = i
			}
		}
		return rows[best : best+1]
	}
	if limit > 0 && limit <= len(rows)/2 {
		// Heapify once and extract only the best rows. Pop leaves each
		// extracted row in the tail, in reverse order.
		nearest := vecMinScoredHeap(rows)
		for parent := len(nearest)/2 - 1; parent >= 0; parent-- {
			vecMinHeapDown(nearest, parent)
		}
		for range limit {
			vecMinHeapPop(&nearest)
		}
		top := rows[len(nearest):]
		slices.Reverse(top)
		return top
	}
	sortVecResultHeap(rows)
	return rows[:limit]
}

func (idx *vecHNSWIndex) hasLayer(rowIdx, layer int) bool {
	return rowIdx >= 0 && rowIdx < len(idx.neighbors) && layer >= 0 && layer < len(idx.neighbors[rowIdx])
}

func (idx *vecHNSWIndex) neighborLayer(rowIdx, layer int) []int {
	if !idx.hasLayer(rowIdx, layer) {
		return nil
	}
	return idx.neighbors[rowIdx][layer]
}

// hnswMaxNeighbors is the degree cap per layer. Layer 0 holds every node and
// carries the final beam search, so it gets twice the links of the sparse
// upper layers, as in the HNSW paper and hnswlib.
func hnswMaxNeighbors(layer int) int {
	if layer == 0 {
		return vecHNSWM0
	}
	return vecHNSWM
}

// vecRowResolver is cache.resolveRow with a direct path for the common
// read-only corpus: one contiguous segment and no UPDATE overrides (see
// contiguousSegment). Graph traversal resolves one row per edge it follows,
// so skipping the overrides-map probe and the segment binary search there
// is measurable.
type vecRowResolver struct {
	cache    *vecSearchColumnCacheEntry
	seg      *vecColumnSegment
	needNorm bool
}

func newVecRowResolver(cache *vecSearchColumnCacheEntry, needNorm bool) vecRowResolver {
	r := vecRowResolver{cache: cache, needNorm: needNorm}
	if len(cache.overrides) == 0 && len(cache.segments) == 1 {
		seg := &cache.segments[0]
		if seg.start == 0 && len(seg.vectors) == cache.rows && len(seg.valid) == cache.rows &&
			(!cache.normsReady || len(seg.norms) == cache.rows) {
			r.seg = seg
		}
	}
	return r
}

func (r *vecRowResolver) resolve(row int) (vec []float64, norm float64, valid bool) {
	seg := r.seg
	if seg == nil {
		if r.cache.direct != nil {
			return r.cache.resolveDirect(row, r.needNorm)
		}
		return r.cache.resolveRow(row, r.needNorm)
	}
	if uint(row) >= uint(len(seg.vectors)) || !seg.valid[row] {
		return nil, 0, false
	}
	vec = seg.vectors[row]
	if !r.needNorm {
		return vec, 0, true
	}
	if r.cache.normsReady {
		return vec, seg.norms[row], true
	}
	return vec, vectorL2Norm(vec), true
}

const (
	vecMetricUnknown = iota
	vecMetricCosine
	vecMetricL2
	vecMetricManhattan
	vecMetricDot
)

func vecMetricKind(metric string) int {
	switch metric {
	case "cosine":
		return vecMetricCosine
	case "l2":
		return vecMetricL2
	case "manhattan":
		return vecMetricManhattan
	case "dot":
		return vecMetricDot
	default:
		return vecMetricUnknown
	}
}

// vecRowScorer computes ranking distances (search.VectorRankingDistance,
// argument order included, so values are bit-identical to the flat scan's)
// from one query to cached rows, for HNSW traversal and IVF list scans, with
// the metric resolved once instead of per row. A NaN distance counts as
// unscorable, as it does in pushTopK.
type vecRowScorer struct {
	rows      vecRowResolver
	kind      int
	query     []float64
	queryNorm float64
	scratch   []float64
}

func newVecRowScorer(metric string, query []float64, queryNorm float64, rows vecRowResolver) vecRowScorer {
	return vecRowScorer{rows: rows, kind: vecMetricKind(metric), query: query, queryNorm: queryNorm}
}

// A transient vector is valid only until the next decode into scratch.
// Scorers and IVF training workers each own a separate buffer.
func (r *vecRowResolver) transient(row, dims int, scratch *[]float64) ([]float64, float64, bool) {
	if r.cache.direct != nil {
		return r.cache.resolveDirectInto(row, r.needNorm, dims, scratch)
	}
	return r.resolve(row)
}

func (s *vecRowScorer) distance(row int) (float64, bool) {
	return s.distanceBetween(s.query, s.queryNorm, row)
}

// distanceBetween scores row against another row's already-resolved vector.
func (s *vecRowScorer) distanceBetween(vec []float64, norm float64, row int) (float64, bool) {
	if d := s.rows.cache.direct; d != nil && d.build != nil {
		if data := d.build.blobs[row]; data != nil {
			if s.kind == vecMetricCosine {
				return search.PackedCosineDistance(data, vec, norm, &s.scratch)
			}
			if len(s.scratch) != len(vec) {
				s.scratch = make([]float64, len(vec))
			}
			search.WidenPackedVector(s.scratch, data)
			return vecRankingDistanceKind(s.kind, s.scratch, vec, 0, 0)
		}
	}
	if s.kind == vecMetricCosine && s.rows.cache.direct != nil && s.rows.needNorm {
		cell := s.rows.cache.directCell(row)
		if data, ok := cell.([]byte); ok {
			return search.PackedCosineDistance(data, vec, norm, &s.scratch)
		}
		other, ok := vecRowValue(cell)
		if !ok || len(other) != len(vec) {
			return 0, false
		}
		return vecCosineRankingDistance(other, vec, vectorL2Norm(other), norm)
	}
	other, otherNorm, ok := s.rows.transient(row, len(vec), &s.scratch)
	if !ok {
		return 0, false
	}
	return vecRankingDistanceKind(s.kind, other, vec, otherNorm, norm)
}

func vecRankingDistanceKind(kind int, a, b []float64, normA, normB float64) (float64, bool) {
	if len(a) != len(b) {
		return 0, false
	}
	var d float64
	switch kind {
	case vecMetricCosine:
		similarity, ok := search.VectorCosineWithNormsEqualLength(a, b, normA, normB)
		if !ok {
			return 0, false
		}
		d = 1.0 - similarity
	case vecMetricL2:
		d = search.VectorL2Squared(a, b)
	case vecMetricManhattan:
		d = search.VectorL1Distance(a, b)
	case vecMetricDot:
		d = -search.VectorDot(a, b)
	default:
		return 0, false
	}
	if d != d {
		return 0, false
	}
	return d, true
}

// Dense columns need no ID storage. For large columns with a few missing
// or differently sized embeddings use a validity bit per physical row.
type ivfTrainingRows struct {
	count int
	ids   []int
	valid []uint64
}

func (rows ivfTrainingRows) at(i int) int {
	if rows.valid != nil {
		return ivfRowByRank(rows.valid, i)
	}
	return rows.physical(i)
}

func (rows ivfTrainingRows) physical(i int) int {
	if rows.ids == nil {
		return i
	}
	return rows.ids[i]
}

func validVectorRows(ctx context.Context, cache vecSearchColumnCacheEntry, dims int) (ivfTrainingRows, error) {
	if cache.rows == 0 {
		return ivfTrainingRows{}, nil
	}
	packed := cache.directScanSegments(0, cache.rows)
	// Count first. A sparse column only needs space for matching IDs and
	// the dense case avoids both the second pass and the allocation.
	resolver := newVecRowResolver(&cache, false)
	collect := func(ids []int, mask []uint64) (int, error) {
		n := 0
		if packed {
			for _, segment := range cache.segments {
				if err := checkCtx(ctx); err != nil {
					return 0, err
				}
				for row, valid := range segment.valid {
					if valid && len(segment.vectors[row]) == dims {
						if ids != nil {
							ids[n] = segment.start + row
						} else if mask != nil {
							p := segment.start + row
							mask[p/64] |= 1 << (p & 63)
						}
						n++
					}
				}
			}
			return n, nil
		}
		for row := 0; row < cache.rows; row++ {
			if row&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return 0, err
				}
			}
			var valid bool
			if cache.direct != nil {
				valid = cache.validDirectRow(row, dims)
			} else {
				v, _, ok := resolver.resolve(row)
				valid = ok && len(v) == dims
			}
			if valid {
				if ids != nil {
					ids[n] = row
				} else if mask != nil {
					mask[row/64] |= 1 << (row & 63)
				}
				n++
			}
		}
		return n, nil
	}
	count, err := collect(nil, nil)
	if err != nil || count == 0 || count == cache.rows {
		return ivfTrainingRows{count: count}, err
	}
	rows := ivfTrainingRows{count: count}
	// Very sparse columns should not walk all the empty slots per probe.
	if cache.rows >= ivfLargeRows && count >= cache.rows/2 {
		rows.valid = make([]uint64, (cache.rows+63)/64)
	} else {
		rows.ids = make([]int, count)
	}
	if _, err := collect(rows.ids, rows.valid); err != nil {
		return ivfTrainingRows{}, err
	}
	return rows, nil
}

func validCacheRow(cache vecSearchColumnCacheEntry, rowIdx int, dims int) bool {
	if cache.direct != nil {
		return cache.validDirectRow(rowIdx, dims)
	}
	if rowIdx < 0 || rowIdx >= cache.rowCount() {
		return false
	}
	vector, _, valid := cache.resolveRow(rowIdx, false)
	return valid && len(vector) == dims
}

// metricNeedsNorms reports whether the metric consumes vector norms.
// Only cosine does; computing norms for l2/manhattan/dot would double the
// per-row work in index build and search paths.
func metricNeedsNorms(metric string) bool {
	return metric == "cosine"
}

func centroidNorms(centroids [][]float64) []float64 {
	norms := make([]float64, len(centroids))
	fillCentroidNorms(norms, centroids)
	return norms
}

func fillCentroidNorms(norms []float64, centroids [][]float64) {
	for i, c := range centroids {
		norms[i] = vectorL2Norm(c)
	}
}

// centroidNormsFor is centroidNorms gated by metricNeedsNorms: idx.centroidNorms
// is indexed unconditionally by nearestCentroid/search (idx.centroidNorms[i]),
// so it must always have one entry per centroid, but only cosine ever reads
// the values — l2/manhattan/dot ignore normA/normB entirely (search.VectorDistance).
// Returning a zero-filled slice of the same length for those metrics skips
// vectorL2Norm's sqrt per centroid per k-means iteration for no behavior
// change, mirroring vecRowResolver's same gating for per-row norms.
func centroidNormsFor(metric string, centroids [][]float64) []float64 {
	if !metricNeedsNorms(metric) {
		return make([]float64, len(centroids))
	}
	return centroidNorms(centroids)
}

// nearestCentroid only ever returns an index, never the distance itself, so
// it uses the cheaper ranking-only distance (see search.VectorRankingDistance).
func nearestCentroid(metric string, vec []float64, vecNorm float64, centroids [][]float64, norms []float64) int {
	if metric == "l2" {
		return nearestCentroidL2(vec, centroids)
	}
	kind := vecMetricKind(metric)
	best := 0
	bestDist := math.MaxFloat64
	for i, c := range centroids {
		dist, ok := vecRankingDistanceKind(kind, c, vec, norms[i], vecNorm)
		if !ok {
			continue
		}
		if dist < bestDist {
			best = i
			bestDist = dist
		}
	}
	return best
}

// Squared L2 needs neither norms nor metric dispatch inside the k-means loop.
func nearestCentroidL2(vec []float64, centroids [][]float64) int {
	best := 0
	bestDist := math.MaxFloat64
	for i, centroid := range centroids {
		if len(centroid) != len(vec) {
			continue
		}
		if distance := search.VectorL2Squared(centroid, vec); distance < bestDist {
			best, bestDist = i, distance
		}
	}
	return best
}

func chooseIVFListCount(rows int) int {
	if rows <= 0 {
		return 0
	}
	nlist := int(math.Sqrt(float64(rows)) / 2)
	if nlist < 4 {
		nlist = min(rows, 4)
	}
	return min(nlist, ivfMaxCells)
}

func chooseIVFNProbe(nlist, k int) int {
	nprobe := int(math.Sqrt(float64(nlist))) + k/32
	if nprobe < 2 {
		nprobe = 2
	}
	if nprobe > 16 {
		nprobe = 16
	}
	if nprobe > nlist {
		nprobe = nlist
	}
	return nprobe
}

func hnswLevel(rowIdx int) int {
	x := uint64(rowIdx+1) * 11400714819323198485
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	level := 0
	for level < vecHNSWMaxLevel && x&0x7 < 1 {
		level++
		x >>= 3
	}
	return level
}

// chooseHNSWEfSearch picks the graph-search beam width (ef) for a
// requested top-k: k itself, but at least vecHNSWEfSearchMin so small k
// still gets a useful exploration budget (a floor of 16 lost measurable
// recall at k=10 on clustered corpora, for little latency saved).
//
// There is deliberately no ceiling. searchLayer returns at most ef rows, so
// an ef below k would leave search() short of k results on every call and
// send it to the full flat-scan fallback — paying for the graph traversal
// *and* the scan, with the index providing no benefit for top-100/200
// reranking queries.
func chooseHNSWEfSearch(k int) int {
	return max(k, vecHNSWEfSearchMin)
}
