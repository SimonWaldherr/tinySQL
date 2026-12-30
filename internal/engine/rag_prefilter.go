package engine

// Retrieval pre-filters for the RAG table-valued functions.
//
// A SQL WHERE following a table-valued retrieval function is necessarily a
// post-filter: the function has already selected its candidate slots. That is
// fine for presentation, but it is the wrong place for tenant/ACL boundaries
// and loses recall whenever disallowed rows consume a top-k slot. The public
// `pre_filter` options below are deliberately separate from WHERE and are
// applied before vector, FTS, and RRF ranking.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ragPreFilterOptions is the explicit, before-ranking restriction accepted by
// RAG_SEARCH/HYBRID_SEARCH and the *_FILTERED table functions.
//
// allowed_row_ids contains stable values from id_column (or the source table's
// single-column PRIMARY KEY when id_column is omitted). It intentionally does
// not expose physical row offsets: offsets can move after DELETE and must never
// become an application authorization token. equals is an AND of equality
// metadata predicates. Both restrictions may be combined and are intersected.
//
// Values are JSON values and are coerced to their target column's type before
// matching/index lookup, so {"tenant_id": 42} correctly reaches an INT
// tenant_id column rather than looking up float64(42) in a typed index.
type ragPreFilterOptions struct {
	IDColumn      string         `json:"id_column"`
	AllowedRowIDs []any          `json:"allowed_row_ids"`
	Equals        map[string]any `json:"equals"`
	// Spatial restricts georeferenced documents before vector and lexical ranking.
	Spatial *ragSpatialFilterOptions `json:"spatial"`

	// Set only for immutable options published by the JSON options cache.
	cacheSpec ragPreFilterCacheSpec
}

// BBox matches overlapping geometry extents. Radius and Polygon match
// centroids. Only one of the three spatial selectors may be supplied.
type ragSpatialFilterOptions struct {
	GeometryColumn string          `json:"geometry_column"`
	BBox           []float64       `json:"bbox"`
	Center         []float64       `json:"center"`
	RadiusMeters   float64         `json:"radius_meters"`
	Polygon        json.RawMessage `json:"polygon,omitempty"`
}

// ragRowFilter is an immutable, sorted physical-row set shared by the vector
// and FTS branches of one retrieval. Keeping the set as row IDs avoids copying
// source rows before final materialization and lets FTS intersect it directly
// with postings lists.
type ragRowFilter struct {
	rows []int

	// rows32Once/rows32 lazily memoize rows as []int32, for
	// ragIntersectFTSCandidates' unrestricted case, which otherwise copied
	// this same, already-immutable content into a fresh []int32 on every
	// call. *ragRowFilter is cached and shared across many requests from one
	// principal (ragRowFilterCache below), so this memoizes once per filter
	// object, not once per query — content is always exactly int32(r) for
	// each r in rows, in rows' own order, so it is safe for every caller to
	// share the same computed slice. sync.Once is the standard safe-
	// publication pattern for lazy state shared across goroutines: it is not
	// a cache keyed by re-derived data (no hashing, no marshaling), just one
	// memoized field on the one object that already *is* the authorized set.
	rows32Once  sync.Once
	rows32      []int32
	vectorNorms atomic.Pointer[ragFilteredVectorNormMemo]
	cacheSpec   ragPreFilterCacheSpec
	cacheBytes  uint64
	cacheState  atomic.Uint32
}

func (f *ragRowFilter) empty() bool { return f != nil && len(f.rows) == 0 }

type ragFilterDependentCache uint32

const (
	ragFilterDetached ragFilterDependentCache = 1 << iota
	ragFTSPlanFilterDependent
	ragFTSStatsFilterDependent
	ragColdFTSFilterDependent
	ragContextFilterDependent
	ragANNFilterDependent
)

func (filter *ragRowFilter) mayRetain() bool {
	return filter == nil || ragFilterDependentCache(filter.cacheState.Load())&ragFilterDetached == 0
}

// Hold the destination cache lock while registering and publishing. An
// eviction that sees the registration will acquire that lock before purging.
func (filter *ragRowFilter) mayRetainIn(cache ragFilterDependentCache) bool {
	if filter == nil {
		return true
	}
	for {
		state := ragFilterDependentCache(filter.cacheState.Load())
		if state&ragFilterDetached != 0 {
			return false
		}
		if state&cache != 0 || filter.cacheState.CompareAndSwap(uint32(state), uint32(state|cache)) {
			return true
		}
	}
}

// int32Rows returns rows as []int32, computed once and reused across every
// caller sharing this filter.
func (f *ragRowFilter) int32Rows() []int32 {
	f.rows32Once.Do(func() {
		out := make([]int32, len(f.rows))
		for i, r := range f.rows {
			out[i] = int32(r)
		}
		f.rows32 = out
	})
	return f.rows32
}

// The resolved authorization subset is commonly stable across many requests
// from one principal. Cache the immutable row-ID set by table version and a
// canonical options representation, just as FTS caches a prepared query plan.
// This keeps an indexed tenant filter from allocating/scanning its matching
// rows on every natural-language query.
const (
	ragRowFilterCacheMaxEntries   = 256
	ragRowFilterCacheDefaultBytes = 32 << 20
)

type ragRowFilterCacheKey struct {
	table   *storage.Table
	version int
	ragPreFilterCacheSpec
}

type ragPreFilterCacheSpec struct {
	canonical   string
	polygonSpec [sha256.Size]byte
}

var (
	ragRowFilterCacheMu       sync.RWMutex
	ragRowFilterCache         = make(map[ragRowFilterCacheKey]*ragRowFilter)
	ragRowFilterCacheBytes    uint64
	ragRowFilterCacheMaxBytes = retrievalCacheLimit("TINYSQL_RAG_CACHE_FILTER_BYTES", ragRowFilterCacheDefaultBytes)
)

type ragEqualityPredicate struct {
	column string
	pos    int
	value  any
}

const (
	ragOptionsCacheMaxEntries = 64
	ragOptionsCacheMaxBytes   = 1024 // bytes per JSON options string
)

var ragOptionsCache = struct {
	sync.RWMutex
	entries map[string]ragSearchOptions
}{entries: make(map[string]ragSearchOptions)}

// ragParseSearchOptions decodes the JSON option object shared by RAG_SEARCH,
// HYBRID_SEARCH, and standalone filtered retrievers. Short, successfully
// decoded options are shared across queries. Callers may change fields in
// their returned copy but must treat referenced maps, slices and pointers
// as read-only.
func ragParseSearchOptions(raw string) (ragSearchOptions, error) {
	if strings.TrimSpace(raw) == "" {
		return ragSearchOptions{}, nil
	}
	if len(raw) > ragOptionsCacheMaxBytes {
		return ragDecodeSearchOptions(raw)
	}
	ragOptionsCache.RLock()
	options, found := ragOptionsCache.entries[raw]
	ragOptionsCache.RUnlock()
	if found {
		return options, nil
	}
	options, err := ragDecodeSearchOptions(raw)
	if err != nil {
		return options, err
	}
	if options.PreFilter != nil {
		options.PreFilter.cacheSpec, _ = ragPreFilterCacheSpecFor(options.PreFilter)
	}
	ragOptionsCache.Lock()
	defer ragOptionsCache.Unlock()
	if existing, found := ragOptionsCache.entries[raw]; found {
		return existing, nil
	}
	evictOverCap(ragOptionsCache.entries, ragOptionsCacheMaxEntries)
	// A literal may be a substring of a much larger SQL statement.
	ragOptionsCache.entries[strings.Clone(raw)] = options
	return options, nil
}

func ragDecodeSearchOptions(raw string) (ragSearchOptions, error) {
	var opts ragSearchOptions
	decoder := json.NewDecoder(strings.NewReader(raw))
	// Authorization IDs are often 64-bit database IDs. json.Unmarshal turns
	// numbers inside []any/map[string]any into float64 and would silently round
	// values above 2^53; preserve them until the target column's type is known.
	decoder.UseNumber()
	if err := decoder.Decode(&opts); err != nil {
		return opts, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return opts, fmt.Errorf("multiple JSON values")
		}
		return opts, err
	}
	// Every JSON null contains these exact bytes. A match inside a string
	// is harmless: only the presence check below decides what to reject.
	if !strings.Contains(raw, "null") {
		return opts, nil
	}
	// A missing pre_filter keeps RAG_SEARCH's legacy unrestricted behavior,
	// but an explicitly supplied null must never silently turn an intended ACL
	// boundary into that unrestricted search. The struct decoder represents both
	// cases as a nil pointer, so inspect the original object for field presence.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return opts, err
	}
	for name, value := range fields {
		if !strings.EqualFold(name, "pre_filter") {
			continue
		}
		if strings.TrimSpace(string(value)) == "null" {
			return opts, fmt.Errorf("pre_filter must not be null")
		}
		// An explicit NULL ID list must not silently remove that part of an
		// ACL when an independent equals/spatial restriction is also present.
		// RawMessage distinguishes it from an omitted list; [] remains deny-all.
		var presence struct {
			AllowedRowIDs json.RawMessage `json:"allowed_row_ids"`
		}
		if err := json.Unmarshal(value, &presence); err != nil {
			return opts, err
		}
		if strings.TrimSpace(string(presence.AllowedRowIDs)) == "null" {
			return opts, fmt.Errorf("pre_filter.allowed_row_ids must not be null")
		}
	}
	return opts, nil
}

func ragGetSourceTable(env ExecEnv, tableName string) (*storage.Table, string, error) {
	tenant := env.tenant
	if tenant == "" {
		tenant = "default"
	}
	table, err := env.db.Get(tenant, tableName)
	if err != nil {
		return nil, tenant, err
	}
	return table, tenant, nil
}

// ragBuildRowFilter resolves a public pre_filter to physical source-row IDs.
// nil means no restriction; an allocated filter with zero rows means the
// caller explicitly authorized no rows and must return no hits.
func ragBuildRowFilter(table *storage.Table, opts *ragPreFilterOptions) (*ragRowFilter, error) {
	return ragBuildRowFilterContext(context.Background(), "default", table, opts)
}

func validateRAGPreFilter(opts *ragPreFilterOptions) error {
	if opts.AllowedRowIDs == nil && len(opts.Equals) == 0 && opts.Spatial == nil {
		// Treating an empty object as an unrestricted search would be an
		// especially dangerous foot-gun for the dedicated *_FILTERED APIs:
		// callers could believe they installed an ACL boundary while returning
		// every row. An explicit empty allowed_row_ids array is still valid and
		// deliberately means deny all.
		return fmt.Errorf("pre_filter requires allowed_row_ids, an equals predicate, or a spatial filter")
	}
	if opts.AllowedRowIDs == nil && strings.TrimSpace(opts.IDColumn) != "" {
		return fmt.Errorf("pre_filter.id_column requires allowed_row_ids")
	}
	return nil
}

func ragAllowedIDValues(table *storage.Table, opts *ragPreFilterOptions) (string, int, []any, error) {
	column, pos, err := ragAllowedIDColumn(table, opts.IDColumn)
	if err != nil {
		return "", 0, nil, err
	}
	values := make([]any, 0, len(opts.AllowedRowIDs))
	for _, raw := range opts.AllowedRowIDs {
		if raw == nil {
			return "", 0, nil, fmt.Errorf("pre_filter.allowed_row_ids must not contain null")
		}
		value, err := ragCoercePreFilterValue(raw, table.Cols[pos])
		if err != nil {
			return "", 0, nil, fmt.Errorf("pre_filter.allowed_row_ids for %q: %w", column, err)
		}
		values = append(values, value)
	}
	return column, pos, values, nil
}

// ragBuildRowFilterContext is the serving-path form. It reuses the tenant's
// lazy spatial grid and allows cancellation while a concurrent cold build is
// in progress; the wrapper above keeps focused unit tests source-compatible.
func ragBuildRowFilterContext(ctx context.Context, tenant string, table *storage.Table, opts *ragPreFilterOptions) (*ragRowFilter, error) {
	if opts == nil {
		return nil, nil
	}
	if err := validateRAGPreFilter(opts); err != nil {
		return nil, err
	}
	key, cacheable := ragRowFilterCacheKeyFor(table, opts)
	if cacheable {
		ragRowFilterCacheMu.RLock()
		cached := ragRowFilterCache[key]
		ragRowFilterCacheMu.RUnlock()
		if cached != nil {
			return cached, nil
		}
	}

	var selected []int
	hasSelection := false
	if opts.AllowedRowIDs != nil {
		column, pos, values, err := ragAllowedIDValues(table, opts)
		if err != nil {
			return nil, err
		}
		rows, err := ragRowsForAllowedIDs(table, column, pos, values)
		if err != nil {
			return nil, err
		}
		selected = ragNormalizeRowIDs(len(table.Rows), rows)
		hasSelection = true
	}

	predicates, err := ragNormalizeEqualityPredicates(table, opts.Equals)
	if err != nil {
		return nil, err
	}
	// Each move of a viewport can miss the row-filter cache. With a warm
	// grid, narrow the search before scanning unindexed metadata.
	spatialFirst := !hasSelection && len(predicates) != 0 && ragPreferViewport(tenant, table, opts.Spatial, predicates)
	if spatialFirst {
		selected, err = ragRowsForSpatialFilter(ctx, tenant, table, opts.Spatial, nil, false)
		if err != nil {
			return nil, err
		}
	}
	if spatialFirst || (len(predicates) > 0 && hasSelection && len(selected) <= len(table.Rows)/16) {
		// A selective ACL or viewport owns a sorted, private row slice. Apply
		// metadata predicates directly to it, avoiding a corpus-wide scan or
		// a second index result plus intersection. Validate predicates above
		// even when the ACL is empty.
		rows := selected[:0]
		for i, rowID := range selected {
			if i&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			if ragRowMatchesEqualities(table.Rows[rowID], predicates) {
				rows = append(rows, rowID)
			}
		}
		selected = rows
	} else if len(predicates) > 0 {
		rows, err := ragRowsForEqualities(table, predicates)
		if err != nil {
			return nil, err
		}
		if !hasSelection {
			selected = rows
		} else {
			selected = ragIntersectRowIDs(selected, rows)
		}
		hasSelection = true
	}

	if opts.Spatial != nil && !spatialFirst {
		selected, err = ragRowsForSpatialFilter(ctx, tenant, table, opts.Spatial, selected, hasSelection)
		if err != nil {
			return nil, err
		}
	}

	filter := &ragRowFilter{rows: selected}
	if !cacheable {
		filter.cacheState.Store(uint32(ragFilterDetached))
		return filter, nil
	}
	filter.cacheBytes = ragRowFilterBytes(key, filter.rows)
	// Intersections can narrow a large private arena in place. Copy the
	// survivors when doing so releases substantial capacity at admission.
	if len(selected) == 0 {
		filter.rows = nil
		filter.cacheBytes = ragRowFilterBytes(key, nil)
	} else if slack := cap(selected) - len(selected); slack >= 64 && slack >= len(selected) {
		compactBytes := filter.cacheBytes - uint64(slack)*uint64(unsafe.Sizeof(int(0)))
		if compactBytes <= ragRowFilterCacheMaxBytes {
			filter.rows = make([]int, len(selected))
			copy(filter.rows, selected)
			filter.cacheBytes = compactBytes
		}
	}
	if filter.cacheBytes > ragRowFilterCacheMaxBytes {
		filter.cacheState.Store(uint32(ragFilterDetached))
		return filter, nil
	}

	var detached ragDetachedFilters
	ragRowFilterCacheMu.Lock()
	if cached := ragRowFilterCache[key]; cached != nil {
		ragRowFilterCacheMu.Unlock()
		return cached, nil
	}
	trimRAGRowFilterCacheLocked(ragRowFilterCacheMaxEntries-1, ragRowFilterCacheMaxBytes-filter.cacheBytes, &detached)
	filter.cacheSpec = key.ragPreFilterCacheSpec
	ragRowFilterCache[key] = filter
	ragRowFilterCacheBytes += filter.cacheBytes
	ragRowFilterCacheMu.Unlock()
	detached.purge()
	return filter, nil
}

// Estimate the work in grid cells. A cold grid, wrapped window or usable
// equality index keeps the metadata-first plan. The spatial evaluator still
// validates all bounds and checks the exact geometry of each candidate.
func ragPreferViewport(tenant string, table *storage.Table, spatial *ragSpatialFilterOptions, predicates []ragEqualityPredicate) bool {
	if spatial == nil || len(spatial.BBox) != 4 || spatial.BBox[0] > spatial.BBox[2] {
		return false
	}
	pos, err := table.ColIndex(strings.TrimSpace(spatial.GeometryColumn))
	if err != nil {
		return false
	}
	if tenant == "" {
		tenant = "default"
	}
	idx := cachedGeoGridIndex(geoIndexCacheKey{tenant: tenant, table: table.Name, colIdx: pos}, table)
	if idx == nil || !idx.bounds.Set {
		return false
	}
	box, bounds := spatial.BBox, idx.bounds
	width := max(0, min(box[2], bounds.MaxX)-max(box[0], bounds.MinX))
	height := max(0, min(box[3], bounds.MaxY)-max(box[1], bounds.MinY))
	cells := (2 + width/idx.cellSizeLon) * (2 + height/idx.cellSizeLat)
	if cells*geoGridTargetRowsPerCell+float64(len(idx.overflow)) > float64(len(table.Rows))/16 {
		return false
	}
	index, _ := ragBestEqualityIndex(table, predicates)
	return index == nil
}

func ragRowFilterBytes(key ragRowFilterCacheKey, rows []int) uint64 {
	const mapSlot = uint64(unsafe.Sizeof(key) + unsafe.Sizeof((*ragRowFilter)(nil)) + 32)
	bytes := mapSlot + uint64(unsafe.Sizeof(ragRowFilter{})) + uint64(len(key.canonical))
	bytes += uint64(cap(rows))*uint64(unsafe.Sizeof(int(0))) + uint64(len(rows))*4
	if ragDirectVectorScope(len(rows), len(key.table.Rows)) {
		bytes += uint64(unsafe.Sizeof(ragFilteredVectorNormMemo{})) + uint64(len(rows))*8
	}
	return bytes
}

func trimRAGRowFilterCacheLocked(maxEntries int, maxBytes uint64, detached *ragDetachedFilters) {
	if len(ragRowFilterCache) <= maxEntries && ragRowFilterCacheBytes <= maxBytes {
		return
	}
	for key, filter := range ragRowFilterCache {
		deleteRAGRowFilterLocked(key, filter, detached)
		if len(ragRowFilterCache) <= maxEntries && ragRowFilterCacheBytes <= maxBytes {
			break
		}
	}
}

func deleteRAGRowFilterLocked(key ragRowFilterCacheKey, filter *ragRowFilter, detached *ragDetachedFilters) {
	delete(ragRowFilterCache, key)
	ragRowFilterCacheBytes -= filter.cacheBytes
	detached.add(filter)
}

type ragDetachedFilters struct {
	filters map[*ragRowFilter]struct{}
	caches  ragFilterDependentCache
}

func (detached *ragDetachedFilters) add(filter *ragRowFilter) {
	for {
		state := ragFilterDependentCache(filter.cacheState.Load())
		if state&ragFilterDetached != 0 {
			return
		}
		if !filter.cacheState.CompareAndSwap(uint32(state), uint32(state|ragFilterDetached)) {
			continue
		}
		filter.vectorNorms.Store(nil)
		if state != 0 {
			if detached.filters == nil {
				detached.filters = make(map[*ragRowFilter]struct{})
			}
			detached.filters[filter] = struct{}{}
			detached.caches |= state
		}
		return
	}
}

// Each dependent lock covers both the publication check and this sweep.
// Call after releasing the primary row-filter cache lock.
func (detached ragDetachedFilters) purge() {
	if detached.caches&ragFTSPlanFilterDependent != 0 {
		ragFilteredFTSQueryCacheMu.Lock()
		for key, entry := range ragFilteredFTSQueryCache {
			if _, found := detached.filters[key.filter]; found {
				deleteRAGFilteredFTSQueryLocked(key, entry)
			}
		}
		ragFilteredFTSQueryCacheMu.Unlock()
	}
	if detached.caches&ragFTSStatsFilterDependent != 0 {
		ragFilteredFTSStatsCacheMu.Lock()
		for key := range ragFilteredFTSStatsCache {
			if _, found := detached.filters[key.filter]; found {
				delete(ragFilteredFTSStatsCache, key)
			}
		}
		ragFilteredFTSStatsCacheMu.Unlock()
	}
	if detached.caches&ragColdFTSFilterDependent != 0 {
		ragColdFTSCache.Lock()
		for key := range ragColdFTSCache.hits {
			if _, found := detached.filters[key.filter]; found {
				delete(ragColdFTSCache.hits, key)
			}
		}
		ragColdFTSCache.Unlock()
	}
	if detached.caches&ragContextFilterDependent != 0 {
		purgeRAGContextIndexesForFilters(detached.filters)
	}
	if detached.caches&ragANNFilterDependent != 0 {
		purgeRAGFilteredANNIndexesForFilters(detached.filters)
	}
}

// The grid and paged scans must use the same validated selector and
// exact geometry test. The grid only supplies a candidate set.
type ragSpatialPredicate struct {
	column              int
	polygon             *geoPolygonEntry
	radiusMode          bool
	crossesAntimeridian bool
	matches             func(geoEditBBox, geoGridCentroid) bool
}

func compileRAGSpatialPredicate(table *storage.Table, opts *ragSpatialFilterOptions) (*ragSpatialPredicate, error) {
	column := strings.TrimSpace(opts.GeometryColumn)
	if column == "" {
		return nil, fmt.Errorf("pre_filter.spatial.geometry_column must be a non-empty string")
	}
	colIdx, err := table.ColIndex(column)
	if err != nil {
		return nil, fmt.Errorf("pre_filter.spatial.geometry_column %q: %w", column, err)
	}
	bboxMode := opts.BBox != nil
	radiusMode := opts.Center != nil || opts.RadiusMeters != 0
	polygonMode := opts.Polygon != nil
	if (!bboxMode && !radiusMode && !polygonMode) ||
		(bboxMode && (radiusMode || polygonMode)) || (radiusMode && polygonMode) {
		return nil, fmt.Errorf("pre_filter.spatial requires exactly one of bbox, center with radius_meters, or polygon")
	}
	var polygon *geoPolygonEntry
	var matches func(geoEditBBox, geoGridCentroid) bool
	crossesAntimeridian := false
	switch {
	case polygonMode:
		polygon, err = ragParseSpatialPolygon(opts.Polygon)
		if err != nil {
			return nil, fmt.Errorf("pre_filter.spatial.polygon: %w", err)
		}
		matches = func(_ geoEditBBox, center geoGridCentroid) bool {
			point := center.point()
			return !polygon.outsideBounds(point) && pointIntersectsMultiPolygon(point, polygon.mp)
		}
	case bboxMode:
		if len(opts.BBox) != 4 || !geoSearchFinite(opts.BBox...) {
			return nil, fmt.Errorf("pre_filter.spatial.bbox must contain four finite numbers [west,south,east,north]")
		}
		west, south, east, north := opts.BBox[0], opts.BBox[1], opts.BBox[2], opts.BBox[3]
		if west < -180 || west > 180 || east < -180 || east > 180 || south < -90 || north > 90 || south > north {
			return nil, fmt.Errorf("pre_filter.spatial.bbox requires -180 <= west/east <= 180 and -90 <= south <= north <= 90")
		}
		crossesAntimeridian = west > east
		matches = func(box geoEditBBox, _ geoGridCentroid) bool {
			if !box.Set || box.MaxY < south || box.MinY > north {
				return false
			}
			if crossesAntimeridian {
				return box.MaxX >= west || box.MinX <= east
			}
			return box.MaxX >= west && box.MinX <= east
		}
	default:
		if len(opts.Center) != 2 || !geoSearchFinite(opts.Center...) {
			return nil, fmt.Errorf("pre_filter.spatial.center must contain two finite numbers [longitude,latitude]")
		}
		if opts.RadiusMeters <= 0 || math.IsNaN(opts.RadiusMeters) || math.IsInf(opts.RadiusMeters, 0) {
			return nil, fmt.Errorf("pre_filter.spatial.radius_meters must be a finite positive number")
		}
		lon, lat := opts.Center[0], opts.Center[1]
		if lon < -180 || lon > 180 || lat < -90 || lat > 90 {
			return nil, fmt.Errorf("pre_filter.spatial.center requires longitude in -180..180 and latitude in -90..90")
		}
		cosLat := math.Cos(lat * math.Pi / 180)
		matches = func(_ geoEditBBox, center geoGridCentroid) bool {
			return center.distanceFrom(lat, cosLat, lon) <= opts.RadiusMeters
		}
	}
	return &ragSpatialPredicate{
		column: colIdx, polygon: polygon, radiusMode: radiusMode,
		crossesAntimeridian: crossesAntimeridian, matches: matches,
	}, nil
}

func ragRowsForSpatialFilter(ctx context.Context, tenant string, table *storage.Table, opts *ragSpatialFilterOptions, selected []int, restricted bool) ([]int, error) {
	p, err := compileRAGSpatialPredicate(table, opts)
	if err != nil {
		return nil, err
	}
	colIdx, polygon, matches := p.column, p.polygon, p.matches
	crossesAntimeridian, radiusMode := p.crossesAntimeridian, p.radiusMode
	bboxMode, polygonMode := opts.BBox != nil, polygon != nil
	var west, south, east, north, lon, lat float64
	if bboxMode {
		west, south, east, north = opts.BBox[0], opts.BBox[1], opts.BBox[2], opts.BBox[3]
	} else if radiusMode {
		lon, lat = opts.Center[0], opts.Center[1]
	}
	if err := checkCtx(ctx); err != nil {
		return nil, err
	}
	if restricted && len(selected) == 0 {
		return nil, nil
	}
	if tenant == "" {
		tenant = "default"
	}
	if restricted && !crossesAntimeridian && len(selected) <= min(ragSpatialSubsetMaxRows, len(table.Rows)/16) {
		key := geoIndexCacheKey{tenant: tenant, table: table.Name, colIdx: colIdx}
		idx := cachedGeoGridIndex(key, table)
		rows, err := ragFilterSpatialSubset(ctx, table, colIdx, idx, selected, matches, radiusMode)
		if err != nil || rows != nil {
			return rows, err
		}
	}
	idx, err := getGeoGridIndex(ctx, tenant, table, colIdx)
	if err != nil {
		return nil, fmt.Errorf("pre_filter.spatial: %w", err)
	}

	// A broad window can cover many more grid rows than the private ACL.
	// Use the window only to estimate work. Membership always uses matches.
	if restricted && !crossesAntimeridian && len(selected) <= idx.validCount/16 {
		x0, y0, x1, y1 := west, south, east, north
		switch {
		case polygonMode:
			x0, y0, x1, y1 = polygon.minX, polygon.minY, polygon.maxX, polygon.maxY
		case radiusMode:
			// A conservative estimate near the poles and date line is fine.
			pad := opts.RadiusMeters / geoEarthRadiusMeters * (180 / math.Pi)
			x0, y0, x1, y1 = lon-pad, lat-pad, lon+pad, lat+pad
		}
		b := idx.bounds
		// Out-of-range centroids can wrap into the radius. Preserve the
		// grid's candidate bounds whenever such a match is possible.
		safe := !radiusMode || (len(idx.centroidOutliers) == 0 &&
			b.MinX >= -180 && b.MaxX <= 180 && b.MinY >= -90 && b.MaxY <= 90)
		width := min(x1, b.MaxX) - max(x0, b.MinX)
		height := min(y1, b.MaxY) - max(y0, b.MinY)
		cells := (width / idx.cellSizeLon) * (height / idx.cellSizeLat)
		if safe && width > 0 && height > 0 && cells*geoGridTargetRowsPerCell >= 4*float64(len(selected)) {
			return ragFilterIndexedScope(ctx, idx, selected, nil, matches)
		}
	}

	var candidates []int32
	switch {
	case polygonMode:
		candidates = idx.candidatesCentroidBBox(polygon.minX, polygon.minY, polygon.maxX, polygon.maxY)
	case bboxMode:
		if crossesAntimeridian {
			candidates = append(idx.candidatesBBox(west, south, 180, north), idx.candidatesBBox(-180, south, east, north)...)
		} else {
			candidates = idx.candidatesBBox(west, south, east, north)
		}
	default:
		candidates = idx.candidatesRadius(lon, lat, opts.RadiusMeters)
	}

	// A bitmap costs at most about two bytes per candidate at this density.
	// Keep narrow viewports sparse, and skip the bitmap when the grid already
	// emitted unique rows in order and there is no scope to intersect.
	if len(candidates) >= 256 && len(candidates) >= len(idx.valid)/16 &&
		(restricted || crossesAntimeridian || !slices.IsSorted(candidates)) {
		return ragDenseSpatialRows(ctx, idx, candidates, selected, matches)
	}

	rows := make([]int, 0, len(candidates))
	for i, rowIdx := range candidates {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if idx.valid[rowIdx] && matches(idx.bboxes[rowIdx], idx.centroids[rowIdx]) {
			rows = append(rows, int(rowIdx))
		}
	}
	if len(rows) == 0 {
		return nil, nil
	}
	slices.Sort(rows)
	rows = slices.Compact(rows) // Dateline windows may return a row twice.
	if restricted {
		rows = ragIntersectRowIDs(selected, rows)
	}
	return rows, nil
}

// ragDenseSpatialRows preserves the grid's candidate bounds, including split
// dateline windows. A nonempty scope is private, sorted and duplicate-free.
// The caller handles an explicitly empty scope before looking up the grid.
func ragDenseSpatialRows(ctx context.Context, idx *geoGridIndex, candidates []int32, scope []int, matches func(geoEditBBox, geoGridCentroid) bool) ([]int, error) {
	mask := make([]uint64, (len(idx.valid)+63)/64)
	for i, row := range candidates {
		if i&4095 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		mask[row/64] |= uint64(1) << (uint(row) % 64)
	}
	if len(scope) != 0 {
		return ragFilterIndexedScope(ctx, idx, scope, mask, matches)
	}
	rows := make([]int, 0, len(candidates))
	for i, word := range mask {
		if i&3 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		for ; word != 0; word &= word - 1 {
			row := i*64 + bits.TrailingZeros64(word)
			if idx.valid[row] && matches(idx.bboxes[row], idx.centroids[row]) {
				rows = append(rows, row)
			}
		}
	}
	return rows, nil
}

// The scope is sorted and private. A nil mask admits every authorized row
// to the exact geometry test without materializing a grid candidate list.
func ragFilterIndexedScope(ctx context.Context, idx *geoGridIndex, scope []int, mask []uint64, matches func(geoEditBBox, geoGridCentroid) bool) ([]int, error) {
	rows := scope[:0]
	for i, row := range scope {
		if i&255 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if mask != nil && mask[row/64]&(uint64(1)<<(uint(row)%64)) == 0 {
			continue
		}
		if idx.valid[row] && matches(idx.bboxes[row], idx.centroids[row]) {
			rows = append(rows, row)
		}
	}
	return rows, nil
}

const ragSpatialSubsetMaxRows = 64

// The caller passes between one and ragSpatialSubsetMaxRows rows. A nil
// result with no error requests a grid lookup for the original subset.
func ragFilterSpatialSubset(ctx context.Context, table *storage.Table, colIdx int, idx *geoGridIndex, selected []int, matches func(geoEditBBox, geoGridCentroid) bool, radiusMode bool) ([]int, error) {
	// Keep the input intact until all rows can be decided without a grid.
	var matched uint64
	for i, rowID := range selected {
		if err := checkCtx(ctx); err != nil {
			return nil, err
		}
		var box geoEditBBox
		var center geoGridCentroid
		if idx != nil {
			if !idx.valid[rowID] {
				continue
			}
			box, center = idx.bboxes[rowID], idx.centroids[rowID]
		} else {
			row := table.Rows[rowID]
			if colIdx >= len(row) || row[colIdx] == nil {
				continue
			}
			extent, point, ok := geoGridGeometry(row[colIdx])
			if !ok {
				continue
			}
			box, center = extent, geoGridCentroid{Lon: point.Lon, Lat: point.Lat}
			if radiusMode {
				center.cosLat = math.Cos(point.Lat * math.Pi / 180)
			}
		}
		if matches(box, center) {
			// Haversine distance can wrap an out-of-range longitude. The
			// grid's candidate bounds still decide its legacy eligibility.
			if radiusMode && !center.isWGS84() {
				return nil, nil
			}
			matched |= uint64(1) << i
		}
	}
	// selected is private and sorted. Compact it in the same order.
	rows := selected[:0]
	for matched != 0 {
		i := bits.TrailingZeros64(matched)
		rows = append(rows, selected[i])
		matched &= matched - 1
	}
	return rows, nil
}

func ragParseSpatialPolygon(raw json.RawMessage) (*geoPolygonEntry, error) {
	polygon, err := geoMultiPolygonFromValue(raw)
	if err != nil {
		return nil, err
	}
	for _, part := range polygon.Polygons {
		for _, ring := range part.Rings {
			if !geoPointsEqualExact(ring[0], ring[len(ring)-1]) {
				return nil, fmt.Errorf("polygon rings must be closed")
			}
			for _, point := range ring {
				if !(point.Lon >= -180 && point.Lon <= 180 && point.Lat >= -90 && point.Lat <= 90) {
					return nil, fmt.Errorf("polygon coordinates must be WGS84 longitude/latitude")
				}
			}
		}
	}
	polygon.prepareEdgeBlocks()
	return newGeoPolygonEntry("", polygon), nil
}

func ragRowFilterCacheKeyFor(table *storage.Table, opts *ragPreFilterOptions) (ragRowFilterCacheKey, bool) {
	spec := opts.cacheSpec
	if spec.canonical == "" {
		var ok bool
		spec, ok = ragPreFilterCacheSpecFor(opts)
		if !ok {
			return ragRowFilterCacheKey{}, false
		}
	}
	return ragRowFilterCacheKey{table: table, version: table.Version, ragPreFilterCacheSpec: spec}, true
}

func ragPreFilterCacheSpecFor(opts *ragPreFilterOptions) (ragPreFilterCacheSpec, bool) {
	var spec ragPreFilterCacheSpec
	if opts.Spatial != nil && opts.Spatial.Polygon != nil {
		// Hash the geometry as supplied. Cache keys stay small and a warm
		// query avoids marshaling the border into a second JSON document.
		spec.polygonSpec = sha256.Sum256(opts.Spatial.Polygon)
		spatial := *opts.Spatial
		spatial.Polygon = nil
		filter := *opts
		filter.Spatial = &spatial
		opts = &filter
	}
	// encoding/json sorts map keys, so semantically identical equality objects
	// share one cache entry regardless of their input-key order. If an internal
	// caller supplied a non-JSON-marshallable value, keep the normal exact path
	// and let validation return its usual error rather than inventing a key.
	raw, err := json.Marshal(opts)
	if err != nil {
		return ragPreFilterCacheSpec{}, false
	}
	spec.canonical = string(raw)
	return spec, true
}

func ragAllowedIDColumn(table *storage.Table, requested string) (string, int, error) {
	if strings.TrimSpace(requested) != "" {
		pos, err := table.ColIndex(requested)
		if err != nil {
			return "", 0, fmt.Errorf("pre_filter.id_column %q: %w", requested, err)
		}
		return table.Cols[pos].Name, pos, nil
	}

	pos := -1
	for i, column := range table.Cols {
		if column.Constraint != storage.PrimaryKey {
			continue
		}
		if pos >= 0 {
			return "", 0, fmt.Errorf("pre_filter.allowed_row_ids needs id_column for a composite PRIMARY KEY")
		}
		pos = i
	}
	if pos < 0 {
		return "", 0, fmt.Errorf("pre_filter.allowed_row_ids needs id_column or a single-column PRIMARY KEY")
	}
	return table.Cols[pos].Name, pos, nil
}

func ragNormalizeEqualityPredicates(table *storage.Table, values map[string]any) ([]ragEqualityPredicate, error) {
	if len(values) == 0 {
		return nil, nil
	}
	predicates := make([]ragEqualityPredicate, 0, len(values))
	seen := make(map[int]struct{}, len(values))
	for column, raw := range values {
		if strings.TrimSpace(column) == "" {
			return nil, fmt.Errorf("pre_filter.equals contains an empty column name")
		}
		if raw == nil {
			return nil, fmt.Errorf("pre_filter.equals.%s must not be null", column)
		}
		pos, err := table.ColIndex(column)
		if err != nil {
			return nil, fmt.Errorf("pre_filter.equals.%s: %w", column, err)
		}
		if _, duplicate := seen[pos]; duplicate {
			return nil, fmt.Errorf("pre_filter.equals specifies column %q more than once", column)
		}
		value, err := ragCoercePreFilterValue(raw, table.Cols[pos])
		if err != nil {
			return nil, fmt.Errorf("pre_filter.equals.%s: %w", column, err)
		}
		predicates = append(predicates, ragEqualityPredicate{column: table.Cols[pos].Name, pos: pos, value: value})
		seen[pos] = struct{}{}
	}
	// The public JSON object is unordered. A deterministic predicate order keeps
	// index selection and errors stable regardless of Go map iteration order.
	sort.Slice(predicates, func(i, j int) bool { return predicates[i].pos < predicates[j].pos })
	return predicates, nil
}

// ragCoercePreFilterValue is coerceColumnValue plus lossless json.Number
// handling for options_json's untyped pre_filter values. The normal INSERT
// path never sees json.Number, but this public JSON boundary must not turn a
// large numeric ACL ID into a different floating-point number.
func ragCoercePreFilterValue(raw any, column storage.Column) (any, error) {
	number, ok := raw.(json.Number)
	if !ok {
		return coerceColumnValue(raw, column)
	}
	integer := func() (any, error) {
		// Avoid building a rational for ordinary integer IDs. Decimal and
		// exponent spellings still need an exact integrality check.
		if value, err := number.Int64(); err == nil {
			return intResult(value), nil
		}
		rational, ok := new(big.Rat).SetString(number.String())
		if !ok || !rational.IsInt() || !rational.Num().IsInt64() {
			return nil, fmt.Errorf("cannot convert JSON number %q to integer without loss", number)
		}
		return intResult(rational.Num().Int64()), nil
	}
	real := func() (any, error) {
		value, err := number.Float64()
		if err != nil {
			return nil, fmt.Errorf("cannot convert JSON number %q to float: %w", number, err)
		}
		return value, nil
	}

	switch column.Affinity {
	case storage.AffinityInteger:
		return integer()
	case storage.AffinityReal:
		return real()
	case storage.AffinityText:
		return number.String(), nil
	case storage.AffinityNumeric:
		if value, err := integer(); err == nil {
			return value, nil
		}
		return real()
	}
	switch column.Type {
	case storage.IntType, storage.Int8Type, storage.Int16Type, storage.Int32Type, storage.Int64Type,
		storage.UintType, storage.Uint8Type, storage.Uint16Type, storage.Uint32Type, storage.Uint64Type:
		return integer()
	case storage.Float32Type, storage.Float64Type, storage.FloatType:
		return real()
	case storage.StringType, storage.TextType:
		return number.String(), nil
	case storage.JsonType, storage.JsonbType:
		// JSON cells produced by the standard decoder use float64 for number
		// leaves, so use the same representation for equality here.
		return real()
	default:
		return nil, fmt.Errorf("cannot use JSON number %q with %s column in pre_filter", number, column.Type)
	}
}

func ragRowsForAllowedIDs(table *storage.Table, column string, pos int, values []any) ([]int, error) {
	if len(values) == 0 {
		return nil, nil
	}
	idx := ragLeadingIndex(table, column)
	if idx != nil {
		for _, value := range values {
			if isNumericSQLValue(value) && !numericSecondaryIndexSeekSafe(table, pos, value) {
				idx = nil
				break
			}
		}
	}
	if idx != nil {
		rows := make([]int, 0, len(values))
		for _, value := range values {
			var ids []int
			var err error
			if len(idx.Columns) == 1 {
				// Copy the index's read-only run straight into the ACL.
				ids, err = table.LookupSecondaryIndexPoint(idx, []any{value})
			} else {
				// Include every suffix of a key such as (doc_id, chunk).
				ids, err = table.LookupSecondaryIndexPrefix(idx, []any{value})
			}
			if err != nil {
				return nil, fmt.Errorf("pre_filter.allowed_row_ids index %q: %w", idx.Name, err)
			}
			rows = append(rows, ids...)
		}
		return rows, nil
	}

	// A primary/unique constraint does not need to be duplicated as a secondary
	// index for correctness. The scan fallback preserves SQL equality semantics
	// for mixed SQLite-affinity numeric columns where a type-tagged seek could
	// otherwise miss a numerically equal value.
	rows := make([]int, 0, len(values))
	if pos < 0 {
		return rows, nil
	}

	// DECIMAL/MONEY columns compare via exact big.Rat arithmetic
	// (compareBigRat). The bucketed fast path below hashes numbers through
	// float64, which can't replicate that exactly, so keep those columns on
	// the O(rows * values) scan that calls ragFilterValuesEqual/compare
	// directly -- pre_filter.allowed_row_ids is rarely keyed by a decimal
	// column, so this doesn't cost the common integer/string ID case.
	if pos < len(table.Cols) {
		switch table.Cols[pos].Type {
		case storage.DecimalType, storage.MoneyType:
			return ragRowsForAllowedIDsScan(table, pos, values, rows), nil
		}
	}

	accept := ragIDMatcher(values)
	for rowID, row := range table.Rows {
		if pos < len(row) && accept(row[pos]) {
			rows = append(rows, rowID)
		}
	}
	return rows, nil
}

// ragIDMatcher is local to one scan. It lazily builds the float mirror
// only if the column actually contains floating-point cells.
func ragIDMatcher(values []any) func(any) bool {
	// Fast path: pre_filter.allowed_row_ids batches are typically large ID
	// lists (thousands of chunk IDs) checked against an unindexed table, and
	// the linear per-row scan over values below was O(rows * values). Bucket
	// values by the same cross-type equality classes compare()/
	// ragFilterValuesEqual use -- numbers only match numbers regardless of
	// int/int64/float64 mix, strings only match strings -- so each row does
	// an O(1) map lookup instead. Anything else (bool, []byte, time.Time,
	// *big.Rat, ...) is rare here and stays on the exact per-row check
	// against just that residual subset of values.
	//
	// int/int64 values get an *exact* int64-keyed set: compareInt/
	// compareInt64 compare two integers exactly (via int64), so IDs beyond
	// float64's 2^53 exact-integer range (e.g. 9007199254740993) must not be
	// bucketed through a lossy float64 key, or a distinct adjacent ID would
	// collide with it. floatSet holds only genuinely float64-typed values,
	// used both for a float64 cell's exact check and as the (deliberately
	// lossy, matching compareInt/compareInt64's own numeric() fallback)
	// cross-check for an int/int64 cell against a float64 value. intAsFloat
	// mirrors compareFloat's numeric() conversion of an int/int64 value, used
	// only when the cell itself is float64 -- keeping it out of floatSet
	// avoids exactSet's precision guarantee leaking a false match into the
	// int/int64 cell path above.
	// Reserve each bucket for its own values, not the entire mixed list.
	var ints, floats, stringsCount int
	for _, v := range values {
		switch v.(type) {
		case int, int64:
			ints++
		case float64:
			floats++
		case string:
			stringsCount++
		}
	}
	exactIntSet := make(map[int64]struct{}, ints)
	floatSet := make(map[float64]struct{}, floats)
	var intAsFloat map[float64]struct{}
	stringSet := make(map[string]struct{}, stringsCount)
	var residual []any
	for _, v := range values {
		switch x := v.(type) {
		case int:
			exactIntSet[int64(x)] = struct{}{}
		case int64:
			exactIntSet[int64(x)] = struct{}{}
		case float64:
			floatSet[x] = struct{}{}
		case string:
			stringSet[x] = struct{}{}
		default:
			residual = append(residual, v)
		}
	}

	return func(cell any) bool {
		matched := false
		switch c := cell.(type) {
		case int:
			_, matched = exactIntSet[int64(c)]
			if !matched {
				_, matched = floatSet[float64(c)]
			}
		case int64:
			_, matched = exactIntSet[c]
			if !matched {
				_, matched = floatSet[float64(c)]
			}
		case float64:
			_, matched = floatSet[c]
			if !matched {
				// Integer-only tables never need this lossy cross-type mirror.
				if intAsFloat == nil && len(exactIntSet) > 0 {
					intAsFloat = make(map[float64]struct{}, len(exactIntSet))
					for v := range exactIntSet {
						intAsFloat[float64(v)] = struct{}{}
					}
				}
				_, matched = intAsFloat[c]
			}
		case string:
			_, matched = stringSet[c]
		}
		if !matched {
			for _, value := range residual {
				if ragFilterValuesEqual(cell, value) {
					matched = true
					break
				}
			}
		}
		return matched
	}
}

// ragRowsForAllowedIDsScan is the exact O(rows * values) fallback: every cell
// checked against every allowed value via ragFilterValuesEqual/compare, with
// no assumptions about which types are cross-comparable.
func ragRowsForAllowedIDsScan(table *storage.Table, pos int, values []any, rows []int) []int {
	for rowID, row := range table.Rows {
		if pos >= len(row) {
			continue
		}
		cell := row[pos]
		for _, value := range values {
			if ragFilterValuesEqual(cell, value) {
				rows = append(rows, rowID)
				break
			}
		}
	}
	return rows
}

func ragRowsForEqualities(table *storage.Table, predicates []ragEqualityPredicate) ([]int, error) {
	var candidates []int
	if idx, values := ragBestEqualityIndex(table, predicates); idx != nil {
		var err error
		if len(values) == len(idx.Columns) {
			candidates, err = table.LookupSecondaryIndexPoint(idx, values)
		} else {
			candidates, err = table.LookupSecondaryIndexPrefix(idx, values)
		}
		if err != nil {
			return nil, fmt.Errorf("pre_filter.equals index %q: %w", idx.Name, err)
		}
	} else {
		// Scan source rows directly instead of allocating an identity vector
		// of every physical row before applying the same residual predicates.
		rows := make([]int, 0, len(table.Rows))
		for rowID, row := range table.Rows {
			if ragRowMatchesEqualities(row, predicates) {
				rows = append(rows, rowID)
			}
		}
		return rows, nil
	}

	// Even an exact index prefix only covers its leading columns. Checking every
	// predicate here is cheap over the narrowed row set and is the correctness
	// backstop for trailing predicates and SQLite-compatible comparisons. Both
	// index lookup APIs and the scan fallback enumerate physical row IDs in
	// ascending order, and this loop keeps each at most once, so the result is
	// already the sorted unique form ragRowFilter needs (no defensive copy).
	rows := make([]int, 0, len(candidates))
	for _, rowID := range candidates {
		if rowID < 0 || rowID >= len(table.Rows) || !ragRowMatchesEqualities(table.Rows[rowID], predicates) {
			continue
		}
		rows = append(rows, rowID)
	}
	return rows, nil
}

// ragBestEqualityIndex chooses the longest safe equality prefix. It mirrors
// the normal SELECT planner's numeric-tag safety rule so a pre-filter cannot
// turn a compatible scan into a false-negative typed index lookup.
func ragBestEqualityIndex(table *storage.Table, predicates []ragEqualityPredicate) (*storage.SecondaryIndex, []any) {
	if len(table.Indexes) == 0 {
		return nil, nil
	}
	byColumn := make(map[string]ragEqualityPredicate, len(predicates))
	for _, predicate := range predicates {
		byColumn[strings.ToLower(predicate.column)] = predicate
	}

	var best *storage.SecondaryIndex
	var bestValues []any
	for _, name := range sortedIndexNames(table) {
		idx := table.Indexes[name]
		if idx == nil {
			continue
		}
		values := make([]any, 0, len(idx.Columns))
		for _, column := range idx.Columns {
			predicate, ok := byColumn[strings.ToLower(column)]
			if !ok {
				break
			}
			if isNumericSQLValue(predicate.value) && !numericSecondaryIndexSeekSafe(table, predicate.pos, predicate.value) {
				break
			}
			values = append(values, predicate.value)
		}
		if len(values) > len(bestValues) {
			best, bestValues = idx, values
		}
	}
	if len(bestValues) == 0 {
		return nil, nil
	}
	return best, bestValues
}

func ragLeadingIndex(table *storage.Table, column string) *storage.SecondaryIndex {
	for _, name := range sortedIndexNames(table) {
		idx := table.Indexes[name]
		if idx != nil && len(idx.Columns) > 0 && strings.EqualFold(idx.Columns[0], column) {
			return idx
		}
	}
	return nil
}

func ragRowMatchesEqualities(row []any, predicates []ragEqualityPredicate) bool {
	for _, predicate := range predicates {
		if predicate.pos >= len(row) || !ragFilterValuesEqual(row[predicate.pos], predicate.value) {
			return false
		}
	}
	return true
}

func ragFilterValuesEqual(left, right any) bool {
	if left == nil || right == nil {
		return false
	}
	cmp, err := compare(left, right)
	return err == nil && cmp == 0
}

func ragNormalizeRowIDs(total int, rows []int) []int {
	if len(rows) == 0 {
		return nil
	}
	// Scans already emit sorted row IDs. Filter and deduplicate into a new
	// slice so callers keep ownership of their input, without a hash table.
	if sort.IntsAreSorted(rows) {
		start := sort.SearchInts(rows, 0)
		end := sort.SearchInts(rows, total)
		if start >= end {
			return nil
		}
		out := make([]int, 0, end-start)
		for _, rowID := range rows[start:end] {
			if len(out) == 0 || out[len(out)-1] != rowID {
				out = append(out, rowID)
			}
		}
		return out
	}
	// Keep ownership separate from cached index runs. Sorting a private
	// copy permits in-place deduplication without a second hash structure.
	out := make([]int, 0, len(rows))
	for _, rowID := range rows {
		if rowID >= 0 && rowID < total {
			out = append(out, rowID)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func ragIntersectRowIDs(left, right []int) []int {
	out := make([]int, 0, min(len(left), len(right)))
	i, j := 0, 0
	for i < len(left) && j < len(right) {
		switch {
		case left[i] < right[j]:
			i++
		case left[i] > right[j]:
			j++
		default:
			out = append(out, left[i])
			i++
			j++
		}
	}
	return out
}

// ragVecSearchCandidatesFiltered ranks only rows selected by pre_filter. Flat
// remains exact; an explicit HNSW mode builds an isolated graph for the filter
// instead of filtering a global ANN frontier afterwards.
func ragVecSearchCandidatesFiltered(ctx context.Context, env ExecEnv, a vecSearchArgs, table *storage.Table, filter *ragRowFilter) ([]vecScoredRow, error) {
	if filter == nil {
		_, rows, err := vecSearchCandidates(ctx, env, a)
		return rows, err
	}
	if filter.empty() {
		return nil, nil
	}
	vecColIdx, err := table.ColIndex(a.colName)
	if err != nil {
		return nil, fmt.Errorf("VEC_SEARCH: %w", err)
	}
	queryNorm := 0.0
	if a.metric == "cosine" {
		queryNorm = vectorL2Norm(a.queryVec)
	}
	searchCtx := ctx
	if searchCtx == nil {
		searchCtx = env.ctx
	}
	analyticsOn := vecAnalyticsEnabled()
	var started time.Time
	if analyticsOn {
		started = time.Now()
	}
	tenant := env.tenant
	if tenant == "" {
		tenant = "default"
	}
	needNorm := vecDistanceFuncNeedsNorm(a.metric)
	index := "flat"
	var rows []vecScoredRow
	columnType := table.Cols[vecColIdx].Type
	if a.indexMode == vecIndexHNSW && len(filter.rows) >= vecSearchParallelMinRows {
		var cache vecSearchColumnCacheEntry
		if (columnType == storage.VectorType || columnType == storage.BlobType) && len(filter.rows) <= len(table.Rows)/ragFilteredANNCompactDivisor {
			// A compact graph can borrow warm vectors or pack only the allowed
			// rows on a cache miss. Its own compact cache also serves a warm hit.
			key := vecSearchColumnCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: vecColIdx}
			cache, _ = currentVecColumnCache(key, false)
		} else {
			cache = vecColumnForSearch(tenant, table, vecColIdx, len(a.queryVec), needNorm)
		}
		idx, buildErr := getRAGFilteredANNIndex(searchCtx, tenant, table, vecColIdx, a.metric, len(a.queryVec), filter, cache)
		if buildErr != nil {
			return nil, buildErr
		}
		if idx.filteredCache == nil && cache.table == nil {
			cache = vecColumnForSearch(tenant, table, vecColIdx, len(a.queryVec), needNorm)
		}
		index = "filter-hnsw"
		rows, err = idx.searchFiltered(searchCtx, a.queryVec, queryNorm, a.k, cache, filter)
	} else {
		distFn := buildVecDistanceFunc(a.metric, a.queryVec, queryNorm)
		// A small ACL or bounding box can leave just a few candidates.
		// If the whole column is cold, score those physical rows directly
		// instead of copying and normalizing every embedding in the corpus.
		key := vecSearchColumnCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: vecColIdx}
		cache, warm := currentVecColumnCache(key, needNorm)
		allowed := len(filter.rows)
		direct := !warm && (columnType == storage.VectorType || columnType == storage.BlobType)
		sparse := ragDirectVectorScope(allowed, len(table.Rows))
		opts := ragVecTableScanOptions{needNorm: needNorm, query: a.queryVec, queryNorm: queryNorm}
		handled := false
		switch {
		case direct && (allowed <= min(64, len(table.Rows)/16) || (columnType == storage.BlobType && sparse)):
			rows, handled, err = ragVecTopKTableRows(searchCtx, table, vecColIdx, filter.rows, len(a.queryVec), a.k, distFn, opts)
		case direct && sparse:
			// Keep only the selected norms across requests. A legacy JSON
			// cell falls through to the shared cache to amortize parsing.
			rows, handled, err = ragVecTopKWithAllowedNorms(searchCtx, table, vecColIdx, filter, a.queryVec, queryNorm, a.k, distFn, needNorm)
		}
		if !handled {
			if !warm {
				cache = vecColumnForSearch(tenant, table, vecColIdx, len(a.queryVec), needNorm)
			}
			if d := cache.direct; needNorm && d != nil && d.ids == nil {
				rows, _, err = ragVecTopKTableRows(searchCtx, table, d.col, filter.rows, len(a.queryVec), a.k, distFn, opts)
			} else {
				rows, err = ragVecTopKAllowed(searchCtx, filter.rows, len(a.queryVec), a.k, cache, distFn, needNorm)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	finalizeVecScoredRows(a.metric, rows)
	if analyticsOn {
		recordVecQuery(VectorQueryEvent{At: time.Now(), Table: table.Name, Column: a.colName, Metric: a.metric, Index: index, K: a.k, Duration: time.Since(started)})
	}
	return rows, nil
}

func ragVecTopKAllowed(ctx context.Context, allowed []int, queryLen, k int, cache vecSearchColumnCacheEntry, distFn vecDistanceFunc, needNorm bool) ([]vecScoredRow, error) {
	workers := vecSearchWorkerCount(len(allowed), queryLen)
	rowCount := cache.rowCount()
	if workers == 1 {
		h, err := ragVecTopKAllowedRange(ctx, allowed, 0, len(allowed), queryLen, k, cache, distFn, needNorm, rowCount)
		if err != nil {
			return nil, err
		}
		return topKFromHeap(&h, k), nil
	}

	return ragParallelVectorScan(len(allowed), k, workers, func(start, end int) (vecScoredHeap, error) {
		return ragVecTopKAllowedRange(ctx, allowed, start, end, queryLen, k, cache, distFn, needNorm, rowCount)
	})
}

// Partition the authorized positions, never the underlying table. Wait for
// all workers before returning any result or retrying a legacy column.
func ragParallelVectorScan(count, k, workers int, scan func(int, int) (vecScoredHeap, error)) ([]vecScoredRow, error) {
	results := make([]vecSearchWorkerResult, workers)
	rank := rankVecWorkers(count, k, workers)
	chunk := (count + workers - 1) / workers
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		start := worker * chunk
		end := min(start+chunk, count)
		if start >= end {
			continue
		}
		// Score the final range here without allocating a worker closure.
		if end == count {
			h, err := scan(start, end)
			results[worker].finish(h, err, rank)
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			h, err := scan(start, end)
			results[worker].finish(h, err, rank)
		}()
	}
	wg.Wait()

	if rank {
		return mergeRankedVecWorkers(results, k)
	}
	return mergeVecSearchResults(results, k, count)
}

func ragVecTopKAllowedRange(ctx context.Context, allowed []int, start, end, queryLen, k int, cache vecSearchColumnCacheEntry, distFn vecDistanceFunc, needNorm bool, rowCount int) (vecScoredHeap, error) {
	if d := cache.direct; d != nil && d.ids == nil {
		return ragVecTableRange(ctx, cache.table.Rows[:cache.rows], d.col, allowed, start, end, queryLen, k, distFn, ragVecTableScanOptions{needNorm: needNorm})
	}
	// Each allowed position contributes at most one candidate. A large k
	// must not reserve more space than this worker can actually fill.
	heapRows := *newScoredHeap(k, end-start)
	if segment, ok := cache.contiguousSegment(); ok {
		for i := start; i < end; i++ {
			if i&1023 == 0 {
				if err := checkCtx(ctx); err != nil {
					return nil, err
				}
			}
			rowID := allowed[i]
			if rowID < 0 || rowID >= rowCount || !segment.valid[rowID] {
				continue
			}
			vec := segment.vectors[rowID]
			if len(vec) != queryLen {
				continue
			}
			var norm float64
			if needNorm {
				if cache.normsReady {
					norm = segment.norms[rowID]
				} else {
					norm = vectorL2Norm(vec)
				}
			}
			distance, ok := distFn(vec, norm)
			if ok {
				pushTopK(&heapRows, rowID, distance, k)
			}
		}
		return heapRows, nil
	}

	// Filtered row IDs are usually sorted, so one segment lookup covers
	// many candidates. Retain the general resolver when updates or gaps
	// can change which row data the cache returns.
	var segment *vecColumnSegment
	if len(cache.segments) > 1 && cache.directScanSegments(0, rowCount) {
		segment = &cache.segments[0]
	}
	for i := start; i < end; i++ {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		rowID := allowed[i]
		if rowID < 0 || rowID >= rowCount {
			continue
		}
		var vec []float64
		var norm float64
		if segment == nil {
			var valid bool
			vec, norm, valid = cache.resolveRow(rowID, needNorm)
			if !valid || len(vec) != queryLen {
				continue
			}
		} else {
			local := rowID - segment.start
			if uint(local) >= uint(len(segment.vectors)) {
				next := cache.segmentFor(rowID)
				if next == nil {
					continue
				}
				segment = next
				local = rowID - segment.start
			}
			vec = segment.vectors[local]
			if !segment.valid[local] || len(vec) != queryLen {
				continue
			}
			if needNorm {
				if cache.normsReady {
					norm = segment.norms[local]
				} else {
					norm = vectorL2Norm(vec)
				}
			}
		}
		distance, ok := distFn(vec, norm)
		if ok {
			pushTopK(&heapRows, rowID, distance, k)
		}
	}
	return heapRows, nil
}

// ragFTSSearchCandidatesFiltered intersects a postings-derived candidate list
// with the pre-filter before BM25 scoring. It can still reuse the corpus-wide
// token/postings cache, but derives BM25 N/DF/length statistics from the
// authorized rows so neither scores nor ranks depend on forbidden documents.
func ragFTSSearchCandidatesFiltered(ctx context.Context, tenant string, table *storage.Table, query string, k int, searchCols []int, filter *ragRowFilter) ([]ftsScored, error) {
	if filter == nil {
		return ftsSearchCandidates(ctx, tenant, table, query, k, searchCols)
	}
	if filter.empty() {
		return nil, nil
	}
	colsKey := ftsColsCacheKey(searchCols)
	key := ragFilteredFTSQueryCacheKey{table: table, version: table.Version, cols: colsKey, query: query, filter: filter}
	prepared, reused := key.lookup()
	// Ranked row IDs and scores outlive the document cache. An exact
	// versioned hit needs no postings, even after the corpus was evicted.
	if hits, ok := prepared.rankedHits(k); ok {
		if err := checkCtx(ctx); err != nil {
			return nil, fmt.Errorf("FTS_SEARCH: %w", err)
		}
		return hits, nil
	}
	docKey := ftsDocCacheKey{tenant: tenant, table: table.Name, cols: colsKey}
	cache, warm := currentFTSDocCache(docKey, table)
	if !warm {
		if hits, handled, err := ragColdFTSResults(ctx, table, colsKey, query, k, searchCols, filter); handled {
			if err != nil {
				return nil, fmt.Errorf("FTS_SEARCH: %w", err)
			}
			return hits, nil
		}
		cache = getFTSDocCacheKeyed(tenant, table, colsKey, searchCols)
	}
	if !reused {
		prepared = ragPrepareFilteredFTSQuery(tenant, key, cache)
	}
	if len(prepared.rows) == 0 {
		return nil, nil
	}
	results, err := prepared.topK(ctx, cache, k)
	if err != nil {
		return nil, fmt.Errorf("FTS_SEARCH: %w", err)
	}
	// Keep one-off queries at the cost of the plan alone.
	if reused && k > 0 && k <= ragFilteredFTSMaxHits {
		if err := checkCtx(ctx); err != nil {
			return nil, fmt.Errorf("FTS_SEARCH: %w", err)
		}
		ragCacheFilteredFTSHits(key, prepared.node, results, k)
	}
	return results[:len(results):len(results)], nil
}

// Smaller windows share the immutable prefix. A larger window needs another
// scan unless the previous scorer exhausted all matches before reaching k.
func (prepared ragFilteredFTSQuery) rankedHits(k int) ([]ftsScored, bool) {
	if k <= 0 || !prepared.complete && k > len(prepared.hits) {
		return nil, false
	}
	n := min(k, len(prepared.hits))
	return prepared.hits[:n:n], true
}

func (prepared ragFilteredFTSQuery) topK(ctx context.Context, cache ftsDocCacheEntry, k int) ([]ftsScored, error) {
	// Only the immutable token/postings arena is shared with the full corpus.
	// Ranking uses the cached plan's authorized N, average length, and IDF.
	cache.numDocs = prepared.stats.numDocs
	cache.avgDocLen = prepared.stats.avgDocLen
	if len(prepared.rows) >= 256 && ftsCanRankPostings(prepared.node, k) {
		// Tiny candidate sets are cheaper to scan than to intersect and merge.
		// These rows are sorted and unique. Score authorized postings directly,
		// using the same ACL-local IDFs and average length as the scan fallback.
		return ftsDisjunctionTopK(ctx, cache, prepared.node, k, prepared.rows)
	}
	return ftsScanTopK(ctx, cache, prepared.node, nil, prepared.rows, true, k)
}

// Cache the authorization-specific query plan alongside its candidate rows.
// Repeated queries then reuse the bound BM25 weights instead of intersecting
// each term's postings with the same filter and copying the query tree again.
// Plans are immutable and scoped to the table version, column set, query text,
// and resolved filter identity. Scores never inherit another filter's corpus.
const (
	ragFilteredFTSQueryCacheMaxEntries   = 256
	ragFilteredFTSQueryCacheDefaultBytes = 32 << 20
	ragFilteredFTSMaxHits                = 64
)

type ragFilteredFTSQueryCacheKey struct {
	table   *storage.Table
	version int
	cols    string
	query   string
	filter  *ragRowFilter
}

type ragFilteredFTSQuery struct {
	rows     []int32
	node     *ftsQueryNode
	stats    ragFilteredFTSStats
	bytes    uint64
	hits     []ftsScored // immutable, best first
	complete bool        // fewer matches than requested
}

var (
	ragFilteredFTSQueryCacheMu       sync.RWMutex
	ragFilteredFTSQueryCache         = make(map[ragFilteredFTSQueryCacheKey]ragFilteredFTSQuery)
	ragFilteredFTSQueryCacheBytes    uint64
	ragFilteredFTSQueryCacheMaxBytes = retrievalCacheLimit("TINYSQL_RAG_CACHE_FILTERED_FTS_QUERY_BYTES", ragFilteredFTSQueryCacheDefaultBytes)
)

// BM25 statistics are independent of the textual query, so cache the
// authorized corpus size/average length separately from the query-specific
// postings intersection. Entries are immutable and version-scoped just like
// the prepared FTS query cache.
const ragFilteredFTSStatsCacheMaxEntries = 256

type ragFilteredFTSStatsCacheKey struct {
	table   *storage.Table
	version int
	cols    string
	filter  *ragRowFilter
}

type ragFilteredFTSStats struct {
	numDocs   int
	avgDocLen float64
}

var (
	ragFilteredFTSStatsCacheMu sync.RWMutex
	ragFilteredFTSStatsCache   = make(map[ragFilteredFTSStatsCacheKey]ragFilteredFTSStats)
)

func (key ragFilteredFTSQueryCacheKey) lookup() (ragFilteredFTSQuery, bool) {
	ragFilteredFTSQueryCacheMu.RLock()
	cached, ok := ragFilteredFTSQueryCache[key]
	ragFilteredFTSQueryCacheMu.RUnlock()
	return cached, ok
}

func ragPrepareFilteredFTSQuery(tenant string, key ragFilteredFTSQueryCacheKey, cache ftsDocCacheEntry) ragFilteredFTSQuery {
	table, colsKey, query, filter := key.table, key.cols, key.query, key.filter
	node, candidates := ragFilteredFTSBasePlan(tenant, table, colsKey, query, cache, filter)
	if node == nil {
		return ragFilteredFTSQuery{}
	}
	var rows []int32
	if candidates.unrestricted {
		// filter is the authorized set itself, already resolved once and
		// cached (ragRowFilterCache) for reuse across many requests from one
		// principal — filter.int32Rows() reuses its own memoized []int32
		// view instead of ragIntersectFTSCandidates copying the identical
		// content again on every call that lands here.
		rows = filter.int32Rows()
	} else {
		rows = ragIntersectFTSCandidates(candidates, filter.rows)
	}
	prepared := ragFilteredFTSQuery{rows: rows}
	if len(prepared.rows) > 0 {
		filteredCache, idf := ragFilteredFTSStatistics(table, colsKey, cache, filter)
		prepared.node = ftsBindIDF(node, idf, filteredCache.termIDs)
		prepared.stats = ragFilteredFTSStats{numDocs: filteredCache.numDocs, avgDocLen: filteredCache.avgDocLen}
	}
	if !filter.mayRetain() {
		return prepared
	}
	const mapSlot = uint64(unsafe.Sizeof(key) + unsafe.Sizeof(prepared) + 32)
	prepared.bytes = mapSlot + uint64(len(colsKey)) + uint64(len(query)) + ftsPreparedNodeBytes(prepared.node)
	if !candidates.unrestricted {
		prepared.bytes += uint64(cap(prepared.rows)) * 4
	}
	if prepared.bytes > ragFilteredFTSQueryCacheMaxBytes {
		return prepared
	}
	ragFilteredFTSQueryCacheMu.Lock()
	if cached, ok := ragFilteredFTSQueryCache[key]; ok {
		ragFilteredFTSQueryCacheMu.Unlock()
		return cached
	}
	if filter.mayRetainIn(ragFTSPlanFilterDependent) {
		limit := ragFilteredFTSQueryCacheMaxBytes - prepared.bytes
		if len(ragFilteredFTSQueryCache) >= ragFilteredFTSQueryCacheMaxEntries || ragFilteredFTSQueryCacheBytes > limit {
			for oldKey, old := range ragFilteredFTSQueryCache {
				deleteRAGFilteredFTSQueryLocked(oldKey, old)
				if len(ragFilteredFTSQueryCache) < ragFilteredFTSQueryCacheMaxEntries && ragFilteredFTSQueryCacheBytes <= limit {
					break
				}
			}
		}
		key.query = strings.Clone(query)
		ragFilteredFTSQueryCache[key] = prepared
		ragFilteredFTSQueryCacheBytes += prepared.bytes
	}
	ragFilteredFTSQueryCacheMu.Unlock()
	return prepared
}

func deleteRAGFilteredFTSQueryLocked(key ragFilteredFTSQueryCacheKey, entry ragFilteredFTSQuery) {
	delete(ragFilteredFTSQueryCache, key)
	ragFilteredFTSQueryCacheBytes -= entry.bytes
}

// Scoring transfers its heap storage to the caller. Keep the longest ranked
// prefix that fits without evicting another plan. A concurrent purge or a
// larger search can finish while this request is scoring.
func ragCacheFilteredFTSHits(key ragFilteredFTSQueryCacheKey, node *ftsQueryNode, hits []ftsScored, k int) {
	ragFilteredFTSQueryCacheMu.Lock()
	defer ragFilteredFTSQueryCacheMu.Unlock()
	plan, ok := ragFilteredFTSQueryCache[key]
	if !ok || plan.node != node || plan.complete || len(plan.hits) >= k || !key.filter.mayRetain() {
		return
	}
	const hitSize = uint64(unsafe.Sizeof(ftsScored{}))
	old, next := uint64(cap(plan.hits))*hitSize, uint64(cap(hits))*hitSize
	total := ragFilteredFTSQueryCacheBytes - old + next
	if total > ragFilteredFTSQueryCacheMaxBytes {
		return
	}
	plan.hits, plan.complete = hits, len(hits) < k
	plan.bytes = plan.bytes - old + next
	key.query = strings.Clone(key.query)
	ragFilteredFTSQueryCache[key] = plan
	ragFilteredFTSQueryCacheBytes = total
}

func ragFilteredFTSBasePlan(tenant string, table *storage.Table, colsKey string, query string, cache ftsDocCacheEntry, filter *ragRowFilter) (*ftsQueryNode, ftsCandidates) {
	node := parseCachedFTSQuery(query)
	if node == nil {
		return nil, ftsCandidates{}
	}
	if _, ok := ftsRootLiteralORTerms(node); ok {
		// Literal terms need no wildcard expansion or corpus-wide weights.
		// Limit union work to the size of the authorized scan.
		limit := min(len(filter.rows), len(cache.docs)/2)
		return node, ftsQueryCandidatesLimit(node, cache.postings, len(cache.docs), limit)
	}
	return prepareFTSQueryKeyed(tenant, table, colsKey, query, cache)
}

func ragIntersectFTSCandidates(candidates ftsCandidates, allowed []int) []int32 {
	if candidates.unrestricted {
		out := make([]int32, 0, len(allowed))
		for _, rowID := range allowed {
			out = append(out, int32(rowID))
		}
		return out
	}
	cand := candidates.rows
	if len(cand) > 0 && len(allowed) > 0 {
		if len(cand)/len(allowed) >= 16 {
			out, _ := retrievalIntersectSparse(allowed, cand, make([]int32, 0, len(allowed)))
			return out
		}
		if len(allowed)/len(cand) >= 16 {
			out, _ := retrievalIntersectSparse(cand, allowed, make([]int32, 0, len(cand)))
			return out
		}
	}
	rows := make([]int32, 0, min(len(cand), len(allowed)))
	i, j := 0, 0
	for i < len(cand) && j < len(allowed) {
		candidate := int(cand[i])
		allow := allowed[j]
		switch {
		case candidate < allow:
			i++
		case candidate > allow:
			j++
		default:
			rows = append(rows, cand[i])
			i++
			j++
		}
	}
	return rows
}

// ragFilteredFTSStatistics returns a cache view whose BM25 length
// normalization and IDF function are confined to filter. This intentionally
// keeps the shared term dictionary/postings arena corpus-wide for fast query
// parsing, but no unauthorized document contributes to an observable score.
func ragFilteredFTSStatistics(table *storage.Table, colsKey string, cache ftsDocCacheEntry, filter *ragRowFilter) (ftsDocCacheEntry, ftsIDFFunc) {
	key := ragFilteredFTSStatsCacheKey{
		table: table, version: table.Version, cols: colsKey, filter: filter,
	}
	ragFilteredFTSStatsCacheMu.RLock()
	stats, ok := ragFilteredFTSStatsCache[key]
	ragFilteredFTSStatsCacheMu.RUnlock()
	if !ok {
		var totalDocLen float64
		for _, rowID := range filter.rows {
			if rowID < 0 || rowID >= len(cache.docs) || !cache.docs[rowID].Valid {
				continue
			}
			stats.numDocs++
			totalDocLen += cache.docs[rowID].DocLen
		}
		if stats.numDocs > 0 {
			stats.avgDocLen = totalDocLen / float64(stats.numDocs)
		}
		if filter.mayRetain() {
			ragFilteredFTSStatsCacheMu.Lock()
			if cached, exists := ragFilteredFTSStatsCache[key]; exists {
				stats = cached
			} else if filter.mayRetainIn(ragFTSStatsFilterDependent) {
				if len(ragFilteredFTSStatsCache) >= ragFilteredFTSStatsCacheMaxEntries {
					evictOverCap(ragFilteredFTSStatsCache, ragFilteredFTSStatsCacheMaxEntries)
				}
				ragFilteredFTSStatsCache[key] = stats
			}
			ragFilteredFTSStatsCacheMu.Unlock()
		}
	}

	filteredCache := cache
	filteredCache.numDocs = stats.numDocs
	filteredCache.avgDocLen = stats.avgDocLen
	if stats.numDocs == 0 {
		return filteredCache, nil
	}

	// On a plan-cache miss, ftsBindIDF may request the same term more than
	// once. Memoize its postings/filter intersection during construction;
	// subsequent queries reuse the immutable bound tree in the plan cache.
	weights := make(map[string]float64)
	return filteredCache, func(term string) float64 {
		if weight, ok := weights[term]; ok {
			return weight
		}
		df := ragFilteredFTSDocFrequency(cache.postings[term], filter.rows)
		weight := 0.0
		if df > 0 {
			n := float64(stats.numDocs)
			weight = math.Log(1 + (n-float64(df)+0.5)/(float64(df)+0.5))
		}
		weights[term] = weight
		return weight
	}
}

func ragFilteredFTSDocFrequency(postings []int32, allowed []int) int {
	if start, end, contiguous := ftsPostingRange(postings, allowed); contiguous {
		return end - start
	}
	if len(postings) > 0 && len(allowed) > 0 {
		if len(postings)/len(allowed) >= 16 {
			_, count := retrievalIntersectSparse(allowed, postings, nil)
			return count
		}
		if len(allowed)/len(postings) >= 16 {
			_, count := retrievalIntersectSparse(postings, allowed, nil)
			return count
		}
	}
	count := 0
	i, j := 0, 0
	for i < len(postings) && j < len(allowed) {
		posting := int(postings[i])
		switch {
		case posting < allowed[j]:
			i++
		case posting > allowed[j]:
			j++
		default:
			count++
			i++
			j++
		}
	}
	return count
}

// purgeRAGPreFilterCachesFor eagerly releases table pointers when a table is
// dropped or restored after a failed statement. The row-filter keys are based
// on table pointers rather than tenant names, so a same-named table in another
// tenant may be evicted too; that only causes a harmless lazy rebuild.
func purgeRAGPreFilterCachesFor(table string) {
	var detached ragDetachedFilters
	ragRowFilterCacheMu.Lock()
	for key, filter := range ragRowFilterCache {
		if key.table != nil && strings.EqualFold(key.table.Name, table) {
			deleteRAGRowFilterLocked(key, filter, &detached)
		}
	}
	ragRowFilterCacheMu.Unlock()
	// The FTS maps are purged by table name below, including entries
	// made by standalone filters that never entered the primary cache.
	detached.caches &= ragContextFilterDependent | ragANNFilterDependent
	detached.purge()

	ragFilteredFTSQueryCacheMu.Lock()
	for key, entry := range ragFilteredFTSQueryCache {
		if key.table != nil && strings.EqualFold(key.table.Name, table) {
			deleteRAGFilteredFTSQueryLocked(key, entry)
		}
	}
	ragFilteredFTSQueryCacheMu.Unlock()

	ragColdFTSCache.Lock()
	for key := range ragColdFTSCache.hits {
		if strings.EqualFold(key.table.Name, table) {
			delete(ragColdFTSCache.hits, key)
		}
	}
	ragColdFTSCache.Unlock()

	ragFilteredFTSStatsCacheMu.Lock()
	for key := range ragFilteredFTSStatsCache {
		if key.table != nil && strings.EqualFold(key.table.Name, table) {
			delete(ragFilteredFTSStatsCache, key)
		}
	}
	ragFilteredFTSStatsCacheMu.Unlock()
}

// ragFilterSource keeps neighbor expansion inside the same authorization set.
// Without this, a permitted hit could expand into an adjacent, unauthorized
// chunk after retrieval had correctly excluded that chunk.
func ragFilterSource(source ragSource, filter *ragRowFilter) ragSource {
	if filter == nil || !source.tableSource {
		return source
	}
	// Keep the original physical rows and carry the immutable authorization set
	// alongside them. Building a compact copy forced both row renumbering and a
	// full neighbor-index rebuild for every request.
	// getRAGContextIndex includes the filter identity in its key, so different
	// ACL slices remain isolated while repeated queries reuse their own index.
	source.rowFilter = filter
	return source
}

// VecSearchFilteredTableFunc exposes exact, pre-filtered vector retrieval
// without overloading VEC_SEARCH's legacy positional metric/index arguments.
//
// VEC_SEARCH_FILTERED(table, column, query_vector, k, options_json)
// options_json accepts metric, index, max_distance, and a required pre_filter
// object.
type VecSearchFilteredTableFunc struct{}

func (f *VecSearchFilteredTableFunc) Name() string { return "VEC_SEARCH_FILTERED" }

func (f *VecSearchFilteredTableFunc) ValidateArgs(args []Expr) error {
	if len(args) != 5 {
		return fmt.Errorf("VEC_SEARCH_FILTERED requires 5 arguments: (table, column, query_vector, k, options_json)")
	}
	return nil
}

func (f *VecSearchFilteredTableFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, err
	}
	table, hits, metric, err := f.searchCandidates(ctx, args, env, row, nil)
	if err != nil {
		return nil, err
	}
	return materializeVecCandidates(table, hits, metric), nil
}

func (f *VecSearchFilteredTableFunc) searchCandidates(ctx context.Context, args []Expr, env ExecEnv, row Row, projection *Select) (*storage.Table, []vecScoredRow, string, error) {
	a, err := vecParseArgs(env, args[:4], row)
	if err != nil {
		return nil, nil, "", err
	}
	opts, err := ragOptionsArg(env, args[4], row, f.Name())
	if err != nil {
		return nil, nil, "", err
	}
	if opts.PreFilter == nil {
		return nil, nil, "", fmt.Errorf("%s: options_json requires pre_filter", f.Name())
	}
	if opts.Metric != "" {
		a.metric = normalizeVecMetric(opts.Metric)
		if a.metric == "" {
			return nil, nil, "", fmt.Errorf("%s: unknown metric %q", f.Name(), opts.Metric)
		}
	}
	if opts.Index != "" {
		a.indexMode = normalizeVecIndexMode(opts.Index)
		if a.indexMode == "" {
			return nil, nil, "", fmt.Errorf("%s: unknown index %q", f.Name(), opts.Index)
		}
	}
	if err := validateVecMaxDistance(a.metric, opts.MaxDistance); err != nil {
		return nil, nil, "", fmt.Errorf("%s: %w", f.Name(), err)
	}
	a.projection = projection
	if table, hits, err := pagedFilteredVectors(ctx, env, a, opts.PreFilter, opts.MaxDistance); err != nil {
		return nil, nil, "", fmt.Errorf("%s: %w", f.Name(), err)
	} else if table != nil {
		return table, hits, a.metric, nil
	}
	table, tenant, err := ragGetSourceTable(env, a.tableName)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%s: table %q not found: %w", f.Name(), a.tableName, err)
	}
	filter, err := ragBuildRowFilterContext(ctx, tenant, table, opts.PreFilter)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%s: %w", f.Name(), err)
	}
	rows, err := ragVecSearchCandidatesFiltered(ctx, env, a, table, filter)
	if err != nil {
		return nil, nil, "", fmt.Errorf("%s: %w", f.Name(), err)
	}
	return table, trimVecDistance(rows, opts.MaxDistance), a.metric, nil
}

// FTSSearchFilteredTableFunc exposes FTS pre-filtering without making the
// existing FTS_SEARCH(column...) suffix ambiguous.
//
// FTS_SEARCH_FILTERED(table, query, k, options_json [, column1, column2...])
type FTSSearchFilteredTableFunc struct{}

func (f *FTSSearchFilteredTableFunc) Name() string { return "FTS_SEARCH_FILTERED" }

func (f *FTSSearchFilteredTableFunc) ValidateArgs(args []Expr) error {
	if len(args) < 4 {
		return fmt.Errorf("FTS_SEARCH_FILTERED requires at least 4 arguments: (table, query, k, options_json [, columns...])")
	}
	return nil
}

func (f *FTSSearchFilteredTableFunc) Execute(ctx context.Context, args []Expr, env ExecEnv, row Row) (*ResultSet, error) {
	if err := f.ValidateArgs(args); err != nil {
		return nil, err
	}
	table, hits, err := f.searchCandidates(ctx, args, env, row)
	if err != nil {
		return nil, err
	}
	return materializeFTSCandidates(table, hits), nil
}

func (f *FTSSearchFilteredTableFunc) searchCandidates(ctx context.Context, args []Expr, env ExecEnv, row Row) (*storage.Table, []ftsScored, error) {
	tableName, err := ragRequiredStringArg(env, args[0], row, f.Name(), "table")
	if err != nil {
		return nil, nil, err
	}
	query, err := ragRequiredStringArg(env, args[1], row, f.Name(), "query")
	if err != nil {
		return nil, nil, err
	}
	kValue, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, nil, fmt.Errorf("%s k: %w", f.Name(), err)
	}
	k, err := toInt(kValue)
	if err != nil || k <= 0 {
		if err == nil {
			err = fmt.Errorf("must be > 0")
		}
		return nil, nil, fmt.Errorf("%s k: %w", f.Name(), err)
	}
	opts, err := ragOptionsArg(env, args[3], row, f.Name())
	if err != nil {
		return nil, nil, err
	}
	if opts.PreFilter == nil {
		return nil, nil, fmt.Errorf("%s: options_json requires pre_filter", f.Name())
	}
	table, tenant, err := ragGetSourceTable(env, tableName)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: table %q not found: %w", f.Name(), tableName, err)
	}
	searchCols := ragFTSColumns(table, env, args[4:], row)
	filter, err := ragBuildRowFilterContext(ctx, tenant, table, opts.PreFilter)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", f.Name(), err)
	}
	results, err := ragFTSSearchCandidatesFiltered(ctx, tenant, table, query, k, searchCols, filter)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", f.Name(), err)
	}
	return table, results, nil
}

func ragOptionsArg(env ExecEnv, expr Expr, row Row, function string) (ragSearchOptions, error) {
	value, err := evalExpr(env, expr, row)
	if err != nil {
		return ragSearchOptions{}, fmt.Errorf("%s options: %w", function, err)
	}
	raw, ok := value.(string)
	if !ok {
		return ragSearchOptions{}, fmt.Errorf("%s: options_json must be a JSON string, got %T", function, value)
	}
	opts, err := ragParseSearchOptions(raw)
	if err != nil {
		return ragSearchOptions{}, fmt.Errorf("%s: invalid options JSON: %w", function, err)
	}
	return opts, nil
}

func ragRequiredStringArg(env ExecEnv, expr Expr, row Row, function, argument string) (string, error) {
	value, err := evalExpr(env, expr, row)
	if err != nil {
		return "", fmt.Errorf("%s %s: %w", function, argument, err)
	}
	text, ok := value.(string)
	if !ok || strings.TrimSpace(text) == "" {
		return "", fmt.Errorf("%s: %s must be a non-empty string", function, argument)
	}
	return text, nil
}

func ragFTSColumns(table *storage.Table, env ExecEnv, args []Expr, row Row) []int {
	searchCols := make([]int, 0, len(args))
	for _, arg := range args {
		value, err := evalExpr(env, arg, row)
		if err != nil {
			continue
		}
		column, ok := value.(string)
		if !ok {
			continue
		}
		if pos, err := table.ColIndex(column); err == nil {
			searchCols = append(searchCols, pos)
		}
	}
	if len(searchCols) == 0 {
		for i := range table.Cols {
			searchCols = append(searchCols, i)
		}
	}
	return searchCols
}

func init() {
	RegisterTableFunc(&VecSearchFilteredTableFunc{})
	RegisterTableFunc(&FTSSearchFilteredTableFunc{})
}
