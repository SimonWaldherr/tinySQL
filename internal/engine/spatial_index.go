// A lazy, version-invalidated spatial index for GEO_SEARCH, following the
// exact same shape as the Vector index (vector_index.go) and FTS's doc
// cache (fts.go): tinySQL has no R-tree and no CREATE INDEX ... USING
// clause, so a fundamentally different index structure is bolted on the
// side as a table-valued-function-scoped cache rather than wired into the
// query planner (which today only ever recognizes *Binary comparisons in a
// WHERE clause, never a *FuncCall predicate like GEO_DWITHIN).
//
// The structure itself is a fixed-size equirectangular lon/lat grid: each
// row's geometry is bucketed into every cell its bounding box touches, by
// its own bounding box (not just its centroid), so a geometry spanning
// several cells is a candidate from all of them. Candidate selection is
// deliberately a superset filter -- GEO_SEARCH always re-verifies every
// candidate against the exact, unmodified GEO_WITHIN_BBOX/GEO_DWITHIN math
// (geo_search.go), the same "index narrows, per-row function call verifies"
// division of labor plan_range_index.go already documents for its own
// 1-D range seeks.
package engine

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/resources"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	// geoGridTargetRowsPerCell aims for roughly this many candidate rows per
	// cell at query time -- small enough that the residual exact-test stays
	// cheap, large enough that cell bookkeeping overhead does not dominate.
	geoGridTargetRowsPerCell = 8
	// geoGridMinCellSizeDegrees floors cell size so an all-identical-point
	// (or otherwise zero-extent) table doesn't divide by zero when computing
	// cell size from its bounding box.
	geoGridMinCellSizeDegrees = 1e-6
	// geoGridMaxCellsPerGeometry bounds how many cells one geometry's bbox
	// may be fanned out into. A single geometry spanning most of the grid
	// (e.g. one huge country polygon sharing a table with many small points)
	// would otherwise touch nearly every cell, defeating the index; such
	// geometries are instead added to a small overflow list every query
	// always checks, same as a table with no useful index at all would.
	geoGridMaxCellsPerGeometry = 4096
	// geoGridCacheMaxEntries bounds the index cache, mirroring
	// vecIndexCacheMaxEntries (vector_index.go).
	geoGridCacheMaxEntries = 64
)

type geoCellID struct {
	X int32
	Y int32
}

type geoIndexCacheKey struct {
	tenant string
	table  string
	colIdx int
}

// Columns retain the immutable grid in coordinate order for rectangle seeks.
// The hash grid still handles tiny windows without binary-search overhead.
type geoGridColumn struct {
	x     int32
	cells []geoGridColumnCell
}

type geoGridColumnCell struct {
	y    int32
	rows []int32
}

// Point layers have one posting per valid row. Consecutive cells in a
// longitude column cover a consecutive range in rows, including empty cells.
type geoPointGrid struct {
	minX, minY float64 // floored cell coordinates before rebasing
	height     int
	offsets    []int32
	rows       []int32
}

// Grid centroids are planar coordinates. Cache the latitude cosine alongside
// them for distance queries in the space a geoPoint uses for optional Z.
type geoGridCentroid struct {
	Lon, Lat float64
	cosLat   float64
}

func (p geoGridCentroid) point() geoPoint {
	return geoPoint{Lon: p.Lon, Lat: p.Lat}
}

func (p geoGridCentroid) isWGS84() bool {
	return math.Abs(p.Lon) <= 180 && math.Abs(p.Lat) <= 90
}

func (p geoGridCentroid) distanceFrom(lat, cosLat, lon float64) float64 {
	return haversineMetersWithCosines(lat, cosLat, lon, p.Lat, p.cosLat, p.Lon)
}

type geoGridIndex struct {
	points      *geoPointGrid
	columns     []geoGridColumn
	table       *storage.Table
	version     int
	cellSizeLon float64
	cellSizeLat float64
	// bounds is the union geometry extent used to build the grid. Intersecting
	// a query with it before converting to cell coordinates prevents a broad
	// query from walking millions of cells that the sparse grid cannot contain
	// (especially for a zero-extent point corpus at the minimum cell size).
	bounds    geoEditBBox
	cells     map[geoCellID][]int32
	overflow  []int32
	centroids []geoGridCentroid
	// bboxes retains the already-computed per-row extent. GIS/RAG viewport
	// filters can therefore perform an exact bbox residual check without
	// reparsing GeoJSON after the grid has narrowed the candidate set.
	bboxes      []geoEditBBox
	valid       []bool
	validCount  int
	uniqueCells bool // no row occurs in multiple cells; overflow rows are disjoint
	// Polygon centroids can fall outside their extent, for example when
	// subtracting holes whose signed areas almost cancel the exterior.
	// Keep these rows available to centroid queries separately.
	centroidOutliers []int32
	postingBytes     uint64
	cacheBytes       uint64
}

var (
	geoGridCacheMu       sync.RWMutex
	geoGridCache         = make(map[geoIndexCacheKey]*geoGridIndex)
	geoGridCacheBytes    uint64
	geoGridCacheMaxBytes = cacheByteLimit("TINYSQL_GEO_CACHE_BYTES", uint64(resources.MemoryLimit())/16)
	geoGridBuilds        = make(map[geoIndexCacheKey]*geoGridBuild)
)

// purgeGeoGridCachesFor drops every cached grid index for one table, the
// GEO_SEARCH counterpart of purgeVectorCachesFor (vector_search.go) --
// called from the same DROP TABLE / rollback call sites so a dropped and
// recreated table's stale row indices can never leak through.
func purgeGeoGridCachesFor(tenant, table string) {
	geoGridCacheMu.Lock()
	for k := range geoGridCache {
		if k.tenant == tenant && k.table == table {
			deleteGeoGridLocked(k)
		}
	}
	geoGridCacheMu.Unlock()
}

func cachedGeoGridIndex(key geoIndexCacheKey, table *storage.Table) *geoGridIndex {
	geoGridCacheMu.RLock()
	idx := geoGridCache[key]
	geoGridCacheMu.RUnlock()
	if idx != nil && idx.table == table && idx.version == table.Version {
		return idx
	}
	return nil
}

func getGeoGridIndex(ctx context.Context, tenant string, table *storage.Table, colIdx int) (*geoGridIndex, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	key := geoIndexCacheKey{tenant: tenant, table: table.Name, colIdx: colIdx}

	for {
		if idx := cachedGeoGridIndex(key, table); idx != nil {
			return idx, nil
		}

		geoGridCacheMu.Lock()
		if idx := geoGridCache[key]; idx != nil && idx.table == table && idx.version == table.Version {
			geoGridCacheMu.Unlock()
			return idx, nil
		}
		if call := geoGridBuilds[key]; call != nil {
			geoGridCacheMu.Unlock()
			select {
			case <-call.done:
				// Share even a grid too large to retain. The same key may refer
				// to a different database, or the builder may have been canceled.
				if idx := call.idx; idx != nil && idx.table == table && idx.version == table.Version {
					return idx, nil
				}
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			continue
		}
		call := &geoGridBuild{done: make(chan struct{})}
		geoGridBuilds[key] = call
		geoGridCacheMu.Unlock()

		idx, err := buildGeoGridIndex(ctx, table, colIdx)
		if err == nil {
			idx.cacheBytes = idx.estimatedBytes(key)
		}

		geoGridCacheMu.Lock()
		delete(geoGridBuilds, key)
		if err == nil {
			call.idx = idx
			putGeoGridLocked(key, idx)
		}
		close(call.done)
		geoGridCacheMu.Unlock()
		return idx, err
	}
}

// geoGridParallelMinRows is the table size from which the first pass fans out
// over several goroutines; below it the goroutines cost more than they save.
const geoGridParallelMinRows = 4096

// scanRows is the build's first pass: decode every row's geometry once and
// record its bbox and centroid in idx. Rows are independent and each writes only
// its own slots of idx, so a large table is split into contiguous ranges that
// run in parallel; the union bbox is merged afterwards (min and max do not
// depend on order). It returns the union and the number of indexed rows.
func (idx *geoGridIndex) scanRows(ctx context.Context, table *storage.Table, colIdx int) (geoEditBBox, int, error) {
	n := len(table.Rows)
	workers := min(resources.Workers(), n/geoGridParallelMinRows*2, 16)
	if workers <= 1 {
		return idx.scanRange(ctx, table, colIdx, 0, n)
	}
	type partial struct {
		union geoEditBBox
		valid int
		err   error
	}
	parts := make([]partial, workers)
	run := func(w, lo, hi int) {
		defer func() {
			if r := recover(); r != nil {
				parts[w].err = fmt.Errorf("spatial index build: %v", r)
			}
		}()
		parts[w].union, parts[w].valid, parts[w].err = idx.scanRange(ctx, table, colIdx, lo, hi)
	}
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for w := 0; w < workers; w++ {
		lo, hi := n*w/workers, n*(w+1)/workers
		if w == workers-1 {
			run(w, lo, hi)
			break
		}
		go func(w, lo, hi int) {
			defer wg.Done()
			run(w, lo, hi)
		}(w, lo, hi)
	}
	wg.Wait()
	union := geoEditBBox{}
	valid := 0
	for _, p := range parts {
		if p.err != nil {
			return geoEditBBox{}, 0, p.err
		}
		valid += p.valid
		if p.union.Set {
			union.add(geoEditPoint{X: p.union.MinX, Y: p.union.MinY})
			union.add(geoEditPoint{X: p.union.MaxX, Y: p.union.MaxY})
		}
	}
	return union, valid, nil
}

// scanRange indexes rows [lo, hi) and returns their union bbox and count.
func (idx *geoGridIndex) scanRange(ctx context.Context, table *storage.Table, colIdx, lo, hi int) (geoEditBBox, int, error) {
	union := geoEditBBox{}
	validCount := 0
	for i := lo; i < hi; i++ {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return union, validCount, err
			}
		}
		row := table.Rows[i]
		if colIdx >= len(row) || row[colIdx] == nil {
			continue
		}
		bbox, centroid, ok := geoGridGeometry(row[colIdx])
		if !ok {
			continue
		}

		idx.valid[i] = true
		idx.centroids[i] = geoGridCentroid{
			Lon: centroid.Lon, Lat: centroid.Lat, cosLat: math.Cos(centroid.Lat * math.Pi / 180),
		}
		idx.bboxes[i] = bbox
		union.add(geoEditPoint{X: bbox.MinX, Y: bbox.MinY})
		union.add(geoEditPoint{X: bbox.MaxX, Y: bbox.MaxY})
		validCount++
	}
	return union, validCount, nil
}

func geoGridGeometry(value any) (geoEditBBox, geoPoint, bool) {
	// GEOMETRY points use sorted JSON keys. TEXT can also hold points with
	// the type first. Check both layouts before trying the point decoder.
	if text, ok := value.(string); ok && (strings.HasSuffix(text, `],"type":"Point"}`) ||
		strings.HasPrefix(text, `{"type":"Point",`)) {
		if p, ok := decodeGeoPointFast(text); ok {
			box := geoEditBBox{MinX: p.Lon, MaxX: p.Lon, MinY: p.Lat, MaxY: p.Lat, Set: true}
			// Match the accumulator, including its treatment of signed zero.
			return box, geoPoint{Lon: p.Lon + 0, Lat: p.Lat + 0}, true
		}
	}
	if box, point, ok := geoPolygonSummary(value); ok {
		return box, point, true
	}
	object, err := geoSimplifyObject(value)
	if err != nil {
		return geoEditBBox{}, geoPoint{}, false
	}
	box := geoEditBBox{}
	if err := collectGeoBBox(object, &box); err != nil || !box.Set {
		return geoEditBBox{}, geoPoint{}, false
	}
	acc := geoCentroidAccumulator{}
	if err := collectGeoCentroid(object, &acc); err == nil && acc.Weight != 0 {
		return box, geoPoint{Lon: acc.X / acc.Weight, Lat: acc.Y / acc.Weight}, true
	}
	if acc.FallbackCount > 0 {
		n := float64(acc.FallbackCount)
		return box, geoPoint{Lon: (acc.FallbackSumX + 0) / n, Lat: (acc.FallbackSumY + 0) / n}, true
	}
	return geoEditBBox{}, geoPoint{}, false
}

func geoGridDimensions(union geoEditBBox, validCount int) (float64, float64, float64) {
	targetCells := validCount / geoGridTargetRowsPerCell
	if targetCells < 1 {
		targetCells = 1
	}
	cellsPerAxis := math.Ceil(math.Sqrt(float64(targetCells)))
	cellSizeLon := (union.MaxX - union.MinX) / cellsPerAxis
	cellSizeLat := (union.MaxY - union.MinY) / cellsPerAxis
	if !(cellSizeLon > geoGridMinCellSizeDegrees) {
		cellSizeLon = geoGridMinCellSizeDegrees
	}
	if !(cellSizeLat > geoGridMinCellSizeDegrees) {
		cellSizeLat = geoGridMinCellSizeDegrees
	}
	return cellSizeLon, cellSizeLat, cellsPerAxis
}

func (idx *geoGridIndex) cellRange(b geoEditBBox) (x0, x1, y0, y1 int32) {
	return int32(math.Floor(b.MinX / idx.cellSizeLon)), int32(math.Floor(b.MaxX / idx.cellSizeLon)),
		int32(math.Floor(b.MinY / idx.cellSizeLat)), int32(math.Floor(b.MaxY / idx.cellSizeLat))
}

func geoGridOverflow(x0, x1, y0, y1 int32) bool {
	count := int64(x1-x0+1) * int64(y1-y0+1)
	return count <= 0 || count > geoGridMaxCellsPerGeometry
}

// buildGeoGridIndex computes each row's bounds and centroid in one pass,
// then picks a cell size from the row count and union bbox. A second pass
// buckets each row into every cell its own bbox touches.
func buildGeoGridIndex(ctx context.Context, table *storage.Table, colIdx int) (*geoGridIndex, error) {
	idx := &geoGridIndex{table: table, version: table.Version, uniqueCells: true}
	n := len(table.Rows)
	idx.valid = make([]bool, n)
	idx.centroids = make([]geoGridCentroid, n)
	idx.bboxes = make([]geoEditBBox, n)
	union, validCount, err := idx.scanRows(ctx, table, colIdx)
	if err != nil {
		return nil, err
	}

	idx.bounds = union
	idx.validCount = validCount
	idx.cellSizeLon, idx.cellSizeLat = geoGridMinCellSizeDegrees, geoGridMinCellSizeDegrees
	if validCount == 0 {
		return idx, nil
	}

	cellSizeLon, cellSizeLat, cellsPerAxis := geoGridDimensions(union, validCount)
	idx.cellSizeLon, idx.cellSizeLat = cellSizeLon, cellSizeLat

	if ok, err := idx.buildPointGrid(ctx, cellsPerAxis); err != nil {
		return nil, err
	} else if ok {
		return idx, nil
	}

	idx.cells = make(map[geoCellID][]int32)
	for i := 0; i < n; i++ {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return nil, err
			}
		}
		if !idx.valid[i] {
			continue
		}
		bbox := idx.bboxes[i]
		p := idx.centroids[i]
		if (p.Lon < bbox.MinX || p.Lon > bbox.MaxX || p.Lat < bbox.MinY || p.Lat > bbox.MaxY) && geoSearchFinite(p.Lon, p.Lat) {
			idx.centroidOutliers = append(idx.centroidOutliers, int32(i))
		}
		minCX, maxCX, minCY, maxCY := idx.cellRange(bbox)
		if geoGridOverflow(minCX, maxCX, minCY, maxCY) {
			idx.overflow = append(idx.overflow, int32(i))
			continue
		}
		if minCX != maxCX || minCY != maxCY {
			idx.uniqueCells = false
		}
		for cx := minCX; cx <= maxCX; cx++ {
			for cy := minCY; cy <= maxCY; cy++ {
				cell := geoCellID{X: cx, Y: cy}
				idx.cells[cell] = append(idx.cells[cell], int32(i))
			}
		}
	}
	idx.buildColumns()
	return idx, nil
}

// buildPointGrid counts cell occupants and scatters row IDs into one array.
// The grid dimensions are bounded by the target cell count even for a sparse
// layer. An extent spanning more than one point needs the general grid.
func (idx *geoGridIndex) buildPointGrid(ctx context.Context, cellsPerAxis float64) (bool, error) {
	if len(idx.valid) > math.MaxInt32 {
		return false, nil
	}
	dx, dy := idx.cellSizeLon, idx.cellSizeLat
	x0, y0 := math.Floor(idx.bounds.MinX/dx), math.Floor(idx.bounds.MinY/dy)
	nx := math.Floor(idx.bounds.MaxX/dx) - x0 + 1
	ny := math.Floor(idx.bounds.MaxY/dy) - y0 + 1
	// Flooring both endpoints can add a cell. Guard against non-finite
	// coordinates and loss of precision at extreme projected coordinates.
	if !(nx >= 1 && nx <= cellsPerAxis+2 && ny >= 1 && ny <= cellsPerAxis+2) {
		return false, nil
	}
	height := int(ny)
	offsets := make([]int32, int(nx)*height+1)
	cell := func(p geoGridCentroid) int {
		return int(math.Floor(p.Lon/dx)-x0)*height + int(math.Floor(p.Lat/dy)-y0)
	}
	for i, valid := range idx.valid {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return false, err
			}
		}
		if !valid {
			continue
		}
		b, p := idx.bboxes[i], idx.centroids[i]
		if b.MinX != b.MaxX || b.MinY != b.MaxY || b.MinX != p.Lon || b.MinY != p.Lat {
			return false, nil
		}
		offsets[cell(p)]++
	}
	// Prefix sums give each cell's exclusive end. Inserting in reverse
	// leaves the starts in the same array and preserves physical row order.
	for i := 1; i < len(offsets); i++ {
		offsets[i] += offsets[i-1]
	}
	rows := make([]int32, idx.validCount)
	for i := len(idx.valid) - 1; i >= 0; i-- {
		if i&1023 == 0 {
			if err := checkCtx(ctx); err != nil {
				return false, err
			}
		}
		if idx.valid[i] {
			pos := cell(idx.centroids[i])
			offsets[pos]--
			rows[offsets[pos]] = int32(i)
		}
	}
	idx.points = &geoPointGrid{minX: x0, minY: y0, height: height, offsets: offsets, rows: rows}
	idx.postingBytes = 4 * uint64(len(rows))
	return true, nil
}

// Each intersecting column contributes a single span. Count it before
// copying so a viewport allocates exactly the IDs it returns.
func (g *geoPointGrid) candidates(minX, minY, maxX, maxY float64) []int32 {
	if !(minX <= maxX && minY <= maxY) {
		return nil
	}
	lo, hi := int(math.Floor(minX)-g.minX), int(math.Floor(maxX)-g.minX)
	y := int(math.Floor(minY) - g.minY)
	height := int(math.Floor(maxY)-g.minY) + 1 - y
	first, last := lo*g.height+y, hi*g.height+y
	// All columns between two isolated clusters can be empty.
	if g.offsets[first] == g.offsets[last+height] {
		return nil
	}
	if lo == hi || height == g.height {
		return slices.Clone(g.rows[g.offsets[first]:g.offsets[last+height]])
	}
	total := 0
	for pos := first; pos <= last; pos += g.height {
		total += int(g.offsets[pos+height] - g.offsets[pos])
	}
	out := make([]int32, 0, total)
	for pos := first; pos <= last; pos += g.height {
		out = append(out, g.rows[g.offsets[pos]:g.offsets[pos+height]]...)
	}
	return out
}

func (idx *geoGridIndex) buildColumns() {
	keys := make([]geoCellID, 0, len(idx.cells))
	idx.postingBytes = 0
	for key, rows := range idx.cells {
		idx.postingBytes += 4 * uint64(cap(rows))
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].X != keys[j].X {
			return keys[i].X < keys[j].X
		}
		return keys[i].Y < keys[j].Y
	})
	cells := make([]geoGridColumnCell, len(keys))
	for start := 0; start < len(keys); {
		end := start
		for end < len(keys) && keys[end].X == keys[start].X {
			cells[end] = geoGridColumnCell{y: keys[end].Y, rows: idx.cells[keys[end]]}
			end++
		}
		idx.columns = append(idx.columns, geoGridColumn{x: keys[start].X, cells: cells[start:end]})
		start = end
	}
}

// candidatesBBox returns every row (deduplicated) whose cell range overlaps
// the query bbox, plus every overflow row -- a superset of rows that could
// possibly satisfy GEO_WITHIN_BBOX; the caller re-verifies exactly.
func (idx *geoGridIndex) candidatesBBox(minLon, minLat, maxLon, maxLat float64) []int32 {
	if minLon > maxLon {
		minLon, maxLon = maxLon, minLon
	}
	if minLat > maxLat {
		minLat, maxLat = maxLat, minLat
	}
	if !idx.bounds.Set || maxLon < idx.bounds.MinX || minLon > idx.bounds.MaxX ||
		maxLat < idx.bounds.MinY || minLat > idx.bounds.MaxY {
		return nil
	}
	// A query covering the complete extent needs no cell traversal or
	// deduplication. Row order is already deterministic in this path.
	if minLon <= idx.bounds.MinX && maxLon >= idx.bounds.MaxX && minLat <= idx.bounds.MinY && maxLat >= idx.bounds.MaxY {
		count := idx.validCount
		if count == len(idx.valid) {
			out := make([]int32, count)
			for row := range out {
				out[row] = int32(row)
			}
			return out
		}
		out := make([]int32, 0, count)
		for row, valid := range idx.valid {
			if valid {
				out = append(out, int32(row))
			}
		}
		return out
	}
	// The result cannot change outside the indexed data extent. Clamping here
	// also keeps extreme-but-finite inputs away from int32 conversion overflow.
	minLon = math.Max(minLon, idx.bounds.MinX)
	maxLon = math.Min(maxLon, idx.bounds.MaxX)
	minLat = math.Max(minLat, idx.bounds.MinY)
	maxLat = math.Min(maxLat, idx.bounds.MaxY)
	if idx.points != nil {
		return idx.points.candidates(minLon/idx.cellSizeLon, minLat/idx.cellSizeLat, maxLon/idx.cellSizeLon, maxLat/idx.cellSizeLat)
	}
	minCX, maxCX, minCY, maxCY := idx.cellRange(geoEditBBox{
		MinX: minLon, MaxX: maxLon, MinY: minLat, MaxY: maxLat,
	})

	// Point layers have no duplicates. Dense polygon queries use a compact
	// bitmap; selective queries keep a sparse set so a tiny viewport does not
	// allocate scratch memory proportional to a very large source table.
	cellCount := (int64(maxCX) - int64(minCX) + 1) * (int64(maxCY) - int64(minCY) + 1)
	useBitmap := !idx.uniqueCells && cellCount >= int64(len(idx.cells))/64
	var bitmap []uint64
	var seen map[int32]bool
	if useBitmap {
		bitmap = make([]uint64, (len(idx.valid)+63)/64)
	} else if !idx.uniqueCells {
		seen = make(map[int32]bool)
	}
	var out []int32
	addRows := func(rows []int32) {
		if idx.uniqueCells {
			out = append(out, rows...)
		} else if useBitmap {
			for _, row := range rows {
				bitmap[row/64] |= uint64(1) << (uint(row) % 64)
			}
		} else {
			for _, row := range rows {
				if !seen[row] {
					seen[row] = true
					out = append(out, row)
				}
			}
		}
	}
	// Overflow rows sit outside cell-based indexing entirely, so every query
	// used to add all of them as candidates unconditionally, even ones whose
	// own stored bbox (already computed once at build time) cannot possibly
	// overlap this query window. Rejecting those here first is a pure
	// narrowing of an already-superset candidate list — using the same
	// rectangle test the final exact residual check performs anyway — so it
	// cannot drop a true match, only skip overflow rows the residual check
	// would have rejected regardless. Computed once and reused below, where
	// the sparse-column path re-bases out's capacity around the overflow set.
	var overflowHits []int32
	if len(idx.overflow) > 0 {
		overflowHits = idx.overflow[:0:0]
		for _, row := range idx.overflow {
			// A row without a recorded bbox (out of range for a hand-built or
			// otherwise partial index) cannot be narrowed safely, so it stays
			// a candidate — the same fail-open rule !b.Set already applies to
			// a recorded-but-empty bbox below.
			if int(row) < 0 || int(row) >= len(idx.bboxes) {
				overflowHits = append(overflowHits, row)
				continue
			}
			b := idx.bboxes[row]
			if !b.Set || (b.MaxX >= minLon && b.MinX <= maxLon && b.MaxY >= minLat && b.MinY <= maxLat) {
				overflowHits = append(overflowHits, row)
			}
		}
		addRows(overflowHits)
	}
	// Broad windows over clustered data can cover many empty cells. Scan the
	// occupied keys when that is cheaper than probing the entire rectangle.
	// Keep direct lookup for selective windows; the exact residual and final
	// row ordering remain the caller's responsibility on both paths.
	if len(idx.columns) > 0 && cellCount > 16 {
		start := sort.Search(len(idx.columns), func(i int) bool { return idx.columns[i].x >= minCX })
		// Keep the usual grid dimensions on the stack. Counting first lets point
		// layers allocate their result once; polygon layers retain deduplication.
		var scratch [64][]geoGridColumnCell
		spans := scratch[:0]
		total := len(overflowHits)
		for c := start; c < len(idx.columns) && idx.columns[c].x <= maxCX; c++ {
			cells := idx.columns[c].cells
			lo := sort.Search(len(cells), func(i int) bool { return cells[i].y >= minCY })
			hi := lo
			for hi < len(cells) && cells[hi].y <= maxCY {
				total += len(cells[hi].rows)
				hi++
			}
			if hi > lo {
				spans = append(spans, cells[lo:hi])
			}
		}
		if idx.uniqueCells {
			out = make([]int32, 0, total)
			out = append(out, overflowHits...)
		}
		for _, span := range spans {
			for _, cell := range span {
				addRows(cell.rows)
			}
		}
	} else if cellCount > int64(len(idx.cells))*4 {
		for cell, rows := range idx.cells {
			if cell.X >= minCX && cell.X <= maxCX && cell.Y >= minCY && cell.Y <= maxCY {
				addRows(rows)
			}
		}
	} else {
		for cx := minCX; cx <= maxCX; cx++ {
			for cy := minCY; cy <= maxCY; cy++ {
				addRows(idx.cells[geoCellID{X: cx, Y: cy}])
			}
		}
	}
	if useBitmap {
		count := 0
		for _, word := range bitmap {
			count += bits.OnesCount64(word)
		}
		out = make([]int32, 0, count)
		for i, word := range bitmap {
			for word != 0 {
				out = append(out, int32(i*64+bits.TrailingZeros64(word)))
				word &= word - 1
			}
		}
	}
	return out
}

func (idx *geoGridIndex) candidatesCentroidBBox(minLon, minLat, maxLon, maxLat float64) []int32 {
	rows := idx.candidatesBBox(minLon, minLat, maxLon, maxLat)
	var outliers []int32
	for _, rowID := range idx.centroidOutliers {
		if geoPointWithinBBox(idx.centroids[rowID].point(), minLon, minLat, maxLon, maxLat) {
			outliers = append(outliers, rowID)
		}
	}
	if len(outliers) == 0 {
		return rows
	}
	return geoMergeCandidateRows(rows, outliers)
}

// geoRadiusWindows bounds a spherical cap using the same Earth radius as
// haversineMeters. A linear meters-per-degree approximation can under-include
// boundary points, and any cap touching a pole must cover all longitudes.
func geoRadiusWindows(centerLon, centerLat, radiusMeters float64) [2]geoEditBBox {
	box := func(west, south, east, north float64) geoEditBBox {
		return geoEditBBox{MinX: west, MinY: south, MaxX: east, MaxY: north, Set: true}
	}
	// GEO_SEARCH historically accepts any finite center. Outside WGS84, keep
	// the candidate pass conservative and let the existing distance test decide.
	if centerLon < -180 || centerLon > 180 || centerLat < -90 || centerLat > 90 {
		return [2]geoEditBBox{box(-math.MaxFloat64, -math.MaxFloat64, math.MaxFloat64, math.MaxFloat64)}
	}
	// Round the bounds outward so floating-point error cannot exclude a point
	// accepted by the residual haversine comparison at the circle boundary.
	angle := radiusMeters/geoEarthRadiusMeters + 1e-12
	if angle >= math.Pi {
		return [2]geoEditBBox{box(-180, -90, 180, 90)}
	}
	padLat := angle * 180 / math.Pi
	minLat := math.Max(-90, centerLat-padLat)
	maxLat := math.Min(90, centerLat+padLat)
	if minLat <= -90 || maxLat >= 90 {
		return [2]geoEditBBox{box(-180, minLat, 180, maxLat)}
	}
	padLon := math.Asin(math.Min(1, math.Sin(angle)/math.Cos(centerLat*math.Pi/180))) * 180 / math.Pi
	minLon, maxLon := centerLon-padLon, centerLon+padLon

	if minLon < -180 {
		return [2]geoEditBBox{
			box(-180, minLat, maxLon, maxLat),
			box(minLon+360, minLat, 180, maxLat),
		}
	}
	if maxLon > 180 {
		return [2]geoEditBBox{
			box(minLon, minLat, 180, maxLat),
			box(-180, minLat, maxLon-360, maxLat),
		}
	}
	return [2]geoEditBBox{box(minLon, minLat, maxLon, maxLat)}
}

func (idx *geoGridIndex) candidatesRadius(centerLon, centerLat, radiusMeters float64) []int32 {
	windows := geoRadiusWindows(centerLon, centerLat, radiusMeters)
	first, second := windows[0], windows[1]
	rows := idx.candidatesCentroidBBox(first.MinX, first.MinY, first.MaxX, first.MaxY)
	if !second.Set {
		return rows
	}
	return geoMergeCandidateRows(rows, idx.candidatesCentroidBBox(second.MinX, second.MinY, second.MaxX, second.MaxY))
}

// geoMergeCandidateRows returns a private, deduplicated union. Candidate order
// is internal: GEO_SEARCH and spatial RAG sort their final matches by row ID.
func geoMergeCandidateRows(groups ...[]int32) []int32 {
	total := 0
	for _, group := range groups {
		total += len(group)
	}
	if total <= 128 {
		out := make([]int32, 0, total)
		for _, group := range groups {
			out = append(out, group...)
		}
		slices.Sort(out)
		return slices.Compact(out)
	}

	minRow, maxRow := int32(math.MaxInt32), int32(math.MinInt32)
	for _, group := range groups {
		for _, row := range group {
			minRow = min(minRow, row)
			maxRow = max(maxRow, row)
		}
	}
	span := int64(maxRow) - int64(minRow) + 1
	if span <= int64(total)*16 {
		// Bound scratch space by the candidates, not the source table size.
		// Dense unions avoid hashing each row and sorting a large result.
		bitmap := make([]uint64, (span+63)/64)
		for _, group := range groups {
			for _, row := range group {
				offset := int64(row) - int64(minRow)
				bitmap[offset/64] |= uint64(1) << (uint(offset) % 64)
			}
		}
		count := 0
		for _, word := range bitmap {
			count += bits.OnesCount64(word)
		}
		out := make([]int32, 0, count)
		for i, word := range bitmap {
			for word != 0 {
				out = append(out, int32(int64(minRow)+int64(i)*64+int64(bits.TrailingZeros64(word))))
				word &= word - 1
			}
		}
		return out
	}

	// Widely scattered IDs retain a sparse set rather than a bitmap whose
	// size could grow with the whole table for just a handful of matches.
	out := make([]int32, 0, total)
	seen := make(map[int32]struct{}, total)
	for _, group := range groups {
		for _, row := range group {
			if _, exists := seen[row]; !exists {
				seen[row] = struct{}{}
				out = append(out, row)
			}
		}
	}
	return out
}
