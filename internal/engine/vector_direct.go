package engine

import (
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/engine/search"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// A direct column borrows cells under the table read lock or a stream pin.
// Compact HNSW graphs map local node IDs through their own copy of the filter.
type vecDirectColumn struct {
	build *hnswPackedBuild
	col   int
	ids   []int
}

// HNSW construction revisits earlier nodes many times. Give the builder a
// private segment of borrowed slice headers and norms, populated in insertion
// order. Neither the published graph nor an incremental append needs it.
func (c vecSearchColumnCacheEntry) forGraphBuild(metric string) vecSearchColumnCacheEntry {
	if c.direct == nil {
		return c
	}
	if c.table.Cols[c.direct.col].Type == storage.BlobType {
		// Copy the descriptor so the query and any published filtered
		// index never retain the builder's mutable scratch.
		d := *c.direct
		d.build = &hnswPackedBuild{blobs: make([][]byte, c.rows)}
		if metricNeedsNorms(metric) {
			d.build.norms = make([]float64, c.rows)
		}
		c.direct = &d
		return c
	}
	segment := vecColumnSegment{vectors: make([][]float64, c.rows), valid: make([]bool, c.rows)}
	if metricNeedsNorms(metric) {
		segment.norms = make([]float64, c.rows)
	}
	c.normsReady = segment.norms != nil
	c.direct = nil
	c.segments = []vecColumnSegment{segment}
	return c
}

// Only stage rows admitted by the filter, even for a physical-ID graph.
func (c *vecSearchColumnCacheEntry) loadGraphRow(source *vecSearchColumnCacheEntry, row, dims int) bool {
	if source.direct == nil {
		return validCacheRow(*source, row, dims)
	}
	if c.direct != nil {
		if data, ok := source.directCell(row).([]byte); ok {
			if len(data)/4 != dims || !search.ValidPackedVector(data) {
				return false
			}
			c.direct.build.blobs[row] = data
			return true
		}
		return source.validDirectRow(row, dims)
	}
	vec, norm, ok := source.resolveDirect(row, c.normsReady)
	if !ok || len(vec) != dims {
		return false
	}
	segment := &c.segments[0]
	segment.vectors[row], segment.valid[row] = vec, true
	if c.normsReady {
		segment.norms[row] = norm
	}
	return true
}

func (c *vecSearchColumnCacheEntry) resolveDirect(row int, needNorm bool) (vec []float64, norm float64, valid bool) {
	return c.resolveDirectInto(row, needNorm, 0, nil)
}

func (c *vecSearchColumnCacheEntry) directCell(row int) any {
	if row < 0 || row >= c.rows {
		return nil
	}
	if c.direct.ids != nil {
		row = c.direct.ids[row]
	}
	cells := c.table.Rows[row]
	if c.direct.col >= len(cells) {
		return nil
	}
	return cells[c.direct.col]
}

// Training ID collection needs the shape and validity of a row, not a
// float64 copy. Check the original bytes before any training passes.
func (c *vecSearchColumnCacheEntry) validDirectRow(row, dims int) bool {
	cell := c.directCell(row)
	if data, ok := cell.([]byte); ok {
		return len(data)/4 == dims && search.ValidPackedVector(data)
	}
	v, ok := vecRowValue(cell)
	return ok && len(v) == dims
}

// Only transient distance calculations supply scratch. Graph construction
// can retain several resolved vectors at once and needs independent storage.
func (c *vecSearchColumnCacheEntry) resolveDirectInto(row int, needNorm bool, dims int, scratch *[]float64) (vec []float64, norm float64, valid bool) {
	cell := c.directCell(row)
	if data, ok := cell.([]byte); ok && scratch != nil {
		if dims == 0 || len(data)/4 != dims || len(data)%4 != 0 {
			return nil, 0, false
		}
		if len(*scratch) != dims {
			*scratch = make([]float64, dims)
		}
		vec, valid = *scratch, search.DecodePackedVector(*scratch, data)
	} else {
		vec, valid = vecRowValue(cell)
	}
	if !valid || !needNorm {
		return
	}
	return vec, vectorL2Norm(vec), true
}

// Avoid packing an entire column on every cache miss, particularly when a
// warm ANN graph only needs a few hundred cells. Never publish borrowed cells
// to the packed column cache.
func vecColumnForSearch(tenant string, table *storage.Table, col, dims int, needNorm bool) vecSearchColumnCacheEntry {
	key := vecSearchColumnCacheKey{source: table, tenant: tenant, table: table.Name, colIdx: col}
	var prior vecSearchColumnCacheEntry
	if snapshot := vecSearchColumnCacheSnapshot.Load(); snapshot != nil {
		prior = (*snapshot)[key]
		if prior.matchesColumn(table, needNorm) {
			return prior
		}
	}
	if !vecColumnOverBudget(table, col, dims, needNorm, nil) {
		return getVecColumnCache(tenant, table, col, needNorm)
	}
	if prior.table != nil && prior.version != table.Version {
		vecSearchColumnCacheMu.Lock()
		if old, ok := vecSearchColumnCache[key]; ok && old.entry.version != table.Version {
			deleteVecColumnCacheEntryLocked(key, old)
			publishVecSearchColumnCacheSnapshotLocked()
		}
		vecSearchColumnCacheMu.Unlock()
	}
	return directVecColumn(table, col, len(table.Rows))
}

func directVecColumn(table *storage.Table, col, rows int) vecSearchColumnCacheEntry {
	return vecSearchColumnCacheEntry{
		table: table, version: table.Version, structVersion: table.StructVersion(),
		rows: rows, direct: &vecDirectColumn{col: col},
	}
}

// Estimate dense payload, slice headers, validity flags and optional norms.
// A bounded sample also covers VEC_WARM (no query) and mixed dimensions without
// a full counting pass before every ANN lookup. Admission still charges actual
// capacities for columns that are packed.
func vecColumnOverBudget(table *storage.Table, col, dims int, needNorm bool, ids []int) bool {
	n := len(table.Rows)
	if ids != nil {
		n = len(ids)
	}
	if n == 0 || (table.Cols[col].Type != storage.VectorType && table.Cols[col].Type != storage.BlobType) {
		return false
	}
	perRow := vecSearchColumnCacheMaxBytes / uint64(n)
	metadata := uint64(unsafe.Sizeof([]float64(nil))) + 1
	if needNorm {
		metadata += 8
	}
	if perRow < metadata || uint64(dims) > (perRow-metadata)/8 {
		return true
	}
	for i := 0; i < n; i += max(1, n/8) {
		row := i
		if ids != nil {
			row = ids[i]
		}
		if cells := table.Rows[row]; col < len(cells) {
			var size int
			switch v := cells[col].(type) {
			case []float64:
				size = len(v)
			case []byte:
				size = len(v) / 4
			}
			if uint64(size) > (perRow-metadata)/8 {
				return true
			}
		}
	}
	return false
}
