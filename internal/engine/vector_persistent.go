package engine

import (
	"fmt"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// vecPersistentFormat versions the representation stored in
// storage.Table.VectorIndexes.  It is deliberately independent from the
// runtime graph type: old or corrupt topology is rejected and rebuilt rather
// than ever being interpreted optimistically.
//
// Format 2 marks graphs built with the neighbor-selection heuristic and the
// doubled layer-0 degree. Format 1 graphs were built by a traversal that never
// left the entry point on its upper layers, so they are rebuilt, not reused.
const vecPersistentFormat = 2

// vecPersistentHNSWHydrateHook is test-only instrumentation.  It stays nil
// in production and lets the reopen regression test prove it used persisted
// topology rather than merely rebuilding an identical deterministic graph.
var vecPersistentHNSWHydrateHook func()

func vecPersistentHNSWKey(colIdx int, metric string) string {
	return fmt.Sprintf("hnsw:%d:%s", colIdx, metric)
}

// Small graphs stay mutable to keep the first append inexpensive. For
// larger graphs, share the compact topology and detach nodes on demand.
const vecHNSWShareMinRows = 4096

// ownNode runs under the graph write lock after an append has detached
// the outer slices. Reserve space for the pending reverse link. A full
// list is pruned in place and needs no extra slot.
func (idx *vecHNSWIndex) ownNode(row, layer int) {
	word := &idx.privateNodes[row/64]
	mask := uint64(1) << (row & 63)
	if *word&mask != 0 {
		return
	}
	layers := make([][]int, len(idx.neighbors[row]))
	for i, links := range idx.neighbors[row] {
		capacity := len(links)
		if i == layer && capacity < hnswMaxNeighbors(i) {
			capacity++
		}
		if capacity == 0 {
			continue
		}
		layers[i] = make([]int, len(links), capacity)
		copy(layers[i], links)
	}
	idx.neighbors[row] = layers
	// Other nodes can still pin the entire packed snapshot.
	idx.topologyBytes += vecHNSWNodeBytes(layers)
	*word |= mask
}

// A deletion renumbers edges throughout the graph, so detach all remaining
// shared nodes in one pass. The caller holds idx.mu for writing.
func (idx *vecHNSWIndex) ownTopology() {
	if idx.sharedRows == 0 {
		return
	}
	var layers, links int
	idx.levels, idx.neighbors, layers, links = storage.CloneVectorTopologyWithCounts(idx.levels, idx.neighbors)
	idx.topologyBytes = uint64(layers)*vecHNSWLayerBytes + uint64(links)*vecHNSWLinkBytes
	idx.sharedRows, idx.privateNodes = 0, nil
}

func loadPersistentVecHNSWIndex(table *storage.Table, colIdx int, metric string, dims int, cache vecSearchColumnCacheEntry) *vecHNSWIndex {
	if table == nil {
		return nil
	}
	key := vecPersistentHNSWKey(colIdx, metric)
	table.DerivedLock()
	stored := table.VectorIndexes[key]
	if !usablePersistentVecHNSW(stored, table, colIdx, metric, dims, cache) {
		table.DerivedUnlock()
		return nil
	}
	var sharedRows int
	clone := stored
	var topologyBytes uint64
	if len(stored.Levels) >= vecHNSWShareMinRows {
		sharedRows = len(stored.Levels)
		for _, layers := range stored.Neighbors {
			topologyBytes += vecHNSWNodeBytes(layers)
		}
	} else {
		clone, topologyBytes = clonePersistentVecIndex(stored)
	}
	table.DerivedUnlock()
	if vecPersistentHNSWHydrateHook != nil {
		vecPersistentHNSWHydrateHook()
	}
	return &vecHNSWIndex{
		table:          table,
		version:        clone.Version,
		structVersion:  clone.StructVersion,
		metric:         metric,
		dims:           dims,
		entry:          clone.Entry,
		maxLevel:       clone.MaxLevel,
		levels:         clone.Levels,
		neighbors:      clone.Neighbors,
		removed:        clone.Removed,
		topologyBytes:  topologyBytes,
		trackTopology:  true,
		packedTopology: true,
		sharedRows:     sharedRows,
	}
}

func usablePersistentVecHNSW(index *storage.VectorIndex, table *storage.Table, colIdx int, metric string, dims int, cache vecSearchColumnCacheEntry) bool {
	if index == nil || index.Format != vecPersistentFormat || index.Kind != vecIndexHNSW ||
		index.Column != colIdx || index.Metric != metric || index.Dims != dims ||
		index.Version > table.Version || index.StructVersion != table.StructVersion() || index.BuiltRows < 0 || index.Removed < 0 ||
		index.BuiltRows > len(table.Rows) || len(index.Levels) != index.BuiltRows ||
		len(index.Neighbors) != index.BuiltRows {
		return false
	}
	// A graph at the current table version must cover every physical row.  A
	// partial topology with an apparently current version would otherwise pass
	// through the runtime-cache fast path and silently omit tail vectors.  A
	// deliberately older graph is valid only for an append-only extension.
	if index.Version == table.Version && index.BuiltRows != len(table.Rows) {
		return false
	}
	if index.BuiltRows == 0 {
		return index.Entry == -1 && index.MaxLevel == -1
	}
	rows := newVecRowResolver(&cache, false)
	validRow := func(row int) bool {
		if cache.direct != nil {
			return cache.validDirectRow(row, dims)
		}
		vector, _, valid := rows.resolve(row)
		return valid && len(vector) == dims
	}
	// A table can have physical rows but no valid vectors (nil or mixed
	// malformed cells). buildVecHNSWIndex represents that correctly as an
	// empty graph over a non-empty row range; retain it across reopen too.
	if index.Entry == -1 || index.MaxLevel == -1 {
		if index.Entry != -1 || index.MaxLevel != -1 {
			return false
		}
		for row := 0; row < cache.rowCount(); row++ {
			if validRow(row) {
				return false
			}
		}
		return true
	}
	if index.Entry < 0 || index.Entry >= index.BuiltRows || index.MaxLevel < 0 {
		return false
	}
	for row, layers := range index.Neighbors {
		valid := false
		if row < cache.rowCount() {
			valid = validRow(row)
		}
		if valid {
			// Every valid vector is inserted by buildVecHNSWIndex and therefore
			// owns exactly one adjacency slice per level.  Treat a missing layer
			// as corruption rather than accepting an index that merely happens
			// to return fewer ANN candidates after reopen.
			if index.Levels[row] < 0 || len(layers) != index.Levels[row]+1 {
				return false
			}
		} else if len(layers) != 0 {
			return false
		}
		if len(layers) > index.Levels[row]+1 {
			return false
		}
		for layer, neighbors := range layers {
			if len(neighbors) > hnswMaxNeighbors(layer) {
				return false
			}
			for _, neighbor := range neighbors {
				if neighbor < 0 || neighbor >= index.BuiltRows {
					return false
				}
			}
		}
	}
	return true
}

func clonePersistentVecIndex(index *storage.VectorIndex) (*storage.VectorIndex, uint64) {
	clone := *index
	var layers, links int
	clone.Levels, clone.Neighbors, layers, links = storage.CloneVectorTopologyWithCounts(index.Levels, index.Neighbors)
	bytes := uint64(layers)*vecHNSWLayerBytes + uint64(links)*vecHNSWLinkBytes
	return &clone, bytes
}

// An older append-only prefix remains loadable: hydrate it and replay the
// bounded tail through the same deterministic insertion path. Publish in
// batches rather than copying the full topology after every single INSERT.
func persistExtendedVecHNSWIndex(table *storage.Table, colIdx int, metric string, idx *vecHNSWIndex) {
	if table == nil || idx == nil {
		return
	}
	idx.mu.RLock()
	rows, version, structural, dims := len(idx.levels), idx.version, idx.structVersion, idx.dims
	idx.mu.RUnlock()

	table.DerivedLock()
	stored := table.VectorIndexes[vecPersistentHNSWKey(colIdx, metric)]
	deferSnapshot := stored != nil && stored.Format == vecPersistentFormat && stored.Kind == vecIndexHNSW &&
		stored.Column == colIdx && stored.Metric == metric && stored.Dims == dims &&
		stored.Version <= version && stored.StructVersion == structural && stored.BuiltRows > 0 &&
		stored.BuiltRows <= rows && len(stored.Levels) == stored.BuiltRows && len(stored.Neighbors) == stored.BuiltRows &&
		(stored.Version != version || stored.BuiltRows == rows) &&
		stored.Entry >= 0 && stored.Entry < stored.BuiltRows && stored.MaxLevel >= 0 &&
		rows-stored.BuiltRows < vecPersistentAppendLimit(stored.BuiltRows)
	table.DerivedUnlock()
	if !deferSnapshot {
		persistVecHNSWIndex(table, colIdx, metric, idx)
	}
}

// restampPersistedVecHNSW moves the stored graph's structVersion stamp from
// "from" to "to". The caller has established that the table's structVersion
// advanced from "from" to "to" without any change to the indexed vector column
// (updates of other columns only), so a graph that was current at "from" is
// current at "to". A stored graph with any other stamp is left alone. The
// stored object is replaced by a shallow copy: its topology slices are never
// mutated in place, and a concurrent flush may still be reading the old object.
func restampPersistedVecHNSW(table *storage.Table, colIdx int, metric string, from, to int) {
	if table == nil || from == to {
		return
	}
	key := vecPersistentHNSWKey(colIdx, metric)
	table.DerivedLock()
	if stored := table.VectorIndexes[key]; stored != nil && stored.StructVersion == from {
		restamped := *stored
		restamped.StructVersion = to
		table.VectorIndexes[key] = &restamped
		table.MarkVectorIndexesChanged()
	}
	table.DerivedUnlock()
}

func vecPersistentAppendLimit(rows int) int {
	return min(1024, max(32, rows/16))
}

// persistVecHNSWIndex publishes a deep, validated snapshot of idx to the
// table.  A storage Sync/Close will subsequently flush the table even if its
// SQL rows did not change, via Table.VectorIndexesPersistenceState.
func persistVecHNSWIndex(table *storage.Table, colIdx int, metric string, idx *vecHNSWIndex) *storage.VectorIndex {
	if table == nil || idx == nil {
		return nil
	}
	idx.mu.RLock()
	persisted := &storage.VectorIndex{
		Format:        vecPersistentFormat,
		Kind:          vecIndexHNSW,
		Column:        colIdx,
		Metric:        metric,
		Version:       idx.version,
		StructVersion: idx.structVersion,
		BuiltRows:     len(idx.levels),
		Dims:          idx.dims,
		Entry:         idx.entry,
		MaxLevel:      idx.maxLevel,
		Removed:       idx.removed,
	}
	persisted.Levels, persisted.Neighbors = storage.CloneVectorTopology(idx.levels, idx.neighbors)
	idx.mu.RUnlock()

	table.DerivedLock()
	if table.VectorIndexes == nil {
		table.VectorIndexes = make(map[string]*storage.VectorIndex)
	}
	table.VectorIndexes[vecPersistentHNSWKey(colIdx, metric)] = persisted
	table.MarkVectorIndexesChanged()
	table.DerivedUnlock()
	return persisted
}
