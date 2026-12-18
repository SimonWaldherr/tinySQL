// Converting one table to and from its on-disk form, including the row ranges
// and row sets the write-ahead log writes as deltas.
package storage

import (
	"encoding/json"
	"math/big"
	"slices"
	"sort"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
)

func tableToDisk(tn string, t *Table) diskTable {
	// A whole-table image is installed on replay by decoding it and putting it
	// in place (see handleWalRecord's walRecordApplyTable branch, and
	// diskToTable), so it is the one shape that has to carry the table's
	// materialized secondary indexes.
	return tableToDiskRangeIndexed(tn, t, 0, len(t.Rows), true)
}

// tableToDiskRange serializes the table schema and rows in [from, to).
// Used by the WAL to write only newly appended rows.
//
// The record it produces carries no secondary indexes: replaying an
// append-rows delta reads only its rows and version and then rebuilds the
// indexes from the table (see handleWalRecord), so materializing them here
// would make every single-row INSERT walk, deep-copy twice, gob-encode and
// fsync the table's entire secondary index — work whose result is discarded.
func tableToDiskRange(tn string, t *Table, from, to int) diskTable {
	return tableToDiskRangeIndexed(tn, t, from, to, false)
}

func tableToDiskRangeIndexed(tn string, t *Table, from, to int, includeIndexes bool) diskTable {
	return tableToDiskImage(tn, t, from, to, includeIndexes, includeIndexes)
}

// tableToDiskImage is tableToDiskRangeIndexed with the derived search indexes
// (FTS, ANN) selected separately from the secondary indexes: a table-file
// backend configured with SkipSearchIndexPersistence keeps the secondary
// indexes, which are authoritative, and leaves out the images, which are pure
// functions of the rows and cost a deep copy under the table's derived lock.
func tableToDiskImage(tn string, t *Table, from, to int, includeIndexes, includeSearchIndexes bool) diskTable {
	if from < 0 {
		from = 0
	}
	if to > len(t.Rows) {
		to = len(t.Rows)
	}
	dt := tableToDiskMetadata(tn, t, includeIndexes, includeSearchIndexes)
	dt.Rows = diskRowsFromTable(dt.Cols, t.Rows[from:to])
	return dt
}

func tableToDiskMetadata(tn string, t *Table, includeIndexes, includeSearchIndexes bool) diskTable {
	var indexes map[string]*SecondaryIndex
	var ftsIndexes map[string]*FTSIndex
	var vectorIndexes map[string]*VectorIndex
	if includeIndexes {
		indexes = materializeSecondaryIndexesForEncode(t.Indexes)
	}
	if includeSearchIndexes {
		ftsIndexes = t.snapshotFTSIndexes()
		vectorIndexes = t.snapshotVectorIndexes()
	}
	dt := diskTable{
		Tenant:            tn,
		Name:              t.Name,
		IsTemp:            t.IsTemp,
		CheckConstraints:  CloneCheckConstraints(t.CheckConstraints),
		Version:           t.Version,
		StructVersion:     t.structVersion,
		AutoIncrementLast: t.AutoIncrementLast,
		Cols:              make([]diskColumn, len(t.Cols)),
		Indexes:           indexes,
		FTSIndexes:        ftsIndexes,
		VectorIndexes:     vectorIndexes,
		Stats:             cloneTableStats(t.Stats),
	}
	for i, c := range t.Cols {
		dt.Cols[i] = diskColumn(c)
	}
	return dt
}

// tableToDiskRows serializes the schema plus only the rows at the given
// indices, and returns those indices in the same order as the serialized rows
// so a replay can put each one back where it belongs. Indices are sorted and
// deduplicated, and any that no longer address a row are dropped.
func tableToDiskRows(tn string, t *Table, indexes []int) (diskTable, []int) {
	wanted := append([]int(nil), indexes...)
	sort.Ints(wanted)
	kept := wanted[:0]
	prev := -1
	for _, idx := range wanted {
		if idx == prev || idx < 0 || idx >= len(t.Rows) {
			continue
		}
		kept = append(kept, idx)
		prev = idx
	}

	// Append and update deltas carry the same metadata, including the
	// sequence even when the row containing the highest key was deleted.
	dt := tableToDiskMetadata(tn, t, false, false)
	dt.Rows = make([][]any, 0, len(kept))
	for _, idx := range kept {
		dt.Rows = append(dt.Rows, diskRowFromTable(dt.Cols, t.Rows[idx]))
	}
	return dt, kept
}

func hasDiskJSONColumns(cols []diskColumn) bool {
	for _, c := range cols {
		if c.Type == JsonType {
			return true
		}
	}
	return false
}

// A snapshot owns its row directory but can share immutable stored rows.
// Only JSON cells requiring serialization justify copying an entire row.
// The general disk conversion below still gives mutable callers private rows.
func snapshotJSONRows(cols []diskColumn, rows [][]any) [][]any {
	out := slices.Clone(rows)
	for i, row := range rows {
		for j, col := range cols[:min(len(cols), len(row))] {
			if col.Type != JsonType || row[j] == nil {
				continue
			}
			if !col.StrictJSON {
				switch row[j].(type) {
				case string, bson.Value:
					continue
				}
			}
			out[i] = diskRowFromTable(cols, row)
			break
		}
	}
	return out
}

func diskRowsFromTable(cols []diskColumn, rows [][]any) [][]any {
	out := make([][]any, len(rows))
	for i, row := range rows {
		out[i] = diskRowFromTable(cols, row)
	}
	return out
}

// diskRowFromTable converts one row to its on-disk representation, applying the
// same JSON normalization tableToDiskRange does.
func diskRowFromTable(cols []diskColumn, r []any) []any {
	row := make([]any, len(r))
	for j, v := range r {
		if v == nil {
			row[j] = nil
			continue
		}
		if j < len(cols) && cols[j].Type == JsonType {
			if cols[j].StrictJSON {
				b, _ := JSONMarshal(v)
				row[j] = string(b)
				continue
			}
			switch vv := v.(type) {
			case bson.Value, string:
				row[j] = vv
			default:
				b, _ := JSONMarshal(v)
				row[j] = string(b)
			}
		} else {
			row[j] = v
		}
	}
	return row
}

// normalizeVectorValue coerces a decoded vector cell back into []float64.
// GOB round-trips []float64 exactly; JSON round-trips it as []any (each
// element a float64, or a json.Number if a decoder used UseNumber()).
func normalizeVectorValue(v any) any {
	switch vv := v.(type) {
	case []float64:
		return vv
	case []any:
		out := make([]float64, len(vv))
		for i, e := range vv {
			switch n := e.(type) {
			case float64:
				out[i] = n
			case json.Number:
				f, _ := n.Float64()
				out[i] = f
			case int:
				out[i] = float64(n)
			case int64:
				out[i] = float64(n)
			}
		}
		return out
	default:
		return v
	}
}

func diskToTable(dt diskTable) *Table {
	return restoreDiskTable(dt, false)
}

// Fresh decoders own their rows, indexes and statistics. Transfer them instead
// of allocating a second image. The caller must not use dt after this call.
func diskToTableOwned(dt diskTable) *Table {
	return restoreDiskTable(dt, true)
}

func restoreDiskTable(dt diskTable, owned bool) *Table {
	cols := make([]Column, len(dt.Cols))
	for i, c := range dt.Cols {
		cols[i] = Column(c)
	}
	t := NewTable(dt.Name, cols, dt.IsTemp)
	t.CheckConstraints = CloneCheckConstraints(dt.CheckConstraints)
	t.Version = dt.Version
	t.structVersion = dt.StructVersion
	t.AutoIncrementLast = dt.AutoIncrementLast
	if owned {
		// Keep the same nil/empty map conventions as the copying path and
		// discard nil entries that its clone helpers would skip.
		t.Indexes = nil
		if len(dt.Indexes) != 0 {
			t.Indexes = takeDecodedIndexes(dt.Indexes)
			for _, index := range t.Indexes {
				normalizeDecodedSecondaryIndex(index)
			}
		}
		if len(dt.FTSIndexes) != 0 {
			t.FTSIndexes = takeDecodedIndexes(dt.FTSIndexes)
			for _, index := range t.FTSIndexes {
				normalizeDecodedFTSIndex(index)
			}
		}
		if len(dt.VectorIndexes) != 0 {
			t.VectorIndexes = takeDecodedIndexes(dt.VectorIndexes)
			for _, index := range t.VectorIndexes {
				compactDecodedVectorTopology(index)
			}
		}
		t.Stats = dt.Stats
		if t.Stats != nil && t.Stats.Columns == nil {
			t.Stats.Columns = make(map[string]ColumnStats)
		}
	} else {
		t.Indexes = cloneSecondaryIndexes(dt.Indexes)
		t.FTSIndexes = cloneFTSIndexes(dt.FTSIndexes)
		t.VectorIndexes = cloneVectorIndexes(dt.VectorIndexes)
		t.Stats = cloneTableStats(dt.Stats)
	}
	t.Rows = restoreDiskRows(dt.Cols, dt.Rows, owned)
	return t
}

// restoreDiskRows normalizes row values using their stored schema. WAL deltas
// can use it without constructing a temporary Table for rows they will move.
func restoreDiskRows(cols []diskColumn, rows [][]any, owned bool) [][]any {
	// An owned row already has the right values except where its storage
	// representation needs decoding, or when excess cells must be cleared.
	normalize := !owned
	if owned {
		for _, col := range cols {
			if col.Type == JsonType || col.Type == VectorType || col.Type == DecimalType {
				normalize = true
				break
			}
		}
	}
	var restored [][]any
	if owned && rows != nil {
		restored = rows[:len(rows):len(rows)]
	} else {
		restored = make([][]any, len(rows))
	}
	for ri, r := range rows {
		var row []any
		if owned && r != nil {
			row = r[:len(r):len(r)]
			if len(row) > len(cols) {
				clear(row[len(cols):])
			}
		} else {
			row = make([]any, len(r))
		}
		restored[ri] = row
		if !normalize {
			continue
		}
		for ci, v := range r {
			if ci >= len(cols) {
				break // Skip extra columns beyond schema
			}
			if v == nil {
				row[ci] = nil
				continue
			}
			switch cols[ci].Type {
			case JsonType:
				var anyv any
				switch val := v.(type) {
				case string:
					if json.Unmarshal([]byte(val), &anyv) == nil {
						row[ci] = anyv
					} else {
						row[ci] = val
					}
				default:
					row[ci] = val
				}
			case VectorType:
				// GOB preserves []float64 exactly; JSON-based backends decode
				// a JSON number array into []any (each element boxed as
				// float64). Normalize both to []float64 so vector functions
				// (which type-switch on []float64) work regardless of the
				// backend that produced this row.
				row[ci] = normalizeVectorValue(v)
			case DecimalType:
				// An interface containing a GOB-decoded big.Rat value is
				// unaddressable. Its next save needs the pointer's GobEncode.
				if value, ok := v.(big.Rat); ok {
					v = &value
				}
				row[ci] = v
			default:
				row[ci] = v
			}
		}
	}
	return restored
}

func normalizeDecodedSecondaryIndex(index *SecondaryIndex) {
	if len(index.Columns) == 0 {
		index.Columns = nil
	}
	if index.Entries == nil {
		index.Entries = []IndexEntry{}
	}
	for i := range index.Entries {
		entry := &index.Entries[i]
		if len(entry.Key) == 0 {
			entry.Key = nil
		}
		if len(entry.RowIDs) == 0 {
			entry.RowIDs = nil
		}
	}
}

func normalizeDecodedFTSIndex(index *FTSIndex) {
	// Older images may omit these maps. The copying restore has
	// always made them writable, including when they are empty.
	if index.Postings == nil {
		index.Postings = make(map[string][]int32)
	}
	if index.PostingMetadata == nil && index.PostingCounts == nil {
		index.PostingCounts = make(map[string][]int32)
	}
	if index.PostingMetadata == nil && index.PostingBlocks == nil {
		index.PostingBlocks = make(map[string][]FTSPostingBlock)
	}
	if index.TermIDs == nil {
		index.TermIDs = make(map[string]int32)
	}
	if len(index.Docs) == 0 {
		index.Docs = nil
	}
	if len(index.DocTermIDs) == 0 {
		index.DocTermIDs = nil
	}
	if len(index.DocTermCounts) == 0 {
		index.DocTermCounts = nil
	}
	if len(index.DocTokenIDs) == 0 {
		index.DocTokenIDs = nil
	}
	for term, rows := range index.Postings {
		if len(rows) == 0 {
			index.Postings[term] = nil
		}
	}
	for term, counts := range index.PostingCounts {
		if len(counts) == 0 {
			index.PostingCounts[term] = nil
		}
	}
	for term, blocks := range index.PostingBlocks {
		if len(blocks) == 0 {
			index.PostingBlocks[term] = nil
		}
	}
}

func takeDecodedIndexes[T any](indexes map[string]*T) map[string]*T {
	for key, index := range indexes {
		if index == nil {
			delete(indexes, key)
		}
	}
	return indexes
}

// Adopt the outer decoded arrays, but pack the inner graph into two arenas.
// Keeping every decoder-allocated neighbor list would save a copy at load time
// while retaining an extra heap object for each row/layer for the table's life.
func compactDecodedVectorTopology(index *VectorIndex) {
	if len(index.Levels) == 0 {
		index.Levels = nil
	}
	if index.Neighbors == nil {
		index.Neighbors = [][][]int{}
	}
	layerCount, linkCount := 0, 0
	for _, layers := range index.Neighbors {
		layerCount += len(layers)
		for _, links := range layers {
			linkCount += len(links)
		}
	}
	layerArena := make([][]int, layerCount)
	linkArena := make([]int, linkCount)
	for row, layers := range index.Neighbors {
		rowLayers := layerArena[:len(layers):len(layers)]
		layerArena = layerArena[len(layers):]
		for layer, links := range layers {
			if len(links) == 0 {
				continue
			}
			dst := linkArena[:len(links):len(links)]
			linkArena = linkArena[len(links):]
			copy(dst, links)
			rowLayers[layer] = dst
		}
		index.Neighbors[row] = rowLayers
	}
}
