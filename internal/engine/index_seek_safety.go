package engine

// Making a numeric secondary-index seek decision cheap.
//
// SQL compares 1 and 1.0 as equal, while the durable index encoding keeps their
// representations distinct (integers carry one type tag, float64 another). A
// seek on a numeric column is therefore only sound when no row that compares
// equal to the literal is stored under a different tag — otherwise the seek would
// miss it.
//
// numericSecondaryIndexSeekSafe established that by scanning every row, once per
// indexed column, on every query. For a composite index that is several full
// table scans just to decide whether a seek is permitted, which made an indexed
// point lookup *slower* than the scan it was meant to replace: a tile-server
// lookup over 65,536 tiles measured 4.6 ms against SQLite's 13 µs, and grew
// linearly with the tileset.
//
// The observation that fixes it: whether a column holds any float64 at all is a
// property of the column, not of the literal being sought. Cached per
// (table, table.Version) — the same invalidation every other cache in the engine
// uses — it is computed once per table version instead of once per query, and an
// integer literal against a float-free column is then decided without touching a
// row.
//
// Integral float equality keys can also use the integer encoding when the
// loaded column contains only integers/NULL and the value is strictly inside
// (-2^53, 2^53). All other float literals still take the original scan,
// because float equality has edge cases the column-level summary cannot settle:
// -0.0 and 0.0 compare equal but encode differently, so "the column contains
// floats" is not enough to prove a float seek sound.

import (
	"math"
	"slices"
	"sync"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// secondaryIndexEqualityKey changes only the seek encoding, never the WHERE
// operand. An integral float strictly inside (-2^53, 2^53) can equal exactly
// one integer. When the loaded column has no float encodings, seeking that
// integer key is therefore complete, including for -0. Mixed columns retain
// the exact safety check. Schema-only paged metadata cannot prove this property.
func secondaryIndexEqualityKey(table *storage.Table, colPos int, value any) any {
	if v, ok := value.(float64); ok && v > -0x1p53 && v < 0x1p53 && math.Trunc(v) == v &&
		len(table.Rows) > 0 && numericColumnIsIntegerOrNull(table, colPos) {
		return int64(v)
	}
	return value
}

// A column may contain several encodings, including for direct storage
// writes that bypass SQL coercion. Each published profile is immutable.
type indexColumnKinds uint8

const (
	indexInteger indexColumnKinds = 1 << iota
	indexFloat
	indexText
	indexNull
	indexOther
)

type numericColumnProfile struct {
	table                        *storage.Table
	version, structVersion, rows int
	kinds                        []indexColumnKinds
}

func (p numericColumnProfile) only(pos int, allowed indexColumnKinds) bool {
	return pos >= 0 && pos < len(p.kinds) && p.kinds[pos]&^allowed == 0
}

// numericProfileMaxEntries bounds the cache. Each entry pins its *storage.Table,
// so as with the vector and FTS caches an unbounded map would retain one table
// per orphaned key.
const numericProfileMaxEntries = 256

var (
	numericProfileMu    sync.RWMutex
	numericProfileCache = make(map[string]numericColumnProfile)
)

// numericColumnProfileFor returns the cached column profile, rebuilding it when
// the table has changed.
func numericColumnProfileFor(table *storage.Table) numericColumnProfile {
	key := table.Name

	numericProfileMu.RLock()
	entry, ok := numericProfileCache[key]
	numericProfileMu.RUnlock()
	sameRows := ok && entry.table == table && entry.structVersion == table.StructVersion() &&
		len(entry.kinds) == len(table.Cols)
	if sameRows && entry.version == table.Version && entry.rows == len(table.Rows) {
		return entry
	}
	// StructVersion advances on edits, removals and schema changes. Only
	// pure appends can extend an old profile without inspecting its prefix.
	start := 0
	var kinds []indexColumnKinds
	if sameRows && entry.version < table.Version && entry.rows < len(table.Rows) {
		start = entry.rows
		kinds = slices.Clone(entry.kinds)
	} else {
		kinds = make([]indexColumnKinds, len(table.Cols))
	}
	profileIndexRows(kinds, table.Rows[start:])
	entry = numericColumnProfile{
		table: table, version: table.Version, structVersion: table.StructVersion(),
		rows: len(table.Rows), kinds: kinds,
	}
	numericProfileMu.Lock()
	if _, exists := numericProfileCache[key]; !exists {
		evictOverCap(numericProfileCache, numericProfileMaxEntries)
	}
	numericProfileCache[key] = entry
	numericProfileMu.Unlock()
	return entry
}

// numericColumnHasFloat reports whether any row stores a float64 in colPos.
func numericColumnHasFloat(table *storage.Table, colPos int) bool {
	entry := numericColumnProfileFor(table)
	return colPos < 0 || colPos >= len(entry.kinds) || entry.kinds[colPos]&indexFloat != 0
}

// A float range requires a float encoding and no integer block.
func numericColumnIsAllFloat(table *storage.Table, colPos int) bool {
	entry := numericColumnProfileFor(table)
	return colPos >= 0 && colPos < len(entry.kinds) && entry.kinds[colPos]&(indexInteger|indexFloat) == indexFloat
}

func profileIndexRows(kinds []indexColumnKinds, rows [][]any) {
	for _, row := range rows {
		for i, value := range row[:min(len(row), len(kinds))] {
			switch value.(type) {
			case int, int64:
				kinds[i] |= indexInteger
			case float64:
				kinds[i] |= indexFloat
			case nil:
				kinds[i] |= indexNull
			case string:
				kinds[i] |= indexText
			default:
				kinds[i] |= indexOther
			}
		}
	}
}

// purgeNumericProfilesFor drops cached column profiles for one table, called from
// DROP TABLE. Purging is always safe: a profile rebuilds on next use.
func purgeNumericProfilesFor(table string) {
	numericProfileMu.Lock()
	delete(numericProfileCache, table)
	numericProfileMu.Unlock()
}

// isIntegerSQLValue reports whether v encodes under the index's integer tag,
// which int and int64 share (see storage.appendCanonicalIndexValue).
func isIntegerSQLValue(v any) bool {
	switch v.(type) {
	case int, int64:
		return true
	default:
		return false
	}
}

// numericColumnIsIntegerOrNull is stricter than absence of floats: a decimal or
// a nonnumeric value must retain the original evaluator's result/error behavior.
func numericColumnIsIntegerOrNull(table *storage.Table, colPos int) bool {
	return numericColumnProfileFor(table).only(colPos, indexInteger|indexNull)
}
