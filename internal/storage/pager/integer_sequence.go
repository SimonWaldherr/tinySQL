package pager

import (
	"encoding/binary"
	"math"
)

const IntegerIndexTag = 0x02

// ReadIndexInt consumes one signed integer component of a canonical key.
func ReadIndexInt(key []byte) (int64, []byte, bool) {
	const size = 1 + 4 + 8
	if len(key) < size || key[0] != IntegerIndexTag || binary.BigEndian.Uint32(key[1:5]) != 8 {
		return 0, nil, false
	}
	return int64(binary.BigEndian.Uint64(key[5:size]) ^ (1 << 63)), key[size:], true
}

// Derive the shortcut from the same key/locator pairs as the B+Tree.
// A rebuild must discard any proof supplied by the previous catalog.
func (idx *IndexInfo) detectSequence(rows int) {
	idx.SequenceStart, idx.IndexedRows = nil, 0
	if !idx.Unique || len(idx.Columns) != 1 || rows == 0 || len(idx.Entries) != rows {
		return
	}
	for i, entry := range idx.Entries {
		if len(entry.RowIDs) != 1 || entry.RowIDs[0] != i || !idx.addSequenceKey(int64(i), entry.Key) {
			idx.SequenceStart, idx.IndexedRows = nil, 0
			return
		}
	}
	idx.IndexedRows = int64(rows)
}

func (idx *IndexInfo) extendSequence(first int64, count int, keys [][]byte) {
	if !idx.Unique || len(idx.Columns) != 1 || count == 0 {
		return
	}
	if len(keys) != count || first != idx.IndexedRows || (first != 0 && idx.SequenceStart == nil) {
		idx.SequenceStart, idx.IndexedRows = nil, 0
		return
	}
	for i, key := range keys {
		if !idx.addSequenceKey(first+int64(i), key) {
			idx.SequenceStart, idx.IndexedRows = nil, 0
			return
		}
	}
	idx.IndexedRows = first + int64(count)
}

func (idx *IndexInfo) addSequenceKey(id int64, key []byte) bool {
	value, rest, ok := ReadIndexInt(key)
	if !ok || len(rest) != 0 {
		return false
	}
	if id == 0 {
		idx.SequenceStart = new(int64)
		*idx.SequenceStart = value
		return true
	}
	return *idx.SequenceStart <= math.MaxInt64-id && value == *idx.SequenceStart+id
}
