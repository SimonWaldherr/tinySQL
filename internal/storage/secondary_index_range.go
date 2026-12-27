package storage

// Ordered range seeks on a materialized secondary index.
//
// Point and prefix seeks answer `col = ?`. A range predicate — `col > ?`,
// `col BETWEEN ? AND ?` — had no index path at all, so the most ordinary spatial
// query there is,
//
//	WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?
//
// scanned the whole table. For a POI or road-segment table that is the difference
// between a usable and an unusable map query.
//
// A range seek is possible because index entries are a byte-sorted array and the
// numeric key encoding is order-preserving: appendCanonicalIndexValue writes
// integers as big-endian with the sign bit flipped, and float64 with its bits
// flipped for negatives, so comparing encoded bytes compares the numbers.
//
// It is restricted to numeric components, and that restriction is not
// conservatism — it is required:
//
//   - Text and BLOB components are framed as tag + 4-byte big-endian length +
//     payload, so byte order compares the *length* first: "z" sorts before "aa".
//     Byte order is therefore not string order, and a range walk would return the
//     wrong rows.
//   - Integers and floats carry different type tags (0x02 and 0x03), so a column
//     holding both sorts every integer before every float regardless of value.
//     The caller must establish that a column's numeric kind is uniform before
//     asking for a range; the engine does this via its cached column profile.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sort"
)

// ErrIndexRangeUnsupported reports that this index cannot answer the requested
// range, so the caller must fall back to a scan. It is returned rather than a
// partial result: silently dropping an entry the walk cannot compare would return
// wrong rows, which is worse than being slow.
var ErrIndexRangeUnsupported = errors.New("secondary index cannot serve this range")

// IndexRangeBound is one end of a range. Absent means unbounded on that side.
type IndexRangeBound struct {
	Value     any
	Inclusive bool
	Absent    bool
}

// numericComponentLen is the encoded width of an integer or float component:
// one tag byte, a 4-byte length, and an 8-byte payload. Fixed width is what lets
// a walk compare exactly the range component of a longer composite key.
const numericComponentLen = 1 + 4 + 8

// The sortable integer and float encodings have a common fixed-width
// header per type. Compare their big-endian payloads as unsigned integers
// without decoding the original SQL values.
func numericKeyPayload(component []byte) uint64 {
	return binary.BigEndian.Uint64(component[5:])
}

func validNumericKey(component []byte) bool {
	return len(component) >= numericComponentLen && (component[0] == 0x02 || component[0] == 0x03) &&
		binary.BigEndian.Uint32(component[1:5]) == 8
}

// LookupSecondaryIndexRange returns the row IDs whose index key matches every
// value in prefix and whose next component falls within lo..hi.
//
// prefix supplies equality-matched leading columns and may be empty. The range
// applies to the component at position len(prefix), which must be a numeric
// column; trailing index columns are ignored, so the result is a superset the
// caller still filters. Row IDs come back in table order, matching the
// observable order of a scan with no ORDER BY.
func (t *Table) LookupSecondaryIndexRange(idx *SecondaryIndex, prefix []any, lo, hi IndexRangeBound) ([]int, error) {
	return t.LookupSecondaryIndexRangeNext(idx, prefix, lo, hi, nil)
}

// IndexNextBounds are bounds on the index column that follows the range column,
// applied to each entry as the walk passes it. They only drop rows the caller's
// residual filter would drop anyway; an entry whose next component cannot be
// compared exactly (another type tag, NULL, a shorter key) is always kept.
//
// This is what makes a two-dimensional box predicate on a (lat, lon) index cost
// about the rows inside the box rather than every row in the latitude band.
type IndexNextBounds struct {
	Lo, Hi IndexRangeBound
}

// LookupSecondaryIndexRangeNext is LookupSecondaryIndexRange with an optional
// pre-filter on the column after the range column. next may be nil. The result
// is a superset of the matching rows, exactly as for the one-column form.
func (t *Table) LookupSecondaryIndexRangeNext(idx *SecondaryIndex, prefix []any, lo, hi IndexRangeBound, next *IndexNextBounds) ([]int, error) {
	return t.lookupSecondaryIndexRange(idx, prefix, lo, hi, next, 0)
}

// LookupSecondaryIndexRangePage reads up to limit rows in ascending key order
// when the range is on the last index column. Equal keys retain table order.
// The caller must establish that all range keys use the same numeric encoding.
func (t *Table) LookupSecondaryIndexRangePage(idx *SecondaryIndex, prefix []any, lo, hi IndexRangeBound, limit int) ([]int, error) {
	if idx == nil || len(idx.Columns) != len(prefix)+1 || limit <= 0 {
		return nil, ErrIndexRangeUnsupported
	}
	return t.lookupSecondaryIndexRange(idx, prefix, lo, hi, nil, limit)
}

func (t *Table) lookupSecondaryIndexRange(idx *SecondaryIndex, prefix []any, lo, hi IndexRangeBound, next *IndexNextBounds, limit int) ([]int, error) {
	if idx == nil {
		return nil, nil
	}
	if len(prefix) >= len(idx.Columns) {
		return nil, fmt.Errorf("range seek needs a column after the %d-column prefix, index has %d",
			len(prefix), len(idx.Columns))
	}
	if lo.Absent && hi.Absent {
		return nil, fmt.Errorf("range seek needs at least one bound")
	}

	var prefixScratch [128]byte
	prefixKey := canonicalIndexKeyInto(prefixScratch[:0], prefix)

	// Encode the bounds as single components so they can be compared against the
	// range component of each entry's key.
	var loEnc, hiEnc []byte
	var loScratch, hiScratch [numericComponentLen]byte
	if !lo.Absent {
		loEnc = appendCanonicalIndexValue(loScratch[:0], lo.Value)
		if !validNumericKey(loEnc) {
			return nil, fmt.Errorf("%w: lower bound %T is not numeric", ErrIndexRangeUnsupported, lo.Value)
		}
	}
	if !hi.Absent {
		hiEnc = appendCanonicalIndexValue(hiScratch[:0], hi.Value)
		if !validNumericKey(hiEnc) {
			return nil, fmt.Errorf("%w: upper bound %T is not numeric", ErrIndexRangeUnsupported, hi.Value)
		}
		if loEnc != nil && loEnc[0] != hiEnc[0] {
			return nil, fmt.Errorf("%w: bounds use different numeric encodings", ErrIndexRangeUnsupported)
		}
	}

	tag := loHiTag(loEnc, hiEnc)
	var upper uint64
	if !hi.Absent {
		upper = numericKeyPayload(hiEnc)
	}

	// Bounds on the following column become a pre-filter only if they encode as
	// fixed-width numeric components of one kind; otherwise it is simply off.
	var nextFilter *nextComponentFilter
	if next != nil && len(prefix)+1 < len(idx.Columns) {
		nextFilter = newNextComponentFilter(*next)
	}

	// Start at the first entry that could satisfy the prefix and lower bound.
	// Seeking to prefix||loEnc is correct even though entries may carry further
	// components: any key sharing the prefix whose range component is below the
	// bound sorts before it.
	var seekScratch [128 + numericComponentLen]byte
	seek := append(append(seekScratch[:0], prefixKey...), loEnc...)

	if nextFilter != nil && len(prefix) == 0 && limit == 0 {
		idx.mu.RLock()
		list := idx.fast
		idx.mu.RUnlock()
		// The caller holds the content lock throughout the walk, as in visitRange.
		if list != nil && list.pairTags == [2]byte{tag, nextFilter.tag} {
			return list.lookupNumericBox(seek, lo, hi, upper, nextFilter), nil
		}
	}

	// A small starting capacity cuts the append-driven reallocation chain
	// (0->1->2->4->...) that would otherwise run on every range seek: most
	// seeks match at least a handful of rows, and even a seek that matches
	// hundreds still reallocates only a few times instead of eight-plus.
	capacity := 16
	if limit > 0 {
		capacity = min(limit, 64)
	}
	out := make([]int, 0, capacity)
	var rangeErr error
	i := 0
	idx.visitRange(seek, func(key []byte, rowIDs []int, sorted bool) bool {
		if len(prefixKey) != 0 && !bytes.HasPrefix(key, prefixKey) {
			return false // left the equality prefix; entries are sorted, so nothing follows
		}
		off := len(prefixKey)
		if !validNumericKey(key[off:]) {
			// The component is not a fixed-width numeric one, so the column is
			// not uniformly numeric after all and byte order does not track value
			// order. Abandon the seek instead of returning rows chosen by the
			// wrong comparison.
			rangeErr = fmt.Errorf("%w: entry %d has a non-numeric range component", ErrIndexRangeUnsupported, i)
			return false
		}
		component := key[off : off+numericComponentLen]
		if component[0] != tag {
			// A differently tagged component (an integer where the bounds are
			// floats, say) sorts as a block rather than by value.
			rangeErr = fmt.Errorf("%w: entry %d component tag %#x does not match the bounds",
				ErrIndexRangeUnsupported, i, component[0])
			return false
		}

		// The initial seek already skipped every key below the lower bound.
		if !lo.Absent && !lo.Inclusive && bytes.Equal(component, loEnc) {
			i++
			return true
		}
		if !hi.Absent {
			if v := numericKeyPayload(component); v > upper || (v == upper && !hi.Inclusive) {
				return false
			}
		}
		if nextFilter != nil && nextFilter.excludes(key[off+numericComponentLen:]) {
			i++
			return true
		}
		if limit > 0 {
			keep := min(len(rowIDs), limit-len(out))
			if sorted || len(rowIDs) <= 1 {
				out = append(out, rowIDs[:keep]...)
			} else {
				out = appendSmallestRowIDs(out, rowIDs, keep)
			}
			if len(out) == limit {
				return false
			}
		} else {
			out = append(out, rowIDs...)
		}
		i++
		return true
	})
	if rangeErr != nil {
		return nil, rangeErr
	}
	if limit == 0 {
		sort.Ints(out)
	}
	return out, nil
}

// Older persisted postings may be unsorted. Keep only the lowest row IDs
// when a posting spills past the page so even that case has bounded storage.
func appendSmallestRowIDs(out, rowIDs []int, keep int) []int {
	start := len(out)
	out = append(out, rowIDs[:keep]...)
	selected := out[start:]
	if keep == len(rowIDs) {
		slices.Sort(selected)
		return out
	}
	if slices.IsSorted(rowIDs) {
		return out
	}

	for root := keep/2 - 1; root >= 0; root-- {
		siftDownRowID(selected, root)
	}
	for _, rowID := range rowIDs[keep:] {
		if rowID < selected[0] {
			selected[0] = rowID
			siftDownRowID(selected, 0)
		}
	}
	slices.Sort(selected)
	return out
}

func siftDownRowID(rowIDs []int, root int) {
	for root < len(rowIDs)/2 {
		child := 2*root + 1
		if child+1 < len(rowIDs) && rowIDs[child+1] > rowIDs[child] {
			child++
		}
		if rowIDs[root] >= rowIDs[child] {
			return
		}
		rowIDs[root], rowIDs[child] = rowIDs[child], rowIDs[root]
		root = child
	}
}

// Keep a single closed interval for the second axis. Unbounded ends
// extend to the extrema of the sortable unsigned payload.
type nextComponentFilter struct {
	lo, hi uint64
	tag    byte
}

func newNextComponentFilter(b IndexNextBounds) *nextComponentFilter {
	f := &nextComponentFilter{hi: ^uint64(0)}
	var scratch [numericComponentLen]byte
	if !b.Lo.Absent {
		enc := appendCanonicalIndexValue(scratch[:0], b.Lo.Value)
		if !validNumericKey(enc) {
			return nil
		}
		f.lo, f.tag = numericKeyPayload(enc), enc[0]
		if !b.Lo.Inclusive {
			if f.lo == ^uint64(0) {
				return nil
			}
			f.lo++
		}
	}
	if !b.Hi.Absent {
		enc := appendCanonicalIndexValue(scratch[:0], b.Hi.Value)
		if !validNumericKey(enc) || (f.tag != 0 && enc[0] != f.tag) {
			return nil
		}
		f.hi, f.tag = numericKeyPayload(enc), enc[0]
		if !b.Hi.Inclusive {
			if f.hi == 0 {
				return nil
			}
			f.hi--
		}
	}
	if f.tag == 0 {
		return nil
	}
	return f
}

func (f *nextComponentFilter) excludes(rest []byte) bool {
	if !validNumericKey(rest) || rest[0] != f.tag {
		return false
	}
	value := numericKeyPayload(rest)
	return value < f.lo || value > f.hi
}

// loHiTag returns the type tag the bounds encode with. Both bounds are checked
// to be numeric before this is called, and the caller is required to have made
// them the same kind, so either one answers.
func loHiTag(loEnc, hiEnc []byte) byte {
	if len(loEnc) > 0 {
		return loEnc[0]
	}
	return hiEnc[0]
}

// IndexRangeComponentEncodable reports whether v encodes as a fixed-width
// numeric component, i.e. whether it can serve as a range bound. Text and BLOB
// values cannot: their framing puts a length ahead of the payload, so byte order
// is not value order.
func IndexRangeComponentEncodable(v any) bool {
	var scratch [numericComponentLen]byte
	return validNumericKey(appendCanonicalIndexValue(scratch[:0], v))
}
