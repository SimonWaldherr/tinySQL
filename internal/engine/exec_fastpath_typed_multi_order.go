// Multi-column ORDER BY over direct column references. Each candidate's sort
// keys are encoded once into a byte string whose lexicographic order equals the
// generic comparator's order. A key contributes a NULL marker (placed by NULLS
// FIRST or LAST, never by direction), or a marker followed by an order-preserving
// payload, inverted for DESC. The full sort compares bytes rather than boxed
// values, and uses the original scan position to break ties.
//
// Every column must hold one family of values: integers (int and int64), floats
// (NaN declines), or strings. Other types, and mixed families, take the generic
// path, which keeps the rules for them.
package engine

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"strings"
)

type typedOrderFamily uint8

const (
	typedFamilyNone typedOrderFamily = iota
	typedFamilyInteger
	typedFamilyFloat
	typedFamilyText
)

// Markers sort NULL before or after every value, independent of direction.
const (
	typedMarkerNullFirst = 0x00
	typedMarkerValue     = 0x80
	typedMarkerNullLast  = 0xFF
)

// typedMultiOrder holds the ORDER BY terms that the encoder reads.
type typedMultiOrder struct {
	columns    []int
	desc       []bool
	nullsFirst []bool
}

// encodedOrderKeys stores one byte arena with a key range for each scan
// position. A candidate rejected by the filter has an empty range.
type encodedOrderKeys struct {
	arena   []byte
	offsets []int
}

func (keys *encodedOrderKeys) compare(a, b int32) int {
	left := keys.arena[keys.offsets[a]:keys.offsets[a+1]]
	right := keys.arena[keys.offsets[b]:keys.offsets[b+1]]
	if order := bytes.Compare(left, right); order != 0 {
		return order
	}
	return int(a) - int(b)
}

// simpleTypedMultiOrderColumns returns the raw column of each ORDER BY term when
// there are several and every term names a column directly.
func simpleTypedMultiOrderColumns(plan *simpleSelectPlan) ([]int, bool) {
	if len(plan.orderBy) < 2 || len(plan.orderCols) != len(plan.orderBy) {
		return nil, false
	}
	return plan.orderCols, true
}

// executeTypedMultiOrderedSelect fully sorts the candidates by encoded keys. It
// handles unbounded orders and pages that keep most candidates. Encoding every
// candidate costs more than a bounded heap saves when few are kept, so those
// pages decline to the generic path. It reports handled=false, without error,
// when the generic path must decide.
func executeTypedMultiOrderedSelect(env ExecEnv, plan *simpleSelectPlan, sourceRows [][]any, columns []int, keepCount int, out *ColumnarResultSet) (*ResultSet, bool, error) {
	candidates := len(sourceRows)
	if plan.rowIDs != nil {
		candidates = len(plan.rowIDs)
	}
	if keepCount >= 0 && keepCount <= candidates-candidates/10 {
		return nil, false, nil
	}
	if candidates >= math.MaxInt32 {
		return nil, false, nil
	}
	supported, err := typedMultiOrderSupported(env, plan, sourceRows, columns, candidates)
	if err != nil {
		return nil, true, err
	}
	if !supported {
		return nil, false, nil
	}

	order := typedMultiOrder{
		columns:    columns,
		desc:       make([]bool, len(columns)),
		nullsFirst: make([]bool, len(columns)),
	}
	for k := range columns {
		order.desc[k] = plan.orderBy[k].Desc
		order.nullsFirst[k] = plan.orderBy[k].Nulls == NullsFirst
	}

	var scanPhase *queryPhase
	if env.profile != nil {
		_, scanPhase = startQueryPhase(env, "SCAN/FILTER", "collect raw ordering keys")
		defer scanPhase.finish(-1)
	}

	// Offsets survive arena growth without keeping earlier backing arrays live.
	keys := encodedOrderKeys{
		arena:   make([]byte, 0, candidates*len(columns)*typedKeyBytesHint),
		offsets: make([]int, candidates+1),
	}
	positions := make([]int32, 0, candidates)
	for i := 0; i < candidates; i++ {
		rowID := i
		if plan.rowIDs != nil {
			rowID = plan.rowIDs[i]
		}
		raw := sourceRows[rowID]
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return nil, true, err
			}
		}
		var match bool
		var err error
		if plan.filter != nil {
			match, err = plan.filter(raw)
		} else {
			match, err = evalRawWhere(plan, raw)
		}
		if err != nil {
			return nil, true, err
		}
		if match {
			keys.arena = appendTypedMultiOrderKey(keys.arena, raw, &order)
			positions = append(positions, int32(i))
		}
		keys.offsets[i+1] = len(keys.arena)
	}
	scanPhase.finish(int64(len(positions)))

	var sortPhase *queryPhase
	if env.profile != nil {
		_, sortPhase = startQueryPhase(env, "SORT", "order raw candidates")
	}
	slices.SortFunc(positions, keys.compare)
	sortPhase.finish(int64(len(positions)))

	start := 0
	if plan.offset != nil && *plan.offset > 0 {
		start = *plan.offset
	}
	if start > len(positions) {
		return &ResultSet{Cols: plan.outputCols, Rows: []Row{}}, true, nil
	}
	positions = positions[start:]
	if plan.limit != nil && *plan.limit < len(positions) {
		positions = positions[:*plan.limit]
	}

	var projectPhase *queryPhase
	if env.profile != nil {
		_, projectPhase = startQueryPhase(env, "PROJECT", "materialize ordered page")
		defer projectPhase.finish(-1)
	}
	if out != nil {
		*out = newColumnarResult(plan.outputCols, len(positions))
		for _, position := range positions {
			rowID := int(position)
			if plan.rowIDs != nil {
				rowID = plan.rowIDs[rowID]
			}
			if err := appendColumnarRow(plan, sourceRows[rowID], out); err != nil {
				return nil, true, err
			}
		}
		out.RowCount = len(positions)
		projectPhase.finish(int64(out.RowCount))
		return nil, true, nil
	}
	outRows := make([]Row, 0, len(positions))
	for _, position := range positions {
		rowID := int(position)
		if plan.rowIDs != nil {
			rowID = plan.rowIDs[rowID]
		}
		out, err := projectRawRow(plan, sourceRows[rowID])
		if err != nil {
			return nil, true, err
		}
		outRows = append(outRows, out)
	}
	projectPhase.finish(int64(len(outRows)))
	return &ResultSet{Cols: plan.outputCols, Rows: outRows}, true, nil
}

// typedMultiOrderSupported reports whether every candidate's ORDER BY columns
// hold one family of values per column. It returns false for a missing column
// or row id, so the generic path reports the same error it always did.
func typedMultiOrderSupported(env ExecEnv, plan *simpleSelectPlan, sourceRows [][]any, columns []int, candidates int) (bool, error) {
	families := make([]typedOrderFamily, len(columns))
	for i := 0; i < candidates; i++ {
		rowID := i
		if plan.rowIDs != nil {
			rowID = plan.rowIDs[i]
		}
		if rowID < 0 || rowID >= len(sourceRows) {
			return false, nil
		}
		if i&63 == 0 {
			if err := checkCtx(env.ctx); err != nil {
				return false, err
			}
		}
		raw := sourceRows[rowID]
		for k, column := range columns {
			if column >= len(raw) {
				return false, nil
			}
			var family typedOrderFamily
			switch value := raw[column].(type) {
			case nil:
				continue
			case int, int64:
				family = typedFamilyInteger
			case float64:
				// NaN is not totally ordered; the generic comparison decides it.
				if math.IsNaN(value) {
					return false, nil
				}
				family = typedFamilyFloat
			case string:
				family = typedFamilyText
			default:
				return false, nil
			}
			if families[k] != typedFamilyNone && families[k] != family {
				return false, nil
			}
			families[k] = family
		}
	}
	return true, nil
}

// appendTypedMultiOrderKey appends the encoded keys of one candidate. Callers
// must have validated the columns with typedMultiOrderSupported.
func appendTypedMultiOrderKey(dst []byte, raw []any, order *typedMultiOrder) []byte {
	for k, column := range order.columns {
		value := raw[column]
		if value == nil {
			if order.nullsFirst[k] {
				dst = append(dst, typedMarkerNullFirst)
			} else {
				dst = append(dst, typedMarkerNullLast)
			}
			continue
		}
		dst = append(dst, typedMarkerValue)
		desc := order.desc[k]
		switch v := value.(type) {
		case int:
			dst = appendOrderedInteger(dst, int64(v), desc)
		case int64:
			dst = appendOrderedInteger(dst, v, desc)
		case float64:
			dst = appendOrderedFloat(dst, v, desc)
		case string:
			dst = appendOrderedText(dst, v, desc)
		}
	}
	return dst
}

// appendOrderedInteger writes x as eight bytes whose unsigned order matches the
// signed order. DESC inverts every bit, which reverses that order.
func appendOrderedInteger(dst []byte, x int64, desc bool) []byte {
	u := uint64(x) ^ (1 << 63)
	if desc {
		u = ^u
	}
	return binary.BigEndian.AppendUint64(dst, u)
}

// appendOrderedFloat encodes the same key used by the unboxed float heap.
func appendOrderedFloat(dst []byte, f float64, desc bool) []byte {
	bits := orderedFloatKey(f)
	if desc {
		bits = ^bits
	}
	return binary.BigEndian.AppendUint64(dst, bits)
}

// appendOrderedText writes s self-terminated, so a shorter string sorts before
// any longer string it prefixes. Zero bytes are escaped as 00 FF, which keeps the
// terminator 00 01 below every escaped byte. DESC inverts the whole segment.
func appendOrderedText(dst []byte, s string, desc bool) []byte {
	start := len(dst)
	for {
		zero := strings.IndexByte(s, 0)
		if zero < 0 {
			dst = append(dst, s...)
			break
		}
		dst = append(dst, s[:zero]...)
		dst = append(dst, 0x00, 0xFF)
		s = s[zero+1:]
	}
	dst = append(dst, 0x00, 0x01)
	if desc {
		for i := start; i < len(dst); i++ {
			dst[i] = ^dst[i]
		}
	}
	return dst
}

// Allow roughly one marker and one eight-byte payload per key term. Text
// keys may grow the arena beyond this hint.
const typedKeyBytesHint = 10
