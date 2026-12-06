package engine

import (
	"bytes"
	"cmp"
	"math"
	"math/big"
	"time"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func compareOrderedValue(a, b any, desc bool) int {
	c := compareForOrder(a, b, desc)
	if desc {
		return -c
	}
	return c
}

// Explicit NULL placement does not reverse when the value direction is DESC.
func compareOrderedValueNulls(a, b any, desc bool, nulls NullOrder) int {
	if nulls != NullsDefault && (a == nil || b == nil) {
		if a == nil && b == nil {
			return 0
		}
		if (a == nil) == (nulls == NullsFirst) {
			return -1
		}
		return 1
	}
	return compareOrderedValue(a, b, desc)
}

// For a bounded heap, visit the end that appears better on the leading key
// first. The endpoints only choose a scan direction. Callers still examine
// every candidate and use its original position to break ties.
func orderedScanDirection(rows [][]any, column int, desc bool, nulls NullOrder) (start, step int) {
	if last := len(rows) - 1; last > 0 && column < len(rows[0]) && column < len(rows[last]) &&
		compareOrderedValueNulls(rows[0][column], rows[last][column], desc, nulls) > 0 {
		return last, -1
	}
	return 0, 1
}

// Return the ascending comparison for non-NULL keys. Direction only affects
// the NULL sentinel here, so compareOrderedValue keeps default NULLs last.
// Window peers use the same zero comparison as full sorts and bounded heaps.
func compareForOrder(a, b any, desc bool) int {
	switch left := a.(type) {
	case int:
		return compareOrderInteger(int64(left), b, desc)
	case int64:
		return compareOrderInteger(left, b, desc)
	case float64:
		switch right := b.(type) {
		case float64:
			return cmp.Compare(left, right)
		case int:
			return -compareOrderIntFloat(int64(right), left)
		case int64:
			return -compareOrderIntFloat(right, left)
		}
	case string:
		if right, ok := b.(string); ok {
			return cmp.Compare(left, right)
		}
	}
	return compareOtherOrderValues(a, b, desc)
}

func compareOrderInteger(left int64, b any, desc bool) int {
	switch right := b.(type) {
	case int:
		return cmp.Compare(left, int64(right))
	case int64:
		return cmp.Compare(left, right)
	case float64:
		return compareOrderIntFloat(left, right)
	default:
		return compareOtherOrderValues(left, b, desc)
	}
}

func compareOrderIntFloat(integer int64, real float64) int {
	switch {
	case math.IsNaN(real) || real < -0x1p63:
		return 1
	case real >= 0x1p63:
		return -1
	}
	// Compare with the truncated integer first. Casting the original integer
	// to float64 would lose low bits above 2^53 and introduce false peers.
	truncated := int64(real)
	if c := cmp.Compare(integer, truncated); c != 0 {
		return c
	}
	return cmp.Compare(float64(truncated), real)
}

// Map float keys to their ascending order once, before heap comparisons.
// All NaNs precede negative infinity and both zeros share one key.
func orderedFloatKey(value float64) uint64 {
	const sign = uint64(1 << 63)
	bits := math.Float64bits(value)
	magnitude := bits &^ sign
	if magnitude > 0x7ff0000000000000 {
		return 0
	}
	if magnitude == 0 {
		return sign
	}
	if bits&sign != 0 {
		return ^bits
	}
	return bits | sign
}

type orderValueKind uint8

const (
	orderNumber orderValueKind = iota
	orderText
	orderBlob
	orderBoolean
	orderTime
	orderOther
)

func orderKind(v any) orderValueKind {
	switch x := v.(type) {
	case int, int64, float64, big.Rat:
		return orderNumber
	case *big.Rat:
		if x != nil {
			return orderNumber
		}
	case string:
		return orderText
	case []byte:
		return orderBlob
	case bool:
		return orderBoolean
	case time.Time:
		return orderTime
	}
	return orderOther
}

func compareOtherOrderValues(a, b any, desc bool) int {
	if a == nil {
		if b == nil {
			return 0
		}
		if desc {
			return -1
		}
		return 1
	}
	if b == nil {
		if desc {
			return 1
		}
		return -1
	}
	left, right := orderKind(a), orderKind(b)
	if left != right {
		return cmp.Compare(left, right)
	}
	switch left {
	case orderNumber:
		// Primitive numeric pairs already used the fast path above.
		if decimal, ok := storage.AsBigRat(a); ok {
			return compareDecimalOrder(decimal, b)
		}
		decimal, _ := storage.AsBigRat(b)
		return -compareDecimalOrder(decimal, a)
	case orderBlob:
		return bytes.Compare(a.([]byte), b.([]byte))
	case orderBoolean:
		c, _ := compareBool(a.(bool), b)
		return c
	case orderTime:
		return a.(time.Time).Compare(b.(time.Time))
	default:
		return 0
	}
}

func compareDecimalOrder(decimal *big.Rat, b any) int {
	switch right := b.(type) {
	case int:
		return compareOrderDecimalInteger(decimal, int64(right))
	case int64:
		return compareOrderDecimalInteger(decimal, right)
	case float64:
		switch {
		case math.IsNaN(right) || math.IsInf(right, -1):
			return 1
		case math.IsInf(right, 1):
			return -1
		}
		var floatKey big.Rat
		return compareDecimalRats(decimal, floatKey.SetFloat64(right))
	default:
		other, _ := storage.AsBigRat(right)
		return compareDecimalRats(decimal, other)
	}
}

func compareOrderDecimalInteger(decimal *big.Rat, integer int64) int {
	numerator := decimal.Num()
	if decimal.IsInt() {
		if numerator.IsInt64() {
			return cmp.Compare(numerator.Int64(), integer)
		}
		return numerator.Sign()
	}
	var scaled big.Int
	scaled.Mul(decimal.Denom(), big.NewInt(integer))
	return numerator.Cmp(&scaled)
}
