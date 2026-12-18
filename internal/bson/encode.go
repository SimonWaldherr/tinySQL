package bson

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// NewBinary constructs a binary value including the legacy subtype 2 length.
func NewBinary(subtype byte, data []byte) Value {
	n := len(data)
	if subtype == 2 {
		n += 4
	}
	p := le.AppendUint32(nil, uint32(n))
	p = append(p, subtype)
	if subtype == 2 {
		p = le.AppendUint32(p, uint32(len(data)))
	}
	return Value{5, string(append(p, data...))}
}

// Encode appends a document in column order. The caller can reuse dst.
func Encode(dst []byte, names []string, values []any) ([]byte, error) {
	if len(names) != len(values) {
		return nil, fmt.Errorf("BSON column count mismatch")
	}
	return document(dst, len(names), func(i int) (string, any) { return names[i], values[i] }, 0)
}

func document(dst []byte, count int, field func(int) (string, any), depth int) ([]byte, error) {
	if depth > maxDepth {
		return nil, fmt.Errorf("BSON nesting exceeds %d", maxDepth)
	}
	start := len(dst)
	dst = le.AppendUint32(dst, 0)
	for i := range count {
		key, v := field(i)
		if strings.IndexByte(key, 0) >= 0 || !utf8.ValidString(key) {
			return nil, fmt.Errorf("invalid BSON key %q", key)
		}
		pos := len(dst)
		dst = append(dst, 0)
		dst = append(dst, key...)
		dst = append(dst, 0)
		tag, p, err := appendValue(dst, v, depth)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", key, err)
		}
		dst = p
		dst[pos] = tag
	}
	dst = append(dst, 0)
	if len(dst)-start > math.MaxInt32 {
		return nil, fmt.Errorf("BSON document too large")
	}
	le.PutUint32(dst[start:], uint32(len(dst)-start))
	return dst, nil
}

func appendValue(dst []byte, v any, depth int) (byte, []byte, error) {
	switch x := v.(type) {
	case nil:
		return 10, dst, nil
	case Value:
		if err := x.Validate(); err != nil {
			return 0, nil, err
		}
		return x.Type, append(dst, x.Raw...), nil
	case string:
		if !utf8.ValidString(x) {
			return 0, nil, fmt.Errorf("invalid UTF-8")
		}
		dst = le.AppendUint32(dst, uint32(len(x)+1))
		return 2, append(append(dst, x...), 0), nil
	case bool:
		if x {
			return 8, append(dst, 1), nil
		}
		return 8, append(dst, 0), nil
	case int:
		if x >= math.MinInt32 && x <= math.MaxInt32 {
			return 16, le.AppendUint32(dst, uint32(x)), nil
		}
		return 18, le.AppendUint64(dst, uint64(x)), nil
	case int8, int16, int32:
		n := reflect.ValueOf(v).Int()
		return 16, le.AppendUint32(dst, uint32(n)), nil
	case int64:
		return 18, le.AppendUint64(dst, uint64(x)), nil
	case uint, uint8, uint16, uint32, uint64:
		n := reflect.ValueOf(v).Uint()
		if n > math.MaxInt64 {
			return 0, nil, fmt.Errorf("integer %d exceeds BSON int64", n)
		}
		return 18, le.AppendUint64(dst, n), nil
	case float32:
		return 1, le.AppendUint64(dst, math.Float64bits(float64(x))), nil
	case float64:
		return 1, le.AppendUint64(dst, math.Float64bits(x)), nil
	case time.Time:
		return 9, le.AppendUint64(dst, uint64(x.UnixMilli())), nil
	case []byte:
		if x == nil {
			return 10, dst, nil
		}
		dst = le.AppendUint32(dst, uint32(len(x)))
		return 5, append(append(dst, 0), x...), nil
	case [16]byte:
		return appendValue(dst, NewBinary(0, x[:]), depth)
	case *big.Rat:
		if x == nil {
			return 10, dst, nil
		}
		return appendValue(dst, x.RatString(), depth)
	case json.RawMessage:
		var obj any
		dec := json.NewDecoder(bytes.NewReader(x))
		dec.UseNumber()
		if !json.Valid(x) {
			return 0, nil, fmt.Errorf("invalid JSON")
		}
		if err := dec.Decode(&obj); err != nil {
			return 0, nil, err
		}
		return appendValue(dst, obj, depth)
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return appendValue(dst, n, depth)
		}
		f, err := x.Float64()
		if err != nil {
			return 0, nil, err
		}
		return appendValue(dst, f, depth)
	case map[string]any:
		keys := slices.Sorted(maps.Keys(x))
		p, err := document(dst, len(keys), func(i int) (string, any) { return keys[i], x[keys[i]] }, depth+1)
		return 3, p, err
	case []any:
		p, err := document(dst, len(x), func(i int) (string, any) { return strconv.Itoa(i), x[i] }, depth+1)
		return 4, p, err
	case []float64:
		p, err := document(dst, len(x), func(i int) (string, any) { return strconv.Itoa(i), x[i] }, depth+1)
		return 4, p, err
	}
	// Named byte arrays (including SQL UUIDs) were encoded as generic
	// binary by the previous exporter. An explicit Value selects a subtype.
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8 {
		dst = le.AppendUint32(dst, uint32(rv.Len()))
		dst = append(dst, 0)
		for i := range rv.Len() {
			dst = append(dst, byte(rv.Index(i).Uint()))
		}
		return 5, dst, nil
	}
	return 0, nil, fmt.Errorf("unsupported BSON value %T", v)
}
