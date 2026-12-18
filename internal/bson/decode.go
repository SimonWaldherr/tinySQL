// Package bson implements the BSON 1.1 wire format using the standard library.
// https://bsonspec.org/spec.html
package bson

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
	"unicode/utf8"
)

var le = binary.LittleEndian
var errInvalid = errors.New("invalid BSON payload")

const maxDepth = 100

// Value holds the wire type and an immutable copy of its payload, without
// the field name. This keeps subtype information local to a projected cell.
type Value struct {
	Type byte
	Raw  string
}

// Binary returns a copy of the binary data and its BSON subtype.
func (v Value) Binary() (data []byte, subtype byte, ok bool) {
	if v.Type != 5 || v.Validate() != nil {
		return nil, 0, false
	}
	start := 5
	if v.Raw[4] == 2 {
		start += 4
	}
	return []byte(v.Raw[start:]), v.Raw[4], true
}

func (v Value) Validate() error {
	n, err := size(v.Type, []byte(v.Raw), 0)
	if err != nil {
		return err
	}
	if n != len(v.Raw) {
		return errInvalid
	}
	return nil
}

// Decode fills dst without retaining any references to the input buffer.
func Decode(data []byte, dst map[string]any) error {
	clear(dst)
	return walk(data, false, 0, func(name []byte, t byte, p []byte) error {
		key := string(name)
		if _, exists := dst[key]; exists {
			return fmt.Errorf("duplicate BSON field %q", key)
		}
		dst[key] = cell(t, p)
		return nil
	})
}

func cell(t byte, p []byte) any {
	switch t {
	case 1:
		return math.Float64frombits(le.Uint64(p))
	case 2:
		return string(p[4 : len(p)-1])
	case 5:
		if p[4] == 0 {
			return bytes.Clone(p[5:])
		}
	case 8:
		return p[0] == 1
	case 9:
		return time.UnixMilli(int64(le.Uint64(p))).UTC()
	case 10:
		return nil
	case 16:
		return int(int32(le.Uint32(p)))
	case 18:
		return int64(le.Uint64(p))
	}
	return Value{Type: t, Raw: string(p)}
}

func walk(data []byte, array bool, depth int, visit func([]byte, byte, []byte) error) error {
	if depth > maxDepth || len(data) < 5 || int(int32(le.Uint32(data))) != len(data) || data[len(data)-1] != 0 {
		return errInvalid
	}
	rest := data[4 : len(data)-1]
	for i := 0; len(rest) > 0; i++ {
		t := rest[0]
		end := bytes.IndexByte(rest[1:], 0)
		if end < 0 || !utf8.Valid(rest[1:1+end]) {
			return errInvalid
		}
		name := rest[1 : 1+end]
		if array {
			var index [20]byte
			if !bytes.Equal(name, strconv.AppendInt(index[:0], int64(i), 10)) {
				return errors.New("invalid BSON array index")
			}
		}
		rest = rest[end+2:]
		n, err := size(t, rest, depth)
		if err != nil {
			return fmt.Errorf("BSON field %.80q: %w", name, err)
		}
		if visit != nil {
			if err := visit(name, t, rest[:n]); err != nil {
				return err
			}
		}
		rest = rest[n:]
	}
	return nil
}

func strSize(p []byte) (int, error) {
	if len(p) < 4 {
		return 0, errInvalid
	}
	n := int(int32(le.Uint32(p)))
	if n < 1 || n > len(p)-4 || p[n+3] != 0 || !utf8.Valid(p[4:n+3]) {
		return 0, errInvalid
	}
	return n + 4, nil
}

// size validates one value within its enclosing document before any slice
// is taken. In particular a scoped script cannot consume the next field.
func size(t byte, p []byte, depth int) (int, error) {
	var n int
	switch t {
	case 1, 9, 17, 18:
		n = 8
	case 2, 13, 14:
		return strSize(p)
	case 3, 4, 15:
		if len(p) < 4 {
			return 0, errInvalid
		}
		n = int(int32(le.Uint32(p)))
		if n < 5 || n > len(p) {
			return 0, errInvalid
		}
		doc := p[:n]
		if t == 15 {
			k, err := strSize(doc[4:])
			if err != nil {
				return 0, err
			}
			doc = doc[4+k:]
		}
		return n, walk(doc, t == 4, depth+1, nil)
	case 5:
		if len(p) < 5 {
			return 0, errInvalid
		}
		count := int(int32(le.Uint32(p)))
		if count < 0 || count > len(p)-5 {
			return 0, errInvalid
		}
		if p[4] == 2 && (count < 4 || le.Uint32(p[5:]) != uint32(count-4)) {
			return 0, errInvalid
		}
		n = 5 + count
	case 6, 10, 127, 255:
		return 0, nil
	case 7:
		n = 12
	case 8:
		if len(p) == 0 || p[0] > 1 {
			return 0, errInvalid
		}
		n = 1
	case 11:
		for range 2 {
			end := bytes.IndexByte(p[n:], 0)
			if end < 0 || !utf8.Valid(p[n:n+end]) {
				return 0, errInvalid
			}
			n += end + 1
		}
	case 12:
		k, err := strSize(p)
		if err != nil || len(p)-k < 12 {
			return 0, errInvalid
		}
		n = k + 12
	case 16:
		n = 4
	case 19:
		n = 16
	default:
		return 0, fmt.Errorf("unknown BSON type 0x%02x", t)
	}
	if n > len(p) {
		return 0, errInvalid
	}
	return n, nil
}
