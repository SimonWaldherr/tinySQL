package pager

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"github.com/SimonWaldherr/tinySQL/internal/bson"
)

// ───────────────────────────────────────────────────────────────────────────
// Binary row codec
// ───────────────────────────────────────────────────────────────────────────
//
// Replaces JSON encoding for row data in B+Tree values.  The format is
// compact, allocation-free on the write path, and ~5–10× faster than
// encoding/json for []any rows with numeric and string values.
//
// Wire format per row:
//   [0:2]  ColumnCount (uint16 LE)
//   For each column:
//     [0]    TypeTag (uint8)
//     [1..]  Payload (variable)
//
// Type tags:
//   0x00 — nil
//   0x01 — bool (1 byte: 0=false, 1=true)
//   0x02 — int64 (8 bytes LE)
//   0x03 — float64 (8 bytes LE)
//   0x04 — string (uint16 LE length prefix + UTF-8)
//   0x05 — []byte (uint16 LE length prefix + raw)
//   0x06 — vector []float64 (uint32 LE element count + count*8 bytes LE)
//   0x07 — long string (uint32 LE length prefix + UTF-8), for len > 65535
//   0x08 — long []byte (uint32 LE length prefix + raw), for len > 65535
//   0x09 — JSON (uint32 LE length prefix + JSON)
//   0x0a — compact int64 (signed varint of at most 7 bytes)
//   0x0b — BSON (uint32 LE length, type byte, raw payload)
//
// Total overhead per row: 2 + N*(1 + payload).  For a typical 3-column row
// (int, string, float64) this is ~30 bytes vs ~60+ for JSON.
//
// Vectors get a dedicated tag so embedding columns round-trip losslessly as
// raw IEEE-754 binary (8 bytes/dim + 5 bytes overhead) instead of degrading
// to a printed string representation.

const (
	tagNil        byte = 0x00
	tagBool       byte = 0x01
	tagInt64      byte = 0x02
	tagFloat64    byte = 0x03
	tagString     byte = 0x04
	tagBytes      byte = 0x05
	tagVecF64     byte = 0x06
	tagLongString byte = 0x07
	tagLongBytes  byte = 0x08
	tagJSON       byte = 0x09
	tagCompactInt byte = 0x0a
	tagBSON       byte = 0x0b
)

// A signed varint spends one bit on the sign and uses seven bits per byte.
// The compact tag is used only when its payload is shorter than eight bytes.
const (
	compactIntMaxBytes       = 7
	compactIntLimit    int64 = 1 << (7*compactIntMaxBytes - 1)
)

// MaxValueBytes is the defensive decoder bound for one variable-length row
// field. SQL writes are capped earlier by engine.MaxBlobBytes; this second
// boundary keeps damaged on-disk lengths from allocating excessive memory.
const MaxValueBytes = 64 << 20

// MarshalRow encodes a row using the original binary tags.
// It reuses the provided buf if large enough.
func MarshalRow(row []any, buf []byte) []byte {
	return marshalRow(row, buf, false)
}

func marshalRow(row []any, buf []byte, compactIntegers bool) []byte {
	// Estimate size: header + per column (1 tag + 8 payload avg).
	est := 2 + len(row)*9
	if cap(buf) >= est {
		buf = buf[:0]
	} else {
		buf = make([]byte, 0, est)
	}

	// Column count.
	var hdr [2]byte
	binary.LittleEndian.PutUint16(hdr[:], uint16(len(row)))
	buf = append(buf, hdr[:]...)

	for _, v := range row {
		switch val := v.(type) {
		case nil:
			buf = append(buf, tagNil)
		case bool:
			buf = append(buf, tagBool)
			if val {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case int:
			buf = appendTaggedInteger(buf, int64(val), compactIntegers)
		case int64:
			buf = appendTaggedInteger(buf, val, compactIntegers)
		case float64:
			buf = append(buf, tagFloat64)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], math.Float64bits(val))
			buf = append(buf, b[:]...)
		case string:
			buf = appendTaggedString(buf, val)
		case []byte:
			if len(val) > 0xFFFF {
				buf = append(buf, tagLongBytes)
				var b [4]byte
				binary.LittleEndian.PutUint32(b[:], uint32(len(val)))
				buf = append(buf, b[:]...)
			} else {
				buf = append(buf, tagBytes)
				var b [2]byte
				binary.LittleEndian.PutUint16(b[:], uint16(len(val)))
				buf = append(buf, b[:]...)
			}
			buf = append(buf, val...)
		case []float64:
			// Reserve once rather than growing and copying the encoded prefix
			// repeatedly for every few dimensions of a large embedding.
			buf = slices.Grow(buf, 5+8*len(val))
			buf = append(buf, tagVecF64)
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], uint32(len(val)))
			buf = append(buf, b[:]...)
			for _, f := range val {
				var e [8]byte
				binary.LittleEndian.PutUint64(e[:], math.Float64bits(f))
				buf = append(buf, e[:]...)
			}
		case bson.Value:
			buf = append(buf, tagBSON)
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(val.Raw)+1))
			buf = append(buf, val.Type)
			buf = append(buf, val.Raw...)
		case map[string]any, []any:
			data, err := json.Marshal(val)
			if err != nil {
				buf = appendTaggedString(buf, fmt.Sprint(val))
				continue
			}
			buf = append(buf, tagJSON)
			var size [4]byte
			binary.LittleEndian.PutUint32(size[:], uint32(len(data)))
			buf = append(buf, size[:]...)
			buf = append(buf, data...)
		default:
			// Fallback: store as string representation.
			buf = appendTaggedString(buf, fmt.Sprint(val))
		}
	}
	return buf
}

func appendTaggedInteger(buf []byte, value int64, compactIntegers bool) []byte {
	if compactIntegers && value >= -compactIntLimit && value < compactIntLimit {
		return binary.AppendVarint(append(buf, tagCompactInt), value)
	}
	return binary.LittleEndian.AppendUint64(append(buf, tagInt64), uint64(value))
}

// readRowInteger reports an invalid or truncated payload with size <= 0.
func readRowInteger(data []byte, tag byte) (value int64, size int) {
	if tag == tagCompactInt {
		return binary.Varint(data[:min(len(data), compactIntMaxBytes)])
	}
	if len(data) < 8 {
		return 0, 0
	}
	return int64(binary.LittleEndian.Uint64(data[:8])), 8
}

func rowIntegerError(tag byte, column int) error {
	if tag == tagCompactInt {
		return fmt.Errorf("truncated or invalid compact integer at column %d", column)
	}
	return fmt.Errorf("truncated int64 at column %d", column)
}

// appendTaggedString appends a string column, switching to the uint32-length
// tag when the value exceeds the uint16 range (which would otherwise be
// silently truncated).
func appendTaggedString(buf []byte, s string) []byte {
	if len(s) > 0xFFFF {
		buf = append(buf, tagLongString)
		var b [4]byte
		binary.LittleEndian.PutUint32(b[:], uint32(len(s)))
		buf = append(buf, b[:]...)
	} else {
		buf = append(buf, tagString)
		var b [2]byte
		binary.LittleEndian.PutUint16(b[:], uint16(len(s)))
		buf = append(buf, b[:]...)
	}
	return append(buf, s...)
}

// UnmarshalRow decodes a row from the compact binary format.
func UnmarshalRow(data []byte) ([]any, error) {
	return unmarshalRow(data, true)
}

// unmarshalRow decodes a complete row. When copyBytes is false, BLOB columns
// alias query-owned data; callers must never use that mode for an inline view
// into a pinned pager page.
func unmarshalRow(data []byte, copyBytes bool) ([]any, error) {
	return unmarshalRowInto(data, copyBytes, nil, false)
}

func unmarshalRowInto(data []byte, copyBytes bool, row []any, exactIntegers bool) ([]any, error) {
	return unmarshalRowWithJSON(data, copyBytes, row, exactIntegers, nil)
}

// An optional document decoder can handle compact objects and arrays. Pass
// it owned text so results never retain references to unpinned pages.
func unmarshalRowWithJSON(data []byte, copyBytes bool, row []any, exactIntegers bool, decodeJSON func(string) (any, bool)) ([]any, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("row data too short")
	}
	colCount := int(binary.LittleEndian.Uint16(data[:2]))
	off := 2
	if cap(row) < colCount {
		row = make([]any, colCount)
	} else {
		row = row[:colCount]
		clear(row) // json.Unmarshal may otherwise reuse a preceding row's value.
	}

	for i := 0; i < colCount; i++ {
		if off >= len(data) {
			return nil, fmt.Errorf("unexpected end of row at column %d", i)
		}
		tag := data[off]
		off++

		switch tag {
		case tagNil:
			row[i] = nil
		case tagBool:
			if off >= len(data) {
				return nil, fmt.Errorf("truncated bool at column %d", i)
			}
			row[i] = data[off] != 0
			off++
		case tagInt64, tagCompactInt:
			value, size := readRowInteger(data[off:], tag)
			if size <= 0 {
				return nil, rowIntegerError(tag, i)
			}
			if exactIntegers {
				row[i] = value
			} else {
				row[i] = float64(value)
			}
			off += size
		case tagFloat64:
			if off+8 > len(data) {
				return nil, fmt.Errorf("truncated float64 at column %d", i)
			}
			row[i] = math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8]))
			off += 8
		case tagString:
			if off+2 > len(data) {
				return nil, fmt.Errorf("truncated string len at column %d", i)
			}
			slen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if off+slen > len(data) {
				return nil, fmt.Errorf("truncated string data at column %d", i)
			}
			row[i] = string(data[off : off+slen])
			off += slen
		case tagBytes:
			if off+2 > len(data) {
				return nil, fmt.Errorf("truncated bytes len at column %d", i)
			}
			blen := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if off+blen > len(data) {
				return nil, fmt.Errorf("truncated bytes data at column %d", i)
			}
			if copyBytes {
				dst := make([]byte, blen)
				copy(dst, data[off:off+blen])
				row[i] = dst
			} else {
				row[i] = data[off : off+blen]
			}
			off += blen
		case tagVecF64:
			if off+4 > len(data) {
				return nil, fmt.Errorf("truncated vector len at column %d", i)
			}
			n := int(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
			if n < 0 || n > (len(data)-off)/8 {
				return nil, fmt.Errorf("truncated vector data at column %d", i)
			}
			vec := make([]float64, n)
			for j := 0; j < n; j++ {
				vec[j] = math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8]))
				off += 8
			}
			row[i] = vec
		case tagLongString, tagJSON, tagBSON:
			if off+4 > len(data) {
				return nil, fmt.Errorf("truncated long string len at column %d", i)
			}
			slen := int(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
			if slen < 0 || slen > MaxValueBytes || off+slen > len(data) {
				return nil, fmt.Errorf("truncated long string data at column %d", i)
			}
			switch tag {
			case tagBSON:
				v, err := decodeBSONCell(data[off : off+slen])
				if err != nil {
					return nil, err
				}
				row[i] = v
			case tagJSON:
				if decodeJSON != nil {
					if value, ok := decodeJSON(string(data[off : off+slen])); ok {
						row[i] = value
						break
					}
				}
				if err := json.Unmarshal(data[off:off+slen], &row[i]); err != nil {
					return nil, fmt.Errorf("invalid JSON at column %d: %w", i, err)
				}
			default:
				row[i] = string(data[off : off+slen])
			}
			off += slen
		case tagLongBytes:
			if off+4 > len(data) {
				return nil, fmt.Errorf("truncated long bytes len at column %d", i)
			}
			blen := int(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
			if blen < 0 || blen > MaxValueBytes || off+blen > len(data) {
				return nil, fmt.Errorf("truncated long bytes data at column %d", i)
			}
			if copyBytes {
				dst := make([]byte, blen)
				copy(dst, data[off:off+blen])
				row[i] = dst
			} else {
				row[i] = data[off : off+blen]
			}
			off += blen
		default:
			return nil, fmt.Errorf("unknown tag 0x%02x at column %d", tag, i)
		}
	}
	if off != len(data) {
		return nil, fmt.Errorf("trailing data after row: %d bytes", len(data)-off)
	}
	return row, nil
}

// UnmarshalRowColumn decodes only one requested column. Columns before it are
// bounds-checked and skipped without constructing interface values. This is
// useful for typed index readers that need one BLOB or identifier from a wide
// row and have already validated the complete immutable artifact at open.
func UnmarshalRowColumn(data []byte, column int) (any, error) {
	return unmarshalRowColumn(data, column, true)
}

// unmarshalOwnedRowColumn decodes a column from query-owned row memory. BLOBs
// may alias data because the caller transfers ownership of the complete row to
// the returned value; this removes a second payload-sized copy on large-value
// serving paths. It must never be used with a view into a pinned pager page.
func unmarshalOwnedRowColumn(data []byte, column int) (any, error) {
	return unmarshalRowColumn(data, column, false)
}

// unmarshalRowBytesColumn is the BLOB-only counterpart to unmarshalRowColumn.
// Paged artifact readers use it for tile payloads on every request. Keeping
// the value concrete avoids interface boxing and the subsequent type assertion
// in the direct tile-serving path. As with unmarshalRowColumn, copyBytes is
// required when data aliases a pinned cache page.
func unmarshalRowBytesColumn(data []byte, column int, copyBytes bool) ([]byte, error) {
	payload, err := rowColumnPayload(data, column, tagBytes, tagLongBytes)
	if err != nil || !copyBytes {
		return payload, err
	}
	return append([]byte(nil), payload...), nil
}

// rowColumnPayload borrows a text or BLOB payload from the encoded row.
// The caller must consume it before releasing the row's backing storage.
func rowColumnPayload(data []byte, column int, shortTag, longTag byte) ([]byte, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("row data too short")
	}
	colCount := int(binary.LittleEndian.Uint16(data[:2]))
	if column < 0 || column >= colCount {
		return nil, fmt.Errorf("row column %d outside [0,%d)", column, colCount)
	}
	off := 2
	for i := 0; i <= column; i++ {
		if off >= len(data) {
			return nil, fmt.Errorf("unexpected end of row at column %d", i)
		}
		tag := data[off]
		off++
		want := i == column
		if want && tag != shortTag && tag != longTag {
			return nil, fmt.Errorf("row column %d has unexpected tag 0x%02x", column, tag)
		}
		payload, next, err := rowFieldPayload(data, off, i, tag)
		if err != nil || want {
			return payload, err
		}
		off = next
	}
	return nil, fmt.Errorf("row column %d was not decoded", column)
}

// rowFieldPayload skips one tag's body, borrowing variable-length payloads
// without decoding scalars or allocating a row. off points just past the tag.
func rowFieldPayload(data []byte, off, i int, tag byte) ([]byte, int, error) {
	switch tag {
	case tagNil:
	case tagBool:
		if off+1 > len(data) {
			return nil, 0, fmt.Errorf("truncated bool at column %d", i)
		}
		off++
	case tagInt64, tagFloat64:
		if off+8 > len(data) {
			return nil, 0, fmt.Errorf("truncated number at column %d", i)
		}
		off += 8
	case tagCompactInt:
		_, size := readRowInteger(data[off:], tag)
		if size <= 0 {
			return nil, 0, rowIntegerError(tag, i)
		}
		off += size
	case tagString, tagBytes, tagLongString, tagLongBytes, tagJSON, tagBSON:
		wide := tag == tagLongString || tag == tagLongBytes || tag == tagJSON || tag == tagBSON
		return readRowPayload(data, off, i, wide)
	case tagVecF64:
		if off+4 > len(data) {
			return nil, 0, fmt.Errorf("truncated vector len at column %d", i)
		}
		length := int(binary.LittleEndian.Uint32(data[off : off+4]))
		off += 4
		if length < 0 || length > (len(data)-off)/8 {
			return nil, 0, fmt.Errorf("truncated vector data at column %d", i)
		}
		end := off + length*8
		return data[off:end:end], end, nil
	default:
		return nil, 0, fmt.Errorf("unknown tag 0x%02x at column %d", tag, i)
	}
	return nil, off, nil
}

func readRowPayload(data []byte, off, column int, wide bool) ([]byte, int, error) {
	lengthBytes := 2
	if wide {
		lengthBytes = 4
	}
	if len(data)-off < lengthBytes {
		return nil, 0, fmt.Errorf("truncated value length at column %d", column)
	}
	var length int
	if wide {
		length = int(binary.LittleEndian.Uint32(data[off : off+4]))
	} else {
		length = int(binary.LittleEndian.Uint16(data[off : off+2]))
	}
	off += lengthBytes
	if length < 0 || length > MaxValueBytes || length > len(data)-off {
		return nil, 0, fmt.Errorf("truncated or invalid value at column %d", column)
	}
	end := off + length
	return data[off:end:end], end, nil
}

// DecodeIntegerPrefixPayload decodes a row of integers followed by a single
// BLOB or text column. It accepts integral floats used by legacy tile rows.
// The returned payload borrows the encoded row's backing storage.
func DecodeIntegerPrefixPayload(data []byte, integers []int64, text bool) ([]byte, error) {
	if len(data) < 2 || int(binary.LittleEndian.Uint16(data[:2])) != len(integers)+1 {
		return nil, fmt.Errorf("row does not have %d integer columns and a payload", len(integers))
	}
	off := 2
	for i := range integers {
		if off >= len(data) {
			return nil, fmt.Errorf("truncated integer at column %d", i)
		}
		tag := data[off]
		off++
		switch tag {
		case tagInt64, tagCompactInt:
			value, size := readRowInteger(data[off:], tag)
			if size <= 0 {
				return nil, rowIntegerError(tag, i)
			}
			integers[i] = value
			off += size
		case tagFloat64:
			if len(data)-off < 8 {
				return nil, fmt.Errorf("truncated integer at column %d", i)
			}
			value := math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8]))
			integer := int64(value)
			if value < -0x1p63 || value >= 0x1p63 || value != float64(integer) {
				return nil, fmt.Errorf("row column %d is not an integer", i)
			}
			integers[i] = integer
			off += 8
		default:
			return nil, fmt.Errorf("row column %d is not an integer", i)
		}
	}
	return readFinalRowPayload(data, off, len(integers), text)
}

// DecodeTextBlobKey borrows the text from a text/BLOB row and checks the
// complete BLOB framing without materializing either column.
func DecodeTextBlobKey(data []byte) ([]byte, error) {
	if len(data) < 3 || binary.LittleEndian.Uint16(data[:2]) != 2 {
		return nil, fmt.Errorf("row does not have a text column and a BLOB")
	}
	if data[2] != tagString && data[2] != tagLongString {
		return nil, fmt.Errorf("row column 0 has an invalid text tag")
	}
	key, off, err := readRowPayload(data, 3, 0, data[2] == tagLongString)
	if err != nil {
		return nil, err
	}
	if _, err := readFinalRowPayload(data, off, 1, false); err != nil {
		return nil, err
	}
	return key, nil
}

func readFinalRowPayload(data []byte, off, column int, text bool) ([]byte, error) {
	shortTag, longTag := tagBytes, tagLongBytes
	if text {
		shortTag, longTag = tagString, tagLongString
	}
	if off == len(data) || (data[off] != shortTag && data[off] != longTag) {
		return nil, fmt.Errorf("row column %d has an invalid payload tag", column)
	}
	payload, end, err := readRowPayload(data, off+1, column, data[off] == longTag)
	if err != nil {
		return nil, err
	}
	if end != len(data) {
		return nil, fmt.Errorf("trailing data after row: %d bytes", len(data)-end)
	}
	return payload, nil
}

func unmarshalRowColumn(data []byte, column int, copyBytes bool) (any, error) {
	return unmarshalRowColumnValue(data, column, copyBytes, false)
}

func unmarshalRowColumnValue(data []byte, column int, copyBytes, exactIntegers bool) (any, error) {
	if len(data) < 2 {
		return nil, fmt.Errorf("row data too short")
	}
	colCount := int(binary.LittleEndian.Uint16(data[:2]))
	if column < 0 || column >= colCount {
		return nil, fmt.Errorf("row column %d outside [0,%d)", column, colCount)
	}
	off := 2
	for i := 0; i <= column; i++ {
		if off >= len(data) {
			return nil, fmt.Errorf("unexpected end of row at column %d", i)
		}
		tag := data[off]
		off++
		want := i == column
		switch tag {
		case tagNil:
			if want {
				return nil, nil
			}
		case tagBool:
			if off >= len(data) {
				return nil, fmt.Errorf("truncated bool at column %d", i)
			}
			value := data[off] != 0
			off++
			if want {
				return value, nil
			}
		case tagInt64, tagCompactInt:
			value, size := readRowInteger(data[off:], tag)
			if size <= 0 {
				return nil, rowIntegerError(tag, i)
			}
			off += size
			if want {
				if exactIntegers {
					return value, nil
				}
				return float64(value), nil
			}
		case tagFloat64:
			if off+8 > len(data) {
				return nil, fmt.Errorf("truncated float64 at column %d", i)
			}
			value := math.Float64frombits(binary.LittleEndian.Uint64(data[off : off+8]))
			off += 8
			if want {
				return value, nil
			}
		case tagString, tagBytes:
			if off+2 > len(data) {
				return nil, fmt.Errorf("truncated value len at column %d", i)
			}
			length := int(binary.LittleEndian.Uint16(data[off : off+2]))
			off += 2
			if off+length > len(data) {
				return nil, fmt.Errorf("truncated value data at column %d", i)
			}
			payload := data[off : off+length]
			off += length
			if want {
				if tag == tagString {
					return string(payload), nil
				}
				if copyBytes {
					return append([]byte(nil), payload...), nil
				}
				return payload, nil
			}
		case tagVecF64:
			if off+4 > len(data) {
				return nil, fmt.Errorf("truncated vector len at column %d", i)
			}
			n := int(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
			if n < 0 || n > (len(data)-off)/8 {
				return nil, fmt.Errorf("truncated vector data at column %d", i)
			}
			if want {
				vector := make([]float64, n)
				for j := range vector {
					vector[j] = math.Float64frombits(binary.LittleEndian.Uint64(data[off+j*8 : off+(j+1)*8]))
				}
				return vector, nil
			}
			off += n * 8
		case tagLongString, tagLongBytes, tagJSON, tagBSON:
			if off+4 > len(data) {
				return nil, fmt.Errorf("truncated long value len at column %d", i)
			}
			length := int(binary.LittleEndian.Uint32(data[off : off+4]))
			off += 4
			if length < 0 || length > MaxValueBytes || off+length > len(data) {
				return nil, fmt.Errorf("truncated long value data at column %d", i)
			}
			payload := data[off : off+length]
			off += length
			if want {
				if tag == tagBSON {
					return decodeBSONCell(payload)
				}
				if tag == tagJSON {
					var value any
					if err := json.Unmarshal(payload, &value); err != nil {
						return nil, err
					}
					return value, nil
				}
				if tag == tagLongString {
					return string(payload), nil
				}
				if copyBytes {
					return append([]byte(nil), payload...), nil
				}
				return payload, nil
			}
		default:
			return nil, fmt.Errorf("unknown tag 0x%02x at column %d", tag, i)
		}
	}
	return nil, fmt.Errorf("row column %d was not decoded", column)
}

func decodeBSONCell(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("empty BSON cell")
	}
	v := bson.Value{Type: data[0], Raw: string(data[1:])}
	return v, v.Validate()
}
