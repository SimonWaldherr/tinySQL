package pager

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
)

var errInvalidSnappyPage = errors.New("invalid Snappy WAL block")

// compressWALPage appends one Snappy block to dst, stopping once it cannot
// save enough space. Valid WAL pages are at most 64 KiB, so match positions
// and copy offsets fit in 16 bits. The caller can reuse dst even on fallback.
func compressWALPage(dst, page []byte) ([]byte, bool) {
	if len(page) > MaxPageSize || len(page) <= walMinSnappySavings {
		return dst, false
	}
	const logTableSize = 12
	var matches [1 << logTableSize]uint16
	start := len(dst)
	limit := start + len(page) - walMinSnappySavings
	literalStart, skip := 0, 32
	for pos := 0; pos+4 <= len(page); {
		if len(dst)+pos-literalStart >= limit {
			return dst, false
		}
		word := binary.LittleEndian.Uint32(page[pos:])
		key := word * 0x1e35a7bd >> (32 - logTableSize)
		match := int(matches[key]) - 1
		matches[key] = uint16(pos + 1)
		if match < 0 || binary.LittleEndian.Uint32(page[match:]) != word {
			// Look at fewer positions in long stretches without matches.
			distance := skip >> 5
			pos += distance
			skip += distance
			continue
		}

		if len(dst) == start {
			dst = binary.AppendUvarint(dst, uint64(len(page)))
		}
		dst = appendSnappyLiteral(dst, page[literalStart:pos])
		length := 4
		for pos+length < len(page) {
			if pos+length+8 > len(page) {
				if page[match+length] != page[pos+length] {
					break
				}
				length++
				continue
			}
			if diff := binary.LittleEndian.Uint64(page[match+length:]) ^ binary.LittleEndian.Uint64(page[pos+length:]); diff != 0 {
				length += bits.TrailingZeros64(diff) / 8
				break
			}
			length += 8
		}
		dst = appendSnappyMatch(dst, pos-match, length)
		pos += length
		literalStart, skip = pos, 32
	}
	if len(dst) == start || len(dst)+len(page)-literalStart > limit {
		return dst, false
	}
	dst = appendSnappyLiteral(dst, page[literalStart:])
	return dst, len(dst) <= limit
}

func appendSnappyLiteral(dst, literal []byte) []byte {
	switch n := len(literal) - 1; {
	case n < 0:
		return dst
	case n < 60:
		dst = append(dst, byte(n<<2))
	case n < 256:
		dst = append(dst, 60<<2, byte(n))
	default:
		dst = append(dst, 61<<2, byte(n), byte(n>>8))
	}
	return append(dst, literal...)
}

func appendSnappyMatch(dst []byte, offset, length int) []byte {
	low, high := byte(offset), byte(offset>>8)
	for length >= 64 {
		dst = append(dst, 2|(63<<2), low, high)
		length -= 64
	}
	if length == 0 {
		return dst
	}
	if length >= 4 && length <= 11 && offset < 2048 {
		// COPY_1 has three length bits and the upper three offset bits.
		return append(dst, byte(1|((length-4)<<2)|((offset>>8)<<5)), low)
	}
	return append(dst, byte(2|((length-1)<<2)), low, high)
}

// decodeSnappyWALPage reads a Snappy block into one preallocated WAL page.
// Each tag is checked against the source and page bounds before copying.
func decodeSnappyWALPage(page, payload []byte) ([]byte, error) {
	size, prefix := binary.Uvarint(payload)
	if prefix <= 0 {
		return nil, errInvalidSnappyPage
	}
	if size != uint64(len(page)) {
		return nil, fmt.Errorf("invalid Snappy page size %d, want %d", size, len(page))
	}
	payload = payload[prefix:]
	pos := 0
	for len(payload) > 0 {
		tag := payload[0]
		payload = payload[1:]
		length := int(tag >> 2)
		if tag&3 == 0 {
			literalLen := uint64(length) + 1
			if length >= 60 {
				width := length - 59
				if width > len(payload) {
					return nil, errInvalidSnappyPage
				}
				var encoded uint64
				for i, b := range payload[:width] {
					encoded |= uint64(b) << (8 * i)
				}
				literalLen = encoded + 1
				payload = payload[width:]
			}
			if literalLen > uint64(min(len(payload), len(page)-pos)) {
				return nil, errInvalidSnappyPage
			}
			pos += copy(page[pos:], payload[:int(literalLen)])
			payload = payload[int(literalLen):]
			continue
		}

		var offset uint32
		switch tag & 3 {
		case 1:
			if len(payload) < 1 {
				return nil, errInvalidSnappyPage
			}
			length = (length & 7) + 4
			offset = uint32(tag&0xe0)<<3 | uint32(payload[0])
			payload = payload[1:]
		case 2:
			if len(payload) < 2 {
				return nil, errInvalidSnappyPage
			}
			length++
			offset = uint32(binary.LittleEndian.Uint16(payload))
			payload = payload[2:]
		case 3:
			if len(payload) < 4 {
				return nil, errInvalidSnappyPage
			}
			length++
			offset = binary.LittleEndian.Uint32(payload)
			payload = payload[4:]
		}
		if offset == 0 || uint64(offset) > uint64(pos) || length > len(page)-pos {
			return nil, errInvalidSnappyPage
		}
		// A match may read bytes it just produced. Copy the available
		// prefix repeatedly so overlapping matches expand in order.
		start, end := pos-int(offset), pos+length
		for pos < end {
			pos += copy(page[pos:end], page[start:pos])
		}
	}
	if pos != len(page) {
		return nil, errInvalidSnappyPage
	}
	return page, nil
}
