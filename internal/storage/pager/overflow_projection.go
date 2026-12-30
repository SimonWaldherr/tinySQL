package pager

import (
	"encoding/binary"
	"slices"
)

// overflowProjection replaces unselected multi-page payloads with a NULL
// tag in the private decode buffer. The physical page walk, checksums and
// declared chain length remain independent of this smaller representation.
type overflowProjection struct {
	keep   func(int) bool
	offset int // next field in the compacted buffer, initially after the count
	column int
	skip   int // bytes still to discard, possibly including the inline tail
}

func (p *overflowProjection) appendPage(dst, page []byte, remaining int) []byte {
	n := min(p.skip, len(page))
	p.skip -= n
	if n == len(page) {
		return dst
	}
	dst = append(dst, page[n:]...)
	for p.offset < len(dst) && p.column < int(binary.LittleEndian.Uint16(dst)) {
		tag := dst[p.offset]
		switch tag {
		case tagString, tagBytes, tagLongBytes, tagLongString, tagVecF64, tagJSON, tagBSON:
			// A length header can cross a page boundary. Leave a malformed
			// field in place for the ordinary row decoder to report.
			header := 5
			if tag == tagString || tag == tagBytes {
				header = 3
			}
			if len(dst)-p.offset < header {
				return dst
			}
			size := uint64(binary.LittleEndian.Uint16(dst[p.offset+1:]))
			if header == 5 {
				size = uint64(binary.LittleEndian.Uint32(dst[p.offset+1:]))
			}
			if tag == tagVecF64 {
				size *= 8
			} else if size > MaxValueBytes {
				return dst
			}
			start := p.offset + header
			if size > uint64(len(dst)-start+remaining) {
				return dst
			}
			end := start + int(size)
			if end > len(dst) {
				// Documents must still be validated, even if not selected.
				if tag != tagJSON && tag != tagBSON && !p.keep(p.column) {
					p.skip = end - len(dst)
					dst[p.offset] = tagNil
					p.offset++
					p.column++
					return dst[:p.offset]
				}
				dst = slices.Grow(dst, end-len(dst))
			}
			p.offset = end
		default:
			_, next, err := rowFieldPayload(dst, p.offset+1, p.column, tag)
			if err != nil {
				// This page can end partway through a short field.
				return dst
			}
			p.offset = next
		}
		p.column++
	}
	return dst
}
