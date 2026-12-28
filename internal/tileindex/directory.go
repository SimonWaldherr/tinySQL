// Package tileindex builds a compact coordinate-to-row index for immutable normalized tiles.
package tileindex

import (
	"bytes"
	"context"
	"errors"
	"sort"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Directory is a bounded covering index, shared by physical connections
// to one immutable server. Runs compress adjacent tiles with identical images.
// A gap within the scanned prefix proves absence. Beyond a partial prefix
// callers must use the B-trees.
type Directory struct {
	tenant    string
	partial   bool
	spans     []tileSpan
	zoomStart [32]uint32
}

type tileSpan struct {
	first, last uint64
	rowID       int64
}

// Zoom <= 30 uses at most 61 bits. Tag first, leaving last ordered for
// binary search. Untagged spans repeat a single image. Tagged spans advance
// one image row per position, common after imports in coordinate order.
const sequential uint64 = 1 << 63

// appendResolved packs resolved spans in place. Only singletons may extend
// a sequence. An existing repeated-image run must remain constant.
func appendResolved(dst []tileSpan, s tileSpan) []tileSpan {
	if len(dst) > 0 && s.first == s.last {
		prev := &dst[len(dst)-1]
		start := prev.first &^ sequential
		if prev.last+1 == s.first && (start == prev.last || prev.first&sequential != 0) &&
			prev.rowID >= 0 && s.rowID > prev.rowID && uint64(s.rowID-prev.rowID) == s.first-start {
			prev.first |= sequential
			prev.last = s.last
			return dst
		}
	}
	return append(dst, s)
}

func tilePosition(z, x, y int) uint64 {
	// The leading bit separates zoom levels, even with leading zeroes in x.
	return (uint64(1) << (2 * z)) | uint64(x)<<z | uint64(y)
}

// AppendKey appends the canonical composite key for a TMS coordinate.
func AppendKey(dst []byte, z, x, y int) []byte {
	dst = storage.AppendCanonicalIndexInt(dst, int64(z))
	dst = storage.AppendCanonicalIndexInt(dst, int64(x))
	return storage.AppendCanonicalIndexInt(dst, int64(y))
}

// The leading bit in tilePosition leaves gaps between zoom levels, so
// neither constant nor sequential spans can cross a zoom boundary.
func (d *Directory) indexZooms() {
	for z := 1; z <= 30; z++ {
		first := tilePosition(z, 0, 0)
		d.zoomStart[z] = uint32(sort.Search(len(d.spans), func(i int) bool { return d.spans[i].last >= first }))
	}
	d.zoomStart[31] = uint32(len(d.spans))
}

// Find distinguishes a proven miss from an uncovered (unknown) coordinate.
// Callers validate the TMS coordinate before packing it.
func (d *Directory) Find(tenant string, z, x, y int) (row int64, found, covered bool) {
	if d == nil || tenant != d.tenant {
		return 0, false, false
	}
	pos := tilePosition(z, x, y)
	n := len(d.spans)
	if n == 0 || pos > d.spans[n-1].last {
		return 0, false, !d.partial
	}
	i, end := int(d.zoomStart[z]), int(d.zoomStart[z+1])
	for hi := end; i < hi; {
		mid := (i + hi) / 2
		if d.spans[mid].last < pos {
			i = mid + 1
		} else {
			hi = mid
		}
	}
	if i == end {
		return 0, false, true
	}
	span := d.spans[i]
	start := span.first &^ sequential
	if start > pos {
		return 0, false, true
	}
	if span.first&sequential != 0 {
		return span.rowID + int64(pos-start), true, true
	}
	return span.rowID, true, true
}

// Build scans a bounded prefix. The arrays share the budget during preparation.
// Only spans (at most half the budget) survive publication. No BLOBs are read.
func Build(ctx context.Context, tenant string, locator *storage.PagedIndexLocator, images *storage.SequentialIndexBytesLookup, budget int) (*Directory, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if budget < 1024 || budget > 64<<20 {
		return nil, errors.New("invalid MBTiles directory budget")
	}
	d := &Directory{tenant: tenant}
	// Fixed ceilings include spare capacity. Grow only as the input requires.
	maxSpans, maxKeys := budget/48, budget/2
	// Retain image keys only while resolving the index. Do this after
	// scanning map so the two pager read locks are never nested.
	var keys []byte
	var prevID []byte
	var count int
	var coords [3]int64
	var idx, indexKey [64]byte
	var indexLen int
	err := locator.ScanIntegerPrefixPayloadsSeeking(nil, nil, coords[:], storage.TextType, func(key []byte) ([]byte, bool) {
		indexLen = copy(indexKey[:], key)
		d.partial = count >= 1<<20
		return nil, d.partial || ctx.Err() != nil
	}, func(id []byte) (bool, error) {
		z, x, y := int(coords[0]), int(coords[1]), int(coords[2])
		if z < 0 || z > 30 || x < 0 || x >= 1<<z || y < 0 || y >= 1<<z || !bytes.Equal(indexKey[:indexLen], AppendKey(idx[:0], z, x, y)) {
			return false, errors.New("invalid MBTiles coordinate or locator")
		}
		count++
		pos := tilePosition(z, x, y)
		n := len(d.spans)
		if n != 0 {
			prev := &d.spans[n-1]
			if prev.last >= pos {
				return false, errors.New("MBTiles keys out of order")
			}
			if prev.last+1 == pos && bytes.Equal(prevID, id) {
				prev.last = pos
				return true, nil
			}
		}
		// Canonical text components carry one type byte and a four-byte length.
		start := len(keys)
		if n >= maxSpans || len(id) > maxKeys-start-5 {
			d.partial = true
			return false, nil
		}
		if n == cap(d.spans) {
			a := make([]tileSpan, n, min(maxSpans, max(256, n*2)))
			copy(a, d.spans)
			d.spans = a
		}
		need := start + 5 + len(id)
		if need > cap(keys) {
			a := make([]byte, start, min(maxKeys, max(4096, need, 2*cap(keys))))
			copy(a, keys)
			keys = a
		}
		keys = storage.AppendCanonicalIndexText(keys, id)
		prevID = keys[start+5:]
		d.spans = append(d.spans, tileSpan{pos, pos, int64(len(keys))})
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := 0
	packed := d.spans[:0]
	for _, span := range d.spans {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := int(span.rowID)
		rowID, found, err := images.ResolveRowID(keys[start:end])
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, errors.New("MBTiles map refers to missing image")
		}
		span.rowID = rowID
		packed = appendResolved(packed, span)
		start = end
	}
	// Do not retain the build array when the compact index is smaller.
	if len(packed) < cap(packed)*3/4 {
		tight := make([]tileSpan, len(packed))
		copy(tight, packed)
		packed = tight
	}
	d.spans = packed
	d.indexZooms()
	return d, nil
}
