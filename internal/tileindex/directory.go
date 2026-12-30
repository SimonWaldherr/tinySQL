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
	tenant      string
	partial     bool
	spans       []tileSpan
	zoomStart   [32]uint32
	repeatedRow int64
	longest     uint64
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
	if i == end || pos > d.spans[end-1].last {
		return 0, false, true
	}
	// The first span ending at or after pos is now known to exist.
	// Keep ceil(width/2) candidates on either side. For odd widths the
	// halves overlap by one, allowing an arithmetic update of the base
	// instead of a data-dependent branch for each bit of a random key.
	for width := end - i; width > 1; {
		half := width / 2
		// Both values use at most 61 bits. The high bit of the unsigned
		// difference is set exactly when the probe ends before pos.
		before := (d.spans[i+half-1].last - pos) >> 63
		i += int(before) * half
		width -= half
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

// IsRepeated reports whether a resolved row is the best candidate for a
// single cached image. A long sequence of distinct row IDs does not qualify.
func (d *Directory) IsRepeated(row int64) bool {
	return d != nil && d.longest > 0 && d.repeatedRow == row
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
	b := builder{dir: d, maxSpans: maxSpans, maxKeys: maxKeys}
	// Resolve a window at a time. Only the compacted prefix survives each
	// window. Never hold the map scan lock while consulting the image index.
	var resume []byte
	for {
		base := len(d.spans)
		next, err := b.scan(ctx, locator, resume, base)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := b.resolve(ctx, images, base); err != nil {
			return nil, err
		}
		if next == nil {
			break
		}
		if len(d.spans) == b.maxSpans {
			d.partial = true
			break
		}
		resume = next
	}
	// Do not retain the build array when the compact index is smaller.
	if len(d.spans) < cap(d.spans)*3/4 {
		tight := make([]tileSpan, len(d.spans))
		copy(tight, d.spans)
		d.spans = tight
	}
	d.indexZooms()
	return d, nil
}

type builder struct {
	dir                      *Directory
	maxSpans, maxKeys, count int
	keys                     []byte
}

// The returned lower bound is inclusive. Copy the first unconsumed key
// before leaving the scan. Count each accepted coordinate exactly once.
func (b *builder) scan(ctx context.Context, locator *storage.PagedIndexLocator, resume []byte, base int) ([]byte, error) {
	d := b.dir
	keys := b.keys[:0]
	var next []byte
	var prevID []byte
	var coords [3]int64
	var idx, indexKey [64]byte
	var indexLen int
	err := locator.ScanIntegerPrefixPayloadsSeeking(resume, nil, coords[:], storage.TextType, func(key []byte) ([]byte, bool) {
		indexLen = copy(indexKey[:], key)
		d.partial = b.count >= 1<<20
		return nil, d.partial || ctx.Err() != nil
	}, func(id []byte) (bool, error) {
		z, x, y := int(coords[0]), int(coords[1]), int(coords[2])
		if z < 0 || z > 30 || x < 0 || x >= 1<<z || y < 0 || y >= 1<<z || !bytes.Equal(indexKey[:indexLen], AppendKey(idx[:0], z, x, y)) {
			return false, errors.New("invalid MBTiles coordinate or locator")
		}
		pos := tilePosition(z, x, y)
		n := len(d.spans)
		if n != 0 {
			prev := &d.spans[n-1]
			if prev.last >= pos {
				return false, errors.New("MBTiles keys out of order")
			}
			if n > base && prev.last+1 == pos && bytes.Equal(prevID, id) {
				b.count++
				prev.last = pos
				return true, nil
			}
		}
		// Canonical text components carry one type byte and a four-byte length.
		start := len(keys)
		if len(id) > b.maxKeys-5 {
			d.partial = true
			return false, nil
		}
		// Keep ordinary windows small even for a large directory. An
		// individual key may exceed the soft limit, up to the hard budget.
		if n == b.maxSpans || (n > base && len(id) > min(b.maxKeys, 256<<10)-start-5) {
			next = bytes.Clone(indexKey[:indexLen])
			return false, nil
		}
		b.count++
		if n == cap(d.spans) {
			a := make([]tileSpan, n, min(b.maxSpans, max(256, n*2)))
			copy(a, d.spans)
			d.spans = a
		}
		need := start + 5 + len(id)
		if need > cap(keys) {
			a := make([]byte, start, min(b.maxKeys, max(4096, need, 2*cap(keys))))
			copy(a, keys)
			keys = a
		}
		keys = storage.AppendCanonicalIndexText(keys, id)
		prevID = keys[start+5:]
		d.spans = append(d.spans, tileSpan{pos, pos, int64(len(keys))})
		return true, nil
	})
	b.keys = keys
	return next, err
}

func (b *builder) resolve(ctx context.Context, images *storage.SequentialIndexBytesLookup, base int) error {
	d := b.dir
	packed := d.spans[:base]
	start := 0
	var repeatedKey []byte
	for _, span := range d.spans[base:] {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := int(span.rowID)
		key := b.keys[start:end]
		start = end
		rowID := d.repeatedRow
		if !bytes.Equal(key, repeatedKey) {
			var found bool
			var err error
			rowID, found, err = images.ResolveRowID(key)
			if err != nil {
				return err
			}
			if !found {
				return errors.New("MBTiles map refers to missing image")
			}
		}
		if length := span.last - span.first; length > d.longest {
			d.longest, d.repeatedRow = length, rowID
			repeatedKey = key
		}
		span.rowID = rowID
		packed = appendResolved(packed, span)
	}
	d.spans = packed
	return nil
}
