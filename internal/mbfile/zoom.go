package mbfile

import (
	"context"
	"errors"
	"slices"
)

// Coalesce adjacent levels and traverse disjoint ranges in the same order as
// a full scan. Zoom lists belong to the caller and can contain duplicates.
func zoomBounds(zooms []int, desc bool) []keyBounds {
	levels := slices.Clone(zooms)
	slices.Sort(levels)
	levels = slices.Compact(levels)
	var ranges []keyBounds
	for len(levels) != 0 {
		end := 1
		for end < len(levels) && levels[end] == levels[end-1]+1 {
			end++
		}
		first, last := int64(levels[0]), int64(levels[end-1])
		if desc {
			first, last = last, first
		}
		ranges = append(ranges, keyBounds{first, last, desc})
		levels = levels[end:]
	}
	if desc {
		slices.Reverse(ranges)
	}
	return ranges
}

// scanZooms uses a coordinate index only when zoom_level is its leading
// column. On WITHOUT ROWID tables the index holds the full tile records.
func (a *access) scanZooms(ctx context.Context, f *file, zooms []int, filter prefixFilter, visit func(record) error) error {
	t := a.table
	if len(zooms) == 0 || a.root == 0 || a.order[0] != 0 {
		return t.scan(ctx, f, filter, visit)
	}
	ranges := zoomBounds(zooms, a.desc&1 != 0)
	if t.withoutRowID {
		for _, span := range ranges {
			if err := t.scan(ctx, f, prefixFilter{bounds: &span}, visit); err != nil {
				return err
			}
		}
		return nil
	}

	// Secondary keys need one extra table lookup per result. For broad
	// selections switch to a sequential scan before emitting the first row.
	ids, err := a.zoomRowIDs(ctx, f, ranges)
	if errors.Is(err, errDenseZoom) {
		return t.scan(ctx, f, filter, visit)
	}
	if err != nil {
		return err
	}
	// Preserve rowid order for callers that stop at MaxTiles.
	slices.Sort(ids)
	var cursor rowidCursor
	for i, id := range ids {
		if i > 0 && id == ids[i-1] {
			return errCorrupt
		}
		n, ok, err := cursor.find(ctx, f, t.root, id, a.row)
		if err != nil {
			return err
		}
		if !ok {
			return errCorrupt
		}
		if err = t.finish(a.row, id, n); err != nil {
			return err
		}
		if err = visit(a.row); err != nil {
			return err
		}
	}
	return ctx.Err()
}

var errDenseZoom = errors.New("mbtiles: prefer sequential scan")

// Bound the rowid buffer independently of archive size. Small files switch
// to streaming sooner because a random probe may cost a whole page read.
func (a *access) zoomRowIDs(ctx context.Context, f *file, ranges []keyBounds) ([]int64, error) {
	limit := int(min(32<<10, max(64, f.pages/2)))
	var ids []int64
	var key [4]value
	collect := func(_ int64, n int) error {
		if n != len(key) || key[0].kind != 'i' || key[3].kind != 'i' {
			return errCorrupt
		}
		if len(ids) == limit {
			return errDenseZoom
		}
		ids = append(ids, key[3].i)
		return nil
	}
	for _, span := range ranges {
		if err := f.walk(ctx, a.root, true, key[:], prefixFilter{bounds: &span}, collect); err != nil {
			return nil, err
		}
	}
	return ids, nil
}
