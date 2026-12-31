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
	slices.Sort(ids.list)
	row := make(record, len(t.cols))
	var cursor rowidCursor
	for i := range ids.count {
		id := ids.at(i)
		if i > 0 && id == ids.at(i-1) {
			return errCorrupt
		}
		n, ok, err := cursor.find(ctx, f, t.root, id, row)
		if err != nil {
			return err
		}
		if !ok {
			return errCorrupt
		}
		if err = t.finish(row, id, n); err != nil {
			return err
		}
		if err = visit(row); err != nil {
			return err
		}
	}
	return ctx.Err()
}

var errDenseZoom = errors.New("mbtiles: prefer sequential scan")

// Clustered and regularly interleaved zooms need only a starting rowid
// and a stride. Materialize the bounded list on the first irregular gap.
type zoomIDs struct {
	first, last, step int64
	count             int
	list              []int64
}

func (ids *zoomIDs) add(id int64) {
	switch {
	case ids.list != nil:
		ids.list = append(ids.list, id)
	case ids.count == 0:
		ids.first = id
	case ids.count == 1 && id != ids.first:
		ids.step = id - ids.first
	// Check direction as well as the difference to exclude signed wraparound.
	case id == ids.last || id-ids.last != ids.step || (id > ids.last) != (ids.last > ids.first):
		ids.list = make([]int64, ids.count+1)
		for i := range ids.count {
			ids.list[i] = ids.first + int64(i)*ids.step
		}
		ids.list[ids.count] = id
	}
	ids.last = id
	ids.count++
}

func (ids *zoomIDs) at(i int) int64 {
	if ids.list != nil {
		return ids.list[i]
	}
	if ids.last < ids.first {
		i = ids.count - 1 - i
	}
	return ids.first + int64(i)*ids.step
}

// Bound the rowid buffer independently of archive size. Small files switch
// to streaming sooner because a random probe may cost a whole page read.
func (a *access) zoomRowIDs(ctx context.Context, f *file, ranges []keyBounds) (zoomIDs, error) {
	limit := int(min(32<<10, max(64, f.pages/2)))
	var ids zoomIDs
	var key [4]value
	collect := func(_ int64, n int) error {
		if n != len(key) || key[0].kind != 'i' || key[3].kind != 'i' {
			return errCorrupt
		}
		if ids.count == limit {
			return errDenseZoom
		}
		ids.add(key[3].i)
		return nil
	}
	for _, span := range ranges {
		if err := f.walk(ctx, a.root, true, key[:], prefixFilter{bounds: &span}, collect); err != nil {
			return zoomIDs{}, err
		}
	}
	return ids, nil
}
