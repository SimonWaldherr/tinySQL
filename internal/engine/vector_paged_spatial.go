package engine

import (
	"context"
	"math"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// Geometry is consumed while the encoded row is borrowed. The common path
// keeps only the compiled selector, including for a table with no GIS index.
type pagedSpatialPredicate struct {
	*ragSpatialPredicate
	needsGrid bool
	grid      *geoGridIndex
	windows   [2]geoEditBBox
}

func (p *pagedSpatialPredicate) matchCell(cell any) bool {
	if cell == nil || p.needsGrid {
		return false
	}
	box, point, ok := geoGridGeometry(cell)
	if !ok {
		return false
	}
	center := geoGridCentroid{Lon: point.Lon, Lat: point.Lat}
	if p.radiusMode {
		center.cosLat = math.Cos(point.Lat * math.Pi / 180)
	}
	if !p.matches(box, center) {
		return false
	}
	// Longitude can wrap in the haversine formula. A dateline box can
	// also admit coordinates beyond ±180. The resident grid visits such
	// rows only if they share a candidate cell with a query window.
	if p.radiusMode && !center.isWGS84() || p.crossesAntimeridian && (box.MinX > 180 || box.MaxX < -180) {
		if p.grid == nil {
			p.needsGrid = true
			return false
		}
		return p.overlapsCandidateCells(box)
	}
	return true
}

// Only invoked after a matching out-of-range geometry. Compute the same
// cell sizes as the resident grid over the complete geometry column, then
// repeat the filtered ranking. No postings or per-row extents are stored.
func (p *pagedSpatialPredicate) prepareBounds(ctx context.Context, b *storage.PagedIndexBackend, tenant string, schema *storage.Table, opts *ragSpatialFilterOptions) error {
	var bounds geoEditBBox
	count := 0
	columns := make([]bool, len(schema.Cols))
	columns[p.column] = true
	err := b.ScanProjectedRows(ctx, tenant, schema.Name, columns, func(_ int, row []any) (bool, error) {
		if cell := row[p.column]; cell != nil {
			if box, _, ok := geoGridGeometry(cell); ok {
				bounds.add(geoEditPoint{X: box.MinX, Y: box.MinY})
				bounds.add(geoEditPoint{X: box.MaxX, Y: box.MaxY})
				count++
			}
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	p.needsGrid = false
	p.grid = &geoGridIndex{bounds: bounds}
	p.grid.cellSizeLon, p.grid.cellSizeLat, _ = geoGridDimensions(bounds, count)
	if p.radiusMode {
		p.windows = geoRadiusWindows(opts.Center[0], opts.Center[1], opts.RadiusMeters)
	} else {
		box := opts.BBox
		p.windows[0] = geoEditBBox{MinX: box[0], MinY: box[1], MaxX: 180, MaxY: box[3], Set: true}
		p.windows[1] = geoEditBBox{MinX: -180, MinY: box[1], MaxX: box[2], MaxY: box[3], Set: true}
	}
	return nil
}

func (p *pagedSpatialPredicate) overlapsCandidateCells(box geoEditBBox) bool {
	x0, x1, y0, y1 := p.grid.cellRange(box)
	for _, window := range p.windows {
		b := p.grid.bounds
		if !window.Set || window.MaxX < b.MinX || window.MinX > b.MaxX || window.MaxY < b.MinY || window.MinY > b.MaxY {
			continue
		}
		if geoGridOverflow(x0, x1, y0, y1) {
			if box.MaxX >= window.MinX && box.MinX <= window.MaxX && box.MaxY >= window.MinY && box.MinY <= window.MaxY {
				return true
			}
			continue
		}
		wx0, wx1, wy0, wy1 := p.grid.cellRange(window)
		if x1 >= wx0 && x0 <= wx1 && y1 >= wy0 && y0 <= wy1 {
			return true
		}
	}
	return false
}
