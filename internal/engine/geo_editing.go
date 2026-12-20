package engine

import (
	"fmt"
	"math"
	"strings"
)

// getGeoEditingFunctions contains geometry inspection and editing operations
// that correspond to common mapshaper workflows while remaining natural as
// scalar SQL functions.
func getGeoEditingFunctions() map[string]funcHandler {
	return map[string]funcHandler{
		"GEO_BBOX":        evalGeoBBox,
		"ST_BBOX":         evalGeoBBox,
		"GEO_CENTROID":    evalGeoCentroid,
		"ST_CENTROID":     evalGeoCentroid,
		"GEO_AFFINE":      evalGeoAffine,
		"ST_AFFINE":       evalGeoAffine,
		"GEO_SMOOTH":      evalGeoSmooth,
		"ST_SMOOTH":       evalGeoSmooth,
		"GEO_DROP_HOLES":  evalGeoDropHoles,
		"ST_REMOVE_HOLES": evalGeoDropHoles,
		"GEO_CLEAN":       evalGeoClean,
		"ST_CLEAN":        evalGeoClean,
		"GEO_SNAP":        evalGeoSnap,
		"ST_SNAPTOGRID":   evalGeoSnap,
		"GEO_IS_VALID":    evalGeoIsValid,
		"ST_ISVALID":      evalGeoIsValid,
	}
}

type geoEditPoint struct {
	X float64
	Y float64
}

type geoEditBBox struct {
	MinX float64
	MinY float64
	MaxX float64
	MaxY float64
	Set  bool
}

func (b *geoEditBBox) add(p geoEditPoint) {
	if !b.Set {
		b.MinX, b.MinY, b.MaxX, b.MaxY, b.Set = p.X, p.Y, p.X, p.Y, true
		return
	}
	b.MinX = math.Min(b.MinX, p.X)
	b.MinY = math.Min(b.MinY, p.Y)
	b.MaxX = math.Max(b.MaxX, p.X)
	b.MaxY = math.Max(b.MaxY, p.Y)
}

func evalGeoBBox(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	bbox, err := geoBBoxOfValue(ex.Name, value)
	if err != nil {
		return nil, err
	}
	result, err := marshalGeoJSON([]float64{bbox.MinX, bbox.MinY, bbox.MaxX, bbox.MaxY})
	if err != nil {
		return nil, fmt.Errorf("%s: encode bounding box: %w", ex.Name, err)
	}
	return string(result), nil
}

// geoBBoxOfValue computes the bounding box of a geometry value. Plain geometry
// text is scanned directly; anything else is decoded and walked.
func geoBBoxOfValue(name string, value any) (geoEditBBox, error) {
	if text, ok := geoTextValue(value); ok {
		if bbox, ok := geoBBoxFast(text); ok {
			return bbox, nil
		}
	}
	object, err := geoSimplifyObject(value)
	if err != nil {
		return geoEditBBox{}, fmt.Errorf("%s: %w", name, err)
	}
	bbox := geoEditBBox{}
	if err := collectGeoBBox(object, &bbox); err != nil {
		return geoEditBBox{}, fmt.Errorf("%s: %w", name, err)
	}
	if !bbox.Set {
		return geoEditBBox{}, fmt.Errorf("%s: geometry has no coordinates", name)
	}
	return bbox, nil
}

func collectGeoBBox(object map[string]any, bbox *geoEditBBox) error {
	typ, _ := object["type"].(string)
	switch strings.ToLower(typ) {
	case "feature":
		geometry := object["geometry"]
		if geometry == nil {
			return nil
		}
		child, err := geoSimplifyObject(geometry)
		if err != nil {
			return err
		}
		return collectGeoBBox(child, bbox)
	case "featurecollection":
		features, ok := object["features"].([]any)
		if !ok {
			return fmt.Errorf("FeatureCollection features must be an array")
		}
		for i, feature := range features {
			child, err := geoSimplifyObject(feature)
			if err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			if err := collectGeoBBox(child, bbox); err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
		}
		return nil
	case "geometrycollection":
		geometries, ok := object["geometries"].([]any)
		if !ok {
			return fmt.Errorf("GeometryCollection geometries must be an array")
		}
		for i, geometry := range geometries {
			child, err := geoSimplifyObject(geometry)
			if err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			if err := collectGeoBBox(child, bbox); err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
		}
		return nil
	case "point", "multipoint", "linestring", "multilinestring", "polygon", "multipolygon":
		return walkGeoCoordinateXY(object["coordinates"], func(x, y float64) {
			bbox.add(geoEditPoint{X: x, Y: y})
		})
	default:
		return fmt.Errorf("unsupported or missing GeoJSON geometry type %q", typ)
	}
}

// parseGeoPositionXY is simplifyGeoPosition specialized to the (X, Y) pair a
// bbox or centroid walk actually needs, avoiding the []float64 allocation
// simplifyGeoPosition makes to hold every ordinate (X, Y, and any Z/M
// present) when only the first two are ever read here. Validates every
// ordinate present, not just the first two, so a malformed higher ordinate
// (e.g. a non-finite Z) is still rejected exactly as simplifyGeoPosition
// would reject it — error behavior for malformed geometries is unchanged.
func parseGeoPositionXY(positions []any) (x, y float64, err error) {
	if len(positions) < 2 {
		return 0, 0, fmt.Errorf("position must contain at least longitude and latitude")
	}
	for i, value := range positions {
		coordinate, ferr := geoFloat(value)
		if ferr != nil || math.IsNaN(coordinate) || math.IsInf(coordinate, 0) {
			if ferr == nil {
				ferr = fmt.Errorf("must be finite")
			}
			return 0, 0, fmt.Errorf("coordinate %d: %w", i, ferr)
		}
		if i == 0 {
			x = coordinate
		} else if i == 1 {
			y = coordinate
		}
	}
	return x, y, nil
}

// walkGeoCoordinateXY is the allocation-free sibling of the former
// walkGeoCoordinateValue, for the two callers (collectGeoBBox,
// addGeoCentroidPositions) that only ever read a position's first two
// ordinates. Same detection logic — try parsing this array as a position;
// on failure, recurse into its children — as the value it replaced, just
// without allocating a []float64 per leaf position.
func walkGeoCoordinateXY(value any, visit func(x, y float64)) error {
	positions, ok := value.([]any)
	if !ok {
		return fmt.Errorf("coordinates must be an array")
	}
	if len(positions) >= 2 {
		if x, y, err := parseGeoPositionXY(positions); err == nil {
			visit(x, y)
			return nil
		}
	}
	for i, child := range positions {
		if err := walkGeoCoordinateXY(child, visit); err != nil {
			return fmt.Errorf("coordinate group %d: %w", i, err)
		}
	}
	return nil
}

type geoCentroidAccumulator struct {
	X, Y, Weight float64
	// FallbackSumX/Y and FallbackCount replace what was previously a
	// []geoEditPoint slice retaining every visited point. The only thing
	// ever done with that slice was "sum every X, sum every Y, divide by
	// count" for a fully degenerate geometry (total weight stays exactly
	// zero — every line has zero length, every polygon ring has zero net
	// area). An O(1) running sum computes the identical result: every write
	// below replaces what was an append in arrival order with an addition
	// in that same order, so the two are the same left-to-right chain of
	// floating-point sums, bit for bit — without retaining a point per
	// vertex of a non-degenerate geometry, which is the overwhelming common
	// case (any Point/MultiPoint, or any line/polygon with nonzero
	// length/area).
	FallbackSumX, FallbackSumY float64
	FallbackCount              int
}

func (a *geoCentroidAccumulator) add(point geoEditPoint, weight float64) {
	if weight > 0 && !math.IsNaN(weight) && !math.IsInf(weight, 0) {
		a.X += point.X * weight
		a.Y += point.Y * weight
		a.Weight += weight
	}
	a.FallbackSumX += point.X
	a.FallbackSumY += point.Y
	a.FallbackCount++
}

func evalGeoCentroid(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	return geoCentroidFromValue(ex.Name, value)
}

// geoCentroidFromValue computes GEO_CENTROID's result for an already-
// evaluated GeoJSON value. Shared by evalGeoCentroid (which evaluates its
// FuncCall argument expression first) and evalAggregateGeoCentroidAgg in
// geo_aggregate.go, which already holds the per-row value from its own
// evalExpr call and would otherwise need to wrap it in a throwaway
// FuncCall+Literal expression, once per row, just to reuse evalGeoCentroid.
func geoCentroidFromValue(name string, value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	if _, point, ok := geoPolygonSummary(value); ok {
		return geoPointJSON(point.Lon, point.Lat, nil)
	}
	object, err := geoSimplifyObject(value)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	acc := geoCentroidAccumulator{}
	if err := collectGeoCentroid(object, &acc); err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if acc.Weight == 0 {
		if acc.FallbackCount == 0 {
			return nil, fmt.Errorf("%s: geometry has no coordinates", name)
		}
		acc.X += acc.FallbackSumX
		acc.Y += acc.FallbackSumY
		acc.Weight = float64(acc.FallbackCount)
	}
	return geoPointJSON(acc.X/acc.Weight, acc.Y/acc.Weight, nil)
}

func collectGeoCentroid(object map[string]any, acc *geoCentroidAccumulator) error {
	typ, _ := object["type"].(string)
	switch strings.ToLower(typ) {
	case "feature":
		if object["geometry"] == nil {
			return nil
		}
		child, err := geoSimplifyObject(object["geometry"])
		if err != nil {
			return err
		}
		return collectGeoCentroid(child, acc)
	case "featurecollection":
		features, ok := object["features"].([]any)
		if !ok {
			return fmt.Errorf("FeatureCollection features must be an array")
		}
		for i, feature := range features {
			child, err := geoSimplifyObject(feature)
			if err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			if err := collectGeoCentroid(child, acc); err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
		}
		return nil
	case "geometrycollection":
		geometries, ok := object["geometries"].([]any)
		if !ok {
			return fmt.Errorf("GeometryCollection geometries must be an array")
		}
		for i, geometry := range geometries {
			child, err := geoSimplifyObject(geometry)
			if err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			if err := collectGeoCentroid(child, acc); err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
		}
		return nil
	case "point":
		return addGeoCentroidPositions(object["coordinates"], acc, 1)
	case "multipoint":
		return addGeoCentroidPositions(object["coordinates"], acc, 1)
	case "linestring":
		return addGeoCentroidLine(object["coordinates"], acc, false)
	case "multilinestring":
		lines, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		for _, line := range lines {
			if err := addGeoCentroidLine(line, acc, false); err != nil {
				return err
			}
		}
		return nil
	case "polygon":
		return addGeoCentroidPolygon(object["coordinates"], acc)
	case "multipolygon":
		polygons, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		for _, polygon := range polygons {
			if err := addGeoCentroidPolygon(polygon, acc); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported or missing GeoJSON geometry type %q", typ)
	}
}

func addGeoCentroidPositions(value any, acc *geoCentroidAccumulator, weight float64) error {
	return walkGeoCoordinateXY(value, func(x, y float64) {
		acc.add(geoEditPoint{X: x, Y: y}, weight)
	})
}

func addGeoCentroidLine(value any, acc *geoCentroidAccumulator, closed bool) error {
	positions, err := geoEditPositions(value)
	if err != nil {
		return err
	}
	if closed && len(positions) > 1 && sameSimplifyCoordinate(positions[0], positions[len(positions)-1]) {
		positions = positions[:len(positions)-1]
	}
	for i := 1; i < len(positions); i++ {
		a, b := positions[i-1], positions[i]
		length := math.Hypot(b[0]-a[0], b[1]-a[1])
		acc.add(geoEditPoint{X: (a[0] + b[0]) / 2, Y: (a[1] + b[1]) / 2}, length)
	}
	for _, position := range positions {
		acc.FallbackSumX += position[0]
		acc.FallbackSumY += position[1]
		acc.FallbackCount++
	}
	return nil
}

func addGeoCentroidPolygon(value any, acc *geoCentroidAccumulator) error {
	rings, err := geoCoordinateGroups(value)
	if err != nil {
		return err
	}
	var poly geoPolygonMoments
	for i, raw := range rings {
		ring, err := geoEditPositions(raw)
		if err != nil {
			return err
		}
		area, centroid := geoEditRingCentroid(ring)
		poly.addRing(i, area, centroid)
		for _, position := range ring {
			acc.FallbackSumX += position[0]
			acc.FallbackSumY += position[1]
			acc.FallbackCount++
		}
	}
	poly.addTo(acc)
	return nil
}

// Both the text scanner and the decoded geometry path add the exterior
// first, then subtract holes in input order regardless of ring winding.
type geoPolygonMoments struct {
	netArea, weightedX, weightedY float64
}

func (p *geoPolygonMoments) addRing(i int, area float64, centroid geoEditPoint) {
	if i == 0 {
		p.netArea = area
		p.weightedX = centroid.X * area
		p.weightedY = centroid.Y * area
		return
	}
	p.netArea -= area
	p.weightedX -= centroid.X * area
	p.weightedY -= centroid.Y * area
}

func (p *geoPolygonMoments) addTo(acc *geoCentroidAccumulator) {
	if p.netArea > 1e-15 {
		acc.X += p.weightedX
		acc.Y += p.weightedY
		acc.Weight += p.netArea
	}
}

func geoEditPositions(value any) ([]simplifyCoordinate, error) {
	raw, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("coordinates must be an array")
	}
	positions := make([]simplifyCoordinate, len(raw))
	for i, item := range raw {
		position, err := simplifyGeoPosition(item)
		if err != nil {
			return nil, fmt.Errorf("position %d: %w", i, err)
		}
		positions[i] = position
	}
	return positions, nil
}

func geoEditRingCentroid(ring []simplifyCoordinate) (float64, geoEditPoint) {
	if len(ring) < 3 {
		return 0, geoEditPoint{}
	}
	var m geoRingMoments
	for i := 0; i < len(ring); i++ {
		a, b := ring[i], ring[(i+1)%len(ring)]
		m.addEdge(geoEditPoint{a[0], a[1]}, geoEditPoint{b[0], b[1]})
	}
	return m.centroid()
}

type geoRingMoments struct {
	areaTwice, cx, cy float64
}

func (m *geoRingMoments) addEdge(a, b geoEditPoint) {
	cross := a.X*b.Y - b.X*a.Y
	m.areaTwice += cross
	m.cx += (a.X + b.X) * cross
	m.cy += (a.Y + b.Y) * cross
}

func (m *geoRingMoments) centroid() (float64, geoEditPoint) {
	if math.Abs(m.areaTwice) < 1e-15 {
		return 0, geoEditPoint{}
	}
	area := math.Abs(m.areaTwice / 2)
	return area, geoEditPoint{X: m.cx / (3 * m.areaTwice), Y: m.cy / (3 * m.areaTwice)}
}

type geoAffineTransform func(x, y float64) (float64, float64)

func evalGeoAffine(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if len(ex.Args) != 5 && len(ex.Args) != 7 {
		return nil, fmt.Errorf("%s requires (geometry, shift_x, shift_y, scale, rotate_deg[, anchor_x, anchor_y])", ex.Name)
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	args := make([]float64, len(ex.Args)-1)
	for i := range args {
		args[i], err = evalGeoFloatArg(env, ex, row, i+1)
		if err != nil {
			return nil, err
		}
		if math.IsNaN(args[i]) || math.IsInf(args[i], 0) {
			return nil, fmt.Errorf("%s argument %d must be finite", ex.Name, i+2)
		}
	}
	shiftX, shiftY, scale, rotate := args[0], args[1], args[2], args[3]
	if scale == 0 {
		return nil, fmt.Errorf("%s scale must not be zero", ex.Name)
	}
	anchorX, anchorY := 0.0, 0.0
	if len(args) == 4 {
		object, err := geoSimplifyObject(value)
		if err != nil {
			return nil, err
		}
		bbox := geoEditBBox{}
		if err := collectGeoBBox(object, &bbox); err != nil {
			return nil, fmt.Errorf("%s: %w", ex.Name, err)
		}
		if bbox.Set {
			anchorX, anchorY = (bbox.MinX+bbox.MaxX)/2, (bbox.MinY+bbox.MaxY)/2
		}
	} else {
		anchorX, anchorY = args[4], args[5]
	}
	rad := rotate * math.Pi / 180
	cos, sin := math.Cos(rad)*scale, math.Sin(rad)*scale
	transform := func(x, y float64) (float64, float64) {
		dx, dy := x-anchorX, y-anchorY
		return anchorX + dx*cos - dy*sin + shiftX, anchorY + dx*sin + dy*cos + shiftY
	}
	object, err := geoSimplifyObject(value)
	if err != nil {
		return nil, err
	}
	if err := transformGeoJSONObject(object, transform); err != nil {
		return nil, fmt.Errorf("%s: %w", ex.Name, err)
	}
	result, err := marshalGeoJSON(object)
	if err != nil {
		return nil, fmt.Errorf("%s: encode result: %w", ex.Name, err)
	}
	return string(result), nil
}

func transformGeoJSONObject(object map[string]any, transform geoAffineTransform) error {
	typ, _ := object["type"].(string)
	switch strings.ToLower(typ) {
	case "feature":
		if object["geometry"] == nil {
			return nil
		}
		child, err := geoSimplifyObject(object["geometry"])
		if err != nil {
			return err
		}
		if err := transformGeoJSONObject(child, transform); err != nil {
			return err
		}
		object["geometry"] = child
		return nil
	case "featurecollection":
		features, ok := object["features"].([]any)
		if !ok {
			return fmt.Errorf("FeatureCollection features must be an array")
		}
		for i, feature := range features {
			child, err := geoSimplifyObject(feature)
			if err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			if err := transformGeoJSONObject(child, transform); err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			features[i] = child
		}
		object["features"] = features
		return nil
	case "geometrycollection":
		geometries, ok := object["geometries"].([]any)
		if !ok {
			return fmt.Errorf("GeometryCollection geometries must be an array")
		}
		for i, geometry := range geometries {
			child, err := geoSimplifyObject(geometry)
			if err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			if err := transformGeoJSONObject(child, transform); err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			geometries[i] = child
		}
		object["geometries"] = geometries
		return nil
	case "point", "multipoint", "linestring", "multilinestring", "polygon", "multipolygon":
		coordinates, err := transformGeoCoordinateValue(object["coordinates"], transform)
		if err != nil {
			return err
		}
		object["coordinates"] = coordinates
		return nil
	default:
		return fmt.Errorf("unsupported or missing GeoJSON geometry type %q", typ)
	}
}

func transformGeoCoordinateValue(value any, transform geoAffineTransform) (any, error) {
	positions, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("coordinates must be an array")
	}
	if len(positions) >= 2 {
		if position, err := simplifyGeoPosition(positions); err == nil {
			x, y := transform(position[0], position[1])
			position[0], position[1] = x, y
			result := make([]any, len(position))
			for i, value := range position {
				result[i] = value
			}
			return result, nil
		}
	}
	result := make([]any, len(positions))
	for i, child := range positions {
		transformed, err := transformGeoCoordinateValue(child, transform)
		if err != nil {
			return nil, fmt.Errorf("coordinate group %d: %w", i, err)
		}
		result[i] = transformed
	}
	return result, nil
}

func evalGeoSmooth(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 2, 2); err != nil {
		return nil, err
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	iterations, err := evalGeoFloatArg(env, ex, row, 1)
	if err != nil {
		return nil, err
	}
	if iterations < 0 || iterations > 8 || iterations != math.Trunc(iterations) {
		return nil, fmt.Errorf("%s iterations must be an integer from 0 to 8", ex.Name)
	}
	object, err := geoSimplifyObject(value)
	if err != nil {
		return nil, err
	}
	for i := 0; i < int(iterations); i++ {
		if err := smoothGeoJSONObject(object); err != nil {
			return nil, fmt.Errorf("%s: %w", ex.Name, err)
		}
	}
	result, err := marshalGeoJSON(object)
	if err != nil {
		return nil, fmt.Errorf("%s: encode result: %w", ex.Name, err)
	}
	return string(result), nil
}

func smoothGeoJSONObject(object map[string]any) error {
	typ, _ := object["type"].(string)
	switch strings.ToLower(typ) {
	case "feature":
		if object["geometry"] == nil {
			return nil
		}
		child, err := geoSimplifyObject(object["geometry"])
		if err != nil {
			return err
		}
		if err := smoothGeoJSONObject(child); err != nil {
			return err
		}
		object["geometry"] = child
		return nil
	case "featurecollection":
		features, ok := object["features"].([]any)
		if !ok {
			return fmt.Errorf("FeatureCollection features must be an array")
		}
		for i, feature := range features {
			child, err := geoSimplifyObject(feature)
			if err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			if err := smoothGeoJSONObject(child); err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			features[i] = child
		}
		object["features"] = features
		return nil
	case "geometrycollection":
		geometries, ok := object["geometries"].([]any)
		if !ok {
			return fmt.Errorf("GeometryCollection geometries must be an array")
		}
		for i, geometry := range geometries {
			child, err := geoSimplifyObject(geometry)
			if err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			if err := smoothGeoJSONObject(child); err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			geometries[i] = child
		}
		object["geometries"] = geometries
		return nil
	case "point", "multipoint":
		return nil
	case "linestring":
		coordinates, err := smoothGeoCoordinateSequence(object["coordinates"], false)
		if err != nil {
			return err
		}
		object["coordinates"] = coordinates
		return nil
	case "multilinestring":
		lines, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		for i, line := range lines {
			lines[i], err = smoothGeoCoordinateSequence(line, false)
			if err != nil {
				return fmt.Errorf("line %d: %w", i, err)
			}
		}
		object["coordinates"] = lines
		return nil
	case "polygon":
		rings, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		for i, ring := range rings {
			rings[i], err = smoothGeoCoordinateSequence(ring, true)
			if err != nil {
				return fmt.Errorf("ring %d: %w", i, err)
			}
		}
		object["coordinates"] = rings
		return nil
	case "multipolygon":
		polygons, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		for i, polygon := range polygons {
			rings, err := geoCoordinateGroups(polygon)
			if err != nil {
				return fmt.Errorf("polygon %d: %w", i, err)
			}
			for j, ring := range rings {
				rings[j], err = smoothGeoCoordinateSequence(ring, true)
				if err != nil {
					return fmt.Errorf("polygon %d ring %d: %w", i, j, err)
				}
			}
			polygons[i] = rings
		}
		object["coordinates"] = polygons
		return nil
	default:
		return fmt.Errorf("unsupported or missing GeoJSON geometry type %q", typ)
	}
}

func smoothGeoCoordinateSequence(value any, closed bool) ([]any, error) {
	positions, err := geoEditPositions(value)
	if err != nil {
		return nil, err
	}
	if closed {
		if len(positions) < 4 {
			return nil, fmt.Errorf("closed ring must have at least 4 positions")
		}
		if sameSimplifyCoordinate(positions[0], positions[len(positions)-1]) {
			positions = positions[:len(positions)-1]
		}
	}
	if len(positions) < 2 {
		return nil, fmt.Errorf("line must have at least 2 positions")
	}
	result := make([]simplifyCoordinate, 0, len(positions)*2)
	if closed {
		for i, point := range positions {
			next := positions[(i+1)%len(positions)]
			result = append(result, geoInterpolatePosition(point, next, 0.25), geoInterpolatePosition(point, next, 0.75))
		}
		result = append(result, result[0])
	} else {
		result = append(result, positions[0])
		for i := 0; i < len(positions)-1; i++ {
			result = append(result, geoInterpolatePosition(positions[i], positions[i+1], 0.25), geoInterpolatePosition(positions[i], positions[i+1], 0.75))
		}
		result = append(result, positions[len(positions)-1])
	}
	output := make([]any, len(result))
	for i, point := range result {
		position := make([]any, len(point))
		for j, value := range point {
			position[j] = value
		}
		output[i] = position
	}
	return output, nil
}

func geoInterpolatePosition(a, b simplifyCoordinate, t float64) simplifyCoordinate {
	point := make(simplifyCoordinate, len(a))
	for i := range a {
		point[i] = a[i] + (b[i]-a[i])*t
	}
	return point
}

func evalGeoDropHoles(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	value, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	object, err := geoSimplifyObject(value)
	if err != nil {
		return nil, err
	}
	if err := dropGeoHoles(object); err != nil {
		return nil, fmt.Errorf("%s: %w", ex.Name, err)
	}
	result, err := marshalGeoJSON(object)
	if err != nil {
		return nil, fmt.Errorf("%s: encode result: %w", ex.Name, err)
	}
	return string(result), nil
}

func dropGeoHoles(object map[string]any) error {
	typ, _ := object["type"].(string)
	switch strings.ToLower(typ) {
	case "feature":
		if object["geometry"] == nil {
			return nil
		}
		child, err := geoSimplifyObject(object["geometry"])
		if err != nil {
			return err
		}
		if err := dropGeoHoles(child); err != nil {
			return err
		}
		object["geometry"] = child
		return nil
	case "featurecollection":
		features, ok := object["features"].([]any)
		if !ok {
			return fmt.Errorf("FeatureCollection features must be an array")
		}
		for i, feature := range features {
			child, err := geoSimplifyObject(feature)
			if err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			if err := dropGeoHoles(child); err != nil {
				return fmt.Errorf("feature %d: %w", i, err)
			}
			features[i] = child
		}
		object["features"] = features
		return nil
	case "geometrycollection":
		geometries, ok := object["geometries"].([]any)
		if !ok {
			return fmt.Errorf("GeometryCollection geometries must be an array")
		}
		for i, geometry := range geometries {
			child, err := geoSimplifyObject(geometry)
			if err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			if err := dropGeoHoles(child); err != nil {
				return fmt.Errorf("geometry %d: %w", i, err)
			}
			geometries[i] = child
		}
		object["geometries"] = geometries
		return nil
	case "polygon":
		rings, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		if len(rings) > 1 {
			object["coordinates"] = []any{rings[0]}
		}
		return nil
	case "multipolygon":
		polygons, err := geoCoordinateGroups(object["coordinates"])
		if err != nil {
			return err
		}
		for i, polygon := range polygons {
			rings, err := geoCoordinateGroups(polygon)
			if err != nil {
				return fmt.Errorf("polygon %d: %w", i, err)
			}
			if len(rings) > 1 {
				polygons[i] = []any{rings[0]}
			}
		}
		object["coordinates"] = polygons
		return nil
	case "point", "multipoint", "linestring", "multilinestring":
		return nil
	default:
		return fmt.Errorf("unsupported or missing GeoJSON geometry type %q", typ)
	}
}
