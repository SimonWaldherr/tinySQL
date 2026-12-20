package engine

import (
	"fmt"
	"math"
	"strings"
)

// Short tracks can be decoded and measured entirely in the caller's frame.
// Parsed vertices stay private to this invocation, even for cached GeoJSON.
const geoLineScratch = 32

func evalGeoZ(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil || v == nil {
		return nil, err
	}
	p, err := geoPointFromValue(v)
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	if p.Z == nil {
		return nil, nil
	}
	if !geoSearchFinite(*p.Z) {
		return nil, fmt.Errorf("%s: non-finite Z coordinate", ex.Name)
	}
	return *p.Z, nil
}

func evalGeoLineVertex(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	name := strings.ToUpper(ex.Name)
	argc := 1
	if name == "GEO_POINT_N" || name == "ST_POINTN" {
		argc = 2
	}
	args, ok, err := evalGeoArgs(env, ex, row, argc)
	if !ok {
		return nil, err
	}
	var points [geoLineScratch]geoPoint
	line, err := geoLineInto(args[0], points[:0])
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	i := 1
	switch name {
	case "GEO_IS_CLOSED", "ST_ISCLOSED":
		a, b := line[0], line[len(line)-1]
		return a.Lon == b.Lon && a.Lat == b.Lat, nil
	case "GEO_END_POINT", "ST_ENDPOINT":
		i = len(line)
	case "GEO_POINT_N", "ST_POINTN":
		i, err = geoIndex(ex.Name, args[1])
		if err != nil {
			return nil, err
		}
		if i < 0 {
			i += len(line) + 1
		}
		if i <= 0 || i > len(line) {
			return nil, nil
		}
	}
	p := line[i-1]
	return geoPointJSON(p.Lon, p.Lat, p.Z)
}

// Each interior vertex contributes to two segments. Carry its cosine forward
// without changing the order of addition or the haversine calculation.
func geoPathMeters(total float64, path []geoPoint, segments []float64) float64 {
	if len(path) < 2 {
		return total
	}
	a := path[0]
	cosA := math.Cos(a.Lat * math.Pi / 180)
	for i, b := range path[1:] {
		cosB := math.Cos(b.Lat * math.Pi / 180)
		d := haversineMetersWithCosines(a.Lat, cosA, a.Lon, b.Lat, cosB, b.Lon)
		if segments != nil {
			segments[i] = d
		}
		total += d
		a, cosA = b, cosB
	}
	return total
}

func evalGeoLength(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 1, 1); err != nil {
		return nil, err
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	var points [geoLineScratch]geoPoint
	if text, ok := geoTextValue(v); ok {
		if line, ok := decodeGeoLineInto(text, points[:0]); ok {
			return geoPathMeters(0, line, nil), nil
		}
	}
	obj, err := geoObjectFromValue(v)
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	if typ, _ := obj["type"].(string); geoEqualFold(typ, "multilinestring") {
		parts, ok := obj["coordinates"].([]any)
		if !ok {
			return nil, fmt.Errorf("%s arg1: expected an array of lines", ex.Name)
		}
		total := 0.0
		line := geoLineString(points[:0])
		for i, part := range parts {
			if positions, ok := part.([]any); ok && len(positions) == 0 {
				continue
			}
			line, err = geoLineFromPositions(part, line)
			if err != nil {
				return nil, fmt.Errorf("%s arg1 line %d: %w", ex.Name, i+1, err)
			}
			total = geoPathMeters(total, line, nil)
		}
		return total, nil
	}
	line, err := geoLineFromObject(obj, points[:0])
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	return geoPathMeters(0, line, nil), nil
}

func geoSegmentPoint(a, b geoPoint, t float64) geoPoint {
	if t <= 0 {
		return a
	}
	if t >= 1 {
		return b
	}
	p := geoPoint{Lon: a.Lon + (b.Lon-a.Lon)*t, Lat: a.Lat + (b.Lat-a.Lat)*t}
	if a.Z != nil && b.Z != nil {
		z := *a.Z + (*b.Z-*a.Z)*t
		p.Z = &z
	}
	return p
}

type measuredGeoLine struct {
	points   geoLineString
	segments []float64
	total    float64
}

func measureGeoLine(line geoLineString, scratch []float64) measuredGeoLine {
	n := len(line) - 1
	if cap(scratch) < n {
		scratch = make([]float64, n)
	}
	segments := scratch[:n]
	return measuredGeoLine{line, segments, geoPathMeters(0, line, segments)}
}

// cut returns a point and the slot it occupies when trimming the start
// or end of the line. Distances are spherical, interpolation is linear in XY.
func (m measuredGeoLine) cut(fraction float64, trimStart bool) (geoPoint, int) {
	if fraction == 0 || m.total == 0 {
		return m.points[0], 0
	}
	last := len(m.points) - 1
	if fraction == 1 {
		return m.points[last], last
	}
	target, covered := fraction*m.total, 0.0
	// A fraction exactly on a bend can land a few ULPs to either side
	// after summing and scaling the segment lengths. Keep the vertex once.
	tolerance := 4 * (math.Nextafter(target, math.Inf(1)) - target)
	for i, d := range m.segments {
		next := covered + d
		if math.Abs(next-target) <= tolerance {
			j := i + 1
			if trimStart {
				for j < last && m.segments[j] == 0 {
					j++
				}
			}
			return m.points[j], j
		}
		if next > target {
			slot := i + 1
			if trimStart {
				slot = i
			}
			return geoSegmentPoint(m.points[i], m.points[i+1], (target-covered)/d), slot
		}
		covered = next
	}
	return m.points[last], last
}

func evalGeoLineInterpolate(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	if err := requireArgs(ex.Name, ex, 2, 2); err != nil {
		return nil, err
	}
	v, err := evalExpr(env, ex.Args[0], row)
	if err != nil {
		return nil, err
	}
	var points [geoLineScratch]geoPoint
	line, err := geoLineInto(v, points[:0])
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	fraction, err := evalGeoFloatArg(env, ex, row, 1)
	if err != nil {
		return nil, err
	}
	if !(fraction >= 0 && fraction <= 1) {
		return nil, fmt.Errorf("%s fraction must be between 0 and 1", ex.Name)
	}
	var segments [geoLineScratch - 1]float64
	p, _ := measureGeoLine(line, segments[:]).cut(fraction, false)
	return geoPointJSON(p.Lon, p.Lat, nil)
}

func evalGeoLineSubstring(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	args, ok, err := evalGeoArgs(env, ex, row, 3)
	if !ok {
		return nil, err
	}
	var points [geoLineScratch]geoPoint
	line, err := geoLineInto(args[0], points[:0])
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	var bounds [2]float64
	for i := range bounds {
		bounds[i], err = geoFloat(args[i+1])
		if err != nil || !(bounds[i] >= 0 && bounds[i] <= 1) {
			return nil, fmt.Errorf("%s arg%d: fraction must be between 0 and 1", ex.Name, i+2)
		}
	}
	from, to := bounds[0], bounds[1]
	if from > to {
		return nil, fmt.Errorf("%s start fraction exceeds end fraction", ex.Name)
	}
	var segments [geoLineScratch - 1]float64
	m := measureGeoLine(line, segments[:])
	if !geoSearchFinite(m.total) {
		return nil, fmt.Errorf("%s: invalid line length", ex.Name)
	}
	if from == to || m.total == 0 {
		p, _ := m.cut(from, false)
		return geoPointJSON(p.Lon, p.Lat, p.Z)
	}
	start, first := m.cut(from, true)
	end, last := m.cut(to, false)
	if first >= last {
		return geoPointJSON(start.Lon, start.Lat, start.Z)
	}
	// The two boundary slots are private to this call, even for cached JSON.
	line[first], line[last] = start, end
	body := make([]byte, 0, 40+24*(last-first+1))
	body = append(body, `{"coordinates":[`...)
	for i, p := range line[first : last+1] {
		if i != 0 {
			body = append(body, ',')
		}
		var ok bool
		if body, ok = appendGeoPosition(body, p); !ok {
			return nil, fmt.Errorf("%s: non-finite coordinate", ex.Name)
		}
	}
	body = append(body, `],"type":"LineString"}`...)
	return string(body), nil
}

func evalGeoLineProject(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	args, ok, err := evalGeoArgs(env, ex, row, 2)
	if !ok {
		return nil, err
	}
	var points [geoLineScratch]geoPoint
	line, err := geoLineInto(args[0], points[:0])
	if err != nil {
		return nil, fmt.Errorf("%s arg1: %w", ex.Name, err)
	}
	p, err := geoPointFromValue(args[1])
	if err != nil {
		return nil, fmt.Errorf("%s arg2: %w", ex.Name, err)
	}
	// Project in the coordinate plane. Strict comparison resolves ties at
	// crossings and on retraced segments in favour of the first occurrence.
	best, bestSegment, t := math.Inf(1), 0, 0.0
	for i, b := range line[1:] {
		a := line[i]
		dx, dy := b.Lon-a.Lon, b.Lat-a.Lat
		if !geoSearchFinite(dx, dy) {
			return nil, fmt.Errorf("%s: non-finite segment", ex.Name)
		}
		u := 0.0
		if norm := dx*dx + dy*dy; norm > 0 {
			u = clampUnitInterval(((p.Lon-a.Lon)*dx + (p.Lat-a.Lat)*dy) / norm)
		}
		x, y := a.Lon+u*dx-p.Lon, a.Lat+u*dy-p.Lat
		if d := x*x + y*y; d < best {
			best, bestSegment, t = d, i, u
		}
	}
	if math.IsInf(best, 1) {
		return nil, fmt.Errorf("%s: invalid point or line", ex.Name)
	}
	name := strings.ToUpper(ex.Name)
	if name == "GEO_CLOSEST_POINT" || name == "ST_CLOSESTPOINT" {
		q := geoSegmentPoint(line[bestSegment], line[bestSegment+1], t)
		return geoPointJSON(q.Lon, q.Lat, q.Z)
	}
	// Measure each segment once without materializing a list of distances.
	covered := geoPathMeters(0, line[:bestSegment+1], nil)
	d := geoPathMeters(0, line[bestSegment:bestSegment+2], nil)
	total := geoPathMeters(covered+d, line[bestSegment+1:], nil)
	if !geoSearchFinite(total) {
		return nil, fmt.Errorf("%s: invalid line length", ex.Name)
	}
	if total == 0 {
		return 0.0, nil
	}
	return (covered + t*d) / total, nil
}
