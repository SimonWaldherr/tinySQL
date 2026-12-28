package engine

import (
	"fmt"
	"math"
	"strings"
)

func getGeoInspectFunctions() map[string]funcHandler {
	return map[string]funcHandler{
		"GEO_GEOMETRY_TYPE":  evalGeoInspect,
		"ST_GEOMETRYTYPE":    evalGeoInspect,
		"GEO_NPOINTS":        evalGeoInspect,
		"ST_NPOINTS":         evalGeoInspect,
		"GEO_NUM_GEOMETRIES": evalGeoInspect,
		"ST_NUMGEOMETRIES":   evalGeoInspect,
		"GEO_GEOMETRY_N":     evalGeoInspect,
		"ST_GEOMETRYN":       evalGeoInspect,
	}
}

// geoIndex accepts whole numbers. Zero is outside both one-based geometry
// and vertex indices, including when vertices can be counted from the end.
func geoIndex(name string, value any) (int, error) {
	if value == nil {
		return 0, nil
	}
	n, err := geoFloat(value)
	if err != nil || math.IsInf(n, 0) || math.Trunc(n) != n {
		return 0, fmt.Errorf("%s index must be an integer", name)
	}
	if n >= float64(math.MaxInt) || n <= float64(math.MinInt) {
		return 0, nil
	}
	return int(n), nil
}

type geoInspection struct {
	kind          string
	points, parts int
	selected      string // canonical GeoJSON for the requested direct member
}

func evalGeoInspect(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	name := strings.ToUpper(ex.Name)
	argc := 1
	if name == "GEO_GEOMETRY_N" || name == "ST_GEOMETRYN" {
		argc = 2
	}
	args, ok, err := evalGeoArgs(env, ex, row, argc)
	if !ok {
		return nil, err
	}
	index := 0
	if argc == 2 {
		index, err = geoIndex(ex.Name, args[1])
		if err != nil {
			return nil, err
		}
	}
	info, err := inspectGeoValue(args[0], index)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", ex.Name, err)
	}
	if info.kind == "" { // Feature with null geometry
		return nil, nil
	}
	switch name {
	case "GEO_GEOMETRY_TYPE":
		return info.kind, nil
	case "ST_GEOMETRYTYPE":
		return "ST_" + info.kind, nil
	case "GEO_NPOINTS", "ST_NPOINTS":
		return info.points, nil
	case "GEO_NUM_GEOMETRIES", "ST_NUMGEOMETRIES":
		return info.parts, nil
	default:
		if info.selected == "" {
			return nil, nil
		}
		return info.selected, nil
	}
}

func inspectGeoValue(v any, index int) (geoInspection, error) {
	if text, ok := geoTextValue(v); ok {
		if info, ok := inspectGeoText(text, index); ok {
			return info, nil
		}
	}
	obj, err := geoObjectFromValue(v)
	if err != nil {
		return geoInspection{}, err
	}
	if typ, _ := obj["type"].(string); strings.EqualFold(typ, "Feature") {
		g, exists := obj["geometry"]
		if exists && g == nil {
			return geoInspection{}, nil
		}
		var ok bool
		obj, ok = g.(map[string]any)
		if !ok {
			return geoInspection{}, fmt.Errorf("GeoJSON Feature requires a geometry object or null")
		}
	}
	return inspectGeoObject(obj, index, 0)
}

func inspectGeoKind(typ string) string {
	for _, k := range [...]string{"Point", "LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection"} {
		if strings.EqualFold(typ, k) {
			return k
		}
	}
	return ""
}

// Validate and count positions in place. Only the requested member is
// serialized, using canonicalCoords to count its positions at the same time.
func inspectGeoText(text string, index int) (geoInspection, bool) {
	typ, coords, ok := geoFastHeader(text)
	if !ok {
		return geoInspection{}, false
	}
	depth, ok := geoFastDepth(typ)
	if !ok {
		return geoInspection{}, false
	}
	info := geoInspection{kind: inspectGeoKind(typ)}
	if isEmptyCoordinates(coords) {
		return info, true
	}
	s := fastJSON{b: coords}
	partKind, multi := strings.CutPrefix(info.kind, "Multi")
	line := partKind == "LineString"
	if multi {
		depth--
		s.i++ // outer '['
	} else {
		partKind = typ // A simple geometry returns itself, including its type spelling.
	}
	for {
		s.skipSpace()
		info.parts++
		var count int
		if info.parts == index {
			// A multipart value can be much larger than its selected member.
			buf := make([]byte, 0, 128)
			if !multi && len(text) > cap(buf) {
				buf = make([]byte, 0, len(text)+16)
			}
			buf, count, ok = s.canonicalCoords(append(buf, `{"coordinates":`...), depth)
			if !ok {
				return geoInspection{}, false
			}
			buf = append(buf, `,"type":"`...)
			buf = append(buf, partKind...)
			info.selected = string(append(buf, '"', '}'))
		} else {
			_, count, ok = s.survey(depth)
		}
		if !ok || (line && count == 1) {
			return geoInspection{}, false
		}
		info.points += count
		if !multi {
			return info, s.i == len(coords)
		}
		s.skipSpace()
		if s.i == len(coords)-1 && coords[s.i] == ']' {
			return info, true
		}
		if s.i >= len(coords) || coords[s.i] != ',' {
			return geoInspection{}, false
		}
		s.i++
	}
}

func inspectGeoObject(obj map[string]any, index, depth int) (geoInspection, error) {
	if depth > geoWKTMaxNesting {
		return geoInspection{}, fmt.Errorf("GeometryCollection nesting exceeds %d", geoWKTMaxNesting)
	}
	typ, _ := obj["type"].(string)
	info := geoInspection{kind: inspectGeoKind(typ)}
	var selected any
	switch info.kind {
	case "":
		return info, fmt.Errorf("unsupported or missing GeoJSON geometry type %q", typ)
	case "GeometryCollection":
		children, ok := obj["geometries"].([]any)
		if !ok {
			return info, fmt.Errorf("GeometryCollection geometries must be an array")
		}
		info.parts = len(children)
		for i, child := range children {
			g, ok := child.(map[string]any)
			if !ok {
				return info, fmt.Errorf("geometry %d: expected an object", i)
			}
			nested, err := inspectGeoObject(g, 0, depth+1)
			if err != nil {
				return info, fmt.Errorf("geometry %d: %w", i, err)
			}
			info.points += nested.points
			if index == i+1 {
				selected = g
			}
		}
	default:
		coords, ok := obj["coordinates"].([]any)
		if !ok {
			return info, fmt.Errorf("%s coordinates must be an array", info.kind)
		}
		if len(coords) == 0 {
			return info, nil // WKT EMPTY
		}
		nest, _ := geoFastDepth(info.kind)
		count, err := inspectGeoPositions(coords, nest, info.kind == "LineString" || info.kind == "MultiLineString")
		if err != nil {
			return info, err
		}
		info.points = count
		if partKind, multi := strings.CutPrefix(info.kind, "Multi"); multi {
			info.parts = len(coords)
			if index > 0 && index <= info.parts {
				selected = map[string]any{"type": partKind, "coordinates": coords[index-1]}
			}
		} else {
			info.parts = 1
			if index == 1 {
				selected = obj
			}
		}
	}
	if selected != nil {
		body, err := marshalGeoJSON(selected)
		if err != nil {
			return info, err
		}
		info.selected = string(body)
	}
	return info, nil
}

func inspectGeoPositions(coords []any, nest int, line bool) (int, error) {
	if nest == 0 {
		_, _, err := parseGeoPositionXY(coords)
		return 1, err
	}
	if line && nest == 1 && len(coords) == 1 {
		return 0, fmt.Errorf("LineString needs at least 2 positions")
	}
	count := 0
	for i, v := range coords {
		child, ok := v.([]any)
		if !ok {
			return 0, fmt.Errorf("coordinate %d: expected an array", i)
		}
		n, err := inspectGeoPositions(child, nest-1, line)
		if err != nil {
			return 0, fmt.Errorf("coordinate %d: %w", i, err)
		}
		count += n
	}
	return count, nil
}
