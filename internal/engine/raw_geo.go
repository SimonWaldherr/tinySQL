package engine

import "fmt"

// Prepare immutable GeoJSON text once per plan. Parameters and stored
// values are read on every invocation. Invalid literals stay on the normal
// path so an empty scan or a skipped branch never raises a planning error.
func bindPoint(columns map[string]int, call *FuncCall, i int) func([]any) (geoPoint, error) {
	arg := call.Args[i]
	if lit, ok := arg.(*Literal); ok && !lit.Parameter {
		if text, ok := lit.Val.(string); ok {
			point, err := geoPointFromValue(text)
			if err != nil {
				return nil
			}
			return func([]any) (geoPoint, error) { return point, nil }
		}
	}
	read := compileRawValue(columns, arg)
	if read == nil {
		return nil
	}
	return func(row []any) (geoPoint, error) {
		v, err := read(row)
		if err != nil {
			return geoPoint{}, err
		}
		p, err := geoPointFromValue(v)
		if err != nil {
			return geoPoint{}, fmt.Errorf("%s arg%d: %w", call.Name, i+1, err)
		}
		return p, nil
	}
}

func fixedGeoFloat(arg Expr) (float64, bool) {
	var value any
	if lit, ok := arg.(*Literal); ok && !lit.Parameter {
		value = lit.Val
	} else if n, ok := signedNumericLiteral(arg); ok && !exprContainsBoundParameter(arg) {
		value = n
	} else {
		return 0, false
	}
	f, err := geoFloat(value)
	return f, err == nil
}

func compilePointScalar(columns map[string]int, call *FuncCall) rawValueEvaluator {
	if len(call.Args) == 0 {
		return nil
	}
	first := bindPoint(columns, call, 0)
	if first == nil {
		return nil
	}
	switch call.Name {
	case "GEO_LON", "GEO_X", "ST_X", "GEO_LAT", "GEO_Y", "ST_Y":
		if len(call.Args) != 1 {
			return nil
		}
		lon := call.Name == "GEO_LON" || call.Name == "GEO_X" || call.Name == "ST_X"
		return func(row []any) (any, error) {
			p, err := first(row)
			if err != nil {
				return nil, err
			}
			if lon {
				return p.Lon, nil
			}
			return p.Lat, nil
		}
	case "GEO_WITHIN_BBOX", "ST_WITHIN_BBOX":
		if len(call.Args) != 5 {
			return nil
		}
		var bounds [4]float64
		for i, arg := range call.Args[1:] {
			v, ok := fixedGeoFloat(arg)
			if !ok {
				return nil
			}
			bounds[i] = v
		}
		return func(row []any) (any, error) {
			p, err := first(row)
			if err != nil {
				return nil, err
			}
			return geoPointWithinBBox(p, bounds[0], bounds[1], bounds[2], bounds[3]), nil
		}
	}
	within := call.Name == "GEO_DWITHIN" || call.Name == "ST_DWITHIN"
	bearing := call.Name == "GEO_BEARING" || call.Name == "ST_AZIMUTH"
	var radius float64
	if within {
		if len(call.Args) != 3 {
			return nil
		}
		v, ok := fixedGeoFloat(call.Args[2])
		if !ok {
			return nil
		}
		radius = v
	} else if len(call.Args) != 2 {
		return nil
	}
	// The raw interpreter evaluates both arguments before validating
	// either point. Keep that error order for computed second arguments.
	switch call.Args[1].(type) {
	case *Literal, *VarRef:
	default:
		return nil
	}
	second := bindPoint(columns, call, 1)
	if second == nil {
		return nil
	}
	return func(row []any) (any, error) {
		a, err := first(row)
		if err != nil {
			return nil, err
		}
		b, err := second(row)
		if err != nil {
			return nil, err
		}
		if bearing {
			return initialBearingDegrees(a.Lat, a.Lon, b.Lat, b.Lon), nil
		}
		distance := haversineMeters(a.Lat, a.Lon, b.Lat, b.Lon)
		if within {
			return distance <= radius, nil
		}
		return distance, nil
	}
}
