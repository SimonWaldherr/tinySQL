package engine

import "strings"

// geoPolygonSummary computes the bounds and planar centroid in one walk of
// the coordinates, without materializing a JSON tree or a slice per ring.
// Leave unsupported layouts and malformed input to the general decoder.
func geoPolygonSummary(value any) (geoEditBBox, geoPoint, bool) {
	text, ok := value.(string)
	if !ok || !strings.Contains(text, "Polygon") {
		return geoEditBBox{}, geoPoint{}, false
	}
	typ, coords, ok := geoFastHeader(text)
	if !ok {
		return geoEditBBox{}, geoPoint{}, false
	}
	s := fastJSON{b: coords}
	var box geoEditBBox
	var acc geoCentroidAccumulator
	switch typ {
	case "Polygon":
		ok = s.scanGridPolygon(&box, &acc)
	case "MultiPolygon":
		ok = s.scanGridArray(func(int) bool { return s.scanGridPolygon(&box, &acc) }) > 0
	default:
		return geoEditBBox{}, geoPoint{}, false
	}
	if !ok || s.i != len(coords) || !box.Set {
		return geoEditBBox{}, geoPoint{}, false
	}
	if acc.Weight == 0 {
		n := float64(acc.FallbackCount)
		return box, geoPoint{Lon: (acc.FallbackSumX + 0) / n, Lat: (acc.FallbackSumY + 0) / n}, true
	}
	return box, geoPoint{Lon: acc.X / acc.Weight, Lat: acc.Y / acc.Weight}, true
}

func (s *fastJSON) scanGridPolygon(box *geoEditBBox, acc *geoCentroidAccumulator) bool {
	var poly geoPolygonMoments
	rings := s.scanGridArray(func(r int) bool {
		var first, prev geoEditPoint
		var m geoRingMoments
		n := s.scanGridArray(func(i int) bool {
			p, ok := s.readPosition(false)
			if !ok {
				return false
			}
			pt := geoEditPoint{X: p.Lon, Y: p.Lat}
			if i == 0 {
				first = pt
			} else {
				m.addEdge(prev, pt)
			}
			prev = pt
			box.add(pt)
			// A zero-area geometry uses the mean of all input positions,
			// counting the closing vertex only if it was explicitly given.
			acc.FallbackSumX += pt.X
			acc.FallbackSumY += pt.Y
			acc.FallbackCount++
			return true
		})
		if n < 3 {
			return false
		}
		m.addEdge(prev, first)
		area, centroid := m.centroid()
		poly.addRing(r, area, centroid)
		return true
	})
	if rings == 0 {
		return false
	}
	poly.addTo(acc)
	return true
}

// scanGridArray returns the number of items visited, or zero for an empty
// or invalid array. The visitor must consume exactly one item.
func (s *fastJSON) scanGridArray(visit func(int) bool) int {
	if s.i >= len(s.b) || s.b[s.i] != '[' {
		return 0
	}
	s.i++
	for i := 0; ; i++ {
		s.skipSpace()
		if !visit(i) {
			return 0
		}
		s.skipSpace()
		if s.i >= len(s.b) {
			return 0
		}
		switch s.b[s.i] {
		case ',':
			s.i++
		case ']':
			s.i++
			return i + 1
		default:
			return 0
		}
	}
}
