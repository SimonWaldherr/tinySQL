package engine

import (
	"math"
	"testing"
)

func TestGeoPolygonSummaryMatchesDecoded(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		x, y       float64
	}{
		{"hole", `{"type":"Polygon","coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]],[[0.5,0.5],[2.5,0.5],[2.5,2.5],[0.5,2.5],[0.5,0.5]]]}`, 13.0 / 6, 13.0 / 6},
		{"reversed open hole", `{"coordinates":[[[0,0],[4,0],[4,4],[0,4]],[[0.5,0.5],[0.5,2.5],[2.5,2.5],[2.5,0.5]]],"type":"Polygon"}`, 13.0 / 6, 13.0 / 6},
		{"zero area", `{"type":"Polygon","coordinates":[[[-0,0],[1,1],[4,4],[0,-0]]]}`, 1.25, 1.25},
		{"zero net area", `{"type":"Polygon","coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]],[[0,0],[4,0],[4,4],[0,4],[0,0]]]}`, 1.6, 1.6},
		{"extra ordinates", ` { "coordinates": [ [ [-0, 0, 3, 5], [6e0, 0, -4], [0, 3.0, 1] ] ], "type": "Polygon" } `, 2, 1},
		{"weighted", `{"type":"MultiPolygon","coordinates":[[[[0,0],[6,0],[0,3]]],[[[6,0],[9,0],[6,3]]],[[[99,99],[99,99],[99,99]]]]}`, 11.0 / 3, 1},
		{"all degenerate", `{"type":"MultiPolygon","coordinates":[[[[0,0],[1,1],[2,2]]],[[[10,0],[11,0],[12,0],[10,0]]]]}`, 46.0 / 7, 3.0 / 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			box, p, ok := geoPolygonSummary(tc.text)
			if !ok || p.Lon != tc.x || p.Lat != tc.y {
				t.Fatalf("summary centroid = %+v, ok=%v, want (%g, %g)", p, ok, tc.x, tc.y)
			}
			// A decoded object always goes through collectGeoBBox and
			// collectGeoCentroid, independently of the text scanner.
			obj, err := geoSimplifyObject(tc.text)
			if err != nil {
				t.Fatal(err)
			}
			wantBox, wantP, ok := geoGridGeometry(obj)
			if !ok {
				t.Fatal("decoded geometry rejected")
			}
			got := [...]float64{box.MinX, box.MinY, box.MaxX, box.MaxY, p.Lon, p.Lat}
			want := [...]float64{wantBox.MinX, wantBox.MinY, wantBox.MaxX, wantBox.MaxY, wantP.Lon, wantP.Lat}
			for i := range got {
				if math.Float64bits(got[i]) != math.Float64bits(want[i]) {
					t.Fatalf("bounds and centroid = %v, decoded = %v", got, want)
				}
			}
			scalar, err := geoCentroidFromValue("GEO_CENTROID", tc.text)
			expected, wantErr := geoCentroidFromValue("GEO_CENTROID", obj)
			if err != nil || wantErr != nil || scalar != expected {
				t.Fatalf("scalar = %v, %v, decoded = %v, %v", scalar, err, expected, wantErr)
			}
		})
	}
}

func TestGeoPolygonSummaryFallback(t *testing.T) {
	for _, text := range []string{
		`{"type":"Polygon","coordinates":[]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1]],[[2,2],[0],[1,0]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1,1e999]]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],]]}`,
		`{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1]] [[2,2],[3,3],[4,4]]]}`,
		`{"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1]]],[[[3,4],[4,3],[1,2,null]]]]}`,
	} {
		if _, _, ok := geoPolygonSummary(text); ok {
			t.Errorf("accepted malformed or empty geometry %s", text)
		}
		if _, err := geoCentroidFromValue("GEO_CENTROID", text); err == nil {
			t.Errorf("expected scalar error for %s", text)
		}
		if _, _, ok := geoGridGeometry(text); ok {
			t.Errorf("indexed malformed or empty geometry %s", text)
		}
	}
}

func TestGeoPolygonSummaryAllocations(t *testing.T) {
	const polygon = `{"type":"Polygon","coordinates":[[[0,0,1],[2,0,2],[2,2,3],[0,2,4],[0,0,1]]]}`
	allocs := testing.AllocsPerRun(100, func() {
		box, p, ok := geoPolygonSummary(polygon)
		if !ok || !box.Set || p.Lon != 1 || p.Lat != 1 {
			t.Fatal("unexpected polygon summary")
		}
	})
	if allocs != 0 {
		t.Errorf("computing bounds and centroid allocated %g objects", allocs)
	}
}
