package engine

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestGeoRouteVertices(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE tracks (id INT, path GEOMETRY, idx INT)")
	execSQL(t, db, "INSERT INTO tracks VALUES (1, ST_GeomFromText('LINESTRING Z(0 0 10,2 0 20,2 2 30)'), -2)")
	row := execSQL(t, db, `SELECT ST_AsText(GEO_START_POINT(path)) AS a,
		ST_AsText(ST_EndPoint(path)) AS b, GEO_Z(ST_PointN(path, idx)) AS z,
		ST_Z(GEO_POINT_N(path, -1)) AS last_z, ST_Z(ST_StartPoint(path)) AS first_z,
		ST_AsText(GEO_END_POINT(path)) AS c, GEO_IS_CLOSED(path) AS closed,
		ST_LineSubstring(path, 0.25, 0.75) AS middle,
		ST_AsText(GEO_CLOSEST_POINT(path, GEO_POINT(4,1))) AS closest,
		GEO_LINE_LOCATE_POINT(path, GEO_POINT(4,1)) AS fraction
		FROM tracks`).Rows[0]
	for k, want := range map[string]any{
		"a": "POINT Z(0 0 10)", "b": "POINT Z(2 2 30)", "c": "POINT Z(2 2 30)",
		"z": 20.0, "last_z": 30.0, "first_z": 10.0, "closed": false,
		"closest": "POINT Z(2 1 25)",
	} {
		if got := row[k]; got != want {
			t.Errorf("%s: got %#v, want %#v", k, got, want)
		}
	}
	expectRouteMiddle(t, row["middle"])
	expectFloat(t, row["fraction"], 0.75, 1e-14, "locate on second segment")
}

func expectRouteMiddle(t *testing.T, value any) {
	t.Helper()
	line, err := geoLineStringFromValue(value)
	if err != nil || len(line) != 3 {
		t.Fatalf("middle line: %v, %v", value, err)
	}
	for i, want := range [][3]float64{{1, 0, 15}, {2, 0, 20}, {2, 1, 25}} {
		expectFloat(t, line[i].Lon, want[0], 1e-14, "longitude")
		expectFloat(t, line[i].Lat, want[1], 1e-14, "latitude")
		if line[i].Z == nil {
			t.Fatalf("vertex %d has no Z coordinate", i)
		}
		expectFloat(t, *line[i].Z, want[2], 1e-14, "elevation")
	}
}

func TestGeoRouteCuts(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	got := execScalar(t, db, `SELECT ST_LineSubstring(
		ST_GeometryN(ST_GeomFromText(
			'MULTILINESTRING Z((0 0 5,0 1 10),(0 0 10,2 0 20,2 2 30))'
		), 2), 0.25, 0.75
	) AS v`)
	expectRouteMiddle(t, got)
	const path = "ST_GeomFromText('LINESTRING(0 0,1 0,4 0)')"
	const repeat = "ST_GeomFromText('LINESTRING(0 0,0 0,1 0,1 0,2 0,2 0)')"
	const zero = "ST_GeomFromText('LINESTRING(3 5,3 5,3 5)')"
	for _, expr := range []string{"ST_LineInterpolatePoint(" + path + ",0.5)", "GEO_LINE_SUBSTRING(" + path + ",0.5,0.5)"} {
		row := execSQL(t, db, "SELECT ST_X("+expr+") AS x, ST_Y("+expr+") AS y").Rows[0]
		expectFloat(t, row["x"], 2, 1e-14, expr)
		expectFloat(t, row["y"], 0, 0, expr)
	}
	for expr, want := range map[string]any{
		"ST_Z(ST_LineSubstring(ST_GeomFromText('LINESTRING Z(0 0 1,1 0 2,1 0 3,2 0 4)'),0.5,0.5))":          2.0,
		"ST_IsClosed(ST_GeomFromText('LINESTRING Z(0 0 1,1 1 2,0 0 3)'))":                                   true,
		"ST_AsText(ST_PointN(" + path + ",2))":                                                              "POINT(1 0)",
		"ST_AsText(ST_LineSubstring(" + path + ",0.25,1))":                                                  "LINESTRING(1 0,4 0)",
		"ST_AsText(ST_LineSubstring(" + repeat + ",0.5,0.75))":                                              "LINESTRING(1 0,1.5 0)",
		"ST_AsText(ST_LineSubstring(" + repeat + ",0,0.5))":                                                 "LINESTRING(0 0,0 0,1 0)",
		"ST_AsText(ST_LineSubstring(" + repeat + ",0,1))":                                                   "LINESTRING(0 0,0 0,1 0,1 0,2 0,2 0)",
		"ST_AsText(ST_LineSubstring(" + zero + ",0,1))":                                                     "POINT(3 5)",
		"ST_AsText(ST_ClosestPoint(" + path + ",GEO_POINT(-5,1)))":                                          "POINT(0 0)",
		"ST_AsText(ST_ClosestPoint(" + path + ",GEO_POINT(6,1)))":                                           "POINT(4 0)",
		"ST_AsText(ST_ClosestPoint(" + zero + ",GEO_POINT(6,1)))":                                           "POINT(3 5)",
		"ST_LineLocatePoint(" + zero + ",GEO_POINT(6,1))":                                                   0.0,
		"ST_LineLocatePoint(" + path + ",GEO_POINT(6,1))":                                                   1.0,
		"ST_LineLocatePoint(" + path + ",GEO_POINT(-1,1))":                                                  0.0,
		"ST_LineLocatePoint(ST_GeomFromText('LINESTRING(0 0,2 0,0 0)'),GEO_POINT(1,1))":                     0.25,
		"ST_Z(ST_ClosestPoint('{\"type\":\"LineString\",\"coordinates\":[[0,0,1],[2,0]]}',GEO_POINT(1,1)))": nil,
		"ST_Z(GEO_LINE_INTERPOLATE(ST_GeomFromText('LINESTRING Z(0 0 1,2 0 3)'),0.5))":                      nil,
	} {
		if got := execSQL(t, db, "SELECT "+expr+" AS v").Rows[0]["v"]; got != want {
			t.Errorf("%s: got %#v, want %#v", expr, got, want)
		}
	}
}

func TestGeoRouteMeasure(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	// At 60 degrees latitude these equal angular spans have different lengths.
	const path = "ST_GeomFromText('LINESTRING(0 60,1 60,1 61)')"
	row := execSQL(t, db, "SELECT ST_LineLocatePoint("+path+",GEO_POINT(2,60.5)) AS f, "+
		"ST_Length(ST_GeomFromText('MULTILINESTRING((0 0,1 0),(90 0,92 0))')) AS d").Rows[0]
	a, b := haversineMeters(60, 0, 60, 1), haversineMeters(60, 1, 61, 1)
	expectFloat(t, row["f"], (a+0.5*b)/(a+b), 1e-14, "fraction by length")
	expectFloat(t, row["d"], haversineMeters(0, 0, 0, 1)+haversineMeters(0, 90, 0, 92), 0, "disconnected parts")
	for _, n := range []int{2, geoLineScratch, geoLineScratch + 1, 200} {
		raw := geoBenchLine(1.0, 60.0, n)
		line, err := geoLineStringFromValue(raw)
		if err != nil {
			t.Fatal(err)
		}
		want := 0.0
		for i, p := range line[1:] {
			want += haversineMeters(line[i].Lat, line[i].Lon, p.Lat, p.Lon)
		}
		got := execSQL(t, db, fmt.Sprintf("SELECT GEO_LENGTH('%s') AS d, ST_NPoints(ST_LineSubstring('%s',0,1)) AS n", raw, raw)).Rows[0]
		if got["d"] != want || got["n"] != n {
			t.Errorf("%d vertices: got %v, want %g m", n, got, want)
		}
	}
}

func TestGeoRouteNullAndErrors(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	const path = "ST_GeomFromText('LINESTRING(0 0,1 1)')"
	for _, expr := range []string{
		"ST_Z(NULL)", "GEO_Z(GEO_POINT(1,2))", "GEO_END_POINT(NULL)", "GEO_START_POINT(NULL)",
		"ST_PointN(NULL,1)", "ST_PointN(" + path + ",NULL)", "ST_PointN(" + path + ",0)", "ST_PointN(" + path + ",-3)", "ST_PointN(" + path + ",3)",
		"ST_IsClosed(NULL)", "ST_LineSubstring(NULL,0,1)", "ST_LineSubstring(" + path + ",NULL,1)", "ST_LineSubstring(" + path + ",0,NULL)",
		"ST_LineLocatePoint(" + path + ",NULL)", "ST_ClosestPoint(NULL,GEO_POINT(1,2))",
	} {
		if got := execSQL(t, db, "SELECT "+expr+" AS v").Rows[0]["v"]; got != nil {
			t.Errorf("%s: got %v, want NULL", expr, got)
		}
	}
	for _, expr := range []string{
		"GEO_Z(" + path + ")", "ST_PointN(" + path + ")", "ST_PointN(" + path + ",1.5)", "ST_PointN(" + path + ",'NaN')",
		"ST_EndPoint(GEO_POINT(0,0))", "ST_StartPoint('{\"type\":\"LineString\",\"coordinates\":[[0,0]]}')",
		"ST_LineSubstring(" + path + ",0.9,0.1)", "ST_LineSubstring(" + path + ",-0.1,1)", "ST_LineSubstring(" + path + ",0,1.1)",
		"ST_LineSubstring(" + path + ",0,'NaN')", "ST_LineLocatePoint(" + path + "," + path + ")", "ST_ClosestPoint(" + path + ")",
		`ST_ClosestPoint(` + path + `,'{"type":"Point","coordinates":["NaN",1]}')`,
		`ST_Z('{"type":"Point","coordinates":[0,1,"Inf"]}')`,
		`ST_Length('{"type":"LineString","coordinates":[[0,0],["NaN",1]]}')`,
		`ST_StartPoint('{"type":"LineString","coordinates":[[0,0],[1,1,"-Inf"]]}')`,
		`ST_Length('{"type":"MultiLineString","coordinates":[[[0,0],[1,1]],[[2,2]]]}')`,
	} {
		if _, err := Execute(t.Context(), db, "default", mustParse("SELECT "+expr)); err == nil {
			t.Errorf("%s: expected error", expr)
		}
	}
}

func TestGeoLineDecodeScratch(t *testing.T) {
	var scratch [geoLineScratch]geoPoint
	for _, raw := range []string{
		`{"coordinates":[[1,2],[3,4,5]],"type":"LineString"}`,
		`{"type":"LineString","coordinates":[[0,1.25e-2,3],[-1,0,1]]}`,
		` {"type" : "linestring", "coordinates": [ [1,2], [3,4] ]} `,
		`{"ty\u0070e":"LineString","id":9,"coordinates":[[1,2],[3,4]]}`,
	} {
		var obj map[string]any
		if err := json.Unmarshal([]byte(raw), &obj); err != nil {
			t.Fatal(err)
		}
		want, err := geoLineFromObject(obj, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range []any{raw, []byte(raw), json.RawMessage(raw), obj} {
			got, err := geoLineInto(v, scratch[:0])
			if err != nil || !reflect.DeepEqual(got, want) || &got[0] != &scratch[0] {
				t.Errorf("%T %s: got %v, %v", v, raw, got, err)
			}
		}
	}
	for _, coords := range []string{"", "[]", "[[1,2]]", "[[1,2],[3,4],]", "[[1,2],[3,4]]junk", "[[1,2],[3]]", "[[1,2],[3,1e9999]]"} {
		if _, ok := decodeGeoLineInto(`{"coordinates":`+coords+`,"type":"LineString"}`, scratch[:0]); ok {
			t.Errorf("accepted invalid coordinates %q", coords)
		}
	}
}

func TestGeoShortLineAllocations(t *testing.T) {
	raw := geoBenchLine(1, 52, geoLineScratch)
	allocs := testing.AllocsPerRun(100, func() {
		var points [geoLineScratch]geoPoint
		var segments [geoLineScratch - 1]float64
		line, ok := decodeGeoLineInto(raw, points[:0])
		if !ok || len(line) != len(points) {
			t.Fatal("short line did not decode")
		}
		mid, _ := measureGeoLine(line, segments[:]).cut(0.5, false)
		if mid.Lon <= 1 || mid.Lon >= 1.31 {
			t.Fatal("unexpected midpoint")
		}
	})
	if allocs != 0 {
		t.Errorf("decoding and measuring a short 2D track allocated %g objects", allocs)
	}
}
