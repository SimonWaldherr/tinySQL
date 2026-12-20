package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestGeoInspectGeometryColumn(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE shapes (id INT, geom GEOMETRY, part INT)")
	for i, tc := range []struct {
		wkt, kind            string
		points, parts, index int
		want                 string
	}{
		{"POINT Z(1 2 3)", "Point", 1, 1, 1, "POINT Z(1 2 3)"},
		{"LINESTRING(0 0,1 0,2 0)", "LineString", 3, 1, 1, "LINESTRING(0 0,1 0,2 0)"},
		{"POLYGON((0 0,8 0,8 8,0 8,0 0),(1 1,1 2,2 2,1 1))", "Polygon", 9, 1, 1, "POLYGON((0 0,8 0,8 8,0 8,0 0),(1 1,1 2,2 2,1 1))"},
		{"MULTIPOINT Z(1 2 3,4 5 6)", "MultiPoint", 2, 2, 2, "POINT Z(4 5 6)"},
		{"MULTILINESTRING((1 2,3 4),(5 6,7 8,9 10))", "MultiLineString", 5, 2, 2, "LINESTRING(5 6,7 8,9 10)"},
		{"MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))", "MultiPolygon", 8, 2, 2, "POLYGON((2 2,3 2,3 3,2 2))"},
		{"GEOMETRYCOLLECTION(POINT(1 2),GEOMETRYCOLLECTION(POINT(2 3),MULTIPOINT(4 5,6 7)))", "GeometryCollection", 4, 2, 2, "GEOMETRYCOLLECTION(POINT(2 3),MULTIPOINT(4 5,6 7))"},
	} {
		execSQL(t, db, fmt.Sprintf("INSERT INTO shapes VALUES (%d, ST_GeomFromText('%s'), %d)", i, tc.wkt, tc.index))
		rs := execSQL(t, db, fmt.Sprintf(`SELECT GEO_GEOMETRY_TYPE(geom) AS g, ST_GeometryType(geom) AS st,
			GEO_NPOINTS(geom) AS n, ST_NPoints(geom) AS sn,
			GEO_NUM_GEOMETRIES(geom) AS parts, ST_NumGeometries(geom) AS sp,
			ST_AsText(GEO_GEOMETRY_N(geom,part)) AS wkt, ST_AsText(ST_GeometryN(geom,part)) AS swkt
			FROM shapes WHERE id=%d`, i))
		for k, want := range map[string]any{"g": tc.kind, "st": "ST_" + tc.kind, "n": tc.points, "sn": tc.points, "parts": tc.parts, "sp": tc.parts, "wkt": tc.want, "swkt": tc.want} {
			if got := rs.Rows[0][k]; got != want {
				t.Errorf("%s %s: got %#v, want %#v", tc.kind, k, got, want)
			}
		}
	}
}

func TestGeoInspectFeatureAndEmpty(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	const feature = `'{"type":"Feature","properties":{"name":"Hill"},"geometry":{"type":"MultiPoint","coordinates":[[1,2,3],[4,5,6]]}}'`
	for expr, want := range map[string]any{
		"GEO_GEOMETRY_TYPE(" + feature + ")":                "MultiPoint",
		"ST_NPoints(" + feature + ")":                       2,
		"ST_NumGeometries(" + feature + ")":                 2,
		"ST_GeometryN(" + feature + ",2)":                   `{"coordinates":[4,5,6],"type":"Point"}`,
		"ST_GeometryN(" + feature + ",-1)":                  nil,
		"ST_GeometryN(" + feature + ",0)":                   nil,
		"ST_GeometryN(" + feature + ",3)":                   nil,
		"ST_GeometryN(" + feature + ",NULL)":                nil,
		"ST_GeometryN(" + feature + ",'1e40')":              nil,
		"ST_GeometryType(NULL)":                             nil,
		"ST_NPoints(NULL)":                                  nil,
		"ST_NumGeometries(NULL)":                            nil,
		"ST_GeometryN(NULL,1)":                              nil,
		`GEO_NPOINTS('{"type":"Feature","geometry":null}')`: nil,
	} {
		if got := execScalar(t, db, "SELECT "+expr+" AS v"); got != want {
			t.Errorf("%s: got %#v, want %#v", expr, got, want)
		}
	}
	for _, kind := range []string{"Point", "LineString", "Polygon", "MultiPoint", "MultiLineString", "MultiPolygon", "GeometryCollection"} {
		g := fmt.Sprintf("ST_GeomFromText('%s EMPTY')", strings.ToUpper(kind))
		row := execSQL(t, db, fmt.Sprintf(`SELECT GEO_GEOMETRY_TYPE(%[1]s) AS kind, GEO_NPOINTS(%[1]s) AS n,
			ST_NumGeometries(%[1]s) AS parts, ST_GeometryN(%[1]s,1) AS member`, g)).Rows[0]
		if row["kind"] != kind || row["n"] != 0 || row["parts"] != 0 || row["member"] != nil {
			t.Errorf("%s: %#v", g, row)
		}
	}
}

func TestGeoInspectInvalidArguments(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	for _, expr := range []string{
		`ST_GeometryN(GEO_POINT(1,2))`, `GEO_NPOINTS(GEO_POINT(1,2),1)`,
		`GEO_GEOMETRY_N(GEO_POINT(1,2),1.5)`, `ST_GeometryN(GEO_POINT(1,2),'NaN')`,
		`ST_GeometryType('{"type":"Unknown"}')`, `ST_NPoints('{"type":"Point","coordinates":[1]}')`,
		`ST_NPoints('{"type":"Point","coordinates":[0,1,"NaN"]}')`,
		`ST_NumGeometries('{"type":"Feature"}')`, `ST_NPoints('{"type":"Polygon","coordinates":[null]}')`,
		`ST_NPoints('{"type":"LineString","coordinates":[[1,2]]}')`,
		`ST_GeometryN('{"type":"MultiPoint","coordinates":[[1,2],[3]]}',1)`,
		`ST_GeometryN('{"type":"MultiPoint","coordinates":[[1,2],[3]]}',2)`,
		`ST_GeometryN('{"type":"MultiLineString","coordinates":[[[1,2],[3,4]],[[3,4]]]}',2)`,
		`ST_GeometryN('{"type":"GeometryCollection","geometries":[{"type":"Point","coordinates":[1,2]},null]}',1)`,
	} {
		execExpectError(t, db, "SELECT "+expr+" AS v")
	}
	g := `{"type":"Point","coordinates":[0,1]}`
	for i := 0; i <= geoWKTMaxNesting; i++ {
		g = `{"type":"GeometryCollection","geometries":[` + g + `]}`
	}
	execExpectError(t, db, "SELECT ST_NPoints('"+g+"') AS v")
}

func TestGeoInspectEmptyMember(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	const g = `'{"type":"MultiLineString","coordinates":[[],[[1,2],[3,4]]]}'`
	row := execSQL(t, db, fmt.Sprintf(`SELECT ST_NPoints(%[1]s) AS n,
		ST_NumGeometries(%[1]s) AS parts, ST_AsText(ST_GeometryN(%[1]s,1)) AS first_part,
		ST_Length(%[1]s) AS d`, g)).Rows[0]
	if row["n"] != 2 || row["parts"] != 2 || row["first_part"] != "LINESTRING EMPTY" || row["d"] != haversineMeters(2, 1, 4, 3) {
		t.Errorf("unexpected empty-member result: %v", row)
	}
}

func TestGeoInspectArgumentEvaluation(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	execSQL(t, db, "CREATE TABLE missing (geom GEOMETRY, bad TEXT)")
	execSQL(t, db, "INSERT INTO missing VALUES (NULL, 'malformed')")
	// Both scalar and raw-row evaluation must report an invalid subexpression.
	for _, name := range []string{"ST_GeometryN", "ST_PointN", "ST_LineLocatePoint"} {
		execExpectError(t, db, "SELECT "+name+"(NULL,ST_NPoints('malformed'))")
		execExpectError(t, db, "SELECT "+name+"(geom,ST_NPoints(bad)) FROM missing")
	}
}

func TestGeoInspectTextMatchesDecodedGeometry(t *testing.T) {
	for _, text := range []string{
		`{"type":"pOiNt","coordinates":[1.25, 2, 3.000, 4]}`,
		`{"type":"MultiPoint","coordinates":[[1.2e3, 2, 3.000, 4],[0,-1.23e-8]]}`,
		`{"coordinates":[[[1,2],[3,4]], [[5,6,7],[8,9,10]]],"type":"MultiLineString"}`,
		`{"type":"MultiPolygon","coordinates":[[[[1,2],[3,4],[5,6],[1,2]]], [[[0,0],[1,0],[0,1],[0,0]]]]}`,
	} {
		obj, err := slowDecodeObject(text)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i <= 3; i++ {
			got, ok := inspectGeoText(text, i)
			want, err := inspectGeoValue(obj, i)
			if !ok || err != nil || got != want {
				t.Errorf("%s index %d: got %#v (%v), want %#v (%v)", text, i, got, ok, want, err)
			}
		}
	}
}
