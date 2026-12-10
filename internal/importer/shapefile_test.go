//go:build shapefile

package importer

import (
	"archive/zip"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestImportShapefileAndZip(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	point := fixtureShapeBody(1, nil, [][2]float64{{11.5761, 48.1372}})
	second := fixtureShapeBody(1, nil, [][2]float64{{13.405, 52.52}})
	shp := fixtureShapefile(1, point, second)
	dbf := fixtureShapefileDBF("Munich", "Berlin")
	archive := fixtureShapefileZip(t, shp, dbf)
	withoutDBF := fixtureShapefileZip(t, shp, nil)

	path := filepath.Join(t.TempDir(), "places.shp")
	if err := os.WriteFile(path, shp, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(strings.TrimSuffix(path, ".shp")+".dbf", dbf, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		archive []byte
		wantDBF bool
	}{
		{"file", nil, true},
		{"zip", archive, true},
		{"zip_without_dbf", withoutDBF, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := &ImportOptions{CreateTable: true}
			var result *ImportResult
			var err error
			if tc.archive == nil {
				result, err = ImportShapefile(t.Context(), db, "default", tc.name, path, opts)
			} else {
				result, err = ImportShapefileZip(t.Context(), db, "default", tc.name, bytes.NewReader(tc.archive), opts)
			}
			if err != nil {
				t.Fatal(err)
			}
			if result.RowsInserted != 2 {
				t.Fatalf("RowsInserted = %d, want 2", result.RowsInserted)
			}
			table, err := db.Get("default", tc.name)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantDBF {
				name, err := table.ColIndex("name")
				if err != nil || table.Rows[0][name] != "Munich" || table.Rows[1][name] != "Berlin" {
					t.Fatalf("DBF attributes: %v, %v", table.Rows, err)
				}
			}
			if tc.archive != nil {
				id, err := table.ColIndex("shape_id")
				if err != nil || table.Rows[0][id] != int64(0) || table.Rows[1][id] != int64(1) {
					t.Fatalf("shape IDs: %v, %v", table.Rows, err)
				}
			}
			geometry, err := table.ColIndex("geometry")
			if err != nil {
				t.Fatal(err)
			}
			if raw, ok := table.Rows[0][geometry].(json.RawMessage); !ok || string(raw) != `{"coordinates":[11.5761,48.1372],"type":"Point"}` {
				t.Fatalf("unexpected point geometry: %s", raw)
			}
		})
	}
}

func TestReadShapefileGeometryVariants(t *testing.T) {
	for _, tc := range []struct {
		kinds []uint32
		parts []uint32
		typ   string
	}{
		{[]uint32{1, 11, 21}, nil, "Point"},
		{[]uint32{8, 18, 28}, nil, "MultiPoint"},
		{[]uint32{3, 13, 23}, []uint32{0}, "LineString"},
		{[]uint32{3, 13, 23}, []uint32{0, 2}, "MultiLineString"},
		{[]uint32{5, 15, 25}, []uint32{0}, "Polygon"},
		{[]uint32{5, 15, 25}, []uint32{0, 4}, "MultiPolygon"},
		{[]uint32{0}, nil, ""},
		{[]uint32{31}, []uint32{0}, ""},
	} {
		for _, kind := range tc.kinds {
			points := [][2]float64{{1, 2}, {3, 4}, {5, 6}, {1, 2}}
			if tc.typ == "Point" {
				points = points[:1]
			} else if tc.typ == "MultiPolygon" {
				points = append(points, [2]float64{10, 11}, [2]float64{12, 14}, [2]float64{15, 11}, [2]float64{10, 11})
			}
			shp := fixtureShapefile(kind, fixtureShapeBody(kind, tc.parts, points))
			features, err := readShapefileFeatures(t.Context(), bytes.NewReader(shp), nil, false)
			if err != nil || len(features) != 1 {
				t.Fatalf("kind %d: features %v, err %v", kind, features, err)
			}
			geom := features[0]["geometry"]
			if tc.typ == "" {
				if geom != nil {
					t.Fatalf("kind %d: want nil geometry, got %v", kind, geom)
				}
				continue
			}
			out, ok := geom.(decodedGeometry)
			if !ok || out.geometryType() != tc.typ {
				t.Fatalf("kind %d: want %s, got %v", kind, tc.typ, geom)
			}
		}
	}
}

func TestImportShapefileNormalizesDBFText(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	point := fixtureShapeBody(1, nil, [][2]float64{{1, 2}})
	shp := fixtureShapefile(1, point)
	archive := fixtureShapefileZip(t, shp, fixtureShapefileDBF("caf\xe9\xff"))
	if _, err := ImportShapefileZip(t.Context(), db, "default", "points", bytes.NewReader(archive), &ImportOptions{CreateTable: true}); err != nil {
		t.Fatal(err)
	}
	table, err := db.Get("default", "points")
	if err != nil {
		t.Fatal(err)
	}
	name, err := table.ColIndex("name")
	if err != nil || table.Rows[0][name] != "caf\uFFFD\uFFFD" {
		t.Fatalf("DBF text: %v, %v", table.Rows, err)
	}
}

func TestReadShapefileRejectsTruncatedRecords(t *testing.T) {
	point := fixtureShapeBody(1, nil, [][2]float64{{1, 2}})
	shp := fixtureShapefile(1, point, point)
	badCounts := fixtureShapeBody(8, nil, [][2]float64{{1, 2}})
	binary.LittleEndian.PutUint32(badCounts[36:40], ^uint32(0))
	for _, input := range [][]byte{
		shp[:99], shp[:107], shp[:len(shp)-1], fixtureShapefile(8, badCounts),
	} {
		features, err := readShapefileFeatures(t.Context(), bytes.NewReader(input), nil, false)
		if err == nil || features != nil {
			t.Fatalf("malformed shapefile returned features %v, err %v", features, err)
		}
	}
	dbf := fixtureShapefileDBF("one", "two")
	dbf[48] = 255 // The field does not fit in the DBF record.
	if features, err := readShapefileFeatures(t.Context(), bytes.NewReader(shp), bytes.NewReader(dbf), false); err == nil || features != nil {
		t.Fatalf("malformed DBF returned features %v, err %v", features, err)
	}
}

func fixtureShapeBody(kind uint32, parts []uint32, points [][2]float64) []byte {
	b := binary.LittleEndian.AppendUint32(nil, kind)
	if kind == 0 {
		return b
	}
	if kind != 1 && kind != 11 && kind != 21 {
		b = append(b, make([]byte, 32)...)
		if kind != 8 && kind != 18 && kind != 28 {
			b = binary.LittleEndian.AppendUint32(b, uint32(len(parts)))
		}
		b = binary.LittleEndian.AppendUint32(b, uint32(len(points)))
		for _, part := range parts {
			b = binary.LittleEndian.AppendUint32(b, part)
		}
		if kind == 31 {
			for range parts {
				b = binary.LittleEndian.AppendUint32(b, 0) // Triangle strip.
			}
		}
	}
	b, _ = binary.Append(b, binary.LittleEndian, points)
	if kind == 11 || kind == 21 {
		b = append(b, make([]byte, 8)...)
	}
	if kind == 11 {
		b = append(b, make([]byte, 8)...)
	}
	if kind >= 13 && kind != 21 {
		b = append(b, make([]byte, 16+len(points)*8)...)
	}
	return b
}

func fixtureShapefile(kind uint32, records ...[]byte) []byte {
	b := make([]byte, 100)
	binary.BigEndian.PutUint32(b[:4], 9994)
	binary.LittleEndian.PutUint32(b[28:32], 1000)
	binary.LittleEndian.PutUint32(b[32:36], kind)
	for i, data := range records {
		b = binary.BigEndian.AppendUint32(b, uint32(i+1))
		b = binary.BigEndian.AppendUint32(b, uint32(len(data)/2))
		b = append(b, data...)
	}
	binary.BigEndian.PutUint32(b[24:28], uint32(len(b)/2))
	return b
}

func fixtureShapefileDBF(names ...string) []byte {
	const width = 32
	b := make([]byte, 65)
	b[0] = 3
	binary.LittleEndian.PutUint32(b[4:8], uint32(len(names)))
	binary.LittleEndian.PutUint16(b[8:10], uint16(len(b)))
	binary.LittleEndian.PutUint16(b[10:12], width+1)
	copy(b[32:], "name")
	b[43], b[48], b[64] = 'C', width, 0x0d
	for _, name := range names {
		b = append(b, ' ')
		b = append(b, name...)
		b = append(b, strings.Repeat(" ", width-len(name))...)
	}
	return append(b, 0x1a)
}

func fixtureShapefileZip(t *testing.T, shp, dbf []byte) []byte {
	t.Helper()
	var archive bytes.Buffer
	zipWriter := zip.NewWriter(&archive)
	for _, file := range []struct {
		name string
		data []byte
	}{{"nested/places.shp", shp}, {"nested/places.dbf", dbf}} {
		if file.data == nil {
			continue
		}
		writer, err := zipWriter.Create(file.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(file.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := zipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	return archive.Bytes()
}
