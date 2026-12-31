//go:build sqliteimport && !js && !wasm && !baremetal

package importer

import (
	"database/sql"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestGeoPackageWithoutFeatureTables(t *testing.T) {
	path := createGeoPackageFixture(t)
	writer, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = writer.ExecContext(t.Context(), `
		DROP TABLE gpkg_geometry_columns;
		CREATE TABLE labels(fid INTEGER PRIMARY KEY, label TEXT);
		INSERT INTO gpkg_contents(table_name,data_type) VALUES ('labels','attributes')`)
	closeErr := writer.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("fixture: %v, close: %v", err, closeErr)
	}
	src, err := openNativeGeoPackage(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	info, err := inspectGeoPackageDB(t.Context(), src)
	if err != nil || len(info.Layers) != 0 {
		t.Fatalf("expected empty feature catalog, got %+v: %v", info, err)
	}
}

// Exercise both readers on the same freshly generated file. Large overflow
// values, keys past 32 bits and older rows lacking newly added columns check
// different SQLite record layouts without relying on the checked-in sample.
func TestGeoPackageReaderParity(t *testing.T) {
	ctx := t.Context()
	path := createGeoPackageFixture(t, gpkgFixtureLayer{name: "places", srid: 4326, x: 14, y: 48})
	writer, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = writer.ExecContext(ctx, `
		ALTER TABLE places ADD COLUMN observed DATETIME DEFAULT '2025-01-02T03:04:05.001Z';
		ALTER TABLE places ADD COLUMN payload BLOB;
		WITH RECURSIVE seq(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM seq WHERE id < 75)
		INSERT INTO places(fid,name,active,geom,observed,payload)
		SELECT id+4294967296,'value',id%2,(SELECT geom FROM places WHERE fid=1),
		       '2025-01-02T03:04:05.000Z',zeroblob(4500) FROM seq`)
	closeErr := writer.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("fixture: %v, close: %v", err, closeErr)
	}
	native, err := openNativeGeoPackage(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()
	driver, err := openGeoPackage(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer driver.Close()
	if _, ok := driver.(sqlGeoPackage); !ok {
		t.Fatal("missing comparison driver")
	}

	type results struct {
		Info   *GeoPackageInfo
		Result *ImportResult
		Rows   [][]any
	}
	read := func(source geoPackageSource) results {
		t.Helper()
		db := storage.NewDB()
		defer db.Close()
		info, err := inspectGeoPackageDB(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		opts := &ImportOptions{BatchSize: 7, GeoPackageGeometryMode: "native", CreateTable: true}
		result, err := importGeoPackageLayer(ctx, db, "default", "items", source, info, info.Layers[0], opts)
		if err != nil {
			t.Fatal(err)
		}
		table, err := db.Get("default", "items")
		if err != nil || len(table.Rows) != 76 {
			t.Fatalf("read fixture: %v", err)
		}
		return results{Info: info, Result: result, Rows: table.Rows}
	}
	got, want := read(native), read(driver)
	if !reflect.DeepEqual(got.Info, want.Info) || !reflect.DeepEqual(got.Result, want.Result) {
		t.Fatalf("metadata mismatch: %+v vs %+v", got.Info, want.Info)
	}
	for i, row := range got.Rows {
		for j, value := range row {
			if !reflect.DeepEqual(value, want.Rows[i][j]) {
				t.Fatalf("row %d field %d: %T differs from %T", i, j, value, want.Rows[i][j])
			}
		}
	}
}

// Generate the archive with SQLite, then measure the built-in reader alone.
// Each iteration includes opening the file, validating all geometries and
// loading the feature and metadata tables into a fresh in-memory database.
func BenchmarkNativeGeoPackageImport(b *testing.B) {
	const rows = 4096
	path := benchmarkGeoPackagePoints(b, rows)
	for _, mode := range []string{"gpkg", "geojson"} {
		b.Run(mode, func(b *testing.B) {
			ctx := b.Context()
			opts := &ImportOptions{BatchSize: 1000, CreateTable: true, GeoPackageGeometryMode: mode}
			b.ReportAllocs()
			for b.Loop() {
				source, err := openNativeGeoPackage(ctx, path)
				if err != nil {
					b.Fatal(err)
				}
				info, err := inspectGeoPackageDB(ctx, source)
				if err != nil {
					b.Fatal(err)
				}
				db := storage.NewDB()
				result, err := importGeoPackageLayer(ctx, db, "default", "places", source, info, info.Layers[0], opts)
				_ = source.Close()
				_ = db.Close()
				if err != nil || result.RowsInserted != rows {
					b.Fatalf("import: %+v, %v", result, err)
				}
			}
		})
	}
}
