//go:build !js && !wasm && !baremetal

package importer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// testdata/native.sql documents the fixture. The tests run without a driver,
// sqlite3 executable or a writable source directory.
const nativeGeoPackageFixture = "testdata/native.gpkg"
const townsLayer = `towns "2026"`

func TestGeoPackageCatalogAndBatches(t *testing.T) {
	ctx := t.Context()
	info, err := InspectGeoPackage(ctx, nativeGeoPackageFixture)
	if err != nil {
		t.Fatal(err)
	}
	if info.Version != "1.4.0" || len(info.Layers) != 2 {
		t.Fatalf("catalog: %+v", info)
	}
	projected, towns := info.Layers[0], info.Layers[1]
	if projected.TableName != "projected" || projected.SRID != 25832 || projected.MinX != nil || projected.SRSDefinition != "projected" {
		t.Fatalf("projected layer: %+v", projected)
	}
	if towns.TableName != townsLayer || towns.LastChange != "2025-01-02T03:04:05.000Z" || towns.MinX == nil || *towns.MinX != -123 || towns.MaxY == nil || *towns.MaxY != 48.25 || towns.SRSDefinition != "WKT2" || towns.SRSOrganizationID != 4326 {
		t.Fatalf("towns layer: %+v", towns)
	}
	db := storage.NewDB()
	defer db.Close()
	if _, err := ImportGeoPackage(ctx, db, "default", "items", nativeGeoPackageFixture, nil); err == nil || !strings.Contains(err.Error(), "GeoPackageLayer") {
		t.Fatalf("missing layer selection: %v", err)
	}
	result, err := ImportFile(ctx, db, "default", "items", nativeGeoPackageFixture, &ImportOptions{GeoPackageLayer: townsLayer, BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if result.RowsInserted != 3 || result.RowsSkipped != 0 || result.ColumnTypes[3] != storage.GeometryType {
		t.Fatalf("result: %+v", result)
	}
	table, err := db.Get("default", "items")
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Rows) != 3 {
		t.Fatalf("imported %d rows", len(table.Rows))
	}
	a, b, c := table.Rows[0], table.Rows[1], table.Rows[2]
	if a[0] != int64(42) || a[1] != "München" || a[2] != true || a[5] != float64(42) || b[0] != int64(97) || b[2] != false || b[5] != 12.25 || c[0] != int64(109) || c[3] != nil {
		t.Fatal("typed attributes, rowid or NULL geometry changed")
	}
	if !bytes.Equal(a[4].([]byte), make([]byte, 2048)) || !bytes.Equal(b[4].([]byte), []byte{0x12, 0xab}) {
		t.Fatal("BLOBs changed between batches")
	}
	var coord struct {
		Coordinates []float64 `json:"coordinates"`
	}
	if err := json.Unmarshal(a[3].(json.RawMessage), &coord); err != nil || len(coord.Coordinates) != 2 || coord.Coordinates[0] != 11.5 || coord.Coordinates[1] != 48.25 {
		t.Fatalf("geometry %s: %v", a[3], err)
	}
	meta, err := db.Get("default", "items_metadata")
	if err != nil || len(meta.Rows) == 0 {
		t.Fatalf("metadata: %v", err)
	}
}

func TestGeoPackageReaderModesAndLimits(t *testing.T) {
	ctx := t.Context()
	data, err := os.ReadFile(nativeGeoPackageFixture)
	if err != nil {
		t.Fatal(err)
	}
	db := storage.NewDB()
	defer db.Close()
	opts := &ImportOptions{GeoPackageLayer: "projected", MaxInputBytes: int64(len(data) - 1)}
	if _, err := ImportGeoPackageReader(ctx, db, "default", "source", bytes.NewReader(data), opts); !errors.Is(err, ErrInputTooLarge) {
		t.Fatalf("reader limit: %v", err)
	}
	if _, err := ImportGeoPackage(ctx, db, "default", "source", nativeGeoPackageFixture, opts); !errors.Is(err, ErrInputTooLarge) {
		t.Fatalf("path limit: %v", err)
	}
	opts.MaxInputBytes = int64(len(data))
	for _, mode := range []string{"auto", "native", "wkb"} {
		opts.GeoPackageGeometryMode = mode
		res, err := ImportGeoPackageReader(ctx, db, "default", mode, bytes.NewReader(data), opts)
		if err != nil {
			t.Fatal(err)
		}
		if res.RowsInserted != 1 || res.ColumnTypes[1] != storage.BlobType {
			t.Fatalf("mode %s: %+v", mode, res)
		}
		table, err := db.Get("default", mode)
		if err != nil {
			t.Fatal(err)
		}
		body := table.Rows[0][1].([]byte)
		if mode == "wkb" {
			if len(body) != 21 || body[0] != 1 {
				t.Fatalf("WKB: %x", body)
			}
		} else if len(body) != 29 || string(body[:2]) != "GP" || binary.LittleEndian.Uint32(body[4:]) != 25832 {
			t.Fatalf("GPKG binary: %x", body)
		}
	}
	opts.GeoPackageGeometryMode = "geojson"
	if _, err := ImportGeoPackage(ctx, db, "default", "geo", nativeGeoPackageFixture, opts); err == nil || !strings.Contains(err.Error(), "reproject") {
		t.Fatalf("implicit coordinate conversion: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := InspectGeoPackage(cancelled, nativeGeoPackageFixture); !errors.Is(err, context.Canceled) {
		t.Fatalf("inspect cancelled: %v", err)
	}
	if _, err := ImportGeoPackageReader(cancelled, db, "default", "geo", bytes.NewReader(data), opts); !errors.Is(err, context.Canceled) {
		t.Fatalf("reader cancelled: %v", err)
	}
}

func TestGeoPackageRejectsInconsistentData(t *testing.T) {
	ctx := t.Context()
	data, err := os.ReadFile(nativeGeoPackageFixture)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "bad.gpkg")
	binary.BigEndian.PutUint32(data[68:], 0)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectGeoPackage(ctx, path); err == nil || !strings.Contains(err.Error(), "application_id") {
		t.Fatalf("application id: %v", err)
	}
	binary.BigEndian.PutUint32(data[68:], uint32(geoPackageApplicationID))
	offset := bytes.Index(data, []byte{'G', 'P', 0, 1, 0xe6, 0x10, 0, 0})
	if offset < 0 {
		t.Fatal("missing GeoPackageBinary geometry in fixture")
	}
	binary.LittleEndian.PutUint32(data[offset+4:], 3857)
	db := storage.NewDB()
	defer db.Close()
	opts := &ImportOptions{GeoPackageLayer: townsLayer}
	res, err := ImportGeoPackageReader(ctx, db, "default", "loose", bytes.NewReader(data), opts)
	if err != nil || res.RowsInserted != 2 || res.RowsSkipped != 1 || len(res.Errors) != 1 || !strings.Contains(res.Errors[0], "SRID") {
		t.Fatalf("tolerant import: %+v, %v", res, err)
	}
	opts.StrictTypes = true
	if _, err := ImportGeoPackageReader(ctx, db, "default", "strict", bytes.NewReader(data), opts); err == nil || !strings.Contains(err.Error(), "SRID") {
		t.Fatalf("strict import: %v", err)
	}
}
