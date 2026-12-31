//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
	"github.com/SimonWaldherr/tinySQL/internal/storage/pager"
)

func TestMBTilesFlatImportDeduplicatesImages(t *testing.T) {
	large := bytes.Repeat([]byte{27}, 8193)
	small := []byte{2, 4, 8}
	sourceTiles := tileRangeFixture{
		{Z: 2, X: 1, Y: 1, Data: large},
		{Z: 2, X: 0, Y: 0, Data: large},
		{Z: 2, X: 1, Y: 0, Data: small},
		{Z: 2, X: 0, Y: 1, Data: large},
		{Z: 2, X: 2, Y: 0, Data: small},
	}
	source := seedFlatMBTiles(t, sourceTiles)
	root := t.TempDir()
	opts := MBTilesArtifactOptions{BatchSize: 2, MaxMemoryBytes: 16 << 20}
	flat, err := ImportMBTilesArtifact(t.Context(), source, filepath.Join(root, "flat.ttiles"), &opts)
	if err != nil {
		t.Fatal(err)
	}
	opts.Schema = MBTilesSchemaNormalized
	var lastBatch MBTilesProgress
	opts.Progress = func(p MBTilesProgress) {
		if p.Phase == "import" {
			lastBatch = p
		}
	}
	normalized, err := ImportMBTilesArtifact(t.Context(), source, filepath.Join(root, "normalized.ttiles"), &opts)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := normalized.Manifest.IndexConfig["tile_digest_sha256"], flat.Manifest.IndexConfig["tile_digest_sha256"]; got != want {
		t.Fatalf("logical tile digest = %v, want %v", got, want)
	}
	tables := normalized.Manifest.Tables
	if tables[1].Name != "map" || tables[1].Rows != 5 || tables[2].Name != "images" || tables[2].Rows != 2 {
		t.Fatalf("normalized table counts = %+v", tables)
	}
	if normalized.Estimate.ImageRows != 5 || lastBatch.RowsWritten != 5 || lastBatch.BytesRead != 3*8193+2*3 || lastBatch.BytesWritten != 8193+3 {
		t.Fatalf("unexpected estimate or import progress: %+v, %+v", normalized.Estimate, lastBatch)
	}
	reader, err := OpenMBTilesReader(t.Context(), normalized.ArtifactPath, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for _, tile := range sourceTiles {
		got, found, err := reader.LookupTile(t.Context(), tile.Z, tile.X, tile.Y)
		if err != nil || !found || !bytes.Equal(got, tile.Data) {
			t.Fatalf("tile %d/%d/%d: found=%v equal=%v err=%v", tile.Z, tile.X, tile.Y, found, bytes.Equal(got, tile.Data), err)
		}
		got[0] ^= 0xff
	}
}

func TestMBTilesFlatImportNormalizesEmptySource(t *testing.T) {
	source := seedFlatMBTiles(t, nil)
	target := filepath.Join(t.TempDir(), "empty.ttiles")
	result, err := ImportMBTilesArtifact(t.Context(), source, target, &MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized})
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range result.Manifest.Tables {
		if table.Rows != 0 {
			t.Fatalf("unexpected rows in empty table %+v", table)
		}
	}
}

func TestMBTilesFlatImportPageSize(t *testing.T) {
	for _, tt := range []struct {
		name    string
		schema  MBTilesArtifactSchema
		minimum int
		want    uint32
	}{
		{"flat-medium", MBTilesSchemaFlat, 4096, pager.MinPageSize},
		{"normalized-medium", MBTilesSchemaNormalized, 4096, pager.MinPageSize},
		{"normalized-mixed", MBTilesSchemaNormalized, 2048, pager.DefaultPageSize},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := tileRangeFixture{
				{Z: 1, X: 0, Y: 0, Data: bytes.Repeat([]byte{27}, tt.minimum)},
				{Z: 1, X: 1, Y: 0, Data: bytes.Repeat([]byte{98}, 5120)},
			}
			source := seedFlatMBTiles(t, fixture)
			target := filepath.Join(t.TempDir(), "archive.ttiles")
			if _, err := ImportMBTilesArtifact(t.Context(), source, target, &MBTilesArtifactOptions{Schema: tt.schema}); err != nil {
				t.Fatal(err)
			}
			checkTileArtifactPageSize(t, target, tt.want, fixture)
		})
	}
}

func BenchmarkFlatMBTilesToNormalizedArtifact(b *testing.B) {
	const tiles = 2048
	for _, fixture := range []struct {
		name     string
		distinct int
	}{{"shared", 32}, {"distinct", tiles}} {
		b.Run(fixture.name, func(b *testing.B) {
			source := seedFlatMBTiles(b, directTileFixture(tiles, fixture.distinct, 4097))
			sqliteSize := compactSQLiteImageFixtureSize(b, source)
			opts := MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, BatchSize: 128, MaxMemoryBytes: 16 << 20}
			target := filepath.Join(b.TempDir(), "normalized.ttiles")
			var size, images int64
			b.ReportAllocs()
			for b.Loop() {
				result, err := ImportMBTilesArtifact(b.Context(), source, target, &opts)
				if err != nil {
					b.Fatal(err)
				}
				info, err := os.Stat(filepath.Join(target, artifactPageFile))
				if err != nil {
					b.Fatal(err)
				}
				size, images = info.Size(), result.Manifest.Tables[2].Rows
				if err := os.RemoveAll(target); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size), "pager-B")
			b.ReportMetric(float64(sqliteSize), "sqlite-B")
			b.ReportMetric(float64(images), "images")
		})
	}
}

func seedFlatMBTiles(tb testing.TB, fixture tileRangeFixture) string {
	tb.Helper()
	sqlitetest.Require(tb)
	path := filepath.Join(tb.TempDir(), "source.mbtiles")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		tb.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE tiles(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB,
		PRIMARY KEY (zoom_level, tile_column, tile_row)) WITHOUT ROWID`); err != nil {
		tb.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	insert, err := tx.Prepare("INSERT INTO tiles VALUES (?,?,?,?)")
	if err != nil {
		tb.Fatal(err)
	}
	defer insert.Close()
	for _, tile := range fixture {
		if _, err := insert.Exec(tile.Z, tile.X, tile.Y, tile.Data); err != nil {
			tb.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		tb.Fatal(err)
	}
	return path
}

func compactSQLiteImageFixtureSize(b *testing.B, source string) int64 {
	b.Helper()
	path := filepath.Join(b.TempDir(), "normalized.mbtiles")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := db.Exec("ATTACH DATABASE ? AS flat", source); err != nil {
		_ = db.Close()
		b.Fatal(err)
	}
	// The first four fixture bytes are the distinct payload number.
	_, seedErr := db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		CREATE TABLE images(tile_id TEXT PRIMARY KEY, tile_data BLOB) WITHOUT ROWID;
		CREATE TABLE map(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT,
			PRIMARY KEY(zoom_level, tile_column, tile_row)) WITHOUT ROWID;
		INSERT INTO images SELECT DISTINCT hex(substr(tile_data,1,4)),tile_data FROM flat.tiles;
		INSERT INTO map SELECT zoom_level,tile_column,tile_row,hex(substr(tile_data,1,4)) FROM flat.tiles;
		VACUUM;`)
	if closeErr := db.Close(); seedErr != nil || closeErr != nil {
		b.Fatalf("seed normalized SQLite: %v, close: %v", seedErr, closeErr)
	}
	info, err := os.Stat(path)
	if err != nil {
		b.Fatal(err)
	}
	return info.Size()
}
