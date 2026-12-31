//go:build sqliteimport && !js && !wasm && !baremetal

package tileartifact

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/sqlitetest"
)

func TestMBTilesArtifactFlatRoundTripAndRejectsCorruption(t *testing.T) {
	sqlitetest.Require(t)
	source := filepath.Join(t.TempDir(), "source #50%.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE metadata (name TEXT, value TEXT);
CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB);`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO metadata VALUES ('name','fixture'),('format','pbf'),('minzoom','1'),('maxzoom','2')`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tile := range []struct {
		z, x, y int
		data    []byte
	}{
		{1, 0, 0, []byte{0, 1, 2}}, {1, 1, 1, []byte{3, 4}}, {2, 2, 1, bytes.Repeat([]byte{7}, 8193)},
	} {
		if _, err := db.Exec(`INSERT INTO tiles VALUES (?,?,?,?)`, tile.z, tile.x, tile.y, tile.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	artifact := filepath.Join(t.TempDir(), "dataset.tinysql")
	result, err := ImportMBTilesArtifact(context.Background(), source, artifact, &MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, BatchSize: 2, MaxMemoryBytes: 32 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if result.Manifest.Schema != MBTilesSchemaNormalized || result.Manifest.Tables[1].Rows != 3 {
		t.Fatalf("unexpected manifest: %#v", result.Manifest)
	}
	if _, err := os.Stat(filepath.Join(artifact, "COMPLETE")); err != nil {
		t.Fatalf("completion marker: %v", err)
	}
	opened, manifest, err := OpenMBTilesArtifact(context.Background(), artifact, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Schema != MBTilesSchemaNormalized {
		t.Fatalf("opened schema %q", manifest.Schema)
	}
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenMBTilesReader(context.Background(), artifact, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, found, err := reader.LookupTile(context.Background(), 1, 1, 1)
	if err != nil || !found || !bytes.Equal(data, []byte{3, 4}) {
		t.Fatalf("point lookup: found=%v data=%v err=%v", found, data, err)
	}
	callbackData := []byte(nil)
	found, err = reader.LookupTileFunc(context.Background(), 1, 1, 1, func(tile []byte) error {
		callbackData = tile
		return nil
	})
	if err != nil || !found || !bytes.Equal(callbackData, []byte{3, 4}) {
		t.Fatalf("callback point lookup: found=%v data=%v err=%v", found, callbackData, err)
	}
	// The callback receives a decoded caller-owned BLOB, never a mutable page
	// cache slice. Mutating it cannot alter the next lookup.
	callbackData[0] = 99
	data, found, err = reader.LookupTile(context.Background(), 1, 1, 1)
	if err != nil || !found || !bytes.Equal(data, []byte{3, 4}) {
		t.Fatalf("callback payload mutated a later lookup: found=%v data=%v err=%v", found, data, err)
	}
	var ranged int
	if err := reader.ScanTileRange(context.Background(), 1, 0, 1, 0, 1, func(_, _, _ int, _ []byte) bool { ranged++; return true }); err != nil {
		t.Fatal(err)
	}
	if ranged != 2 {
		t.Fatalf("spatial lookup returned %d tiles", ranged)
	}

	data, err = os.ReadFile(filepath.Join(artifact, "database", "tinysql.pages"))
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(filepath.Join(artifact, "database", "tinysql.pages"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateMBTilesArtifact(context.Background(), artifact); err == nil {
		t.Fatal("corrupted artifact validated")
	}
}

func TestMBTilesArtifactResourceFailureLeavesNoTarget(t *testing.T) {
	sqlitetest.Require(t)
	source := filepath.Join(t.TempDir(), "source.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB); INSERT INTO tiles VALUES (0,0,0,zeroblob(4096));`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	target := filepath.Join(t.TempDir(), "dataset.tinysql")
	if _, err := ImportMBTilesArtifact(context.Background(), source, target, &MBTilesArtifactOptions{BatchSize: 1, MaxMemoryBytes: 512}); err == nil {
		t.Fatal("resource failure unexpectedly succeeded")
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("failed import left target: %v", err)
	}
}

func TestMBTilesArtifactParallelReadersAcrossRestarts(t *testing.T) {
	sqlitetest.Require(t)
	source := filepath.Join(t.TempDir(), "source.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE metadata (name TEXT, value TEXT); CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB); INSERT INTO metadata VALUES ('name','parallel');`); err != nil {
		t.Fatal(err)
	}
	for z := 0; z <= 3; z++ {
		limit := 1 << z
		for x := 0; x < limit; x++ {
			for y := 0; y < limit; y++ {
				if _, err := db.Exec(`INSERT INTO tiles VALUES (?,?,?,?)`, z, x, y, []byte{byte(z), byte(x), byte(y)}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	_ = db.Close()
	artifact := filepath.Join(t.TempDir(), "dataset.tinysql")
	if _, err := ImportMBTilesArtifact(context.Background(), source, artifact, &MBTilesArtifactOptions{Schema: MBTilesSchemaFlat, BatchSize: 3, MaxMemoryBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	for restart := 0; restart < 3; restart++ {
		for _, readers := range []int{1, 4, 8} {
			var wg sync.WaitGroup
			errs := make(chan error, readers)
			for worker := 0; worker < readers; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					reader, err := OpenMBTilesReader(context.Background(), artifact, 4<<20)
					if err != nil {
						errs <- err
						return
					}
					defer reader.Close()
					for i := 0; i < 100; i++ {
						z := (worker + i) % 4
						limit := 1 << z
						x, y := (worker+i*3)%limit, (worker+i*5)%limit
						data, found, lookupErr := reader.LookupTile(context.Background(), z, x, y)
						if lookupErr != nil || !found || len(data) != 3 || data[0] != byte(z) || data[1] != byte(x) || data[2] != byte(y) {
							errs <- fmt.Errorf("worker %d point z/x/y=%d/%d/%d found=%v data=%v err=%v", worker, z, x, y, found, data, lookupErr)
							return
						}
					}
					count := 0
					if err := reader.ScanTileRange(context.Background(), 2, 0, 3, 0, 3, func(_, _, _ int, _ []byte) bool { count++; return true }); err != nil || count != 16 {
						errs <- fmt.Errorf("worker %d range count=%d err=%v", worker, count, err)
					}
				}(worker)
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
		}
	}
}

func TestMBTilesArtifactNormalizedSourcePreservesSharedImages(t *testing.T) {
	sqlitetest.Require(t)
	source := filepath.Join(t.TempDir(), "normalized.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	shared := bytes.Repeat([]byte{1, 2, 3}, 3000)
	distinct := bytes.Repeat([]byte{4, 5, 6}, 300)
	sharedID := strings.Repeat("Kärtchen", 24)
	if _, err := db.Exec(`
CREATE TABLE metadata(name TEXT,value TEXT);
CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id TEXT);
CREATE TABLE images(tile_id TEXT PRIMARY KEY,tile_data BLOB);
INSERT INTO metadata VALUES('format','pbf');`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO images VALUES(?,?),('distinct',?)", sharedID, shared, distinct); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO map VALUES(2,2,0,?),(2,0,0,?),(2,1,0,'distinct')", sharedID, sharedID); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	for _, schema := range []MBTilesArtifactSchema{MBTilesSchemaNormalized, MBTilesSchemaFlat} {
		t.Run(string(schema), func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "dataset.tinysql")
			result, err := ImportMBTilesArtifact(t.Context(), source, target, &MBTilesArtifactOptions{Schema: schema, BatchSize: 1, MaxMemoryBytes: 16 << 20})
			if err != nil {
				t.Fatal(err)
			}
			if result.Manifest.Tables[1].Rows != 3 || schema == MBTilesSchemaNormalized && result.Manifest.Tables[2].Rows != 2 {
				t.Fatalf("shared image counts not preserved: %#v", result.Manifest.Tables)
			}
			reader, err := OpenMBTilesReader(t.Context(), target, 4<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			for x, want := range [][]byte{shared, distinct, shared} {
				data, found, err := reader.LookupTile(t.Context(), 2, x, 0)
				if err != nil || !found || !bytes.Equal(data, want) {
					t.Fatalf("normalized source lookup x=%d: length=%d found=%v err=%v", x, len(data), found, err)
				}
			}
		})
	}
}

func BenchmarkValidateNormalizedMBTilesArtifact(b *testing.B) {
	sqlitetest.Require(b)
	dir := b.TempDir()
	source := filepath.Join(dir, "source.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		b.Fatal(err)
	}
	// Give every coordinate its own image ID to keep the large image-table
	// audit independent of deduplication in the flat-source converter.
	_, seedErr := db.Exec(`
CREATE TABLE map(zoom_level INTEGER,tile_column INTEGER,tile_row INTEGER,tile_id TEXT);
CREATE TABLE images(tile_id TEXT PRIMARY KEY,tile_data BLOB);
WITH RECURSIVE seq(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM seq WHERE i<8191)
INSERT INTO map SELECT 8,i/256,i%256,printf('%04d',i) FROM seq;
INSERT INTO images SELECT tile_id,zeroblob(CASE WHEN (tile_column*256+tile_row)%5=0 THEN 9000 ELSE 900 END)
FROM map;`)
	closeErr := db.Close()
	if seedErr != nil {
		b.Fatal(seedErr)
	}
	if closeErr != nil {
		b.Fatal(closeErr)
	}
	artifact := filepath.Join(dir, "validation.ttiles")
	opts := MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, MaxMemoryBytes: 32 << 20}
	if _, err := ImportMBTilesArtifact(b.Context(), source, artifact, &opts); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := validateArtifact(b.Context(), artifact, auditPrivateBuild); err != nil {
			b.Fatal(err)
		}
	}
}
