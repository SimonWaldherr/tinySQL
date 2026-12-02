//go:build sqliteimport && !js && !wasm && !baremetal

package importer

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func TestSparseNormalizedTileRange(t *testing.T) {
	source := filepath.Join(t.TempDir(), "sparse.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata VALUES('name','sparse'),('format','png');
		CREATE TABLE map(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT);
		CREATE TABLE images(tile_id TEXT, tile_data BLOB);
		INSERT INTO images VALUES('shared',X'010203'), ('empty',X'');
		INSERT INTO map VALUES (30,0,5,'shared'),(30,0,6,'shared'),
			(30,536870912,4,'shared'),(30,536870912,5,'empty'),
			(30,1073741823,5,'shared');
	`)
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("create source: %v, close: %v", err, closeErr)
	}
	ctx := t.Context()
	artifact := filepath.Join(t.TempDir(), "sparse.ttiles")
	if _, err := ImportMBTilesArtifact(ctx, source, artifact, &MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized, MaxMemoryBytes: 16 << 20}); err != nil {
		t.Fatal(err)
	}
	r, err := OpenMBTilesReader(ctx, artifact, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	var xs []int
	var payloads [][]byte
	if err := r.ScanTileRange(ctx, 30, 0, 1<<30-1, 5, 5, func(z, x, y int, data []byte) bool {
		want := []byte{}
		if x == 0 || x == 1<<30-1 {
			want = []byte{1, 2, 3}
		}
		if z != 30 || y != 5 || !bytes.Equal(data, want) {
			t.Fatalf("unexpected tile %d/%d/%d with data %v", z, x, y, data)
		}
		xs = append(xs, x)
		payloads = append(payloads, data)
		return true
	}); err != nil || !slices.Equal(xs, []int{0, 1 << 29, 1<<30 - 1}) {
		t.Fatalf("range: x=%v, err=%v", xs, err)
	}
	payloads[0][0] = 99
	if !bytes.Equal(payloads[2], []byte{1, 2, 3}) {
		t.Fatal("tiles that reference the same image must have independent payloads")
	}
	if err := r.ScanTileRange(ctx, 30, 0, 1<<30-1, 7, 9, func(_, _, _ int, _ []byte) bool {
		t.Error("empty range returned a tile")
		return false
	}); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkSparseTileRangeSQLite(b *testing.B) {
	payload := bytes.Repeat([]byte{123}, 900)
	fixture := sparseTileRangeBenchmarkFixture(payload)
	db, err := sql.Open("sqlite", filepath.Join(b.TempDir(), "sparse.mbtiles"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata VALUES('name','sparse'),('format','png');
		CREATE TABLE tiles(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB,
			PRIMARY KEY(zoom_level, tile_column, tile_row)) WITHOUT ROWID;
	`); err != nil {
		b.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	for _, tile := range fixture {
		if _, err := tx.Exec("INSERT INTO tiles VALUES(?,?,?,?)", tile.Z, tile.X, tile.Y, tile.Data); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	stmt, err := db.Prepare(`
		SELECT tile_data FROM tiles WHERE zoom_level=? AND tile_column BETWEEN ? AND ?
		AND tile_row BETWEEN ? AND ? ORDER BY tile_column, tile_row
	`)
	if err != nil {
		b.Fatal(err)
	}
	defer stmt.Close()
	b.ReportAllocs()
	for b.Loop() {
		rows, err := stmt.QueryContext(b.Context(), 12, 0, 4095, 10, 11)
		if err != nil {
			b.Fatal(err)
		}
		count := 0
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil || !bytes.Equal(data, payload) {
				_ = rows.Close()
				b.Fatalf("payload does not match (%d bytes), err=%v", len(data), err)
			}
			count++
		}
		if err := rows.Err(); err != nil || count != 64 {
			b.Fatalf("range: count=%d, err=%v", count, err)
		}
	}
}

func BenchmarkNormalizedTilePoint(b *testing.B) {
	const zoom, columns, rows, imageCount = 8, 64, 4096, 512
	source := filepath.Join(b.TempDir(), "normalized.mbtiles")
	db, err := sql.Open("sqlite", source)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`
		CREATE TABLE metadata(name TEXT, value TEXT);
		INSERT INTO metadata VALUES('name','normalized'),('format','png');
		CREATE TABLE map(zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_id TEXT,
			PRIMARY KEY(zoom_level, tile_column, tile_row)) WITHOUT ROWID;
		CREATE TABLE images(tile_id TEXT PRIMARY KEY, tile_data BLOB) WITHOUT ROWID;
	`); err != nil {
		b.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	ids, payloads := make([]string, imageCount), make([][]byte, imageCount)
	for i := range imageCount {
		ids[i] = fmt.Sprintf("%032x", i)
		size := 900
		if i%8 == 0 {
			size = 9_000
		}
		payloads[i] = bytes.Repeat([]byte{byte(i), byte(i >> 8)}, size/2)
		if _, err := tx.Exec("INSERT INTO images VALUES (?,?)", ids[i], payloads[i]); err != nil {
			b.Fatal(err)
		}
	}
	for i := range rows {
		if _, err := tx.Exec("INSERT INTO map VALUES (?,?,?,?)", zoom, i/columns, i%columns, ids[i%imageCount]); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}
	ctx := b.Context()
	b.Run("tinySQL", func(b *testing.B) {
		artifact := filepath.Join(b.TempDir(), "normalized.ttiles")
		if _, err := ImportMBTilesArtifact(ctx, source, artifact, &MBTilesArtifactOptions{Schema: MBTilesSchemaNormalized}); err != nil {
			b.Fatal(err)
		}
		reader, err := OpenMBTilesReader(ctx, artifact, 4<<20)
		if err != nil {
			b.Fatal(err)
		}
		defer reader.Close()
		b.ReportAllocs()
		for i := 0; b.Loop(); i = (i + 73) % rows {
			data, found, err := reader.LookupTile(ctx, zoom, i/columns, i%columns)
			if err != nil || !found || !bytes.Equal(data, payloads[i%imageCount]) {
				b.Fatalf("tile %d: found=%v, error=%v", i, found, err)
			}
		}
	})
	b.Run("SQLite", func(b *testing.B) {
		db, err := sql.Open("sqlite", "file:"+source+"?mode=ro&immutable=1")
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()
		stmt, err := db.Prepare(`SELECT tile_data FROM map JOIN images USING(tile_id)
			WHERE zoom_level=? AND tile_column=? AND tile_row=?`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		b.ReportAllocs()
		for i := 0; b.Loop(); i = (i + 73) % rows {
			var data []byte
			err := stmt.QueryRowContext(ctx, zoom, i/columns, i%columns).Scan(&data)
			if err != nil || !bytes.Equal(data, payloads[i%imageCount]) {
				b.Fatalf("tile %d: error=%v", i, err)
			}
		}
	})
}
