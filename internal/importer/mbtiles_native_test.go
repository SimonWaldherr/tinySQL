//go:build !js && !wasm && !baremetal

package importer

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestMBTilesArchiveReader(t *testing.T) {
	const path = "../mbfile/testdata/flat.mbtiles"
	ctx := t.Context()
	db := storage.NewDB()
	defer db.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	opts := &ImportOptions{CreateTable: true, BatchSize: 7, MaxInputBytes: int64(len(data)) - 1}
	if _, err := ImportMBTiles(ctx, db, "default", "tiles", path, opts); !errors.Is(err, ErrInputTooLarge) {
		t.Fatalf("file size limit: %v", err)
	}
	if _, err := ImportMBTilesReader(ctx, db, "default", "tiles", bytes.NewReader(data), opts); !errors.Is(err, ErrInputTooLarge) {
		t.Fatalf("stream size limit: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ImportMBTilesReader(cancelled, db, "default", "tiles", bytes.NewReader(data), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled stream: %v", err)
	}

	opts.MaxInputBytes++
	res, err := ImportMBTilesReader(ctx, db, "default", "tiles", bytes.NewReader(data), opts)
	if err != nil || res.RowsInserted != 101 {
		t.Fatalf("import: %+v, %v", res, err)
	}
	tiles, err := db.Get("default", "tiles")
	if err != nil {
		t.Fatal(err)
	}
	overflow := 0
	for _, row := range tiles.Rows {
		b := row[3].([]byte)
		if row[4] != len(b) || row[5] != checksumBytes(b) {
			t.Fatalf("tile size or hash changed across batches at %v", row[:3])
		}
		if len(b) == 4609 {
			overflow++
			if row[6] != nil || !bytes.Equal(b, make([]byte, len(b))) {
				t.Fatal("unexpected preview or payload for overflow tile")
			}
		}
	}
	if overflow != 1 || len(tiles.Rows) != 101 {
		t.Fatalf("got %d overflow tiles in %d rows", overflow, len(tiles.Rows))
	}
}

func TestMBTilesArchiveZoomLimit(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	opts := &OpenMBTilesOptions{Zooms: []int{4, 4}, WithoutTileData: true, MaxTiles: 100}
	res, err := OpenMBTiles(t.Context(), db, "default", "../mbfile/testdata/flat.mbtiles", opts)
	if err != nil || res.Truncated || res.TilesExposed != 100 || res.MinZoom != 4 || res.MaxZoom != 4 || res.MetadataExposed != 1 {
		t.Fatalf("exact limit: %+v, %v", res, err)
	}
	res, err = OpenMBTiles(t.Context(), db, "default", "../mbfile/testdata/normalized.mbtiles", opts)
	if err != nil || !res.Truncated || res.TilesExposed != 100 || res.MetadataExposed != 0 {
		t.Fatalf("partial scan: %+v, %v", res, err)
	}
	tiles, err := db.Get("default", "tiles")
	if err != nil || len(tiles.Rows) != 100 || len(tiles.Rows[0]) != 5 {
		t.Fatalf("expected 100 rows without payloads, err=%v", err)
	}
}

func TestMBTilesArchiveRejectsUncommittedSidecars(t *testing.T) {
	data, err := os.ReadFile("../mbfile/testdata/flat.mbtiles")
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"-wal", "-journal"} {
		path := filepath.Join(t.TempDir(), "unfinalized.mbtiles")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path+suffix, []byte{1}, 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadMBTilesMetadata(t.Context(), path); err == nil {
			t.Fatalf("ignored nonempty %s", suffix)
		}
	}
}

func TestOpenMBTilesReadOnly(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	opts := &OpenMBTilesOptions{ReadOnly: true, TilesTable: "base", Zooms: []int{4}}
	const path = "../mbfile/testdata/flat.mbtiles"
	if _, err := OpenMBTiles(t.Context(), db, "default", path, opts); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"base", "base_metadata"} {
		if err := db.Drop("default", name); !errors.Is(err, storage.ErrReadOnlyStorage) {
			t.Fatalf("drop %s: %v", name, err)
		}
		if err := truncateTable(t.Context(), db, "default", name); !errors.Is(err, storage.ErrReadOnlyStorage) {
			t.Fatalf("truncate %s: %v", name, err)
		}
	}
	if _, err := OpenMBTiles(t.Context(), db, "default", path, opts); !errors.Is(err, storage.ErrReadOnlyStorage) {
		t.Fatalf("replace: %v", err)
	}
	if err := db.Put("default", storage.NewTable("notes", []storage.Column{{Name: "note", Type: storage.TextType}}, false)); err != nil {
		t.Fatal(err)
	}
}
