//go:build !js && !wasm && !baremetal

package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestMBTilesArchiveSQL(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	const archive = "'../mbfile/testdata/flat.mbtiles'"
	// XYZ 4/2/12 maps to TMS 4/2/3.
	rs := execSQL(t, db, "SELECT MBTILES_TILE("+archive+", 4, 2, 12) AS tile, MBTILES_TILE("+archive+", 4, 15, 15) AS missing")
	if data, ok := rs.Rows[0]["tile"].([]byte); !ok || string(data) != "0023" || rs.Rows[0]["missing"] != nil {
		t.Fatalf("point lookup: %v", rs.Rows)
	}
	rs = execSQL(t, db, "SELECT * FROM MBTILES_METADATA("+archive+")")
	if len(rs.Rows) != 1 || rs.Rows[0]["name"] != "format" || rs.Rows[0]["value"] != "png" {
		t.Fatalf("metadata: %v", rs.Rows)
	}
	rs = execSQL(t, db, "SELECT * FROM MBTILES_TILES("+archive+", 0, 0)")
	if len(rs.Rows) != 1 || rs.Rows[0]["zoom_level"] != 0 || rs.Rows[0]["tile_size"] != 1 {
		t.Fatalf("zoom filter: %v", rs.Rows)
	}
}

func TestMBTilesTileRowsLimit(t *testing.T) {
	const path = "../mbfile/testdata/flat.mbtiles"
	ctx := t.Context()
	wantCols := []string{"zoom_level", "tile_column", "tile_row", "tile_size", "tile_sha256", "tile_data"}
	rs, err := mbtilesTileRows(ctx, path, []int{4}, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 100 || !slices.Equal(rs.Cols, wantCols) {
		t.Fatalf("exact limit: %d rows, columns %v", len(rs.Rows), rs.Cols)
	}
	for _, row := range rs.Rows {
		data := row["tile_data"].([]byte)
		if row["tile_size"] != len(data) || row["tile_sha256"] != fmt.Sprintf("%x", sha256.Sum256(data)) {
			t.Fatalf("invalid size or checksum at %v/%v", row["tile_column"], row["tile_row"])
		}
	}
	rs, err = mbtilesTileRows(ctx, path, nil, 100)
	if rs != nil || err == nil || !strings.Contains(err.Error(), "result exceeds 100 tiles") {
		t.Fatalf("expected a limit error without partial results, got %v", err)
	}
	rs, err = mbtilesTileRows(ctx, path, []int{1}, 100)
	if err != nil || len(rs.Rows) != 0 || !slices.Equal(rs.Cols, wantCols) {
		t.Fatalf("empty zoom: result=%v err=%v", rs, err)
	}
}

func TestMBTilesTilesOwnedRows(t *testing.T) {
	fn := MBTilesTilesTableFunc{}
	args := []Expr{&Literal{Val: "../mbfile/testdata/normalized.mbtiles"}}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if rs, err := fn.Execute(cancelled, args, ExecEnv{}, nil); rs != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation without partial results, got %v", err)
	}
	rs, err := fn.Execute(t.Context(), args, ExecEnv{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.Rows) != 256 {
		t.Fatalf("expected 256 tiles, got %d", len(rs.Rows))
	}
	// The map references one shared image at 255 coordinates. Each row
	// must retain its own payload after the source handle is closed.
	n := 0
	for _, row := range rs.Rows {
		data := row["tile_data"].([]byte)
		if row["tile_column"] == 15 && row["tile_row"] == 15 {
			if len(data) != 1025 {
				t.Fatalf("overflow payload has %d bytes", len(data))
			}
			continue
		}
		if !bytes.Equal(data, []byte{0, 255}) {
			t.Fatal("returned tiles share a mutable buffer")
		}
		data[0]++
		n++
	}
	if n != 255 {
		t.Fatalf("got %d shared-image coordinates", n)
	}
}

// Exercise the table function itself, including archive open and row ownership.
func BenchmarkMBTilesTiles(b *testing.B) {
	for _, tc := range []struct {
		name, path string
		want       int
	}{
		{"Flat", "../mbfile/testdata/flat.mbtiles", 101},
		{"Normalized", "../mbfile/testdata/normalized.mbtiles", 256},
	} {
		b.Run(tc.name, func(b *testing.B) {
			f := MBTilesTilesTableFunc{}
			args := []Expr{&Literal{Val: tc.path}}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				rs, err := f.Execute(ctx, args, ExecEnv{}, nil)
				if err != nil {
					b.Fatal(err)
				}
				if got := len(rs.Rows); got != tc.want {
					b.Fatalf("got %d tiles, want %d", got, tc.want)
				}
			}
		})
	}
}
