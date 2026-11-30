//go:build !js && !wasm && !baremetal

package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	tiles "github.com/SimonWaldherr/tinySQL/tiles"
)

type scanFixture []tiles.Tile

func (s scanFixture) Info(context.Context) (tiles.SourceInfo, error) {
	info := tiles.SourceInfo{Name: "scan fixture", TileCount: int64(len(s))}
	for _, tile := range s {
		size := int64(len(tile.Data))
		info.TileBytes += size
		info.MaxTileBytes = max(info.MaxTileBytes, size)
	}
	return info, nil
}

func (s scanFixture) ScanTiles(_ context.Context, visit func(tiles.Tile) error) error {
	for _, tile := range s {
		if err := visit(tile); err != nil {
			return err
		}
	}
	return nil
}

type scanFailWriter struct{}

func (scanFailWriter) Write([]byte) (int, error) { return 0, errors.New("output closed") }

func TestScanStreamsArtifactRectangle(t *testing.T) {
	artifact := filepath.Join(t.TempDir(), "scan.ttiles")
	fixture := scanFixture{
		{Key: tiles.Key{Z: 8, X: 2, Y: 6}, Data: []byte("4567")},
		{Key: tiles.Key{Z: 8, X: 1, Y: 3}, Data: []byte("outside")},
		{Key: tiles.Key{Z: 8, X: 1, Y: 4}, Data: []byte("123")},
		{Key: tiles.Key{Z: 7, X: 1, Y: 4}, Data: []byte("other zoom")},
		{Key: tiles.Key{Z: 8, X: 1, Y: 6}, Data: []byte("1")},
	}
	if _, err := tiles.ImportTiles(t.Context(), fixture, artifact, nil); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	args := []string{"scan", "-max-memory", "2097152", artifact, "8", "1", "4", "2", "6"}
	want := "{\"z\":8,\"x\":1,\"y\":4,\"bytes\":3}\n" +
		"{\"z\":8,\"x\":1,\"y\":6,\"bytes\":1}\n" +
		"{\"z\":8,\"x\":2,\"y\":6,\"bytes\":4}\n"
	if code := run(args, &stdout, &stderr); code != 0 || stdout.String() != want || stderr.Len() != 0 {
		t.Fatalf("scan code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	stdout.Reset()
	if code := run([]string{"scan", artifact, "8", "3", "4", "3", "6"}, &stdout, &stderr); code != 0 || stdout.Len() != 0 || stderr.Len() != 0 {
		t.Fatalf("empty scan code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
	if code := run(args, scanFailWriter{}, &stderr); code != 1 || !strings.Contains(stderr.String(), "output closed") {
		t.Fatalf("failed scan write code=%d stderr=%q", code, stderr.String())
	}
}

func TestScanRejectsInvalidCoordinatesBeforeOpeningArtifact(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"scan", "missing.ttiles", "8", "x", "1", "2", "3"}, "coordinates must be integers"},
		{[]string{"scan", "missing.ttiles", "8", "3", "1", "2", "3"}, "invalid range"},
		{[]string{"scan", "missing.ttiles", "8", "1", "1", "256", "3"}, "invalid TMS coordinate"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != 2 || stdout.Len() != 0 || !strings.Contains(stderr.String(), tc.want) {
			t.Fatalf("scan %v code=%d stdout=%q stderr=%q", tc.args, code, stdout.String(), stderr.String())
		}
	}
}
