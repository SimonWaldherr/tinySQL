//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

type nativeMBTiles struct{ *mbfile.Database }

func openNativeMBTiles(ctx context.Context, path string) (mbtilesInput, error) {
	db, err := mbfile.OpenDatabase(ctx, path)
	if err != nil {
		return nil, err
	}
	return nativeMBTiles{db}, nil
}

func (src nativeMBTiles) scan(ctx context.Context, zooms []int, borrow bool, visit func(int, int, int, []byte) error) error {
	if borrow {
		return mbfile.ScanTilesBorrowed(ctx, src.Database, zooms, visit)
	}
	return mbfile.ScanTiles(ctx, src.Database, zooms, visit)
}

func (src nativeMBTiles) metadata(ctx context.Context) ([][]any, error) {
	if !src.HasTable("metadata") {
		return nil, nil
	}
	cols, err := src.Columns("metadata")
	if err != nil {
		return nil, err
	}
	name, value := -1, -1
	for i, col := range cols {
		switch strings.ToLower(col.Name) {
		case "name":
			name = i
		case "value":
			value = i
		}
	}
	if name < 0 || value < 0 {
		return nil, fmt.Errorf("MBTiles metadata requires name and value columns")
	}
	remaining := 4 << 20
	rows := make([][]any, 0)
	err = src.Scan(ctx, "metadata", func(row []any) error {
		if row[name] == nil || row[value] == nil {
			return fmt.Errorf("NULL in MBTiles metadata")
		}
		rows, err = appendMBTilesMetadata(rows, metadataText(row[name]), metadataText(row[value]), &remaining)
		return err
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i][0].(string) < rows[j][0].(string) })
	return rows, nil
}

func metadataText(v any) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	return fmt.Sprint(v)
}
