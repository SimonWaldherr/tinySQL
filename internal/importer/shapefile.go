//go:build shapefile

package importer

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

// ImportShapefile imports a .shp file and its optional .dbf sidecar.
func ImportShapefile(ctx context.Context, db *storage.DB, tenant, tableName, filePath string, opts *ImportOptions) (*ImportResult, error) {
	shape, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("open shapefile: %w", err)
	}
	defer shape.Close()

	var attributes io.Reader
	base := strings.TrimSuffix(filePath, filepath.Ext(filePath))
	dbf, err := os.Open(base + ".dbf")
	if err == nil {
		defer dbf.Close()
		attributes = dbf
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("open shapefile attributes: %w", err)
	}

	features, err := readShapefileFeatures(ctx, shape, attributes, false)
	if err != nil {
		return nil, err
	}
	if len(features) == 0 {
		return nil, fmt.Errorf("no features found in shapefile %s", filepath.Base(filePath))
	}
	return importDecodedGeoFeatures(ctx, db, tenant, tableName, features, opts)
}

// ImportShapefileZip imports the first .shp member and its optional .dbf
// sidecar. A temporary file provides the random access needed by archive/zip.
func ImportShapefileZip(ctx context.Context, db *storage.DB, tenant, tableName string, src io.Reader, opts *ImportOptions) (*ImportResult, error) {
	tmp, err := os.CreateTemp("", "tinysql-shapefile-*.zip")
	if err != nil {
		return nil, fmt.Errorf("create temp shapefile zip: %w", err)
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	size, err := io.Copy(tmp, src)
	if err != nil {
		return nil, fmt.Errorf("write temp shapefile zip: %w", err)
	}
	archive, err := zip.NewReader(tmp, size)
	if err != nil {
		return nil, fmt.Errorf("read shapefile zip: %w", err)
	}
	var entry *zip.File
	for _, file := range archive.File {
		if strings.HasSuffix(file.Name, ".shp") {
			entry = file
			break
		}
	}
	if entry == nil {
		return nil, fmt.Errorf("shapefile zip contains no .shp file")
	}
	shape, err := entry.Open()
	if err != nil {
		return nil, fmt.Errorf("open shapefile zip member: %w", err)
	}
	defer shape.Close()

	var attributes io.Reader
	dbfName := strings.TrimSuffix(entry.Name, ".shp") + ".dbf"
	for _, file := range archive.File {
		if file.Name != dbfName {
			continue
		}
		dbf, err := file.Open()
		if err != nil {
			return nil, fmt.Errorf("open shapefile zip attributes: %w", err)
		}
		defer dbf.Close()
		attributes = dbf
		break
	}

	features, err := readShapefileFeatures(ctx, shape, attributes, true)
	if err != nil {
		return nil, err
	}
	if len(features) == 0 {
		return nil, fmt.Errorf("no features found in shapefile zip member %s", entry.Name)
	}
	return importDecodedGeoFeatures(ctx, db, tenant, tableName, features, opts)
}
