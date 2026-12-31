//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
)

type nativeGeoPackage struct{ *mbfile.Database }

func openNativeGeoPackage(ctx context.Context, path string) (geoPackageSource, error) {
	db, err := mbfile.OpenDatabase(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("open GeoPackage: %w", err)
	}
	return nativeGeoPackage{db}, nil
}

func (src nativeGeoPackage) header(context.Context) (int64, int, error) {
	return src.ApplicationID(), src.UserVersion(), nil
}

func (src nativeGeoPackage) columns(_ context.Context, table string) ([]mbfile.Column, error) {
	return src.Columns(table)
}

func (src nativeGeoPackage) scan(ctx context.Context, table string, _ []mbfile.Column, visit func([]any) error) error {
	return src.Scan(ctx, table, visit)
}

// Catalog columns may be reordered or extended. Reuse one named row per
// catalog scan and keep the much larger feature scan entirely positional.
type geoPackageCatalogRow map[string]any

func scanGeoPackageCatalog(ctx context.Context, src geoPackageSource, table string, visit func(geoPackageCatalogRow) error) error {
	columns, err := src.columns(ctx, table)
	if err != nil {
		return fmt.Errorf("%s: %w", table, err)
	}
	names := make([]string, len(columns))
	for i, col := range columns {
		names[i] = strings.ToLower(col.Name)
	}
	row := make(geoPackageCatalogRow, len(names))
	err = src.scan(ctx, table, columns, func(values []any) error {
		if len(values) != len(names) {
			return fmt.Errorf("got %d fields for %d columns", len(values), len(names))
		}
		for i, name := range names {
			row[name] = values[i]
		}
		return visit(row)
	})
	if err != nil {
		return fmt.Errorf("%s: %w", table, err)
	}
	return nil
}

func (row geoPackageCatalogRow) text(name string) string {
	switch v := row[name].(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return ""
	}
}

func (row geoPackageCatalogRow) bound(name string) (*float64, error) {
	var value float64
	switch v := row[name].(type) {
	case nil:
		return nil, nil
	case float64:
		value = v
	case int64:
		value = float64(v)
	default:
		return nil, fmt.Errorf("invalid %s bound %v", name, v)
	}
	return &value, nil
}

// Join the three OGC catalogs in one pass each. Only feature entries and
// their matching coordinate systems are retained, even for mixed tile files.
func readGeoPackageCatalog(ctx context.Context, src geoPackageSource) ([]GeoPackageLayer, error) {
	contents := make(map[string]*GeoPackageLayer)
	err := scanGeoPackageCatalog(ctx, src, "gpkg_contents", func(row geoPackageCatalogRow) error {
		if !strings.EqualFold(row.text("data_type"), "features") {
			return nil
		}
		name := row.text("table_name")
		if name == "" || contents[name] != nil {
			return fmt.Errorf("missing or duplicate feature table name %q", name)
		}
		layer := &GeoPackageLayer{
			TableName:   name,
			Identifier:  row.text("identifier"),
			Description: row.text("description"),
			LastChange:  row.text("last_change"),
		}
		var err error
		if layer.MinX, err = row.bound("min_x"); err != nil {
			return err
		}
		if layer.MinY, err = row.bound("min_y"); err != nil {
			return err
		}
		if layer.MaxX, err = row.bound("max_x"); err != nil {
			return err
		}
		if layer.MaxY, err = row.bound("max_y"); err != nil {
			return err
		}
		contents[name] = layer
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Tile-only and attribute-only GeoPackages can omit gpkg_geometry_columns.
	if len(contents) == 0 {
		return nil, nil
	}

	bySRID := make(map[int64][]*GeoPackageLayer)
	err = scanGeoPackageCatalog(ctx, src, "gpkg_geometry_columns", func(row geoPackageCatalogRow) error {
		layer := contents[row.text("table_name")]
		if layer == nil {
			return nil
		}
		if layer.GeometryColumn != "" {
			return fmt.Errorf("multiple geometry columns for %q", layer.TableName)
		}
		layer.GeometryColumn = row.text("column_name")
		layer.GeometryType = row.text("geometry_type_name")
		srid, ok := row["srs_id"].(int64)
		if !ok || layer.GeometryColumn == "" || layer.GeometryType == "" {
			return fmt.Errorf("invalid geometry declaration for layer %q", layer.TableName)
		}
		z, zOK := row["z"].(int64)
		m, mOK := row["m"].(int64)
		if !zOK || !mOK || z < 0 || z > 2 || m < 0 || m > 2 {
			return fmt.Errorf("GeoPackage layer %q has invalid z/m flags %v/%v", layer.TableName, row["z"], row["m"])
		}
		layer.SRID, layer.Z, layer.M = srid, int(z), int(m)
		bySRID[srid] = append(bySRID[srid], layer)
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = scanGeoPackageCatalog(ctx, src, "gpkg_spatial_ref_sys", func(row geoPackageCatalogRow) error {
		srid, ok := row["srs_id"].(int64)
		if !ok {
			return fmt.Errorf("invalid srs_id %v", row["srs_id"])
		}
		for _, layer := range bySRID[srid] {
			layer.SRSName = row.text("srs_name")
			layer.SRSOrganization = row.text("organization")
			layer.SRSOrganizationID, _ = row["organization_coordsys_id"].(int64)
			layer.SRSDefinition = row.text("definition")
			// Prefer the optional CRS WKT2 extension if present.
			if row["definition_12_063"] != nil {
				layer.SRSDefinition = row.text("definition_12_063")
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	var layers []GeoPackageLayer
	for _, layer := range contents {
		if layer.GeometryColumn != "" {
			layers = append(layers, *layer)
		}
	}
	sort.Slice(layers, func(i, j int) bool { return layers[i].TableName < layers[j].TableName })
	return layers, nil
}
