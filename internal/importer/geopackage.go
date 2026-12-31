//go:build !js && !wasm && !baremetal

package importer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"github.com/SimonWaldherr/tinySQL/internal/errutil"
	"github.com/SimonWaldherr/tinySQL/internal/geoencoding"
	"github.com/SimonWaldherr/tinySQL/internal/gpkg"
	"github.com/SimonWaldherr/tinySQL/internal/mbfile"
	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

const (
	geoPackageApplicationID int64 = 0x47504b47 // ASCII "GPKG", GeoPackage >= 1.2
	geoPackage10ID          int64 = 0x47503130 // ASCII "GP10"
	geoPackage11ID          int64 = 0x47503131 // ASCII "GP11"
)

// Both readers stream feature rows in schema order. The slice of values
// may be reused after a callback, but each BLOB belongs to its recipient.
type geoPackageSource interface {
	io.Closer
	header(context.Context) (int64, int, error)
	columns(context.Context, string) ([]mbfile.Column, error)
	scan(context.Context, string, []mbfile.Column, func([]any) error) error
}

// InspectGeoPackage reads only OGC catalog tables and returns the available
// vector feature layers. It never contacts an external service.
func InspectGeoPackage(ctx context.Context, filePath string) (out *GeoPackageInfo, err error) {
	source, err := openGeoPackage(ctx, filePath)
	if err != nil {
		return nil, err
	}
	defer errutil.Close(source, &err, "close GeoPackage source database")
	return inspectGeoPackageDB(ctx, source)
}

func inspectGeoPackageDB(ctx context.Context, source geoPackageSource) (*GeoPackageInfo, error) {
	appID, version, err := source.header(ctx)
	if err != nil {
		return nil, err
	}
	info := &GeoPackageInfo{ApplicationID: appID, UserVersion: version}
	switch info.ApplicationID {
	case geoPackage10ID:
		info.Version = "1.0"
	case geoPackage11ID:
		info.Version = "1.1"
	case geoPackageApplicationID:
		if info.UserVersion < 10200 {
			return nil, fmt.Errorf("invalid OGC GeoPackage: GPKG application_id requires user_version >= 10200, got %d", info.UserVersion)
		}
		info.Version = fmt.Sprintf("%d.%d.%d", info.UserVersion/10000, (info.UserVersion/100)%100, info.UserVersion%100)
	default:
		return nil, fmt.Errorf("not an OGC GeoPackage: application_id is 0x%x, want GPKG, GP10, or GP11", info.ApplicationID)
	}

	layers, err := readGeoPackageCatalog(ctx, source)
	if err != nil {
		return nil, fmt.Errorf("read GeoPackage feature catalog: %w", err)
	}
	info.Layers = layers
	return info, nil
}

// ImportGeoPackage imports one standards-discovered vector feature layer.
// See ImportOptions.GeoPackageLayer and GeoPackageGeometryMode.
func ImportGeoPackage(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	filePath string,
	opts *ImportOptions,
) (out *ImportResult, err error) {
	if opts == nil {
		opts = &ImportOptions{}
	}
	applyDefaults(opts)
	if err := checkArchiveSize(filePath, opts); err != nil {
		return nil, err
	}

	source, err := openGeoPackage(ctx, filePath)
	if err != nil {
		return nil, err
	}
	defer errutil.Close(source, &err, "close GeoPackage source database")
	info, err := inspectGeoPackageDB(ctx, source)
	if err != nil {
		return nil, err
	}
	layer, err := selectGeoPackageLayer(info.Layers, opts.GeoPackageLayer)
	if err != nil {
		return nil, err
	}
	if tableName == "" {
		tableName = sanitizeTableName(layer.TableName)
	}
	return importGeoPackageLayer(ctx, db, tenant, tableName, source, info, layer, opts)
}

// ImportGeoPackageReader spools a standards-compliant GeoPackage stream to a
// temporary random-access file, then imports it like ImportGeoPackage.
func ImportGeoPackageReader(
	ctx context.Context,
	db *storage.DB,
	tenant string,
	tableName string,
	src io.Reader,
	opts *ImportOptions,
) (*ImportResult, error) {
	return importArchiveReader(ctx, src, opts, "gpkg", func(path string) (*ImportResult, error) {
		return ImportGeoPackage(ctx, db, tenant, tableName, path, opts)
	})
}

func selectGeoPackageLayer(layers []GeoPackageLayer, requested string) (GeoPackageLayer, error) {
	requested = strings.TrimSpace(requested)
	if requested != "" {
		for _, layer := range layers {
			if layer.TableName == requested {
				return layer, nil
			}
		}
		return GeoPackageLayer{}, fmt.Errorf("GeoPackage feature layer %q not found; available layers: %s", requested, geoPackageLayerNames(layers))
	}
	switch len(layers) {
	case 0:
		return GeoPackageLayer{}, fmt.Errorf("GeoPackage contains no vector feature layer")
	case 1:
		return layers[0], nil
	default:
		return GeoPackageLayer{}, fmt.Errorf("GeoPackage contains %d feature layers; set ImportOptions.GeoPackageLayer to one of: %s", len(layers), geoPackageLayerNames(layers))
	}
}

func geoPackageLayerNames(layers []GeoPackageLayer) string {
	names := make([]string, len(layers))
	for i := range layers {
		names[i] = layers[i].TableName
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func importGeoPackageLayer(
	ctx context.Context,
	db *storage.DB,
	tenant, tableName string,
	source geoPackageSource,
	info *GeoPackageInfo,
	layer GeoPackageLayer,
	opts *ImportOptions,
) (out *ImportResult, err error) {
	columns, err := source.columns(ctx, layer.TableName)
	if err != nil {
		return nil, err
	}
	geometryIndex := -1
	sourceNames := make([]string, len(columns))
	for i, column := range columns {
		sourceNames[i] = column.Name
		if strings.EqualFold(column.Name, layer.GeometryColumn) {
			geometryIndex = i
		}
	}
	if geometryIndex < 0 {
		return nil, fmt.Errorf("GeoPackage layer %q geometry column %q does not exist", layer.TableName, layer.GeometryColumn)
	}
	columnNames := uniqueSanitizedColumnNames(sourceNames)
	mode, geometryType, err := geoPackageGeometryMode(opts.GeoPackageGeometryMode, layer.SRID)
	if err != nil {
		return nil, fmt.Errorf("GeoPackage layer %q: %w", layer.TableName, err)
	}
	columnTypes := make([]storage.ColType, len(columns))
	for i, column := range columns {
		columnTypes[i] = sqliteDeclaredColumnType(column.Type)
	}
	columnTypes[geometryIndex] = geometryType

	result := &ImportResult{
		Encoding: "OGC GeoPackage", Errors: make([]string, 0),
		ColumnNames: columnNames, ColumnTypes: columnTypes,
	}

	batchSize := opts.BatchSize
	appendOpts := *opts
	appendOpts.CreateTable = false
	appendOpts.Truncate = false
	batchOpts := opts
	batch := make([][]any, 0, min(batchSize, 1000))
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := insertTypedRows(ctx, db, tenant, tableName, columnNames, columnTypes, batch, batchOpts, result); err != nil {
			return err
		}
		clear(batch)
		batch = batch[:0]
		batchOpts = &appendOpts
		return nil
	}

	rowNumber := int64(0)
	err = source.scan(ctx, layer.TableName, columns, func(values []any) error {
		rowNumber++
		if len(values) != len(columns) {
			return fmt.Errorf("row %d: got %d fields for %d columns", rowNumber, len(values), len(columns))
		}
		row, err := convertGeoPackageRow(values, columnTypes, geometryIndex, layer, mode)
		if err != nil {
			message := fmt.Sprintf("row %d: %v", rowNumber, err)
			if opts.StrictTypes {
				return errors.New(message)
			}
			result.RowsSkipped++
			result.Errors = append(result.Errors, message)
			return nil
		}
		batch = append(batch, row)
		if len(batch) >= batchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read GeoPackage layer %q: %w", layer.TableName, err)
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if result.RowsInserted == 0 && opts.CreateTable {
		if err := insertTypedRows(ctx, db, tenant, tableName, columnNames, columnTypes, nil, opts, result); err != nil {
			return nil, err
		}
	}
	if err := importGeoPackageMetadata(ctx, db, tenant, tableName+"_metadata", info, layer, mode, opts); err != nil {
		return nil, err
	}
	return result, nil
}

func uniqueSanitizedColumnNames(names []string) []string {
	out := sanitizeColumnNames(names)
	seen := make(map[string]int, len(out))
	for i, name := range out {
		key := strings.ToLower(name)
		seen[key]++
		if seen[key] == 1 {
			continue
		}
		base := name
		for suffix := seen[key]; ; suffix++ {
			candidate := base + "_" + strconv.Itoa(suffix)
			candidateKey := strings.ToLower(candidate)
			if seen[candidateKey] == 0 {
				out[i] = candidate
				seen[candidateKey] = 1
				break
			}
		}
	}
	return out
}

func sqliteDeclaredColumnType(declared string) storage.ColType {
	upper := strings.ToUpper(strings.TrimSpace(declared))
	switch {
	case strings.Contains(upper, "BOOL"):
		return storage.BoolType
	case strings.Contains(upper, "INT"):
		return storage.Int64Type
	case strings.Contains(upper, "REAL"), strings.Contains(upper, "FLOA"), strings.Contains(upper, "DOUB"):
		return storage.Float64Type
	case strings.Contains(upper, "BLOB") || upper == "":
		return storage.BlobType
	default:
		// GeoPackage TEXT, DATE and DATETIME values all have normative textual
		// encodings. Preserve them exactly instead of losing precision or zone
		// information through an eager time conversion.
		return storage.TextType
	}
}

func geoPackageGeometryMode(requested string, srid int64) (string, storage.ColType, error) {
	mode := strings.ToLower(strings.TrimSpace(requested))
	if mode == "" {
		mode = "auto"
	}
	switch mode {
	case "auto":
		if srid == 4326 {
			return "geojson", storage.GeometryType, nil
		}
		return "gpkg", storage.BlobType, nil
	case "geojson":
		if srid != 4326 {
			return "", 0, fmt.Errorf("geojson mode requires EPSG:4326, got SRID %d; reproject explicitly before RFC 7946 conversion", srid)
		}
		return mode, storage.GeometryType, nil
	case "wkb":
		return mode, storage.BlobType, nil
	case "gpkg", "native":
		return "gpkg", storage.BlobType, nil
	default:
		return "", 0, fmt.Errorf("GeoPackageGeometryMode must be auto, geojson, wkb, gpkg, or native")
	}
}

// Source values may be reused on the next scan. Keep only the converted
// attributes and their owned BLOBs.
func convertGeoPackageRow(values []any, columnTypes []storage.ColType, geometryIndex int, layer GeoPackageLayer, mode string) ([]any, error) {
	row := make([]any, len(values))
	for i, value := range values {
		if i == geometryIndex {
			converted, err := convertGeoPackageGeometry(value, layer, mode)
			if err != nil {
				return nil, err
			}
			row[i] = converted
			continue
		}
		switch value := value.(type) {
		case []byte:
			if columnTypes[i] == storage.TextType {
				row[i] = string(value)
			} else {
				if len(value) == 0 {
					value = nil
				}
				row[i] = value
			}
		case int64:
			if columnTypes[i] == storage.BoolType {
				row[i] = value != 0
			} else {
				row[i] = value
			}
		default:
			row[i] = value
		}
	}
	return row, nil
}

func convertGeoPackageGeometry(value any, layer GeoPackageLayer, mode string) (any, error) {
	if value == nil {
		return nil, nil
	}
	body, ok := value.([]byte)
	if !ok {
		return nil, fmt.Errorf("geometry column %q is %T, want GeoPackageBinary BLOB", layer.GeometryColumn, value)
	}
	geometry, err := gpkg.ParseGeometry(body)
	if err != nil {
		return nil, err
	}
	if int64(geometry.SRID) != layer.SRID {
		return nil, fmt.Errorf("geometry SRID %d does not match gpkg_geometry_columns SRID %d", geometry.SRID, layer.SRID)
	}
	var decoded geoencoding.WKBResult
	if !geometry.Empty && !geometry.Extended {
		decoded, err = geoencoding.DecodeWKB(geometry.WKB)
		if err != nil {
			return nil, err
		}
		// Requirement 19 embeds OGC WKB. EWKB SRID flags are not part of that
		// encoding and could contradict the authoritative GeoPackage header.
		if len(decoded.SRIDs) != 0 {
			return nil, fmt.Errorf("GeoPackage geometry contains an EWKB SRID; use standard OGC WKB and the GeoPackage header SRS")
		}
		actualType, _ := decoded.Geometry["type"].(string)
		if !geoPackageGeometryTypeMatches(layer.GeometryType, actualType) {
			return nil, fmt.Errorf("geometry type %s does not match gpkg_geometry_columns type %s", actualType, layer.GeometryType)
		}
	}
	switch mode {
	case "gpkg":
		return body, nil
	case "wkb":
		if len(geometry.WKB) == 0 {
			return []byte(nil), nil
		}
		return geometry.WKB[:len(geometry.WKB):len(geometry.WKB)], nil
	case "geojson":
		if geometry.Empty {
			return nil, nil
		}
		if geometry.Extended {
			return nil, fmt.Errorf("extended GeoPackage geometry cannot be converted to GeoJSON")
		}
		encoded, err := json.Marshal(decoded.Geometry)
		if err != nil {
			return nil, fmt.Errorf("encode GeoJSON geometry: %w", err)
		}
		return json.RawMessage(encoded), nil
	default:
		return nil, fmt.Errorf("unsupported internal geometry mode %q", mode)
	}
}

func geoPackageGeometryTypeMatches(declared, actual string) bool {
	declared = strings.ToUpper(strings.TrimSpace(declared))
	actual = strings.ToUpper(strings.TrimSpace(actual))
	if declared == "GEOMETRY" {
		return actual != ""
	}
	if declared == actual {
		return true
	}
	// GeoPackage's geometry hierarchy permits these core WKB types in the
	// corresponding abstract SQL/MM-compatible catalog types.
	switch declared {
	case "CURVE":
		return actual == "LINESTRING"
	case "SURFACE":
		return actual == "POLYGON"
	case "CURVEPOLYGON":
		return actual == "POLYGON"
	case "GEOMETRYCOLLECTION":
		return actual == "GEOMETRYCOLLECTION" || actual == "MULTIPOINT" ||
			actual == "MULTILINESTRING" || actual == "MULTIPOLYGON"
	case "MULTICURVE":
		return actual == "MULTILINESTRING"
	case "MULTISURFACE":
		return actual == "MULTIPOLYGON"
	default:
		return false
	}
}

func importGeoPackageMetadata(ctx context.Context, db *storage.DB, tenant, tableName string, info *GeoPackageInfo, layer GeoPackageLayer, mode string, opts *ImportOptions) error {
	rows := [][]any{
		{"format", "OGC GeoPackage"},
		{"application_id", fmt.Sprintf("0x%08x", info.ApplicationID)},
		{"user_version", strconv.Itoa(info.UserVersion)},
		{"geopackage_version", info.Version},
		{"source_layer", layer.TableName},
		{"identifier", layer.Identifier},
		{"description", layer.Description},
		{"last_change", layer.LastChange},
		{"geometry_column", layer.GeometryColumn},
		{"geometry_type", layer.GeometryType},
		{"geometry_encoding", mode},
		{"srs_id", strconv.FormatInt(layer.SRID, 10)},
		{"srs_name", layer.SRSName},
		{"srs_organization", layer.SRSOrganization},
		{"srs_organization_coordsys_id", strconv.FormatInt(layer.SRSOrganizationID, 10)},
		{"srs_definition", layer.SRSDefinition},
	}
	if layer.MinX != nil && layer.MinY != nil && layer.MaxX != nil && layer.MaxY != nil {
		bounds, _ := json.Marshal([]float64{*layer.MinX, *layer.MinY, *layer.MaxX, *layer.MaxY})
		rows = append(rows, []any{"bounds", string(bounds)})
	}
	metadataOpts := *opts
	result := &ImportResult{Encoding: "utf-8", Errors: make([]string, 0), ColumnNames: []string{"name", "value"}, ColumnTypes: []storage.ColType{storage.TextType, storage.TextType}}
	return insertTypedRows(ctx, db, tenant, tableName, result.ColumnNames, result.ColumnTypes, rows, &metadataOpts, result)
}
