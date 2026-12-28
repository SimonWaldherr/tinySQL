// Package exporter exposes stable result export helpers backed by tinySQL's
// internal exporter implementation.
package exporter

import (
	"context"
	"io"

	tinysql "github.com/SimonWaldherr/tinySQL"
	ie "github.com/SimonWaldherr/tinySQL/internal/exporter"
)

// Options controls exporter behavior.
type Options = ie.Options

// TableManifest is the portable table schema and data-fingerprint document.
type TableManifest = ie.TableManifest

// ManifestColumn describes one column in a TableManifest.
type ManifestColumn = ie.ManifestColumn

// ExportCSV writes ResultSet rows as CSV to w.
func ExportCSV(w io.Writer, rs *tinysql.ResultSet, opts Options) error {
	return ie.ExportCSV(w, rs, opts)
}

// ExportTSV writes ResultSet rows as tab-separated values to w.
func ExportTSV(w io.Writer, rs *tinysql.ResultSet, opts Options) error {
	opts.CSVDelimiter = '\t'
	return ie.ExportCSV(w, rs, opts)
}

// ExportBSON writes a stream of concatenated BSON documents.
func ExportBSON(w io.Writer, rs *tinysql.ResultSet, opts Options) error {
	return ie.ExportBSON(w, rs, opts)
}

// ExportBSONStream writes one document per row. The caller must close the stream.
func ExportBSONStream(w io.Writer, stream *tinysql.ResultStream) error {
	return ie.ExportBSONStream(w, stream)
}

// ExportJSON writes ResultSet rows as a JSON array of objects.
func ExportJSON(w io.Writer, rs *tinysql.ResultSet, opts Options) error {
	return ie.ExportJSON(w, rs, opts)
}

// ExportYAML writes a sequence of mappings in result order.
func ExportYAML(w io.Writer, rs *tinysql.ResultSet) error {
	return ie.ExportYAML(w, rs)
}

// ExportTOML writes [[rows]] tables and rejects SQL NULL.
func ExportTOML(w io.Writer, rs *tinysql.ResultSet) error {
	return ie.ExportTOML(w, rs)
}

// ExportJSONStream writes an array from a result stream. The caller must close the stream.
func ExportJSONStream(w io.Writer, stream *tinysql.ResultStream, opts Options) error {
	return ie.ExportJSONStream(w, stream, opts)
}

// ExportNDJSONStream writes one object per line. The caller must close the stream.
func ExportNDJSONStream(w io.Writer, stream *tinysql.ResultStream, opts Options) error {
	return ie.ExportNDJSONStream(w, stream, opts)
}

// ExportYAMLStream writes a sequence of mappings. The caller must close the stream.
func ExportYAMLStream(w io.Writer, stream *tinysql.ResultStream) error {
	return ie.ExportYAMLStream(w, stream)
}

// ExportTOMLStream writes [[rows]] tables. The caller must close the stream.
func ExportTOMLStream(w io.Writer, stream *tinysql.ResultStream) error {
	return ie.ExportTOMLStream(w, stream)
}

// ExportTableJSON queries one table and writes it as a JSON array. The table
// identifier is quoted before parsing, so names from application input cannot
// change the query structure.
func ExportTableJSON(ctx context.Context, w io.Writer, db *tinysql.DB, tenant, tableName string, opts Options) error {
	return tinysql.ExportTableJSON(ctx, w, db, tenant, tableName, opts)
}

// ExportNDJSON streams one JSON object per ResultSet row to w.
func ExportNDJSON(w io.Writer, rs *tinysql.ResultSet, opts Options) error {
	return ie.ExportNDJSON(w, rs, opts)
}

// ExportSQL writes ResultSet rows as INSERT statements for tableName.
func ExportSQL(w io.Writer, rs *tinysql.ResultSet, tableName string) error {
	return ie.ExportSQL(w, rs, tableName)
}

// ExportXML writes ResultSet rows as simple XML.
func ExportXML(w io.Writer, rs *tinysql.ResultSet) error {
	return ie.ExportXML(w, rs)
}

// ExportGOB writes ResultSet rows and column order as a GOB payload.
func ExportGOB(w io.Writer, rs *tinysql.ResultSet) error {
	return ie.ExportGOB(w, rs)
}

// ExportXLSX writes ResultSet rows as a single-sheet Excel workbook to w.
func ExportXLSX(w io.Writer, rs *tinysql.ResultSet, opts Options) error {
	return ie.ExportXLSX(w, rs, opts)
}

// ExportGeoJSON writes ResultSet rows as an RFC 7946 GeoJSON
// FeatureCollection. geomCol names the geometry column; pass "" to
// auto-detect it.
func ExportGeoJSON(w io.Writer, rs *tinysql.ResultSet, geomCol string, opts Options) error {
	return ie.ExportGeoJSON(w, rs, geomCol, opts)
}

// ExportTopoJSON writes ResultSet rows as a TopoJSON v3 Topology. geomCol
// names the geometry column (pass "" to auto-detect it); objectName names
// the single "objects" key (pass "" for the default, "collection").
func ExportTopoJSON(w io.Writer, rs *tinysql.ResultSet, geomCol, objectName string, opts Options) error {
	return ie.ExportTopoJSON(w, rs, geomCol, objectName, opts)
}

// ExportTableManifest writes a versioned table schema and data fingerprint.
func ExportTableManifest(w io.Writer, db *tinysql.DB, tenant, tableName string) error {
	return ie.ExportTableManifest(w, db, tenant, tableName)
}
