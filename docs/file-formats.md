# File formats

## Data exchange

Use `tinysql.ImportFile`, `importer.OpenFile`, or `.import` in the `tinysql`
shell to load data files. The Go `exporter` package writes query results to an
`io.Writer`. The `tinysql` CLI exposes CSV, JSON, JSONL/NDJSON, YAML, TOML, BSON, GeoJSON, and
TopoJSON as output modes.

| Format | Read | Write | Details |
| --- | --- | --- | --- |
| CSV and TSV (`.csv`, `.tsv`, `.tab`) | Import | Export | Delimiter, header, and type inference. The reader also accepts gzip-compressed CSV and TSV. |
| JSON (`.json`) | Import | Export | Object or array of objects. `ExportTableJSON` exports a database table directly. |
| JSON Lines (`.jsonl`, `.ndjson`) | Import | Export | One JSON object per line. |
| BSON (`.bson`) | Import | Export | Concatenated documents. Direct projections keep BSON types and binary subtypes. See the [CLI guide](../cmd/tinysql/README.md#bson-and-json-imports). |
| YAML (`.yaml`, `.yml`) | Import | Export | A mapping, sequence of mappings or stream of YAML documents. |
| TOML (`.toml`) | Import | Export | A root table or a single top-level array of tables. Export uses `[[rows]]`. |
| XML (`.xml`) | Import | Export | Row-oriented documents with attributes and child elements. |
| Excel (`.xlsx`) | Import | Export | Import reads one worksheet, selected by name or defaulting to the first. Export writes one worksheet. |
| SQL scripts (`.sql`) | Run | Export | Run with `.read`, piped input, or `ExecScript`. `ExportSQL` writes `INSERT` statements. |
| GOB result sets | — | Export | `ExportGOB` serializes query results. Database snapshots use the APIs below. |
| Table manifests (JSON) | — | Export | Schema metadata, row count, and a SHA-256 data fingerprint. |

The standard JSON, YAML, TOML, BSON and XML readers infer columns from the union of
fields in the first `SampleRecords` records (default 500), ordered by name.
Missing fields become SQL NULL. Increase the sample to capture fields that
first appear later. The XML importer parses each child of the root separately
and stages converted rows until the root closes. A malformed record cannot
truncate the destination during parsing. Staging still takes memory
proportional to the converted rows. With `StrictTypes`, a conversion failure
skips the entire row.

`ExportGOB` writes a single result with `Cols []string` and
`Rows []map[string]any`. A separate Go decoder needs the concrete cell
types registered with `encoding/gob`. Importing the tinySQL exporter registers
`json.RawMessage`, `time.Time` and the tinySQL BSON value type. For example,
a projected binary value with a custom subtype retains its subtype in GOB.
CSV, TSV, XML and XLSX represent its bytes using the selected base64 or hex
encoding. SQL writes a hexadecimal literal. These text formats omit the subtype.

## Nested documents

Use `tinysql.ImportJSON`, `tinysql.ImportYAML` or `tinysql.ImportTOML` for
readers. `ImportFile` chooses the reader from the file extension. All three
store nested objects and arrays as JSON text. Query those cells with
`JSON_GET` or `JSON_EXTRACT`. For example, save this as `layers.toml`.

```toml
[[layers]]
id = 1
meta.tags = ["transport", "roads"]

[[layers]]
id = 2
meta.tags = ["water", "rivers"]
```

In the tinySQL shell, select the second tag from each imported row.

```sql
.import layers.toml layers
.mode yaml
SELECT id, JSON_GET(meta, 'tags[1]') AS tag FROM layers ORDER BY id;
```

### Select records inside a document

Use `ImportOptions{RecordPath: "data.items"}` when a file contains metadata
alongside the records. For example, given
`{"version":2,"data":{"items":[{"id":1},{"id":2}]}}`, import only the two
objects under `items`.

```text
.import feed.json.gz items --record-path data.items
```

The same option works for YAML and TOML. Separate case-sensitive keys with
dots. A number selects a zero-based array element, so `groups.1.items`
selects the second group's items. The target must be one mapping or a list
of mappings. Keys containing dots cannot be addressed with this syntax.

JSON path imports expect one document. The reader streams the selected array
and checks the rest of the document for malformed data and duplicate path
keys. For YAML the path applies to each nonempty document. `ImportFile`
recognizes a trailing `.gz` on JSON, JSONL, NDJSON, YAML and TOML files.
For these formats, `tinysql.ImportTableName("feed.json.gz")` returns the
same default name as `tinysql.ImportTableName("feed.json")`, namely `feed`.
`MaxInputBytes` applies to the decompressed bytes. For line-delimited JSON,
import each line as a row and use SQL to extract nested fields.

### Check and read fields

For raw configuration text, `YAML_GET` and `TOML_GET` follow the same
zero-based paths. Missing fields return SQL NULL. YAML scalars now retain
their decoded types, including numbers and booleans. A simple top-level
YAML key still accepts an unambiguous case-insensitive match. `YAML_PARSE`
and `TOML_PARSE` validate a single document and return trimmed source text.

```sql
SELECT YAML_GET('layers: [{name: roads}]', 'layers[0].name') AS layer;
SELECT TOML_GET('layers = [{name="roads"}]', 'layers[0].name') AS layer;
```

Use `JSON_VALID`, `YAML_VALID` or `TOML_VALID` to test document text, and
`JSON_EXISTS`, `YAML_EXISTS` or `TOML_EXISTS` to check a path. Missing
paths and malformed documents return false. SQL NULL inputs return NULL.
A field containing an explicit null exists even though reading it returns
SQL NULL. The YAML and TOML functions expect one nonempty document.

```sql
SELECT JSON_EXISTS('{"name":null}', 'name') AS present,
       JSON_EXISTS('{"name":null}', 'city') AS missing;
SELECT YAML_VALID('items: [') AS valid, TOML_EXISTS('ids=[1,2]', 'ids[1]') AS present;
```

The regular build includes both codecs. The `tinysql_minimal` build omits
them. YAML mapping keys must be strings. To bound input memory for large
YAML feeds, separate batches with `---`. The decoder holds one YAML
document at a time. TOML decoding reads the complete file. A single
top-level array of tables supplies the rows. If sibling keys exist, the
root table becomes one row so those keys survive. Set `MaxInputBytes`
to cap input size. A later error can leave earlier batches inserted.

### Stream query results

The Go `exporter` package accepts an open result stream in `ExportJSONStream`,
`ExportNDJSONStream`, `ExportYAMLStream` and `ExportTOMLStream`. The caller
closes the stream, including when a write fails.

```go
stream, err := tinysql.ExecSQLStream(ctx, db, "default", "SELECT id, meta FROM layers")
if err != nil {
    return err
}
defer stream.Close()
return exporter.ExportNDJSONStream(w, stream, exporter.Options{})
```

JSON and NDJSON write one row at a time. YAML and TOML write the first row
immediately, then use blocks of up to 128 rows. For an existing result set,
use `exporter.ExportYAML` or `exporter.ExportTOML`. TOML has no NULL
value, so use `COALESCE` or filter out NULLs before exporting. A write
error can leave a partial output. Text columns containing serialized JSON
remain strings on export.

### Field lookup benchmark

`BenchmarkDocumentFields` reads three scalar fields from each of 1,000
distinct TEXT documents containing `München`, including one array element.
It checks all results. These are medians of five runs on an Apple M2 Max
with Go 1.27.5 and one CPU. Allocations are total bytes per query.

| Format | Previous time | Current time | Allocated before → after |
| --- | ---: | ---: | ---: |
| JSON | 5.61 ms | 0.61 ms | 3.49 → 0.42 MB |
| YAML | 31.68 ms | 10.04 ms | 31.39 → 10.69 MB |
| TOML | 10.95 ms | 3.06 ms | 11.18 → 3.96 MB |

The previous JSON decoder fell back to full decoding on non-ASCII text.
The field reader now handles unescaped UTF-8 directly. Simple SELECTs that
read multiple scalar fields from the same YAML or TOML column reuse the
last decoded document within one execution. Previously each field required
a separate parse. Escaped JSON and queries returning entire objects can have
different costs.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkDocumentFields$' -count=5 -benchtime=20x -cpu=1 -benchmem
```

## Geospatial files

| Format | Read | Write | Details |
| --- | --- | --- | --- |
| GeoJSON (`.geojson`) | Import | Export | Features and feature collections. |
| TopoJSON (`.topojson`) | Import | Export | The importer can select a named object. |
| KML (`.kml`) | Import | — | Placemarks, ExtendedData, and common geometries. |
| OpenStreetMap XML (`.osm`, `.osm.xml`) | Import | — | Nodes and ways. |
| Shapefile (`.shp`, `.zip`) | Import | — | `shapefile` build tag. ZIP archives carry the Shapefile and optional DBF attributes. |
| GeoPackage (`.gpkg`, `.gpkx`, `.geopackage`) | Inspect and import | — | Native reader. Choose a feature layer and geometry mode. |
| MBTiles (`.mbtiles`) | Open in place or import | Export | Native reader. Export and tile artifact creation require the optional SQLite driver. |
| Routing graphs | Import | — | JSON, JSONL/NDJSON, and CSV via `ImportRoutingGraph`. `.rg` and extensions such as `.graph.json` select it in `ImportFile`. |

Use finalized UTF-8 files on native platforms. See the [SQLite driver
guide](dependencies.md#optional-sqlite-driver) for build instructions and
[MBTiles layouts](tiles-routing-serving.md#read-an-existing-mbtiles-file)
for index requirements. For geometry encodings and
coordinate-system rules, see the [geospatial standards guide](geospatial-standards.md).

## Databases and snapshots

| Format | Entry point | Details |
| --- | --- | --- |
| GOB database snapshots (`.gob`, `.gob.gz`) | `SaveToFile`, `SaveCompactToFile`, `LoadFromFile`, `ModeMemory` close | Whole-database snapshots for resident storage modes. New save-on-close files encode rows in compact blocks. |
| GOB table files (`.tbl`, `.tbl.gz`) | `disk`, `hybrid`, `index` | Table files grouped by tenant in a storage directory. Optional CRC-checked row blocks. |
| JSON table files (`.json`, `.json.gz`) | `json` | Individual table files and catalog metadata in a storage directory. |
| WAL logs and checkpoints | `wal`, `advanced_wal` | Continuous log files with GOB checkpoints. Advanced WAL supports gzip checkpoints. |
| Paged files (`tinysql.pages`) | `paged_index` | B+Tree-backed tables and indexes with a page-image WAL. Supports an opt-in compact integer encoding for new databases. |
| SQLite (`.sqlite`) | `sqlite` | Optional SQLite driver. SQLite tables written by this backend are directly readable by SQLite tools. tinySQL uses its metadata table to open them. |
| Analytical table snapshots (`.tsnap`) | `tinystore.Write`, `tinystore.Read` | Column-oriented storage for `TEXT`, `INT`, and `FLOAT` data. |

On a cold read, the directory backend checks the tenant and table name in
the file against the requested manifest entry. A missing file for a listed
table is an I/O error. Each table file must end after one table. JSON allows
trailing whitespace. These checks also apply to gzip files.

Whole-database GOB snapshots can still carry trailing checkpoint metadata
or application values. Both classic and compact snapshots reject duplicate
table names within a tenant, using the same case-insensitive lookup as SQL.
These structural checks cannot detect every change to a cell. For per-block
checksums on GOB table files, enable `RowBlockFiles`.

See the [storage guide](storage-guide.md) for mode configuration and the
[analytical snapshots guide](analytical-snapshots.md) for `.tsnap` limits.

## Performance measurements

Local runs used an Apple M2 Max, Go 1.27.5, and `GOMAXPROCS=2`. Allocation
figures are total Go bytes allocated per operation.

| Workload | Before → after |
| --- | --- |
| CSV import, 500 rows | 476 → 262 KB allocated |
| Fuzzy CSV import, 10,000 rows | 14.16 → 8.68 MB allocated |
| Fuzzy JSON array import, 2,000 rows | 2.37 → 1.57 MB allocated |
| Fuzzy JSONL import, 2,000 rows | 2.27 → 1.59 MB allocated |
| JSON import, 500 rows | 645 → 419 KB allocated |
| JSONL import, 2,000 rows | 1.57 → 1.33 MB allocated |
| YAML import, 500 rows | 1.87 → 1.63 MB allocated |
| XML import, 500 rows | 1.33 → 1.10 MB allocated |
| XLSX file import, workbook with 4 MiB of embedded media | 10.08 MB → 67.9 KB allocated |
| GeoJSON import, 4,096 features | 12.51 → 10.15 MB allocated |
| KML import, 4,096 features | 15.29 → 11.38 MB allocated |
| OSM XML import, 4,096 features | 7.21 → 5.37 MB allocated |
| Routing NDJSON import, 4,096 records | 10.64 → 4.67 MB allocated |
| Native GeoPackage import, 4,096 features | 11.11 → 8.09 MB allocated |
| MBTiles index-only open, 4,096 tiles | 35.13 → 18.15 MB allocated |
| SQLite table write, 8,192 rows | 6.87 → 4.88 ms, 2.24 → 1.80 MB allocated |
| SQLite table read, 8,192 rows | 2.68 → 1.63 MB allocated |
| JSON table file write, 50,000 rows | 7.76 → 2.72 MB allocated |
| Gzip WAL checkpoint read, 32,768 rows | 9.80 → 9.74 MB allocated |
| `.tsnap` write, 100,000 rows with nullable numeric columns | 2.21 → 1.21 MB allocated |
| XLSX export, 1,000 rows | 1.17 MB → 22 KB allocated |
| XML export, 1,000 rows | 301 → 52 KB allocated |
| CSV export with base64 BLOBs, 1,000 rows | 556 → 204 KB allocated |
| JSON export with BLOBs, 1,000 rows | 943 → 319 KB allocated |
| GeoJSON export, 1,000 features | 720 → 377 KB allocated |
| GOB export with display aliases, 1,000 rows | 18,045 → 12,051 allocations |
| SQL export with typed numeric values, 1,000 rows | 11.1 KB → 344 B allocated |

The import paths reuse value conversion across related formats. XLSX file
imports read the selected worksheet directly from the ZIP archive. SQLite writes
use bounded parameter batches within the table transaction. JSON table files
skip copying rows when their values already have the required representation.
Gzip checkpoints reuse the decoded input buffer. `.tsnap` stores presence
bitmaps directly in the numeric block buffer.

The playground uses the fuzzy importers for CSV, JSON and JSONL. CSV cleanup
keeps clean lines intact and checks `MaxInputBytes` before normalization.
JSON type inference reads the decoded records directly and skips missing
and null values. With `AllowMixedTypes` enabled, inference stops once text
values rule out an 80% majority for another type. The fuzzy import
measurements include type inference and table creation.

The standard CSV importer decodes UTF-16LE and UTF-16BE directly from
the input reader. It retains the UTF-8 output until the entire stream
passes validation. A truncated code unit, an invalid surrogate pair or a
size limit reached during sampling stops the import before table creation.

XML export batches writes across rows. For 1,000 four-column rows in
`TestXMLBufferedWrites`, calls to the destination writer fell from 1,001
to 27. GeoJSON export writes validated geometry strings directly to
destinations that implement `io.StringWriter`. Invalid geometry JSON still
produces `null`.

CSV, TSV, XML and XLSX exports share a 1 KiB scratch buffer per export
for formatting cells. Base64 and hex payloads are encoded in chunks.
XML text is split on UTF-8 boundaries before escaping. XLSX still buffers
one worksheet row. The delimited writer handles commas, tabs, semicolons
and pipes directly. Other delimiters use `encoding/csv` for the whole row.

GOB result exports reuse the row slice when every map already contains
exactly the selected column names. A projection with duplicate names,
aliases or extra keys still exports only the selected cells. Consumers can
decode into the existing `Cols []string` and `Rows []map[string]any` fields.
This change does not affect database checkpoints.

The following medians compare the exporters immediately before and after
buffer and row reuse. Each of five paired runs exported 1,000 rows to
`io.Discard` with `GOMAXPROCS=1`. Bytes are cumulative heap allocations per
export. The binary cases add a 128-byte value to each row.

| Export | Bytes allocated | Allocations |
| --- | ---: | ---: |
| CSV or TSV | 11,648 → 5,312 | 1,892 → 3 |
| CSV with base64 | 203,664 → 5,312 | 2,892 → 3 |
| CSV with hex | 299,664 → 5,312 | 2,892 → 3 |
| XML | 51,504 → 5,536 | 5,901 → 12 |
| XLSX | 18,827 → 11,947 | 1,101 → 98 |
| GOB with matching keys | 521,262 → 513,068 | 8,041 → 8,040 |

Table manifest fingerprints retain the version 1 SHA-256 input, including
type tags, byte lengths, Base64 padding and row separators. A 4 KiB buffer
batches small fields and streams large text and BLOB cells into the hash.
For one row containing 1 MiB of text and a 1 MiB BLOB, cumulative allocations
fell from 2,711,743 to 4,384 bytes. The 1,000-row mixed fixture dropped from
1,895 to 5 allocations (medians of three paired runs).

In five paired runs with one Go worker, preparing 50,000 UTF-16 CSV rows
allocated 1.06 MB per operation, down from 9.25 MB. This excludes parsing
and insertion. Exporting 1,000 polygons to `io.Discard` allocated 297 KB,
down from 377 KB.

```sh
GOMAXPROCS=1 go test ./internal/importer -run '^$' -bench '^BenchmarkPrepareUTF16CSV$' -benchmem -benchtime=200ms -count=5
GOMAXPROCS=1 go test ./internal/exporter -run '^$' -bench '^Benchmark(Streaming|Binary|Aliased)Exports$/(csv|tsv|xml|gob|xlsx)' -benchmem -benchtime=200ms -count=5
GOMAXPROCS=1 go test ./internal/exporter -run '^$' -bench '^BenchmarkManifest(Fingerprint|LargeCells)$' -benchmem -benchtime=200ms -count=3
GOMAXPROCS=1 go test ./internal/exporter -run '^$' -bench '^BenchmarkGeometryExports$/^geojson$' -benchmem -benchtime=200ms -count=5

GOMAXPROCS=2 go test ./internal/importer -run '^$' -bench '^Benchmark(ImportStructuredFormats|FuzzyImportCSV|JSONImport|ImportXLSXWithMedia)$' -benchmem -count=4 -benchtime=250ms
GOMAXPROCS=2 scripts/with-sqlite.sh go test -tags 'sqliteimport,shapefile' ./internal/importer -run '^$' -bench '^BenchmarkImport(KML|GeospatialStreams|SQLiteGeospatial)$' -benchmem -count=3 -benchtime=250ms
GOMAXPROCS=2 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/storage -run '^$' -bench '^Benchmark(SQLiteTableFile|JSONTableFile)$' -benchmem -count=4 -benchtime=250ms
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^BenchmarkOpenWALCheckpoint$/^AdvancedWALGzip$' -benchmem -count=3 -benchtime=250ms
GOMAXPROCS=2 go test ./tinystore -run '^$' -bench '^BenchmarkSnapshotNullableNumeric$' -benchmem -count=4 -benchtime=250ms
GOMAXPROCS=2 go test ./internal/exporter -run '^$' -bench '^Benchmark(StreamingExports|BinaryExports|AliasedExports|GeometryExports|ManifestFingerprint)$' -benchmem -count=4 -benchtime=250ms
```

## CSV text fields

The CSV and TSV writers use optimized byte searches to decide whether long
text fields need quoting. The benchmark exports 1,000 rows to `io.Discard`
and puts a delimiter and a quote near the end of every tenth text field.
Median export time fell from 362 to 138 µs with 256-byte fields and from
3.98 to 0.43 ms with 4,096-byte fields. The 32-byte case measured about
144 µs in both versions. Five paired 250 ms samples used Go 1.27.5 on an
Apple M2 Max with `-cpu=1`.

```sh
go test ./internal/exporter -run '^$' \
  -bench '^BenchmarkCSVTextFields$' -benchmem -cpu=1 -benchtime=250ms -count=5
```

## Large worksheets, compact snapshots, and the pager WAL

The XLSX reader decodes one worksheet row at a time into the import grid.
Compact GOB snapshot loads reuse typed decode buffers across blocks. Both
optimizations preserve the existing file formats.

| Workload | Time before → after | Go allocation per operation |
| --- | --- | --- |
| XLSX worksheet decode, 4,096 × 8 cells | 33.84 → 31.07 ms | 30.19 → 22.06 MB |
| Compact GOB snapshot load, 262,144 rows | 31.63 → 29.82 ms | 60.80 → 51.20 MB |

A follow-up on the same GOB workload fills the final row directory directly
after validating at least half the rows. It also reuses the boxed string for
runs of equal values in a packed text column. In five alternating runs per
build, median load time fell from 29.85 to 25.97 ms and allocation from 51.20
to 44.27 MB per load. The snapshot layout stays the same.

The pager encodes Snappy page blocks directly into the WAL record buffer with
no Snappy module dependency. Version 2 files are compatible in both directions.
The log stores full pages when compression saves less than 256 bytes. For the
8 KiB benchmark pages, records use 1,437 bytes for sparse data, 1,619 bytes for
dense repetitive data, and 8,225 bytes for incompressible data. The previous
encoder used 1,438, 1,612, and 8,225 bytes respectively. In isolated CPU
measurements on arm64, encoding the two compressible page samples takes about
0.8 µs and 1.7 µs longer than with the previous assembly implementation.

```sh
GOMAXPROCS=2 go test ./internal/importer -run '^$' -bench '^BenchmarkReadXLSXWorksheet$' -benchmem -benchtime=250ms -count=4
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^BenchmarkLargeCompactSnapshot$/^load$' -benchmem -benchtime=250ms -count=5
GOMAXPROCS=2 go test ./internal/storage/pager -run '^$' -bench '^BenchmarkAppendWALPages$' -benchmem -benchtime=250ms -count=4
```

## GOB snapshots, projected results and XML records

The following medians compare three 250 ms samples per version on an Apple
M2 Max with Go 1.27.5 and `GOMAXPROCS=12`. Bytes measure total Go allocations
per operation. These figures do not measure peak memory or file size.

| Workload | Time before → after | Bytes before → after |
| --- | ---: | ---: |
| GOB snapshot, one row, write to `io.Discard` | 49.1 → 43.1 µs | 79,864 → 14,228 |
| GOB snapshot, one row, read without a byte scanner | 102.1 → 96.6 µs | 151,616 → 85,937 |
| Capture 8,192 rows with JSON already stored as text | 165.0 → 62.7 µs | 459,586 → 197,440 |
| Fill one compact GOB column, 8,192 rows cycling through eight labels | 100.7 → 67.3 µs | 131,072 → 1,320 |
| GOB export with display aliases, 1,000 rows | 1.127 → 1.098 ms | 890,462 → 547,730 |
| XML import, 500 attribute-based records | 1.104 → 0.786 ms | 1,091,846 → 654,180 |

The snapshot reader and writer reuse 64 KiB buffers. This fixed saving
matters most for small snapshots. Compact text decoding samples each column
before sharing repeated labels. Projected GOB exports reuse cleared maps
for up to 2,048 rows and eight columns. The maps stay private to each export.
The snapshot and result layouts are unchanged. XML and XLSX write plain
ASCII fields directly and still use `encoding/xml` for escaping.

```sh
go test ./internal/storage -run '^$' -bench '^Benchmark(GobSnapshotIO|CompactGobText)$' -benchmem -count=3 -benchtime=250ms
go test ./internal/exporter ./internal/importer -run '^$' -bench '^Benchmark(AliasedExports|StreamingExports|ImportStructuredFormats)$/(gob|xml|xlsx)$' -benchmem -count=3 -benchtime=250ms
```

## BSON path lookups

`JSON_GET` and `JSON_EXTRACT` validate the entire BSON container and decode
only matching fields. The benchmark measures one lookup with a precompiled
path. Each row compares the previous full-container decode with the selective
lookup, using medians from five 250 ms runs on an Apple M2 Max with Go 1.27.5.

| Lookup | Time before → after | Allocations before → after |
| --- | ---: | ---: |
| `field42` in a 64-field object | 5.595 → 1.306 µs | 76 → 1 |
| `[127]` in a 256-element array | 9.850 → 5.103 µs | 414 → 2 |

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkBSONPath$' -benchmem -count=5 -benchtime=250ms
```
