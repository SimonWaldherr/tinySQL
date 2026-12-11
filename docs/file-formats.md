# File formats

## Data exchange

Use `tinysql.ImportFile`, `importer.OpenFile`, or `.import` in the `tinysql`
shell to load data files. The Go `exporter` package writes query results to an
`io.Writer`. The `tinysql` CLI exposes CSV, JSON, JSONL/NDJSON, GeoJSON, and
TopoJSON as output modes.

| Format | Read | Write | Details |
| --- | --- | --- | --- |
| CSV and TSV (`.csv`, `.tsv`, `.tab`) | Import | Export | Delimiter, header, and type inference. The reader also accepts gzip-compressed CSV and TSV. |
| JSON (`.json`) | Import | Export | Object or array of objects. `ExportTableJSON` exports a database table directly. |
| JSON Lines (`.jsonl`, `.ndjson`) | Import | Export | One JSON object per line. |
| YAML (`.yaml`, `.yml`) | Import | Legacy `cmd/repl` output | A mapping or a sequence of mappings. YAML import requires the regular build. |
| XML (`.xml`) | Import | Export | Row-oriented documents with attributes and child elements. |
| Excel (`.xlsx`) | Import | Export | Import reads one worksheet, selected by name or defaulting to the first. Export writes one worksheet. |
| SQL scripts (`.sql`) | Run | Export | Run with `.read`, piped input, or `ExecScript`. `ExportSQL` writes `INSERT` statements. |
| GOB result sets | — | Export | `ExportGOB` serializes query results. Database snapshots use the APIs below. |
| Table manifests (JSON) | — | Export | Schema metadata, row count, and a SHA-256 data fingerprint. |

## Geospatial files

| Format | Read | Write | Details |
| --- | --- | --- | --- |
| GeoJSON (`.geojson`) | Import | Export | Features and feature collections. |
| TopoJSON (`.topojson`) | Import | Export | The importer can select a named object. |
| KML (`.kml`) | Import | — | Placemarks, ExtendedData, and common geometries. |
| OpenStreetMap XML (`.osm`, `.osm.xml`) | Import | — | Nodes and ways. |
| Shapefile (`.shp`, `.zip`) | Import | — | `shapefile` build tag. ZIP archives carry the Shapefile and optional DBF attributes. |
| GeoPackage (`.gpkg`, `.gpkx`, `.geopackage`) | Inspect and import | — | `sqliteimport` build tag. Choose a feature layer and geometry mode. |
| MBTiles (`.mbtiles`) | Open in place or import | Export | `sqliteimport` build tag. The importer can also build a read-only tinySQL tile artifact. |
| Routing graphs | Import | — | JSON, JSONL/NDJSON, and CSV via `ImportRoutingGraph`. `.rg` and extensions such as `.graph.json` select it in `ImportFile`. |

The `sqliteimport` paths require a native build. For geometry encodings and
coordinate-system rules, see the [geospatial standards guide](geospatial-standards.md).

## Databases and snapshots

| Format | Entry point | Details |
| --- | --- | --- |
| GOB database snapshots (`.gob`, `.gob.gz`) | `SaveToFile`, `SaveCompactToFile`, `LoadFromFile`, `ModeMemory` close | Whole-database snapshots for resident storage modes. New save-on-close files encode rows in compact blocks. |
| GOB table files (`.tbl`, `.tbl.gz`) | `disk`, `hybrid`, `index` | Table files grouped by tenant in a storage directory. Optional CRC-checked row blocks. |
| JSON table files (`.json`, `.json.gz`) | `json` | Individual table files and catalog metadata in a storage directory. |
| WAL logs and checkpoints | `wal`, `advanced_wal` | Continuous log files with GOB checkpoints. Advanced WAL supports gzip checkpoints. |
| Paged files (`tinysql.pages`) | `paged_index` | B+Tree-backed tables and indexes with a page-image WAL. Supports an opt-in compact integer encoding for new databases. |
| SQLite (`.sqlite`) | `sqlite` | `sqliteimport` build tag. SQLite tables written by this backend are directly readable by SQLite tools. tinySQL uses its metadata table to open them. |
| Analytical table snapshots (`.tsnap`) | `tinystore.Write`, `tinystore.Read` | Column-oriented storage for `TEXT`, `INT`, and `FLOAT` data. |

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

```sh
GOMAXPROCS=2 go test ./internal/importer -run '^$' -bench '^Benchmark(ImportStructuredFormats|FuzzyImportCSV|JSONImport|ImportXLSXWithMedia)$' -benchmem -count=4 -benchtime=250ms
GOMAXPROCS=2 go test -tags 'sqliteimport,shapefile' ./internal/importer -run '^$' -bench '^BenchmarkImport(KML|GeospatialStreams|SQLiteGeospatial)$' -benchmem -count=3 -benchtime=250ms
GOMAXPROCS=2 go test -tags sqliteimport ./internal/storage -run '^$' -bench '^Benchmark(SQLiteTableFile|JSONTableFile)$' -benchmem -count=4 -benchtime=250ms
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^BenchmarkOpenWALCheckpoint$/^AdvancedWALGzip$' -benchmem -count=3 -benchtime=250ms
GOMAXPROCS=2 go test ./tinystore -run '^$' -bench '^BenchmarkSnapshotNullableNumeric$' -benchmem -count=4 -benchtime=250ms
GOMAXPROCS=2 go test ./internal/exporter -run '^$' -bench '^Benchmark(StreamingExports|BinaryExports|AliasedExports|GeometryExports|ManifestFingerprint)$' -benchmem -count=4 -benchtime=250ms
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
