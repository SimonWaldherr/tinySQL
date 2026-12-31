# tinySQL CLI (`tinysql`)

Part of [tinySQL](../../README.md). See the root guide for SQL, GIS, storage,
and import capabilities.

SQLite-style CLI for tinySQL: REPL, inline SQL, piped scripts,
`sqlite-utils`-style subcommands.

## Build

```bash
go build -o tinysql ./cmd/tinysql

# Add the optional SQLite storage backend.
scripts/with-sqlite.sh go build -tags=sqliteimport -o tinysql ./cmd/tinysql
```

## Usage

```
tinysql [FLAGS] [<database>] [SQL...]
tinysql <subcommand> [subcommand-flags] <database> [args...]
```

`<database>` is a path or `:memory:` (default). For a GOB snapshot, pass
`-storage memory` and the snapshot path. For a WAL database, pass its storage
mode and path. See [examples for opening both](../../docs/cli-guide.md#open-a-database).
Flags must come **before** `<database>` and before trailing SQL: Go's standard
flag parser stops at the first positional argument. Subcommands are matched on
the first argument, so they too must precede their flags.

## Flags

| Flag | Description | Default |
|------|-------------|---------|
| `-tenant` | Tenant/schema name | `default` |
| `-mode` | Output mode: `column`, `list`, `csv`, `json`, `jsonl`/`ndjson`, `yaml`, `toml`, `bson`, `table`, `geojson`, `topojson` | `column` |
| `-header` | Include column headers | `true` |
| `-echo` | Echo SQL before execution | `false` |
| `-profile` | Report elapsed statement time and execution stages on stderr | `false` |
| `-cmd` | Run this SQL and exit | — |
| `-batch` | Force batch mode (error if no SQL) | `false` |
| `-output` | Write output to this file, not stdout | — |
| `-geom-col` | Geometry column for `-mode geojson\|topojson` | auto-detected |
| `-version` | Print the build version and exit | — |
| `-storage` | Backend: `auto`, `memory`, `wal`, `disk`, `json`, `index`, `hybrid`, `advanced_wal`, `paged_index`, `sqlite` | `auto` |
| `-read-only` | Reject mutating statements | `false` |
| `-memory-limit` | Cache limit for `index`, `hybrid` and `paged_index`, e.g. `256MiB` | backend default |
| `-io-profile` | [I/O profile](../../docs/storage-guide.md#storage-io-profiles) for `paged_index`. Choose `auto`, `default` (fixed), `hdd`, `ssd`, `nvme` or `network`. Use `.stats` to see the active profile. | `auto` |
| `-wal-sync` | WAL durability: `full` or `normal` | `full` |
| `-sync-on-mutate` | Flush durable storage after every mutation | `false` |
| `-compress` | Compress disk-backed tables/checkpoints | `false` |

SQL input comes from `-cmd`, trailing SQL, or piped stdin, in that order. An
interactive invocation without SQL starts the REPL. In batch mode the CLI
accepts semicolon and standalone `GO` separators, stops on the first error,
and keeps earlier successful statements. See the [script example](../../docs/cli-guide.md#run-a-script).

The default `-storage auto` keeps the legacy snapshot workflow. Reopening a
GOB file replays its basic WAL. When saving the reopened database, the CLI
checkpoints through that WAL. Use `-storage memory` for a standalone snapshot
saved on close or `-storage wal` for an explicitly WAL-backed database.

`tinysql shell [FLAGS] [DATABASE]` (also `tinysql repl`) starts the integrated
interactive shell. The separate `cmd/repl` binary remains available for
existing automation, but new scripts and documentation should prefer the main
`tinysql` tool.

## BSON and JSON imports

Use `.import items.bson items` in the shell or call `tinysql.ImportBSON`
from Go. Each row is a length-prefixed BSON document. Concatenate documents
without separators. Redirect binary output to a file.

```sh
./tinysql -mode bson :memory: "SELECT 42 AS id" > items.bson
(cd cmd/query_files && go run . -output json -query 'SELECT * FROM items' ../../items.bson)
```

The standard JSON and BSON importers use the union of keys from the first
`SampleRecords` documents (default 500), sorted by key. Missing fields become
SQL NULL. Keys first seen after the sample are ignored. Increase the sample
for sparse data. JSON integer literals within the signed 64-bit range retain
their precision in INT columns.

The BSON codec uses only the Go standard library. Direct projections and
aliases preserve BSON type tags and payloads, including all binary subtypes,
ObjectIDs, Decimal128, timestamps, regular expressions and embedded documents.
For example, `SELECT JSON_EXTRACT(doc, 'photo') AS photo FROM items` retains
the subtype of a binary field. A cast, a computed replacement or a conversion
through ordinary JSON can discard the original type. SQL determines the output
field order and names, so whole documents may differ from their input bytes.

In Go, generic binary (subtype 0) is a `[]byte`. Other binary subtypes and
BSON-specific types use `tinysql.BSONValue`. Its `Type` is the wire type,
and `Raw` is the original value payload stored as an immutable byte string.
Use `value.Binary()` to retrieve the bytes, subtype and success flag.
Construct a typed binary cell with `tinysql.NewBSONBinary(0x80, data)`.
SQL comparisons expose ObjectIDs as hexadecimal and Decimal128 as text.
A type mismatch after sampling skips the row and appears in
`ImportResult.Errors`.

The default BSON document limit is 16 MiB.
Set `ImportOptions.MaxRecordBytes` to change it. `MaxInputBytes` limits the
entire stream. From Go, use `exporter.ExportBSON` for a result set or
`exporter.ExportBSONStream` for an open result stream.

## Streaming output

The regular build supports `-mode yaml` and `-mode toml` for both streams
and materialized results. Use `.import feed.json.gz items --record-path data.items`
to select a nested array in JSON, YAML or TOML. See
[nested documents](../../docs/file-formats.md#nested-documents) for paths,
field checks and TOML NULL handling.

For `SELECT` statements, `-mode list`, `csv`, `json`, `jsonl`, `ndjson`, `yaml`, `toml`, and `bson`
consume the engine stream directly. `jsonl` and `ndjson` emit one complete JSON
object per line, which is ideal for pipes and long-running exports. `json`
emits one valid JSON array while rows arrive. `list` writes each row in one
operation. `column`, `table`, `geojson`, and `topojson` retain materialized
output because they need whole-result layout or topology construction.

The engine preserves exact semantics: queries requiring a global result first
(for example `ORDER BY`, `GROUP BY`, joins, or `DISTINCT`) begin output after
their result is materialized. Ctrl+C cancels an in-flight batch or REPL query;
in the REPL it returns to the prompt rather than terminating a goroutine.

## REPL

Prompt is `tinysql> ` (`   ...> ` while a statement is incomplete). Ctrl+C
discards a partial statement; on an empty buffer it exits. While a query is
running, Ctrl+C cancels that query and returns to the prompt.
Both shells resume scanning from the last checked line when you paste a
multiline statement, including triggers and quoted values.

| Command | Description |
|---------|-------------|
| `.help` | Show help |
| `.exit` / `.quit` | Exit |
| `.tables` | List table names |
| `.schema ?TABLE?` | Show CREATE statements |
| `.mode MODE` | Set output mode (no arg: print current) |
| `.headers on\|off` | Toggle header display |
| `.timer on\|off\|profile` | Show total or detailed SQL timing, or report the current mode without an argument |
| `.nullvalue STRING` | Print STRING for NULL values |
| `.read FILENAME` | Execute SQL in FILENAME |
| `.save FILE [--compact]` | Write a GOB snapshot. Compact snapshots support `memory`, `wal`, and `advanced_wal`. |
| `.dump [TABLE...]` | Dump tables as INSERT statements |
| `.import FILE [TABLE] [--record-path PATH]` | Import a file into a table (CSV, JSON, GeoJSON, TopoJSON, KML, OSM XML, GeoPackage, MBTiles, ...) |
| `.count [TABLE...]` | Show row counts |
| `.stats` | Database statistics |

### REPL benchmarks

On an Apple M2 Max with Go 1.27.5, scanning and splitting the input for a
1,000-statement trigger took 0.83 ms, down from 171 ms. Streaming 10,000 rows
as `list` output used one write per row, down from six in the three-column
fixture. The output benchmark includes query execution.

```sh
GOMAXPROCS=2 go test ./cmd/repl -run '^$' -bench '^BenchmarkREPLMultilineTrigger$' -benchmem -count=3
GOMAXPROCS=2 go test ./cmd/tinysql -run '^$' -bench '^BenchmarkCLI(ListOutput|ResultExport)$' -benchmem -count=3
```

## Query timing

Use `.timer profile` in the shell or `-profile` on the command line to measure
each statement while receiving its ordinary results.

```bash
./tinysql -profile data.tsql "SELECT id, total FROM orders WHERE total > 100 ORDER BY total"
./tinysql query -profile -mode json data.tsql "SELECT COUNT(*) FROM orders" > result.json
```

The timing report goes to stderr. It shows total elapsed time, SQL parsing,
database execution, and result formatting and writing separately. Profile
mode materializes results before formatting, including in CSV and JSON modes.
Each execution stage reports its inclusive time and its own time (`Self`),
plus invocation and row counts. Start with the largest `Self` value to find
where execution spent time. See [Query analyzer](../../docs/query-analyzer.md)
for the SQL equivalent and how to interpret measurements.

## Subcommands

Subcommand flags must precede the database argument.

```bash
./tinysql tables mydb.dat  # -tenant NAME, -json
./tinysql schema mydb.dat  # CREATE statements; -tenant NAME
./tinysql query -mode csv mydb.dat "SELECT * FROM users"  # -tenant, -mode (default table)
./tinysql insert mydb.dat users '{"id":1,"name":"Alice"}' # JSON rows; -tenant NAME
./tinysql check migration.sql  # -json for a structured report
```

`tinysql check [-json] [file|-]` parses a complete script with the same
semicolon, `GO`, and trigger-body rules as batch execution. Omit the filename
or use `-` to read stdin. The command opens no database. It checks syntax
and reports the starting line of each invalid statement. It exits with status
1 if there are diagnostics or the input cannot be read. Schema references,
constraints, and other runtime behavior require execution against a database.

```bash
./tinysql check -json - < migration.sql
```

JSON output contains `source`, `ok`, `statements`, and a `diagnostics` array.
Each diagnostic gives a one-based `line` and a `message`. Parser diagnostics
also give the one-based `statement` number. File and stdin read errors are
written to stderr.

## Examples

```bash
./tinysql --version
./tinysql shell -storage disk data/
cat setup.sql | ./tinysql mydb.dat
./tinysql -cmd "INSERT INTO log VALUES (NOW(), 'ping')" mydb.dat
./tinysql -output report.txt -mode json mydb.dat "SELECT * FROM sales"
./tinysql -mode jsonl -storage hybrid -memory-limit 256MiB data/ "SELECT * FROM sales"
```

## Geospatial interoperability

CRS identifiers, WMS bounding boxes, and TileMatrix coordinates can be
calculated directly in SQL:

```sql
SELECT CRS_NORMALIZE('urn:ogc:def:crs:EPSG::25832'),
       CRS_AXIS_ORDER('http://www.opengis.net/def/crs/EPSG/0/3035');

SELECT WMS_BBOX(11, 48, 12, 49, 'EPSG:4326', '1.3.0'),
       TILE_MATRIX_BBOX(100000, 500000, 10, 256, 256, 2, 3, 'topLeft');
```

`.import features.gpkg features` imports a single-layer OGC GeoPackage in the
default native build. Use the public Go importer when a package has multiple
feature layers and select one with `GeoPackageLayer`. Projected geometry is
kept as GeoPackageBinary by default instead of being mislabeled as GeoJSON.
See the [standards guide](../../docs/geospatial-standards.md) for supported
profiles and format boundaries.
