# tinySQL Data Migration Tool

Part of [tinySQL](../../README.md). migrate moves structured files and external
databases through an in-memory tinySQL workspace, where you can query, join,
filter, and aggregate data before exporting it.

It supports CSV/TSV, JSON/NDJSON, YAML, TOML, XML, GeoJSON/TopoJSON, KML, OSM XML,
routing graphs, and optional GeoPackage, MBTiles, and Shapefile formats. External
database support covers MySQL/MariaDB, PostgreSQL, SQLite, and SQL Server.

## Build

```bash
make build-migrate
# or
cd cmd/migrate
go build -o ../../bin/migrate .
go test ./...

# Use the registered SQLite driver for GeoPackage and MBTiles views
go build -tags=sqliteimport -o ../../bin/migrate .
```

Run migrate help or migrate <command> -h for the complete current flag list.

## Commands

| Command | Purpose |
| --- | --- |
| web | Browser workspace for files, SQL, connections, and export |
| interactive or repl | Interactive migration shell |
| import-file | Load a file into tinySQL and optionally query it |
| import-db | Copy an external table or query into tinySQL |
| export-file | Write a tinySQL table or query as CSV, JSON, NDJSON, YAML or TOML |
| export-db | Write a tinySQL table or query to an external database |
| pipeline | Run a file of load, connect, import, SQL, and export steps |

## Files

Load one file and query it immediately:

```bash
migrate import-file -file users.csv \
  -query "SELECT * FROM users WHERE age > 25"

migrate import-file -file data.csv -table customers \
  -query "SELECT * FROM customers" -output out.json -format json

migrate import-file -file feed.json.gz -table items -record-path data.items \
  -query "SELECT id FROM items" -format yaml

migrate export-file -files layers.toml -table layers -output layers.yaml

migrate export-file -files users.csv,orders.json \
  -query "SELECT u.name, COUNT(o.id) AS orders FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.name" \
  -output summary.csv
```

Use `-record-path` to import one nested mapping or a list of mappings from
JSON, YAML or TOML. This selects the standard importer and disables fuzzy
repair. Paths use case-sensitive keys and zero-based array positions such
as `groups.1.items`. See [nested documents](../../docs/file-formats.md#nested-documents).

JSON, NDJSON, YAML and TOML exports consume the query stream directly.
Choose `-format ndjson` for one complete JSON object per line. Queries
with sorting or grouping may still materialize the result in the engine.
A late query or encoding error can leave a partial output file.

The table name defaults to the input filename without its extension. CSV and
JSON import use fuzzy mode by default. It can repair common malformed input but
may skip up to 100 invalid rows; use -verbose to inspect warnings or
-fuzzy=false when every row must be accepted or rejected explicitly.

| Format | Extensions | Notes |
| --- | --- | --- |
| CSV | .csv, .tsv, .txt | Delimiter and header detection; fuzzy repair is available |
| JSON | .json, .jsonl, .ndjson | Objects, arrays, and line-delimited input |
| YAML | .yaml, .yml | Import mappings and sequences or export a sequence of rows |
| TOML | .toml | Import a table or array of tables and export `[[rows]]` without NULLs |
| XML | .xml | Structured importer |
| GIS | .geojson, .topojson, .kml, .osm | GeoJSON, topology, KML, and OSM XML |
| GeoPackage / MBTiles | .gpkg, .gpkx, .geopackage, .mbtiles | Native reader by default |
| Shapefile | .shp, .zip | Requires the shapefile build tag |
| Routing graph | .rg, .routinggraph, .graph.json | Node/edge graph interchange |

A multi-layer GeoPackage requires the public Go importer with an explicit
GeoPackageLayer; the CLI will not choose a layer silently. Projected geometry
stays in its native GeoPackageBinary form unless a safe conversion is selected.
See the [geospatial standards guide](../../docs/geospatial-standards.md).

## External databases

```bash
migrate import-db \
  -dsn "postgres://user:pass@localhost/mydb?sslmode=disable" \
  -source-table users -table users

migrate export-db \
  -dsn "sqlite:///tmp/output.db" \
  -files users.csv -table users -target users_backup
```

| Database | DSN example |
| --- | --- |
| PostgreSQL | `postgres://user:pass@localhost:5432/mydb?sslmode=disable` |
| MySQL/MariaDB | `mysql://user:pass@tcp(localhost:3306)/mydb` |
| SQLite | `sqlite:///tmp/data.db` |
| SQL Server | `sqlserver://user:pass@localhost:1433?database=mydb` |

Full-mode imports append rows, and full-mode exports append to the target. Check
the selected target before using a production database.

### SQLite round trip

Use the snapshot written by `import-db` as the source for `export-db`:

```bash
migrate import-db -dsn "sqlite:///tmp/source.db" \
  -source-table readings -db-file readings.gob.gz

migrate export-db -db-file readings.gob.gz -table readings \
  -dsn "sqlite:///tmp/target.db" -target readings_copy
```

The normal migration binary supports SQLite DSNs. New tinySQL snapshots use
compact GOB blocks. `-db-file` works in both export modes and replaces `-files`.
Exports read a standalone snapshot directly and recover committed changes if
the snapshot has a basic WAL. This leaves both files untouched. A damaged WAL
stops the export so the source can be repaired separately. Use a checkpointed
or stopped source when copying a database between processes.

Full export creates a table with `TEXT` columns by default. To preserve SQLite
column affinities and constraints, create the destination table first and pass
`-create=false` in full mode. The export binds BLOBs and `NULL` directly and
binds exact tinySQL `DECIMAL` values as text. Use a target column with `TEXT`
affinity when exact decimal digits matter.

### Incremental sync

For delete-aware upsert synchronization, choose incremental mode, provide a
stable key, and persist the tinySQL workspace across runs:

```bash
migrate import-db \
  -dsn "postgres://user:pass@localhost/mydb?sslmode=disable" \
  -source-table users -table users \
  -mode incremental -key-col id -db-file users.snapshot

migrate export-db \
  -dsn "postgres://user:pass@localhost/reporting?sslmode=disable" \
  -files users.csv -table users -target users \
  -mode incremental -key-col id
```

Incremental mode accepts a plain table, not a source query. It tracks keys,
row hashes, and an optional watermark in a durable state file. Use
`-allow-hash-identity` only when a full-row synthetic identity is suitable.

The planner skips building a deletion lookup when the current keys match
the previous sequence exactly. A different order still triggers a set
comparison. Without a watermark, the planner hashes every row and reuses
the previous digest string when the content matches. Binary cells feed
their bytes directly into SHA-256. Existing state files remain compatible.

For 10,000 unchanged rows, `BenchmarkIncrementalUnchanged` went from
2.90 to 0.86 MB allocated and from 3.10 to 1.86 ms per plan. This excludes
database I/O and state file writes. Figures are medians of five paired
200 ms runs on an M2 Max with Go 1.27.5 and `GOMAXPROCS=1`.

### SQLite migration benchmarks

Full export streams simple queries and writes bounded batches in one SQLite
transaction. Incremental export reuses prepared `UPDATE` and `INSERT`
statements. Imports reuse the temporary rows and literal storage within each
bounded batch.

| Workload | Median time before → after | Go allocation per operation |
| --- | --- | --- |
| Full import, 5,000 rows | 2.30 → 2.00 ms | 2.36 → 1.77 MB |
| Full export, 10,000 rows | 12.72 → 6.99 ms | 8.33 → 1.86 MB |
| Incremental upsert, 4,096 rows | 17.67 → 8.04 ms | 3.93 → 2.85 MB |

Measured on an Apple M2 Max with Go 1.27.5 and `GOMAXPROCS=2`. The full export
includes a SQLite commit. The incremental benchmark measures a mix of existing
and new rows and rolls back each transaction to keep the workload constant.

```bash
cd cmd/migrate
GOMAXPROCS=2 go test -run '^$' -bench '^(BenchmarkExternalImport|BenchmarkSQLiteMigrationExport|BenchmarkSQLiteIncrementalUpsert)$' -benchmem -count=5 -benchtime=300ms
```

## Pipeline and interactive shell

```bash
migrate pipeline -script migration.sql
migrate interactive
```

A pipeline is one command per line; normal SQL is run against tinySQL:

```sql
load data/users.csv AS users
connect pg postgres://user:pass@localhost/mydb?sslmode=disable
import pg "SELECT * FROM products WHERE active = true" AS products
CREATE TABLE summary (name TEXT, total FLOAT)
INSERT INTO summary SELECT u.name, SUM(o.amount) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.name
COPY SELECT * FROM summary INTO pg.customer_summary
```

The interactive shell supports the same load, connect, import, export, COPY,
tables, and SQL operations. Type help for its command list.

## Web workspace

```bash
migrate web -files data/users.csv,data/orders.json
# http://localhost:8080
```

The browser API provides POST /api/query, GET /api/tables,
GET /api/connections, POST /api/connect, POST /api/disconnect,
POST /api/import-file, POST /api/import-db, and POST /api/export.

The web mode listens on all interfaces by default and has no authentication or
TLS. Bind it only to a trusted local interface or place it behind appropriate
authentication and HTTPS before accepting remote traffic.
