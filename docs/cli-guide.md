# Using tinySQL from the Command Line

Use `tinysql` for interactive queries, SQL scripts, and file exports. The
[command reference](../cmd/tinysql/README.md) lists flags, output modes, and
shell commands.

## Run a script

From the repository root, build the CLI and pass a script on standard input.

```sh
make build
./bin/tinysql -batch -mode csv :memory: <<'SQL'
CREATE TABLE readings (id INT PRIMARY KEY, value INT);
INSERT INTO readings VALUES (1, 42), (2, 58)
GO
SELECT id, value FROM readings ORDER BY id;
SQL
```

Pass a file with `./bin/tinysql -batch :memory: < script.sql`, or run
`.read script.sql` from the interactive shell. The splitter accepts semicolons
and standalone `GO` lines. Place flags before the database path.

Script execution stops at the first error and keeps earlier successful
statements. Use a [`database/sql` transaction](developer-integration.md#transactions-and-savepoints)
for a group of commands that must commit or roll back together.

Run `./bin/tinysql check -json script.sql` in CI to check script syntax
without opening a database. The JSON report includes a line number for each
diagnostic, and an invalid script exits with status 1.

## Open a database

Run `./bin/tinysql shell :memory:` for an interactive session. Specify a
storage mode when working with a file.

```sh
./bin/tinysql shell -storage memory ./data/readings.gob
./bin/tinysql shell -storage advanced_wal ./data/readings.wal
```

The first command loads a GOB snapshot into memory and saves it on close.
The second uses `readings.wal` for the log and `readings.wal.checkpoint` for
the checkpoint. Use the same `-storage` option on subsequent opens. See the
[storage guide](storage-guide.md#which-mode-should-i-use) for the other modes.

For `paged_index`, the CLI chooses an
[I/O profile](storage-guide.md#storage-io-profiles) automatically.
Use `.stats` in the shell to see the active profile. On read-only paged
databases this reads the catalog without loading the tables. Pass
`-io-profile default` for fixed windows or select a specific device.
This example forces the hard drive profile with a 16 MiB cache.

```sh
./bin/tinysql query -storage paged_index -read-only -io-profile hdd \
  -memory-limit 16MiB ./corpus 'SELECT tile, COUNT(*) FROM features GROUP BY tile'
```

## Other commands

| Command | Purpose |
|---|---|
| `cmd/repl` | Legacy standalone interactive SQL REPL |
| `cmd/server` | HTTP JSON API and gRPC server |
| `cmd/tinysqld` | Lightweight admin/health daemon |
| `cmd/sqltools` | Format, validate, explain, and REPL helpers |
| `cmd/query_files` | Query CSV, JSON, and XML files with SQL |
| `cmd/query_files_wasm` | Static browser playground used by gh-pages |
| `cmd/fsql` | Query filesystem metadata and file contents with SQL |
| `cmd/studio` | Desktop GUI |
| `cmd/wasm_browser` | Browser WebAssembly build |
| `cmd/tinysql-mcp-server` | Serves a tinySQL database over MCP for LLM agents |

See the [command index](../cmd/README.md) for the full list and the
[development guide](development-guide.md) for build targets.

Security note: `cmd/server` defaults to authentication off and listens on all
interfaces. Use `-auth`, bind to localhost, and configure TLS before exposing
it outside a trusted environment.

## Browser playground

The [gh-pages playground](https://simonwaldherr.github.io/tinySQL/) is built
from `cmd/query_files_wasm` and runs tinySQL as WebAssembly with no backend:

- local-first file analytics for CSV, JSON, JSONL/NDJSON, YAML, TOML, XML, Excel,
  GeoJSON, KML, OSM XML, and routing graph files;
- SQL joins, CTEs, window functions, exports, schema inspection, and persisted
  browser snapshots;
- geodata recipes for distance matrices, radius filters, bounding boxes, zones,
  routing graph edges, and node lookups;
- full-text search, vector search, hybrid retrieval, and in-memory stored
  procedure examples;
- shareable demo URLs with SQL and sample data encoded in the URL hash;
- a pre-compressed WASM companion with a streaming-decompression loader for
  lower static-host download cost, plus an uncompressed fallback;
- Excel and Shapefile parsers loaded from the CDN on first use. The SQL
  engine and ordinary CSV and JSON imports can start without them.

```bash
make build-gh-pages-demo
```

This builds and validates a local preview. `make check-gh-pages-demo` checks
existing output. The [Pages workflow](../.github/workflows/pages.yml) publishes
the playground and SQL function reference from `main`; pull requests run build
checks. See the [publication setup and compatible branch targets](./development-guide.md#github-pages)
in the development guide.

To embed tinySQL as WASM in your own frontend instead of using the demo, see
the [Developer Integration Guide](./developer-integration.md).
