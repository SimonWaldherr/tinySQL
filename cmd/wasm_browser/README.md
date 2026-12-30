# tinySQL WASM Browser

Part of [tinySQL](../../README.md). For the fuller local-first browser app and
GIS editor, see [query_files_wasm](../query_files_wasm/README.md).

This command compiles tinySQL to WebAssembly and serves a small browser UI. The
engine runs in the browser after the initial asset download.

## Build and run

```bash
cd cmd/wasm_browser
./build.sh --build-only
./build.sh --serve                    # http://localhost:8080
./build.sh --skip-build --serve       # serve existing assets
```

The build creates web/tinySQL.wasm, an optional gzip companion, and
web/wasm_exec.js. To serve manually:

```bash
GOOS=js GOARCH=wasm go build -tags=tinysql_minimal -trimpath -ldflags="-s -w" -o web/tinySQL.wasm .
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" web/
cd web && python3 -m http.server 8080
```

The default `WASM_PROFILE=minimal` builds without external Go modules.
It omits SQL `HTTP()`, `HTML_TEMPLATE()`, YAML, TOML, the HTTP problem writer
and password authentication. Creating users and changing passwords return
errors. Use `WASM_PROFILE=full` with Go for these features. TinyGo retains
its target-specific restrictions. See the
[dependency inventory and offline build](../../docs/dependencies.md).
Set `WASM_OPTIMIZE=false` to skip Binaryen optimisation. Always distribute
`wasm_exec.js` from the same build alongside the WASM binary.

## Included UI

- multi-statement SQL editor and result table;
- schema inspector;
- CSV and JSON result export;
- restored editor state, selected demo, and database snapshot;
- generated SQL helpers for CRS, WMS axis order, OGC TileMatrix, WKB/EWKB, and
  GeoPackageBinary.

The browser build excludes the path-based sqliteimport GeoPackage and MBTiles
reader. See the [geospatial standards guide](../../docs/geospatial-standards.md)
for supported formats and profiles.

## JavaScript API

The module exposes window.tinySQL:

| Function | Purpose |
| --- | --- |
| tinySQL.open([dsn]) | Open an in-memory database |
| tinySQL.close() | Close the current connection |
| tinySQL.exec(sql) | Execute a statement |
| tinySQL.query(sql) | Execute a query and return rows |
| tinySQL.exportDB() | Return a base64 GOB snapshot |
| tinySQL.importDB(snapshot, [dsn]) | Replace the current database from a snapshot |
| tinySQL.listTables() | Return table metadata |
| tinySQL.describeTable(table) | Return column definitions |

Snapshot imports select the `default` tenant unless an optional `mem://?tenant=...`
DSN is supplied. Use the same tenant as `open()` to access its restored tables;
the snapshot itself includes all tenants.

## Notes

The database is in memory. The demo saves a compact snapshot to localStorage
after successful mutations and restores it on reload; clear site data for the
demo origin to reset it.

WASM assets must be served over HTTP rather than file URLs. Modern browsers
load the gzip companion through DecompressionStream when possible; other
browsers and already-compressing hosts fall back to the uncompressed module.

Browser and Node builds use an adaptive result bridge: larger JSON-compatible
primitive results cross the WASM boundary in blocks of at most 1,024 rows and a
conservative 256 KiB encoded-row budget. Small results keep a single transfer.
Special values and oversized rows use direct conversion; neighboring blocks
still use the fast path. Callers receive the same native JavaScript response
shape. Set window.tinySQLWasmDebug to true before loading the module to enable
diagnostic logs.

The synchronous `query()` API still materializes the complete result. Blocks
limit temporary JSON buffers, not database or result memory. Use SQL `LIMIT` and
projections to reduce large responses, or the worker-based
[query_files_wasm app](../query_files_wasm/README.md) for a responsive UI.
See [WASM result performance](../../docs/wasm-result-performance.md) for benchmark
commands and compatibility guarantees.

For Node.js, see [wasm_node](../wasm_node/README.md).
