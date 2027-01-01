# Dependencies by build profile

The minimal browser and Node builds require **zero external Go modules**.
They use Go 1.27.3 or newer, tinySQL source and the Go standard library.
Ship the matching `wasm_exec.js` from the compiler with the binary. The host
browser or Node supplies WebAssembly and Web Crypto. No npm package is
needed to load the engine.

| Target | External Go modules | External Go packages |
| --- | ---: | ---: |
| Browser or Node, `tinysql_minimal` | 0 | 0 |
| Browser or Node, full | 3 | 8 |
| Go library, default on Darwin arm64 | 5 | 13 |
| Go library, `tinysql_minimal` on Darwin arm64 | 3 | 7 |

Counts use `go list -deps` and exclude standard packages and the main
module. OS, architecture and build tags can change the result. The full
browser and Node commands use `go-toml/v2` and its four helper packages,
`yaml.v3`, and the `bcrypt` and `blowfish` packages from `x/crypto`.
Native Go builds also use `google/uuid` and platform-specific `x/sys`
packages. The public Go API normally includes Argon2id and BLAKE2b from
`x/crypto` for passphrase derivation.

## Go features used by the engine

The main module declares Go 1.27.3 and selects toolchain 1.27.5. These
features need no external modules or experimental compiler options.

| First stable release | Use in tinySQL |
| --- | --- |
| [Go 1.24](https://go.dev/doc/go1.24) | `strings.FieldsSeq` yields words on demand for [document processing](rag-serving-performance.md#document-processing). The benchmark uses `testing.B.Loop` to exclude input preparation. |
| [Go 1.25](https://go.dev/doc/go1.25) | `sync.WaitGroup.Go` starts FTS index maintenance workers. A `testing/synctest` test uses virtual time to verify that the caller waits for peers before rethrowing a worker panic. |
| [Go 1.26](https://go.dev/doc/go1.26) | `errors.AsType` extracts wrapped SQLSTATE and CSV parse errors. The Green Tea garbage collector is enabled by default in the standard toolchain. |
| [Go 1.27](https://go.dev/doc/go1.27) | The generic method `packedIntegerIndex.buildCodes[T]` selects a fixed-width slice for integer keys. `strings.CutLast` separates qualified column names in grouped results and empty projections. |

## What changes in minimal WASM

* The scripts for [Browser](../cmd/wasm_browser/README.md) and
  [Node](../cmd/wasm_node/README.md) default to `WASM_PROFILE=minimal`.
  Use `WASM_PROFILE=full` for SQL HTTP, HTML templates, YAML, TOML or
  password management. Standard Go builds retain HTML escaping in both profiles.
* With `GOOS=js GOARCH=wasm` and `-tags=tinysql_minimal`, `CREATE USER`
  and `ALTER USER ... WITH PASSWORD` return an error. `Authenticate`
  always returns false. Creating a user cannot enable access control in
  this profile. Applications that require password enforcement must use
  the full build and check setup errors before accepting queries.
* Go embedders targeting this same minimal JS profile cannot call
  `DeriveKeyFromPassphrase`. Use a full build for Argon2id. The native
  `tinysql_minimal` build retains password support and passphrase derivation.
* Both JS profiles use Go's standard UUID implementation with a binary
  adapter for existing GOB snapshots. SQL `UUID()` still generates version 4.
  The native Go importer retains its original concrete UUID type.
* The separate Query Files playground normally builds with `no_http`.
  Its default build includes document codecs. It can also be compiled
  explicitly with `tinysql_minimal` for the same reduced feature set.

## Verify the build

With the Go toolchain already installed, run from the repository root.
An empty module cache and disabled proxy make unexpected downloads fail.

```sh
(
  set -eu
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  export GOWORK=off GOPROXY=off GOMODCACHE="$work/mod" GOCACHE="$work/build"
  export GOOS=js GOARCH=wasm
  go build -mod=readonly -tags=tinysql_minimal -trimpath -o "$work/" \
    ./cmd/wasm_browser ./cmd/wasm_node
  go list -mod=readonly -tags=tinysql_minimal -deps \
    -f '{{if not .Standard}}{{if not (and .Module .Module.Main)}}{{.ImportPath}}{{end}}{{end}}' \
    . ./cmd/wasm_browser ./cmd/wasm_node
)
```

The list should be empty. `make wasm-smoke` checks the minimal dependency
graph, builds both profiles and runs the JavaScript contracts under Node.
It also needs the full build's dependencies. To inspect any other target,
change the package and tags in the following command.

```sh
GOOS=js GOARCH=wasm go list -deps \
  -f '{{if and .Module (not .Module.Main)}}{{.Module.Path}} {{.ImportPath}}{{end}}' \
  ./cmd/wasm_browser
```

## Optional SQLite driver

The root module has six direct requirements and no indirect requirements.
Native builds inspect GeoPackage catalogs and import vector layers without
a driver. They also support [MBTiles point reads, scans and imports](tiles-routing-serving.md#read-an-existing-mbtiles-file).
Both formats require a finalized UTF-8 SQLite file with standard pages.
Checkpoint the database and close its writers before opening the file.
The reader rejects a nonempty WAL or rollback journal. The maximum record
size is 32 MiB. The reader decodes tables and indexes directly and never
executes SQL from the file.

Use the driver for `ModeSQLite`, MBTiles export, conversion to paged tile
artifacts (`tiles.ImportMBTiles`) and queries that need SQLite views.
Applications using those features need **both** the `sqliteimport` build
tag and a driver registered as `sqlite` with `database/sql`. Add the
separate `extensions/sqlite` module to the application and register it once
in the main package.

```go
import _ "github.com/SimonWaldherr/tinySQL/extensions/sqlite"
```

With only the tag, reads use the native path and operations that require
SQLite report the missing driver. Applications already registering the
same driver can keep their existing import. `cmd/migrate` and
`cmd/tinyTiles` register the driver in their own modules, and
`benchmarks/fourengines` keeps its own SQLite comparisons.

From a checkout, the helper script uses a temporary Go workspace and a
build overlay to register the extension for one invocation. It leaves the
root module files unchanged. Tests that need a live SQLite instance skip
when no driver is present. The `sqlitecompare` tag makes a missing driver
an error in those tests.

```sh
make check-sqlite-deps
make test-sqlite
scripts/with-sqlite.sh go build -tags=sqliteimport -o bin/tinysql ./cmd/tinysql
scripts/with-sqlite.sh go test -tags=sqliteimport,sqlitecompare ./...
(cd benchmarks/sqlite && go test -bench '^BenchmarkMBTilesLookup$' -benchmem .)
```

The standalone comparison builds flat, hashed and normalized archives, compares
all requested bytes against SQLite and times prepared point reads on the
same files. For other SQLite benchmarks in the root module, prefix the
`go test` command with `scripts/with-sqlite.sh`.

## Go module inventory

The 17 tracked `go.mod` files declare 72 distinct external modules.
The tables group them by purpose. Direct means explicitly required in at
least one manifest. Indirect includes requirements pulled in by tests,
platform support or a dependency's tools. Each row gives the selected
version across these manifests. The nested modules reference tinySQL
itself through local replacements. Use `go mod why -m MODULE` inside the
relevant module to trace an import chain.

### Root module

| Module | Version | Requirement | Purpose |
| --- | --- | --- | --- |
| `github.com/google/uuid` | `v1.6.0` | Direct | Native UUID values, parsing, generation and compatibility with stored data. |
| `github.com/pelletier/go-toml/v2` | `v2.2.4` | Direct | TOML parsing and serialization for document functions and imports. |
| `gopkg.in/yaml.v3` | `v3.0.1` | Direct | YAML parsing and serialization for document functions and imports. |
| `golang.org/x/crypto` | `v0.62.0` | Direct | bcrypt password hashing and verification, plus Argon2id key derivation in the Go API. |
| `golang.org/x/sys` | `v0.51.0` | Direct | CPU feature checks, filesystem operations, storage detection and platform-specific synchronization. |
| `golang.org/x/text` | `v0.45.0` | Direct | Unicode table generation and conformance tests for FTS5. Some nested modules also need text processing. |

### SQLite extension, tools and comparisons

| Module | Version | Requirement | Purpose |
| --- | --- | --- | --- |
| `modernc.org/sqlite` | `v1.64.0` | Direct | Pure Go SQLite driver for optional SQLite storage, imports, integration tests and comparisons. |
| `modernc.org/libc` | `v1.83.2` | Indirect | C runtime operations for the translated SQLite implementation. |
| `modernc.org/mathutil` | `v1.7.1` | Indirect | Integer arithmetic helpers for SQLite and its runtime. |
| `modernc.org/memory` | `v1.13.2` | Indirect | Memory allocation for the translated runtime. |
| `github.com/dustin/go-humanize` | `v1.1.0` | Indirect | Human-readable numeric formatting in runtime diagnostics. |
| `github.com/mattn/go-isatty` | `v0.0.24` | Indirect | Terminal detection in the platform compatibility layer. |
| `github.com/ncruces/go-strftime` | `v1.2.1` | Indirect | C-style date and time formatting in the SQLite stack. |
| `github.com/remyoudompheng/bigfft` | `v0.0.0-20230129092748-24d4a6f8daec` | Indirect | Large integer multiplication used by mathutil. |
| `golang.org/x/tools` | `v0.53.0` | Indirect | Go package loading in libc tests reached through SQLite by nested modules. |

### Migration, Formigo and comparison benchmarks

| Module | Version | Requirement | Purpose |
| --- | --- | --- | --- |
| `github.com/go-sql-driver/mysql` | `v1.10.1` | Direct | MySQL source connections in the migration tool and comparison benchmarks. |
| `filippo.io/edwards25519` | `v1.2.0` | Indirect | Edwards curve arithmetic used by the MySQL driver for authentication. |
| `github.com/lib/pq` | `v1.12.3` | Direct | PostgreSQL source connections in the migration tool. |
| `github.com/microsoft/go-mssqldb` | `v1.11.0` | Direct | SQL Server connections in Formigo and the migration tool. |
| `github.com/golang-sql/civil` | `v0.0.0-20220223132316-b832511892a9` | Indirect | SQL Server date and time values without a time zone. |
| `github.com/golang-sql/sqlexp` | `v0.1.0` | Indirect | Additional database/sql driver interfaces used by SQL Server. |
| `github.com/shopspring/decimal` | `v1.4.0` | Indirect | Fixed-precision decimal conversion for SQL Server. |
| `github.com/mattn/go-sqlite3` | `v1.14.53` | Direct | CGO SQLite comparison driver in the four-engine benchmark. |

### Server and MCP tools

| Module | Version | Requirement | Purpose |
| --- | --- | --- | --- |
| `google.golang.org/grpc` | `v1.83.2` | Direct | RPC transport and service bindings for the server. |
| `google.golang.org/protobuf` | `v1.36.12` | Direct | Protocol Buffer message types and encoding. |
| `google.golang.org/genproto/googleapis/rpc` | `v0.0.0-20260904194346-d0f1323225a4` | Indirect | Generated RPC status and error types. |
| `golang.org/x/net` | `v0.65.0` | Indirect | Networking and HTTP/2 utilities used by gRPC and Studio. |
| `github.com/modelcontextprotocol/go-sdk` | `v1.7.0` | Direct | MCP sessions, transports and tool registration. |
| `github.com/google/jsonschema-go` | `v0.4.3` | Indirect | Schema inference and validation for tool arguments. |
| `github.com/segmentio/asm` | `v1.2.1` | Indirect | Platform-specific primitives for Segment encoding. |
| `github.com/segmentio/encoding` | `v0.5.4` | Indirect | JSON parsing and encoding used by the MCP stack. |
| `github.com/yosida95/uritemplate/v3` | `v3.0.2` | Indirect | URI template matching and expansion for MCP resources. |
| `golang.org/x/oauth2` | `v0.36.0` | Indirect | OAuth 2 token and authorization support in the SDK. |
| `golang.org/x/sync` | `v0.25.0` | Indirect | Concurrent task coordination for MCP and PostgreSQL test dependencies. |
| `golang.org/x/time` | `v0.15.0` | Indirect | Rate limiting for the MCP stack. |

### Studio desktop application

| Module | Version | Requirement | Purpose |
| --- | --- | --- | --- |
| `github.com/wailsapp/wails/v2` | `v2.15.0` | Direct | Desktop window, Go to JavaScript bindings and application lifecycle. |
| `git.sr.ht/~jackmordaunt/go-toast/v2` | `v2.0.3` | Indirect | Windows desktop notifications. |
| `github.com/bep/debounce` | `v1.2.1` | Indirect | Coalescing rapid events in Wails. |
| `github.com/go-ole/go-ole` | `v1.3.0` | Indirect | Windows COM and OLE interoperation. |
| `github.com/godbus/dbus/v5` | `v5.2.2` | Indirect | Linux desktop integration over D-Bus. |
| `github.com/gorilla/websocket` | `v1.5.3` | Indirect | WebSocket connections in the Wails web stack. |
| `github.com/jchv/go-winloader` | `v0.0.0-20250406163304-c1995be93bd1` | Indirect | Loading Windows runtime libraries. |
| `github.com/labstack/echo/v4` | `v4.15.4` | Indirect | HTTP routing and middleware for the asset server. |
| `github.com/labstack/gommon` | `v0.5.0` | Indirect | Shared logging and HTTP utilities for Echo. |
| `github.com/leaanthony/go-ansi-parser` | `v1.6.1` | Indirect | Parsing terminal color sequences for Wails output. |
| `github.com/leaanthony/gosod` | `v1.0.4` | Indirect | Templating embedded application assets. |
| `github.com/leaanthony/slicer` | `v1.6.0` | Indirect | Slice utilities for Wails platform and menu code. |
| `github.com/leaanthony/u` | `v1.1.1` | Indirect | Optional settings with an explicit unset state. |
| `github.com/mattn/go-colorable` | `v0.1.15` | Indirect | Colored console output on Windows. |
| `github.com/pkg/browser` | `v0.0.0-20240102092130-5ac0b6a4141c` | Indirect | Opening links in the system browser. |
| `github.com/pkg/errors` | `v0.9.1` | Indirect | Error wrapping and stack context. |
| `github.com/rivo/uniseg` | `v0.4.7` | Indirect | Unicode grapheme segmentation and display width. |
| `github.com/samber/lo` | `v1.53.0` | Indirect | Collection utilities used by Wails. |
| `github.com/tkrajina/go-reflector` | `v0.5.8` | Indirect | Reflection utilities for Go bindings. |
| `github.com/valyala/bytebufferpool` | `v1.0.0` | Indirect | Reusable byte buffers for HTTP templates. |
| `github.com/valyala/fasttemplate` | `v1.2.2` | Indirect | Template substitution in Echo middleware. |
| `github.com/wailsapp/go-webview2` | `v1.0.23` | Indirect | Windows WebView2 integration. |
| `github.com/wailsapp/mimetype` | `v1.4.1` | Indirect | MIME detection for served files. |

### Go interoperability tests

| Module | Version | Requirement | Purpose |
| --- | --- | --- | --- |
| `gorm.io/gorm` | `v1.31.1` | Direct | GORM compatibility tests. |
| `gorm.io/driver/postgres` | `v1.6.0` | Direct | PostgreSQL dialect used by the GORM tests. |
| `github.com/jackc/pgpassfile` | `v1.0.0` | Indirect | PostgreSQL password file parsing for pgx. |
| `github.com/jackc/pgservicefile` | `v0.0.0-20240606120523-5a60cdf6a761` | Indirect | PostgreSQL service file parsing for pgx. |
| `github.com/jackc/pgx/v5` | `v5.6.0` | Indirect | PostgreSQL driver used by the GORM dialect. |
| `github.com/jackc/puddle/v2` | `v2.2.2` | Indirect | Connection pool primitives used by pgx. |
| `github.com/jinzhu/inflection` | `v1.0.0` | Indirect | Pluralization and table naming in GORM. |
| `github.com/jinzhu/now` | `v1.1.5` | Indirect | Date and time parsing for GORM. |
| `github.com/kr/text` | `v0.2.0` | Indirect | Text formatting used by test dependencies. |
| `github.com/rogpeppe/go-internal` | `v1.16.0` | Indirect | Helpers used by the GORM module’s test dependencies. |
| `github.com/jmoiron/sqlx` | `v1.4.0` | Direct | SQL scanning and named parameter compatibility tests. |
| `github.com/Masterminds/squirrel` | `v1.5.4` | Direct | SQL query builder compatibility tests. |
| `github.com/lann/builder` | `v0.0.0-20180802200727-47ae307949d0` | Indirect | Immutable builder operations for Squirrel. |
| `github.com/lann/ps` | `v0.0.0-20150810152359-62de8c46ede0` | Indirect | Persistent data structures for the builder. |

## Bindings and optional frontend dependencies

| Component | Dependencies and purpose |
| --- | --- |
| C bindings and ODBC | CGO and a C toolchain for the shared library. ODBC clients use the platform driver manager. |
| Swift | The local CTinySQL binary, CoreFoundation, Security and the system resolver library. No remote Swift package. |
| Python | The standard library loads the native library with ctypes. Packaging uses setuptools 64 or newer and wheel. |
| Rust | serde_json 1 handles structured values across the native interface. |
| Query Files browser tests | @playwright/test 1.64.1, playwright and playwright-core drive browser tests. |
| Query Files optional imports | SheetJS xlsx 0.18.5 reads spreadsheets. shpjs 6.2.0 reads shapefiles. |
| Map demos | Leaflet 1.9.4 and MapLibre GL 4.7.1 render interactive maps. |
| Other web interfaces and presentations | Bootstrap 5.3.3 and Bootstrap Icons 1.11.3 provide styles and components. Monaco 0.40.0 provides editing. Reveal.js 4 presents slides. |
| WASM tooling | The Go compiler supplies wasm_exec.js. Node runs integration tests. Binaryen's wasm-opt is optional for size optimization. TinyGo is an alternative compiler with its own runtime and target restrictions. |

These components are separate from the minimal engine. For example, a demo
page may load map or spreadsheet libraries from a CDN even when its SQL
engine was built entirely offline.
