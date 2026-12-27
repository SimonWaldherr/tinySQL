# tinySQL developer integration

tinySQL can run directly in a Go process, through `database/sql`, in a
browser/WebAssembly application, or inside Rust, Python, Swift and C programs
through the shared C ABI. Choose the smallest integration surface that fits
the host; the [language bindings guide](language-bindings.md) compares the
non-Go hosts. For storage, DSN options, durability, and read-only serving, use
the [storage guide](storage-guide.md); for retrieval applications, start with the
[RAG guide](rag-guide.md).

| Host | Start with | Use it when |
| --- | --- | --- |
| Go application | `tinysql.NewDB`, `ExecSQLArgs`, `ExecScript` | You need direct control of the database and statements. |
| Existing SQL-oriented Go application | `github.com/SimonWaldherr/tinySQL/driver` | The application already uses `database/sql`. |
| Browser application | `cmd/query_files_wasm` | Data and queries should run locally in WebAssembly. |
| Swift / Xcode application | [Swift package](../bindings/swift/README.md) | Embed the engine in macOS or iOS/iPadOS with actor isolation, bound parameters and durable storage. |
| Rust application | [Rust crate](../bindings/rust/README.md) | A `Send + Sync` database with typed rows, batches and transactions, linked statically. |
| Python application | [Python package](../bindings/python/README.md) | A DB-API 2.0 connection for scripts, notebooks and services. |
| C, C++ or another FFI host | [C ABI](../bindings/c/README.md) | Any language that can call C functions and parse JSON. |

Reference implementations live in `example_test.go`,
`cmd/demo`, `cmd/ragdemo`, `cmd/query_files_wasm`, `cmd/wasm_browser`, and
[`demos/sql/showcase.sql`](../demos/sql/showcase.sql).

## Direct Go API

Use the root module for the public parser, execution, and import APIs. Code
below an `internal/` directory is not available to external modules. The
[public API layout](repository-structure.md#public-api-layout) maps source files
to their responsibilities; they share the same root import path.

```go
db := tinysql.NewDB()
defer db.Close()

// Schema and seed data: one call, statements split by the engine lexer.
if _, err := tinysql.ExecScript(ctx, db, "default", `
    CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
    CREATE INDEX users_name ON users (name);`); err != nil {
    return err
}

// Bind values instead of formatting them into SQL text.
if _, err := tinysql.ExecSQLArgs(ctx, db, "default",
    "INSERT INTO users VALUES (?, ?)", 1, "O'Hara"); err != nil {
    return err
}
rs, err := tinysql.ExecSQLArgs(ctx, db, "default",
    "SELECT id, name FROM users WHERE name = ?", "O'Hara")
if err != nil {
    return err
}
for _, row := range rs.Rows {
    fmt.Println(row["id"], row["name"])
}
```

`NewDB` creates an in-memory database. Use `OpenDB` with a
[`StorageConfig`](storage-guide.md#storage-modes) to select a backend and
persistence policy. The examples use the tenant `default`. Applications can
choose their own tenant names.

| Function | Use it for |
| --- | --- |
| `ExecSQL(ctx, db, tenant, sql)` | One statement without parameters. |
| `ExecSQLArgs(ctx, db, tenant, sql, args...)` | One statement with `?`, `$1` or `:1` parameters. Strings, `[]byte`, numbers, booleans, `nil`, `time.Time` and JSON-marshalable values are bound as literals; placeholder characters inside quotes or comments are left alone. |
| `ExecScript(ctx, db, tenant, script)` | Execute several statements in order and return the last result. Accepts semicolons and standalone `GO` lines as separators. |
| `ParseSQL` + `Execute` | Parse once, execute many times without parameters. |
| `ExecSQLStream` | Large results; close the stream as soon as the consumer stops. |
| `ExecSQLColumnar` | Column-oriented results for analytics. |
| `sqlutil.SplitStatements` | Split a script without executing it (editors, migration tools). |

`ExecScript` applies each statement as the splitter finds it and stops at the
first error, keeping earlier successful statements. Parse and execution errors
include the 1-based statement number. The splitter treats separators in
literals, comments, and trigger bodies as part of the statement. Use a
[`database/sql` transaction](#transactions-and-savepoints) for a group that
needs a shared commit or rollback.

Integer arithmetic and `SUM` over integer columns return `int`. Division and
`AVG` return `float64`. The [API stability guide](api-stability.md) covers
stream ownership and backpressure.

`BeautifySQL` and `MinifySQL` format or compact SQL without a database or parser
round trip. They preserve literals, quoted identifiers, and comments, but do not
validate syntax; use `ParseSQL` or `sqltools validate` when validation is needed.

```go
pretty := tinysql.BeautifySQL("select id,name from users where id=42")
compact := tinysql.MinifySQL(pretty)
```

## `database/sql`

Import the public driver package and reuse one `*sql.DB` wherever components
must share data. Each named `sql.Open` owns a separate tinySQL database, even
when the `mem://` DSN text is identical.

```go
import (
    "database/sql"

    tsqldriver "github.com/SimonWaldherr/tinySQL/driver"
)

db, err := sql.Open(tsqldriver.DriverName, "mem://?tenant=default")
if err != nil {
    return err
}
defer db.Close()

if _, err := db.Exec(`CREATE TABLE users (id INT, name TEXT)`); err != nil {
    return err
}
if _, err := db.Exec(`INSERT INTO users VALUES (?, ?)`, 1, "Alice"); err != nil {
    return err
}
```

Use `QueryContext`/`ExecContext` with a request context, close `sql.Rows` early
when reading a prefix, and configure pool lifetime through `database/sql`.
`ORDER BY`, joins, grouping, and other global query shapes materialize before
their first streamed row so SQL semantics remain exact.

For a named DSN, config fields, storage modes, WAL settings, and their limits,
see the [storage guide](storage-guide.md#databasesql-driver). Typical starting
points are:

```go
cfg := tsqldriver.DefaultOpenConfig()
cfg.Tenant = "default"
db, err := tsqldriver.OpenWithConfig(ctx, cfg)
if err != nil {
    return err
}
defer db.Close()

// Workload-specific persistent profiles:
navCfg := tsqldriver.OfflineNavigationOpenConfig("./nav-artifact")
ragCfg := tsqldriver.RAGOpenConfig("./rag-artifact")
toolCfg := tsqldriver.EmbeddedToolOpenConfig("./tool.db")
_, _, _ = navCfg, ragCfg, toolCfg
```

`driver.OpenWithDB` binds a pool to a caller-owned `*tinysql.DB`. Close the
pool before closing the underlying database. With a persistent storage mode,
the pool follows that mode's [durability policy](storage-guide.md#durability-and-recovery).
The legacy `driver.SetDefaultDB` sets the database used for empty DSNs.

Use `sql.Named` with `:name` in both direct calls and prepared statements.
Argument order is independent of placeholder order. Names are case-sensitive,
start with an ASCII letter, and may contain letters, digits and underscores.
Provide one argument per distinct name and use one binding style per statement.

```go
var name string
row := db.QueryRowContext(ctx,
    "SELECT name FROM users WHERE id >= :min_id AND id <= :max_id ORDER BY id LIMIT 1",
    sql.Named("max_id", 100), sql.Named("min_id", 10))
if err := row.Scan(&name); err != nil {
    return err
}
```

Keep extensions on public APIs: register custom table-valued functions with
`tinysql.RegisterExternalTableFunc`. Use `ImportCSV`, `ImportJSON`, `ImportFile`,
or `OpenFile` for file ingestion; the import examples in `example_test.go` show
options for table creation, type inference, and headers.

### Page through integer keys

Use a unique, stable key for the cursor. Prepare the query once and bind the
last ID returned by the preceding page. The strict comparison skips the
previous row even if it is still present. Gaps in the sequence are harmless.

```sql
SELECT id, name FROM places WHERE id > ? ORDER BY id LIMIT 2;
```

The [runnable driver example](../driver/example_test.go) starts at zero
because its sample IDs are positive. If zero or negative IDs are valid,
fetch the first page without a lower bound. Separate reads can observe
intervening writes. Use one transaction when all pages need a consistent
snapshot. See [ordered integer keys](cold-start-reactive.md#ordered-integer-keys-in-memory)
for first-query costs and benchmark commands.

```sh
go test ./driver -run '^ExampleOpenInMemory_pagination$' -v
```

### Transactions and savepoints

Call `BeginTx` and execute each command on the returned `*sql.Tx`. This
example inserts a batch into the `users` table from the example above.

```go
func addUsers(ctx context.Context, db *sql.DB, firstID int, names []string) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return err
    }
    defer tx.Rollback()

    for i, name := range names {
        if _, err := tx.ExecContext(ctx,
            "INSERT INTO users (id, name) VALUES (?, ?)", firstID+i, name); err != nil {
            return err
        }
    }
    return tx.Commit()
}
```

- For partial rollback, run `SAVEPOINT before_step`, `ROLLBACK TO before_step`,
  and `RELEASE before_step` in separate `tx.ExecContext` calls. `ROLLBACK TO`
  keeps the named savepoint and discards its nested savepoints. `RELEASE`
  removes the savepoint and its descendants. `tx.Commit` commits the transaction.
- If another connection changes a table this transaction wrote, `Commit`
  can return `driver.ErrTransactionConflict`. Use `errors.Is` to identify it
  and retry the complete operation in a new transaction.
- For explicit batches staged between autocommit calls, use
  [`INSERT CACHED` and `FLUSH INSERTS`](cached-inserts.md). For queued work
  that follows the database's persistence policy, see
  [delayed inserts](delayed-inserts.md).

See [storage and recovery](storage-guide.md#durability-and-recovery) for WAL
error handling and [savepoint limits](sql-feature-gaps.md#constraints-upserts-and-savepoints)
for schema changes in `advanced_wal` mode.

## Browser and WebAssembly

`cmd/query_files_wasm` is the maintained browser reference. Build and serve it
from its directory:

```sh
./build.sh --build-only
./build.sh --serve
```

Serve WASM over HTTP or HTTPS; `file://` normally lacks the fetch and MIME
handling it needs. The bundled loader in `cmd/query_files_wasm/app.js` first
tries the compressed artifact and falls back to the ordinary WASM file.

The module exposes these functions on its WASM runtime global. The reference
app reaches them through `TinySQLWasmClient`:

```text
importFile       executeQuery       executeMulti       clearDatabase
dropTable        listTables         exportResults      getTableSchema
exportDatabase   importDatabase
```

They return JSON-like success objects or `{success: false, error}`. Query
results include columns, rows, and duration; import/export responses add their
respective metadata. Treat these as the application boundary: wait for WASM
initialization before enabling actions, keep UI state outside the database, and
handle loading, errors, and empty results explicitly.

For React, Vue, Svelte, or vanilla JavaScript, wrap those globals in a small
client module. The reference UI demonstrates uploads, multi-statement execution,
schema panels, result export, and large demo tables. Browser data is in memory
unless the frontend or host persists it. The reference tool limits SQL input to
256 KiB and enables query timeouts; retain equivalent bounds in a custom UI.

## Deutsch

tinySQL laesst sich direkt in Go, ueber `database/sql`, im Browser mit WASM
sowie ueber die gemeinsame C-ABI in Rust, Python, Swift und C einbinden (siehe
[Language-Bindings-Leitfaden](language-bindings.md)). Fuer neue Go-Anwendungen
ist die direkte API mit `NewDB`, `ExecSQLArgs` (gebundene Parameter) und
`ExecScript` (mehrere Anweisungen) passend; bestehende SQL-Anwendungen
verwenden das oeffentliche Paket `github.com/SimonWaldherr/tinySQL/driver`.
Pakete unter `internal/` sind keine externe API.

Eine `*sql.DB` teilt eine tinySQL-Datenbank mit ihren Verbindungen. Ein zweites
`sql.Open` erzeugt dagegen auch bei gleichem `mem://`-DSN eine neue Datenbank.
DSN-Optionen, Speicher-Modi, Haltbarkeit und Read-only-Betrieb stehen in der
[Storage-Anleitung](storage-guide.md). Bei Transaktionskonflikten die gesamte
fachliche Operation nach `driver.ErrTransactionConflict` erneut ausfuehren.

Fuer Browser dient `cmd/query_files_wasm` als Vorlage: WASM ueber HTTP(S)
ausliefern, auf die Initialisierung warten und die exportierten JavaScript-
Funktionen hinter einem kleinen Client kapseln. Grosse Ergebnisse verbleiben im
Browser-Speicher; Eingabegroessen und Laufzeiten deshalb begrenzen.

Die englischen Abschnitte oben enthalten die vollstaendige API- und
Beispielreferenz. Fuer RAG siehe den [RAG-Leitfaden](rag-guide.md), fuer Streams
den [API-Stabilitaetsleitfaden](api-stability.md).
