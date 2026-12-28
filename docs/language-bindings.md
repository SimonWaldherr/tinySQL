# Language bindings

tinySQL is written in Go and embeds directly into Go programs. Rust, Python,
Swift and any C-compatible host use one shared native library built from
[`bindings/c`](../bindings/c/README.md). Every binding runs the same engine in
the host process: there is no server, socket or runtime download.

| Host | Package | Links as | Guide |
| --- | --- | --- | --- |
| Go | `github.com/SimonWaldherr/tinySQL`, `.../driver` | Go package (pure Go, no cgo) | [developer integration](developer-integration.md) |
| Rust | crate `tinysql` in `bindings/rust` | static archive, built by `build.rs` | [README](../bindings/rust/README.md) |
| Python | package `tinysql` in `bindings/python` | shared library via `ctypes` | [README](../bindings/python/README.md) |
| Swift / Xcode | package `TinySQL` in `bindings/swift` | static XCFramework | [README](../bindings/swift/README.md) |
| C, C++, others | `bindings/c/include/tinysql.h` | static or shared library | [README](../bindings/c/README.md) |

```text
 Go application ──────────────────────────────┐
                                              ▼
 Rust crate ──┐                        tinySQL engine
 Python pkg ──┼─► C ABI v3 (bindings/c) ─► database/sql driver ─► storage
 Swift pkg ───┤    handles, JSON values      (pinned connection)   (memory,
 C / C++ ─────┘                                                     WAL, disk…)
```

## Quick start

Each example creates a table, inserts with bound parameters and reads a row.

```go
// Go: go get github.com/SimonWaldherr/tinySQL (error handling omitted)
db := tinysql.NewDB()
defer db.Close()
tinysql.ExecScript(ctx, db, "default", `CREATE TABLE users (id INT PRIMARY KEY, name TEXT);`)
tinysql.ExecSQLArgs(ctx, db, "default", "INSERT INTO users VALUES (?, ?)", 1, "Ada")
rs, err := tinysql.ExecSQLArgs(ctx, db, "default", "SELECT name FROM users WHERE id = ?", 1)
```

```rust
// Rust: tinysql = { path = "bindings/rust" }
let db = tinysql::Database::open_in_memory()?;
db.execute_script("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")?;
db.execute("INSERT INTO users VALUES (?, ?)", tinysql::params![1, "Ada"])?;
let name: Option<String> = db.query_value("SELECT name FROM users WHERE id = ?", tinysql::params![1])?;
```

```python
# Python: pip install ./bindings/python
import tinysql
with tinysql.connect() as conn:
    conn.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
    conn.execute("INSERT INTO users VALUES (?, ?)", (1, "Ada"))
    name = conn.execute("SELECT name FROM users WHERE id = ?", (1,)).fetchone()["name"]
```

```swift
// Swift: add bindings/swift as a local package after `make build-apple`
let db = try await Database.open()
try await db.executeScript("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
try await db.execute("INSERT INTO users VALUES (?, ?)", parameters: [1, "Ada"])
let name = try await db.query("SELECT name FROM users WHERE id = ?", parameters: [1])
    .value(row: 0, column: "name")?.stringValue
```

```c
/* C: make build-c, then link bindings/c/build/libtinysql.a */
char *opened = TinySQLDatabaseOpenWithOptions(NULL);        /* {"handle":1} */
/* ... parse the handle, then: */
char *rows = TinySQLDatabaseRun(handle, "SELECT name FROM users WHERE id = ?", "[1]");
TinySQLDatabaseFree(rows);
```

## Feature matrix

| Capability | Go | Rust | Python | Swift |
| --- | --- | --- | --- | --- |
| In-memory database | `NewDB` | `Database::open_in_memory` | `connect()` | `Database()` |
| Snapshot load/save | `LoadFromFile` / `SaveToFile` | `open_snapshot` / `save` | `connect(path)` / `save` | `Database(snapshot:)` / `save(to:)` |
| Durable storage modes | `OpenDB(StorageConfig)` | `OpenOptions::mode` | `connect(dir, mode=...)` | `Database(directory:storage:)` |
| Bound parameters `?`, `$1`, `:1` | `ExecSQLArgs`, `database/sql` | `params!` | DB-API `qmark` | `[SQLValue]` |
| Named parameters `:name` | `database/sql` with `sql.Named` | — | Mapping | — |
| Prepared batch | `database/sql` `Prepare` | `execute_batch` | `executemany` | `executeBatch` |
| Multi-statement scripts | `ExecScript` | `execute_script` | `executescript` | `executeScript` |
| Transactions | `database/sql` `BeginTx` or SQL `BEGIN` | `transaction(closure)` | `with conn.transaction():` | `transaction { isolatedDB in ... }` or SQL transaction control |
| Encryption at rest | `StorageConfig.EncryptionKey` | `encryption_key` | `encryption_key=` | `StorageOptions.encryptionKey` |
| Streaming results | `ExecSQLStream`, `database/sql` rows | materialized | materialized | materialized |
| Typed models | `tinyorm` | `Value` accessors | rows as dicts | `Codable`: `query(_:as:)`, `insert(_:into:)` |
| Live queries | polling or hooks | - | - | `changes()`, `observe(_:)`, SwiftUI `LiveQuery` |

Go additionally offers streaming, columnar results, the query builder, custom
table-valued functions, stored procedures, file importers and multi-tenancy.
The native bindings expose the SQL surface; everything available through SQL
(imports via table functions, full-text and vector search, GIS, jobs,
triggers, views) works in every language.

## Values

| SQL value | JSON on the C ABI | Go | Rust `Value` | Python | Swift `SQLValue` |
| --- | --- | --- | --- | --- | --- |
| NULL | `null` | `nil` | `Null` | `None` | `.null` |
| INTEGER (64-bit) | `42` | `int` | `Integer(i64)` | `int` | `.integer(Int64)` |
| REAL | `{"real": 1.5}` | `float64` | `Real(f64)` | `float` | `.real(Double)` |
| TEXT | `"text"` | `string` | `Text(String)` | `str` | `.text(String)` |
| BOOL | `true` | `bool` | `Boolean(bool)` | `bool` | `.boolean(Bool)` |
| BLOB | `{"blob": "base64"}` | `[]byte` | `Blob(Vec<u8>)` | `bytes` | `.blob(Data)` |

REALs are tagged so an integral double such as `3.0` keeps its type across
JSON. Integer arithmetic and `SUM` over integer columns return integers;
division and `AVG` return REAL (see [SQL feature gaps](sql-feature-gaps.md#integer-arithmetic)).
Timestamps and other engine types arrive as text (RFC 3339 for timestamps).
Swift reads and writes `Date`, `UUID` and `URL` through that text form (see the
[Swift guide](../bindings/swift/README.md#typed-models)).

### Float32 embeddings

Store embeddings in a BLOB column and use the same helper for query
parameters. All three helpers produce headerless little-endian Float32
bytes and reject empty or non-finite vectors. Use the same dimensions
for stored and query vectors. For cosine distance use nonzero vectors.

Given `CREATE TABLE docs (id INT, v BLOB)`, these examples insert one
vector and look up its nearest neighbor on an open database.

```swift
let v = try SQLValue.embedding([1, 0])
try await db.execute("INSERT INTO docs VALUES (?, ?)", parameters: [1, v])
let result = try await db.query(
    "SELECT id FROM VEC_SEARCH('docs','v',?,1,'cosine','flat')", parameters: [v])
```

```rust
let v = tinysql::Value::embedding(&[1., 0.])?;
db.execute("INSERT INTO docs VALUES (?, ?)", &[1.into(), v.clone()])?;
let id = db.query_value::<i64>("SELECT id FROM VEC_SEARCH('docs','v',?,1,'cosine','flat')", &[v])?;
```

```python
v = tinysql.embedding([1., 0.])
db.execute("INSERT INTO docs VALUES (?, ?)", (1, v))
row = db.execute("SELECT id FROM VEC_SEARCH('docs','v',?,1,'cosine','flat')", (v,)).fetchone()
```

For large imports, [send bounded batches](#large-data-imports).
Existing packed BLOBs can be bound directly. Ordinary SQL parameters use Base64 for BLOBs.
[Packed imports](#packed-gis-and-embedding-imports) bypass JSON input. For index selection, compare [recall and query
time on one million vectors](sqlite-retrieval.md#exact-and-approximate-search-on-one-million-embeddings).

## Transactions and concurrency

- Every native database handle pins one engine connection, so `BEGIN`,
  `COMMIT` and `ROLLBACK` span calls on that handle. Responses report
  `inTransaction`, which the bindings expose (`in_transaction`,
  `isInTransaction`).
- Calls on one handle are serialized inside the library. Separate handles are
  independent databases and run in parallel; Python releases the GIL during
  native calls.
- Each handle owns its database. Never open the same durable directory or
  snapshot file for writing from two handles or processes at once; share one
  handle instead. Several `readOnly` handles may share an artifact that no
  writer changes.
- A process can contain only one Go runtime built as a C archive. Link one
  tinySQL library per process and share it between components.

## Choosing persistence

| Need | Mode |
| --- | --- |
| Tests, caches, scratch data | in-memory |
| A document-style file the user opens and saves | snapshot (`save` writes a GOB file, `.gz` compresses) |
| An app database that survives crashes | `wal` (small/medium) or `advanced_wal` |
| Readable, diffable files | `json` |
| Data larger than RAM | `index` or `hybrid` with `maxMemoryBytes` |
| Shipping a read-only artifact | any directory mode with `readOnly` |

Durable modes persist every acknowledged write; closing flushes them. The
[storage guide](storage-guide.md) covers checkpoints, backups and the
encryption scope.

## Performance

- Prefer batches for bulk writes: `executemany` / `execute_batch` /
  `executeBatch` prepare the statement once and cross the language boundary
  once. Wrap large batches in a transaction.
- Scripts run many statements in one call, including DDL with triggers.
- Native results are materialized and encoded as compact JSON. Select only the
  needed columns and page large results with `LIMIT` or a keyset condition
  (`WHERE id > ? ORDER BY id LIMIT 500`).
- Create indexes for equality and range filters (`CREATE INDEX ...`); the
  [automatic index guide](automatic-indexes.md) explains the advisor.
- Reuse one handle per database rather than reopening it for each request.

## The C ABI

`bindings/c/include/tinysql.h` is the contract; its comments are normative.
SQL text uses NUL-terminated UTF-8. Calls return one JSON object
per call that the caller frees with `TinySQLDatabaseFree`, and report failures
in an `"error"` member. Positional parameters use a JSON array. Named
`:name` parameters use a JSON object, for example `{"id":42}` for `:id`.
Handles are opaque integers that are never reused.
`TinySQLABIVersion()` returns `3`; later versions only add functions and
optional response members. The former single-database functions of the Python
bridge (`TinySQLExec`, ...) remain exported for compatibility.

## Building and distributing

| Language | Build | Distribute |
| --- | --- | --- |
| C | `make build-c` → `bindings/c/build/{libtinysql.a, libtinysql.so, tinysql.h}` | Release archives of native targets contain both libraries and `tinysql.h`. |
| Python | `make -C bindings/python build` or `pip install ./bindings/python` | Build a platform wheel per OS/architecture (`pip wheel ./bindings/python`). |
| Rust | `cargo build` (needs Go and a C toolchain) | Set `TINYSQL_LIB_DIR` to a prebuilt `libtinysql.a` for cross-compilation. |
| Swift | `make build-apple` (macOS with Xcode) | Ship the package with its XCFramework or a checksummed binary target. |

`make test-bindings` runs the C, Python and Rust suites; `make test-swift`
runs the Swift tests on macOS. CI runs all of them.

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| Python: `libtinysql was not found` | Run `make -C bindings/python build` or set `TINYSQL_LIBRARY` to the library path. |
| `implements tinySQL ABI 1` | The loaded library is older than the binding; rebuild it from the same checkout. |
| Rust: `failed to run go` | Install Go or set `TINYSQL_LIB_DIR`. |
| Linker errors about `CoreFoundation`/`resolv` (macOS) or `pthread` (Linux) | Link the system libraries listed in [bindings/c](../bindings/c/README.md). |
| Corrupt or diverging data after concurrent use | Two handles or processes wrote the same directory; keep one writer handle. |
| `snapshot must be a regular file` | `connect(path)` without `mode` loads a snapshot; pass a storage `mode` to open a directory. |

## Deutsch

tinySQL lässt sich in Go direkt als Paket einbinden. Rust, Python, Swift und
C/C++ nutzen eine gemeinsame native Bibliothek aus `bindings/c` mit einer
stabilen C-ABI (Version 3): Handles statt Zeiger, JSON-Antworten, gebundene
Parameter (`?`, `$1`, `:1`), typisierte Werte inklusive BLOBs und exakter
64-Bit-Integer. Alle Bindings bieten In-Memory-Datenbanken, Snapshots,
dauerhafte Storage-Modi (`wal`, `disk`, `json`, `hybrid` …) mit optionaler
Verschlüsselung, Skripte, vorbereitete Batches und Transaktionen, deren Status
die Engine mit jeder Antwort meldet. Aufrufe auf einem Handle werden
serialisiert, verschiedene Handles laufen parallel. Für Massendaten Batches
in einer Transaktion verwenden und große Ergebnisse mit `LIMIT` seitenweise
lesen. `make test-bindings` testet C, Python und Rust; Swift läuft unter macOS
mit `make test-swift`.

## Large data imports

The JSON batch APIs support bounded imports with ABI 2 and later.
Existing calls continue to submit a single native batch by default.

| Binding | Bounded import | Reusable column position |
| --- | --- | --- |
| Python | `conn.executemany(sql, rows, batch_size=1000)` | Existing `row[index]` or named Row lookup |
| Swift | `db.executeBatchChunked(sql, parameterSets: sequence, batchSize: 1000)` | `columnIndex(name)`, then `valueAt(row:column:)` |
| Rust | `db.execute_batch_chunked(sql, iterator, 1000)` | `rows.column_index(name)?`, then `row.value(index)?` or `row.get(index)?` |

The batch size counts rows, not bytes. Use lazy producers to avoid constructing
the entire input before ingestion. Each native chunk re-prepares the statement;
smaller chunks trade call/setup overhead for lower transient memory. Chunked
validation occurs during consumption, so errors can leave earlier chunks
and rows preceding the error within the failing chunk applied. Wrap the complete
import in the binding's transaction scope for atomicity;
error row numbers refer to the failing chunk. These APIs do not stream query
results: result sets still cross the bridge as a complete JSON response. Stored
data, transaction state and already collected inputs have separate memory costs.

A local Python 3.15.2 measurement over 20,000 rows (integer plus 128 ASCII
characters), using three runs and a sink in place of the native library, found:

| Parameter batch | Median peak Python heap | Native-call placeholders | Largest JSON payload |
| --- | ---: | ---: | ---: |
| One complete batch (existing default) | 8,079,936 bytes | 1 | 2,768,891 bytes |
| 1,000 rows per chunk | 409,548 bytes | 20 | 139,001 bytes |

The harness uses `tracemalloc`; native Go decoding, SQL execution and persistent
storage are excluded. These figures demonstrate reduced Python parameter memory,
not an end-to-end speedup or measured Swift/Rust memory usage. Reproduce with
`python3 bindings/python/benchmarks/batch_memory.py`. See each binding README for
transaction examples, error semantics and ownership constraints.

## Packed GIS and embedding imports

ABI 3 adds `TinySQLDatabaseExecutePacked`. Rebuild the native library,
Rust archive and Swift XCFramework together with the wrappers. Existing
ABI 2 callers can continue to use their functions. Python can still load
an ABI 2 library and raises `NotSupportedError` for packed imports on it.

Each call applies one SQL statement to a contiguous block of little-endian
records. There is no header or padding. Use positional placeholders in the
same order as the record fields. Choose the layout with `dimensions`.

| Dimensions | Bytes per record | Parameters |
| --- | ---: | --- |
| 0 | 24 | Signed int64 ID, float64 first coordinate, float64 second coordinate |
| d > 0 | 8 + 4d | Signed int64 ID, one BLOB containing d float32 components |

Pass coordinate values in the order expected by the target columns.
Coordinates and components must be finite. The bridge checks every record
in the block before executing any of them. A later SQL error can leave
earlier records applied. Wrap the calls in a transaction for atomicity.
SQL error positions are zero-based within each block. The input is borrowed
only for the call. Query results still use JSON.

For large imports, start with blocks of 4,096 records and create the
coordinate index after loading. Both packed and JSON batches can append
a whole block in one write to an in-memory table. Use a single VALUES
tuple with one `?` per column in schema order and matching native types.
The engine checks the live schema under the write lock and copies BLOBs
before returning. Secondary indexes, key constraints, CHECK clauses,
triggers, expressions, RETURNING and durable storage use the ordinary
per-record path. A batch that needs type conversion takes that path too.

For a table `points(id INT, lat FLOAT, lon FLOAT)`, encode one point as follows.
In an import loop, append complete records and submit a block at a time.

```swift
var data = Data()
for bits in [UInt64(bitPattern: 7), Double(48.5).bitPattern, Double(11.25).bitPattern] {
    withUnsafeBytes(of: bits.littleEndian) { data.append(contentsOf: $0) }
}
try await db.executePacked("INSERT INTO points VALUES (?, ?, ?)", records: data)
```

```rust
let bytes = [7_i64.to_le_bytes(), 48.5_f64.to_le_bytes(), 11.25_f64.to_le_bytes()].concat();
db.execute_packed("INSERT INTO points VALUES (?, ?, ?)", &bytes, 0)?;
```

```python
import struct
db.execute_packed("INSERT INTO points VALUES (?, ?, ?)", struct.pack("<qdd", 7, 48.5, 11.25))
```

For `docs(id INT, embedding BLOB)`, a NumPy producer can pack each
two-dimensional batch without creating a Python SQL value per component.

```python
import numpy as np

def import_vectors(db, ids, vectors):
    rows, dims = vectors.shape
    if dims == 0 or len(ids) != rows:
        raise ValueError("expected one ID per nonempty vector")
    block = np.empty(rows, dtype=[("id", "<i8"), ("embedding", "<f4", dims)])
    block["id"], block["embedding"] = ids, vectors
    return db.execute_packed("INSERT INTO docs VALUES (?, ?)", block.tobytes(), dimensions=dims)
```

### Million-row comparison

Medians of three Python runs on an Apple M2 Max with four Go workers,
SQLite 3.55.0 and in-memory databases. Each dataset contains one million
records. Import includes reading blocks of 4,096 records from disk and
committing. tinySQL uses packed input and default autocommit. SQLite uses
`executemany` in one transaction. Index construction is timed separately.

| Python workload | tinySQL | SQLite |
| --- | ---: | ---: |
| Import grid points | 0.1015 s | 0.5644 s |
| Import jittered points | 0.0854 s | 0.5597 s |
| Import 64-dimensional Float32 embeddings | 0.1792 s | 0.6803 s |
| Build grid index | 0.1348 s | 4.1493 s |
| Build jittered index | 0.3719 s | 4.4220 s |
| Exact L2 top ten | 8.881 ms | 529.405 ms |

For each window, both clients return a Python list of 64 ordered IDs.
The grid has 1,000 × 1,000 cells. The second fixture places a point at
a random offset inside each cell and shuffles insertion order. Both use
coordinates exactly representable in Float32, so SQLite reads IDs directly
from R*Tree. tinySQL uses `BETWEEN` on an index over `(lat, lon)`. The
index caches the second coordinate alongside each node in large numeric
bands, adding about eight bytes per distinct key plus spare capacity.

| Python viewport | tinySQL `query_column` | tinySQL cursor | SQLite R*Tree cursor |
| --- | ---: | ---: | ---: |
| Grid | 26.75 µs | 42.37 µs | 43.33 µs |
| Jittered | 28.92 µs | 47.08 µs | 34.08 µs |

`query_column` skips Python Row objects. The regular cursor was slower
than SQLite on jittered points. Each run checked every ID for 1,000
timed windows per case. Query figures are medians of within-run medians
after one warm-up. For vectors, all six ordered top-ten results per run
matched. SQLite transfers BLOBs to Python for an exact NumPy 2.5.5 scan
without a vector extension. tinySQL uses in-engine flat search.

The separate Go benchmark uses prepared statements through `database/sql`,
64 rotating windows and random insertion order on both datasets. With
double-precision bounds, the SQLite query joins R*Tree hits to the base
table for an exact coordinate check. One run of 4,096 queries per case
on the same machine gave the following means. Each query validates all
64 IDs in order. The SQLite driver is `modernc.org/sqlite` v1.64.0.

| Go query | tinySQL | SQLite R*Tree |
| --- | ---: | ---: |
| Grid | 12.66 µs | 88.36 µs |
| Jittered | 12.51 µs | 78.10 µs |

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(Scattered)?Viewport$/^(tinySQL|SQLite-RTree)$' -benchtime=4096x -cpu=4 -count=1 -timeout=20m
```

### Earlier binding measurements at `65b6e79`

Medians of three runs on an Apple M2 Max with four Go workers, release
builds for Swift and Rust, and in-memory databases. Each client reads the
same files in blocks of 4,096 records. Timings include file reads, input
conversion and insertion. They exclude fixture generation, DDL, indexing
and verification. JSON uses the existing batch API. The SQLite baseline
uses Python's sqlite3 with `executemany` and a single implicit transaction.
tinySQL uses its default in-memory autocommit. The SQLite figures are a
shared Python reference across languages.

| Import | 1M points, seconds | 1M 64-dimensional vectors, seconds |
| --- | ---: | ---: |
| Swift JSON | 5.534 | 6.250 |
| Swift packed | 0.940 | 1.279 |
| Rust JSON | 2.204 | 2.861 |
| Rust packed | 0.876 | 1.046 |
| Python JSON | 3.868 | 4.391 |
| Python packed | 0.957 | 1.048 |
| Python SQLite 3.55.0 | 0.567 | 0.682 |

The Swift JSON vector import varied from 4.88 to 13.94 seconds.
Recheck on the target device before sizing batches.

| Python query workload | tinySQL after packed import | SQLite |
| --- | ---: | ---: |
| Build coordinate index | 0.138 s | 4.131 s |
| 64 ordered IDs in a viewport | 58.08 µs | 43.08 µs |
| Exact L2 top ten | 27.02 ms | 521.93 ms |

The 1,000 × 1,000 grid uses coordinates exactly representable by SQLite
R*Tree. tinySQL uses a composite index on `(lat, lon)`. The benchmark
checks every ID for 1,000 timed viewports per run. SQLite scans BLOBs
through Python and ranks each block with NumPy 2.5.5. This includes
transfer costs and uses no vector extension. tinySQL runs flat search in
the engine. Both paths returned identical ordered neighbors for six
queries per run, including one warm-up. Query times are medians of the
three within-run medians.

### Reproduction

Build the bindings and install NumPy in the Python
environment. Run each command from the repository root. Repeat with
`--reuse` on the Python command to keep the fixtures. Add `--skip-json` for
the packed-versus-SQLite comparison. The three files need 312 MB.

```sh
make -C bindings/python build
make build-apple-macos
export GOMAXPROCS=4
export TINYSQL_PACKED_FIXTURES="$(mktemp -d)"
python3 bindings/python/benchmarks/packed_import.py "$TINYSQL_PACKED_FIXTURES"
cargo run --release --manifest-path bindings/rust/Cargo.toml --example packed_import -- "$TINYSQL_PACKED_FIXTURES"
swift test -c release --package-path bindings/swift --filter PackedTests
```
