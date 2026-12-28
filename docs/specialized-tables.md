# Specialized SQL table profiles

TinySQL provides three workload-specific schemas through its existing virtual
TABLE syntax and a Go API. They use ordinary physical SQL tables, constraints,
indexes and persistence. A profile is independent of the DB's storage mode;
it is not a separate storage engine or a new transaction implementation.

| Module | Default columns | Access path |
|---|---|---|
| `keyvalue` | `key TEXT PRIMARY KEY NOT NULL`, `value BLOB` | Persisted unique point index |
| `document` | `id TEXT PRIMARY KEY NOT NULL`, `document JSON NOT NULL` | Persisted unique point index; strict JSON validation |
| `timeseries` | `series TEXT NOT NULL`, `time INT NOT NULL`, `value FLOAT NOT NULL` | Internal composite index on `(series, time)` |

```sql
CREATE VIRTUAL TABLE cache USING keyvalue;
INSERT INTO cache VALUES ('greeting', X'68656c6c6f');
SELECT value FROM cache WHERE key = 'greeting';
UPDATE cache SET value = X'627965' WHERE key = 'greeting';
DELETE FROM cache WHERE key = 'greeting';

CREATE VIRTUAL TABLE documents USING document;
INSERT INTO documents VALUES ('user:1', '{"name":"Ada","active":true}');
SELECT JSON_GET(document, 'name') AS name FROM documents WHERE id = 'user:1';

CREATE VIRTUAL TABLE metrics USING timeseries;
INSERT INTO metrics VALUES ('cpu', 1000, 0.25), ('cpu', 1010, 0.75);
SELECT time, value FROM metrics
WHERE series = 'cpu' AND time >= 1000 AND time < 2000
ORDER BY time;
```

Supply all column names to rename them, preserving their order and types:

```sql
CREATE VIRTUAL TABLE objects USING keyvalue(object_key, payload);
CREATE VIRTUAL TABLE IF NOT EXISTS events USING document(event_id, body);
CREATE VIRTUAL TABLE measurements USING timeseries(sensor, tick, reading);
```

Unknown modules and duplicate/wrong column lists return errors. `IF NOT EXISTS`
leaves an existing table unchanged; it does not validate or convert its schema.
The `fts` module continues to work as before.

## Go API

```go
err := tinysql.CreateSpecializedTable(ctx, db, "default", "cache", tinysql.KeyValueTable)
// Other kinds: tinysql.DocumentTable and tinysql.TimeSeriesTable.
// Optional trailing strings rename every profile column in order.
```

Use normal SQL, the builder or database/sql prepared statements for operations.
Creation through the Go API builds an AST directly without parsing generated SQL.
Keys are case-sensitive TEXT values. BLOB values can be NULL; duplicate keys fail.
Use `INSERT ... ON CONFLICT ... DO UPDATE` for an atomic replacement by key.
DELETE uses the existing SQL row-removal path and is not promised O(1).

Document writes validate JSON and require a top-level object or array and decode it into owned maps/arrays.
Invalid JSON is rejected on INSERT and UPDATE, including after reopening a DB.
Ordinary JSON columns retain their previous permissive conversion semantics.
SQL NULL, JSON null and other top-level scalar values are rejected. Nested
strings, booleans, nulls and numbers are supported; JSON numbers use float64,
so encode precision-sensitive identifiers as nested strings. JSON_GET uses
TinySQL's `name.nested[0]` paths, not a `$`-prefixed JSONPath syntax.

Time is an integer tick chosen by the application; use one consistent unit per
table (for example Unix milliseconds on a 64-bit host). This profile does not
convert time zones. Equal series/time pairs are allowed. The internal index
`__timeseries_series_time` is table-local and persisted with the table; it is
not a separately registered user-created catalog index. There is no automatic
retention, compaction, downsampling or append-only restriction.

### Recent samples and interval summaries

The built-in index also supports reading the latest samples for one series
and finding the first and last tick in an interval. Equal ticks keep their
table order even when the time order is descending.

```sql
SELECT time, value FROM metrics
WHERE series = 'cpu' ORDER BY time DESC LIMIT 20;

SELECT COUNT(*) AS samples, MIN(time) AS first_tick, MAX(time) AS last_tick
FROM metrics WHERE series = 'cpu' AND time BETWEEN 1000 AND 1010;
```

For a loaded table, `EXPLAIN` shows `INDEX RANGE PAGE` or
`INDEX RANGE AGGREGATE` when the index covers the entire predicate.
See [integer index ranges](query-index-performance.md#integer-index-ranges)
for eligibility, first-read costs and measurements.

## Keyed reads and replacements

Prepare these statements once and bind the keys, payloads and paths on each
call. For example, a cache can replace a value without first checking whether
the key exists. A document reader can fetch just `items[0].name` by binding
that path and the document ID.

```sql
INSERT INTO cache (key, value) VALUES (?, ?)
ON CONFLICT (key) DO UPDATE SET value = excluded.value;

SELECT key, value FROM cache WHERE key IN (?, ?, ?) ORDER BY key;

INSERT INTO documents (id, document) VALUES (?, ?)
ON CONFLICT (id) DO UPDATE SET document = excluded.document;

SELECT JSON_GET(document, ?) AS field FROM documents WHERE id = ?;

SELECT JSON_GET(document, 'meta.name') AS name
FROM documents WHERE id IN (?, ?, ?, ?) ORDER BY id LIMIT 2 OFFSET 1;
```

A positive `IN` list returns each matching row once. Missing keys and NULL
parameters add no matches. Use `ORDER BY` when order matters. A missing
document returns no row, while an absent field in an existing document
returns a row with SQL NULL.

For selective lists of text keys, the planner can reuse the hash table
maintained for primary keys or unique constraints. It resolves the bound
keys on every execution and caches only the query shape. A cold table can
still use its persisted index. Additional predicates, mixed parameter types
and `NOT IN` retain the ordinary filter logic.

Paged Index uses the persisted single-column unique index for a positive
list of text keys. After a reopen, `PAGED INDEX MULTI SEEK` resolves row
positions without loading the table. Read-only streams decode at most 32
rows per batch and release page pins before sending results. Memory for the
input list and row positions scales with the number of requested keys.
Materialized results also need space for the selected rows.

When ordering by the unique key, tinySQL sorts the distinct input strings
and stops probing after enough hits for the requested page. Missing keys
do not count toward the limit. The cursor skips the offset before reading
payloads. For a single `JSON_GET` or `JSON_EXTRACT` on a document column,
the decoder can validate the remaining branches without building maps
for them. Ordering by another expression or selecting the full document
retains ordinary document decoding.

Direct replacement from `excluded.document` uses the already validated
document. Compact objects and arrays with unescaped UTF-8 strings use
the same decoder as GeoJSON. Other inputs fall back to Go's standard
JSON decoder. Invalid replacements leave the previous document intact.

### Prepared statement measurements

Median of three in-memory runs of 10,000 operations on an Apple M2 Max
with one Go worker. Both databases use prepared statements through
`database/sql` on 16,384 keys. SQLite uses `modernc.org/sqlite` v1.64.0,
`WITHOUT ROWID` tables, `json_valid` on writes and `json_extract` on reads.
tinySQL enforces an object or array and stores the decoded document.
The replacement workload writes about 2 KiB of compact ASCII JSON per key.

| Operation | tinySQL at `43ffda1` | tinySQL now | SQLite |
| --- | ---: | ---: | ---: |
| Read 32 BLOBs ordered by key | 17.58 µs | 10.35 µs | 24.66 µs |
| Read one field, alternating paths | 1.17 µs | 1.02 µs | 2.35 µs |
| Replace one document by ID | 15.05 µs | 3.75 µs | 8.43 µs |

With one million keys in each table, three samples of the same operations
gave the following medians. These timings exclude creating and populating
the tables. Each read checks the values returned by the driver.

| Operation | tinySQL | SQLite |
| --- | ---: | ---: |
| Read 32 BLOBs ordered by key | 15.303 µs | 28.541 µs |
| Read 256 BLOBs ordered by key | 111.661 µs | 223.526 µs |
| Read one field, alternating paths | 2.585 µs | 2.441 µs |
| Replace one document by ID | 5.202 µs | 5.543 µs |

```sh
go test ./benchmarks -run '^$' -bench '^Benchmark(Million)?KeyedProfiles$' -benchtime=10000x -cpu=1 -count=3 -benchmem
```

### Key lists after reopening a database

The file-backed benchmark builds one million entries per table and opens
both databases read-only. Each uses one connection and a 24 MiB page cache.
tinySQL reserves the other 8 MiB of its backend budget for table objects.
SQLite uses `WITHOUT ROWID` tables and `PRAGMA cache_size=-24576`. Both use
the same keys and return the same values. A BLOB contains its key, and
`meta.key` in each compact JSON document contains the corresponding ID.

Each prepared query binds keys in reverse order, 97 entries apart. The
starting position advances by 73 entries between queries. The driver
scans and verifies every returned value in ascending key order. The table
shows medians of five runs of 2,048 queries on the same Apple M2 Max with
one Go worker. Timings exclude creation, reopening and statement preparation.
The OS file cache remains enabled and subsequent queries reuse cached pages.

| Ordered query | tinySQL | SQLite | tinySQL Go B/op | SQLite Go B/op |
| --- | ---: | ---: | ---: | ---: |
| Read 32 BLOBs | 30.308 µs | 35.070 µs | 11,376 | 5,760 |
| Read 256 BLOBs | 240.377 µs | 228.105 µs | 91,120 | 38,528 |
| Read 32 document fields | 33.467 µs | 49.498 µs | 11,520 | 5,488 |
| Read 256 document fields | 266.275 µs | 350.576 µs | 91,264 | 36,464 |
| Read 8 fields from 256 IDs, offset 16 | 25.177 µs | 90.155 µs | 23,232 | 24,560 |

A separate single-iteration run measured the first query against each
table after reopening, starting with the BLOB table. The first 32 BLOBs
took 763 µs in tinySQL and 122 µs in SQLite. The first 32 document fields
took 384 µs and 182 µs respectively. Before the paged key-list change, the
same tinySQL queries took 261 ms and 1.32 s and allocated 273 MB and
1.01 GB in Go. These are individual samples with the OS file cache enabled.
Use `-benchtime=1x -count=1` to repeat this check.

Go B/op measures cumulative Go allocations per query. These figures exclude
external allocations and do not measure peak process memory. The small
test values emphasize lookup and decoding costs. Larger payloads and
less local access patterns can change the relative costs.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionReopenedKeyedProfiles$' -benchtime=2048x -cpu=1 -count=5 -benchmem
```

## Rolling forecasts

A rolling mean gives a one-step-ahead baseline for each series. End the
frame at `1 PRECEDING` to use only observations available before the value
being predicted. The first observation has a `NULL` forecast.

```sql
SELECT series, time, value,
       AVG(value) OVER (
           PARTITION BY series ORDER BY time
           ROWS BETWEEN 512 PRECEDING AND 1 PRECEDING
       ) AS forecast
FROM metrics
ORDER BY series, time;
```

`ROWS` counts observations. Use `RANGE` with integer tick offsets when
you want a fixed time interval over irregular samples. For duplicate
timestamps, use a unique tie breaker with `ROWS` or aggregate to one
observation per tick first. For backtesting on a later time interval,
apply the output date filter outside the window query so the first
forecast still has access to its training history.

Wide windows over a direct `FLOAT` column reuse one typed value scan per
partition. When every partial sum is exactly representable in binary64,
the executor uses prefix totals. For other finite values it sums the typed
frame in window order, preserving the existing floating-point
rounding. The same paths apply to `SUM`, `MOVING_AVG` and `MOVING_SUM`.
Expression inputs and mixed numeric types retain their general evaluator.

Five alternating samples against `19e8772` on an Apple M2 Max with Go
1.27.4 and one Go worker read all 6,000 forecasts through `database/sql`.
The fixture has four series and a 512-observation lookback. Both engines
use in-memory tables. Allocated bytes are Go allocations per query.

| Input measurements | tinySQL before → after | tinySQL Go B/op before → after | SQLite time | SQLite Go B/op |
| --- | ---: | ---: | ---: | ---: |
| Binary fractions | 64.04 → 6.53 ms | 5,781,373 → 5,914,723 | 9.92 ms | 96,637 |
| Decimal tenths stored as REAL | 63.97 → 8.88 ms | 5,764,714 → 5,814,443 | 10.00 ms | 96,624 |

The integer `ROWS`, `RANGE` and moving-total controls ran 2–5% slower
in these samples, with approximately the same allocation volume.

Unpaged window queries such as the example can write directly into result
columns when projection names are unique and the final `ORDER BY` uses those
columns. Partitions that already satisfy the window's `ORDER BY` reuse their
input order. The result also skips its final sort if it is already ordered.

A separate run against `5325388` used the same fixture, machine and five
alternating samples. Both builds used `modernc.org/sqlite` v1.64.0 for the
SQLite comparison. The table shows medians.

| Input measurements | tinySQL before → after | tinySQL Go B/op before → after | SQLite time | SQLite Go B/op |
| --- | ---: | ---: | ---: | ---: |
| Binary fractions | 7.40 → 4.75 ms | 5,915,107 → 3,047,016 | 10.49 ms | 96,638 |
| Decimal tenths stored as REAL | 9.76 → 7.14 ms | 5,814,479 → 2,947,245 | 10.53 ms | 96,623 |

The integer `ROWS`, `RANGE` and moving-total controls used row results and
allocated about 8% fewer bytes. Their median runtimes fell by 1–3%.

Eligible single-table queries without a `WHERE` clause read directly from
stored cells for a single `SUM` or `AVG` with an explicit `ROWS` frame. This path
supports direct column projections, integer or finite REAL inputs with
optional `NULL`s, and either one text partition key or an unpartitioned
window. It sorts row positions and keeps the encounter order of tied rows.
Mixed numeric representations and integer totals that could overflow use the
general evaluator.

Five alternating samples against `b39184c` used the same fixture and SQLite
version. The median Go allocations per query fell by 80–82%.

| Input measurements | tinySQL before → after | tinySQL Go B/op before → after | SQLite time | SQLite Go B/op |
| --- | ---: | ---: | ---: | ---: |
| Binary fractions | 3.90 → 1.33 ms | 3,046,708 → 623,223 | 9.43 ms | 96,636 |
| Decimal tenths stored as REAL | 6.29 → 3.52 ms | 2,947,210 → 524,543 | 9.40 ms | 96,623 |

The executor uses source positions directly when the input is already in
partition and window order. Exact REAL prefixes are built directly from
the partition and store non-NULL counts only when the input contains NULLs.
In five alternating samples against `260f540`, median Go allocations fell
from 623,227 to 475,802 B/op for binary fractions and from 524,543 to
475,450 B/op for decimal tenths. Median runtimes were 1.28 ms and 3.51 ms.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityTimeSeriesForecast$' -benchmem -benchtime=140ms -count=5
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkWindowMetricTotals$' -benchmem -benchtime=115ms -count=5
```

## Storage and compatibility

Round-trip tests cover Memory, Disk, Hybrid, Index, JSON and Paged Index, including
BLOB bytes, structured JSON, strict validation metadata and the time-series index.
AdvancedWAL replay tests cover inserts, updates and index reconstruction.
The profile identity is expressed by its schema/index configuration rather than
a separate persistent table-kind flag. You may use normal SQL DDL to modify it.

Supporting these profiles also fixes native BLOB decoding and integer cell
restoration in JSON storage, and preserves NOT NULL/strict-JSON metadata in Paged
Index. The pager adds row tag `0x09` for JSON maps/arrays with a bounded uint32
payload length; full and single-column readers understand it. New code reads
old files, but older binaries cannot read rows containing the new JSON tag.
GOB/JSON schemas gain an optional `StrictJSON` field (false for old tables).
Keep the updated binary when reopening new document tables; older releases do
not enforce the new strict-JSON metadata.

## Cold access and verification

New key-value and document tables include the internal unique index
`__profile_key`. It serves point SELECTs and text key lists immediately from
the persisted index. Paged Index can fetch matching rows without loading the
full table.
The primary-key constraint retains its existing hash cache for enforcement.
Existing tables are not automatically migrated: add a normal unique index on
the key to enable the same persisted access path.

See [cold-start measurements and SELECT subscriptions](cold-start-reactive.md)
for current measurements, including the cost of reopening the database.

```sh
go test ./internal/engine -run '^TestSpecialized' -count=1
go test ./internal/engine -run '^$' -bench '^BenchmarkKeyValueProfile$' -benchmem
go test -race ./internal/engine ./internal/storage ./internal/storage/pager \
  -run 'Test(Specialized|RowCodec|Disk|JSON)' -cpu=1,36 -count=1
go test ./...
```
