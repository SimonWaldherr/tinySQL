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
INSERT and UPDATE remain distinct operations: no atomic upsert/Set API is added.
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
`__profile_key`. It serves point SELECTs immediately from the persisted index
and permits Paged Index to fetch individual rows without loading the full table.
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
