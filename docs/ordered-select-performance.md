# Ordered SELECT performance

Single-table `ORDER BY` over stored columns can reuse their physical order or
sort unboxed keys. Each path preserves SQL ordering and uses the generic
comparators for values it cannot handle.

## Small pages from a composite index

Put columns tested for equality first, followed by the columns used for
ordering. For example, an index on `(z, x, y)` can serve a rectangle of
tiles in coordinate order.

```sql
CREATE UNIQUE INDEX coordinates ON tiles (z, x, y);

SELECT id FROM tiles
WHERE z = 12 AND x BETWEEN 32 AND 223 AND y BETWEEN 64 AND 447
ORDER BY x, y LIMIT 32 OFFSET 7;
```

For resident tables, tinySQL seeks to the first qualifying `x` key, tests
the remaining filters, skips seven matches and returns the next 32. It can
also walk backwards for `ORDER BY x DESC, y DESC`. Equal keys retain table
order in both directions. The integer sort columns must match the complete
index suffix. Mixed directions, nullable trailing keys and incompatible
stored types use the regular sort. An eligible inner join can take the same
path when all sort keys come from the left input. Its offset counts matching
pairs, including duplicate matches on the right.

On a read-only `paged_index` database, a two-sided integer range can supply
the first ascending sort key. Once enough rows qualify, tinySQL finishes
the current group of equal keys to settle ties before ending the scan.
This also works for `ORDER BY x, y DESC`. The cost depends on group size.
Predicates that could raise an error on a skipped row keep the full scan.

### Coordinate page benchmark

`BenchmarkCoordinateIndexPage` reuses a parsed statement on 131,072 rows
with shuffled physical order. The rectangle contains 73,728 matches.
Each run warms the query before timing. The paged cases use a 64 KiB
backend cache budget and can benefit from the OS file cache. The table
shows medians from three alternating runs on an Apple M2 Max with Go
1.27.5. The baseline uses the same benchmark with commit `0b1ab57`.

| Page of 32 rows | Baseline | Ordered index page | Go allocations in bytes per query, before → after |
|---|---:|---:|---:|
| In memory, both ascending | 6.54 ms | 7.78 µs | 3,233,367 → 11,997 |
| In memory, both descending | 6.59 ms | 8.25 µs | 3,233,368 → 11,997 |
| In memory, join with one matching style | 3.60 ms | 8.70 µs | 11,488 → 11,456 |
| Paged, both ascending | 25.25 ms | 0.66 ms | 358,288 → 39,568 |
| Paged, second key descending | 24.93 ms | 0.71 ms | 358,288 → 39,568 |

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkCoordinateIndexPage$' -benchmem -benchtime=300ms -count=3
```

### Prepared statements through database/sql

For prepared ordered pages, the driver borrows a private execution plan
and buffers for up to 64 row IDs and 128 projected cells across up to four
columns. Larger pages can allocate additional storage. Closing the rows or
reaching EOF releases the buffers. The driver clears references to bound
values and the source table before returning the result. Call `Rows.Close`
when stopping early.

Go 1.27's `driver.RowsColumnScanner` lets the driver scan integer cells
directly into `*int` and `*int64` and copy a BLOB once into `*[]byte`.
Other conversions, including custom scanners, use `sql.ConvertAssign`.
Single-row lookups use the same conversion path.

The coordinate benchmark varies both ranges and verifies all 32 IDs.
Both engines use 131,072 in-memory rows and a unique index on `(z, x, y)`
with `id` stored outside the index. The second benchmark looks up a
256-byte BLOB by text key among 4,096 entries, using tinySQL's key-value
table and SQLite's `WITHOUT ROWID` table. Both workloads reuse a prepared
statement.

| Workload | Engine | Time/query | Go bytes/query | Go allocations/query | Peak RSS (MiB) |
|---|---|---:|---:|---:|---:|
| Coordinate page | tinySQL at `054a7ad` | 8.55 µs | 2,817 | 92 | 88.3 |
| Coordinate page | tinySQL | 6.59 µs | 560 | 12 | 61.4 |
| Coordinate page | SQLite | 29.38 µs | 680 | 16 | 33.2 |
| Key lookup, hit | tinySQL at `054a7ad` | 1.12 µs | 968 | 14 | 26.0 |
| Key lookup, hit | tinySQL | 0.99 µs | 672 | 11 | 25.4 |
| Key lookup, hit | SQLite | 1.53 µs | 1,096 | 19 | 25.0 |

Medians of five runs per case on an Apple M2 Max, macOS arm64, Go 1.27.5,
`GOMAXPROCS=2`, with the optional SQLite driver `modernc.org/sqlite`
v1.64.0. Time and allocation counts cover query execution and scanning.
Each RSS sample covers a fresh benchmark process, including the Go runtime,
data loading and index construction. SQLite used less peak resident memory
in both cases. Run the same commands at each revision to compare.

```sh
scripts/with-sqlite.sh go test -tags sqlitecompare -c -o /tmp/tinysql-parity ./benchmarks
export GOMAXPROCS=2
for i in 1 2 3 4 5; do
  for engine in tinySQL SQLite; do
    /usr/bin/time -l /tmp/tinysql-parity -test.run '^$' -test.benchmem \
      -test.bench "^BenchmarkParityCoordinatePage$/^${engine}$" -test.benchtime=20000x
    /usr/bin/time -l /tmp/tinysql-parity -test.run '^$' -test.benchmem \
      -test.bench "^BenchmarkParityKeyValueLookup$/^${engine}$/^hit$" -test.benchtime=100000x
  done
done
```

## Large tables in physical integer order

For an unfiltered `ORDER BY` on one stored `INT` or `INT64` column, tables
with at least 1,024 resident rows can skip sorting. The first query checks
that the keys are non-NULL and physically ascending. Reads reuse that proof,
appends check the new suffix, and other row mutations invalidate it. The
query profile reports any scan needed to verify the order as `VERIFY ORDER`.

- `ASC` traverses the requested page in storage order, preserving ties.
- `DESC` traverses it backwards when the keys are strictly increasing. With
  ties it uses the usual sorter to preserve encounter order within each key.
- With a valid proof, the executor uses `OFFSET` as a position and reads only
  the rows needed by the result. Unordered data and queries with filters use
  the usual scan, index or sort paths.

Unfiltered `ExecuteColumnar` scans over direct projections also allocate
their output at the exact page size. This especially helps a large `OFFSET`
without a `LIMIT`, where the number of returned rows can be much smaller
than the number of rows in the table.

The following benchmarks use a resident table of one million rows on an
Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=1`. Times are medians of six
samples against `b9726d4`. The ordered query warms the proof before timing.

| Workload | Before | After | Allocated bytes per execution |
| --- | ---: | ---: | ---: |
| `ORDER BY sequence DESC LIMIT 20 OFFSET 500000` | 93.1 ms | 4.4 µs | 12,008,706 → 7,392 |
| Two-column `ExecuteColumnar` full scan | 18.2 ms | 16.4 ms | about 32 MB in both versions |
| Two-column `ExecuteColumnar` with `OFFSET 999980` | — | — | 32,014,949 → 1,232 |

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkLargeSelect$' -benchmem -benchtime=300ms -count=6
```

## One column of one stored type

`ORDER BY col [DESC] [NULLS FIRST | NULLS LAST] [LIMIT n [OFFSET m]]` qualifies
when the non-NULL values in the candidate set all share one of these Go types:
`int`, `int64`, `float64` without NaN, or `string`. Candidates come from a table
scan or a secondary-index seek, and `WHERE` filters them as before.

- A bounded page keeps a heap of the best `LIMIT + OFFSET` candidates. Each
  heap entry holds the typed key and the scan position. A new candidate that
  sorts first replaces the root with a bottom-up sift: the hole follows the
  worse child with one comparison per level, then the new entry rises from the
  leaf it reaches. A new best candidate usually stays at that leaf, so this
  takes about half the comparisons of a standard sift-down. The "newest N rows"
  shape, `ORDER BY id DESC LIMIT 20` over ascending ids, is the worst case for
  the heap because every row displaces the root.
- An unbounded page, or one that keeps nearly every candidate, sorts the typed
  candidates once.
- NULL placement is unchanged: NULLs come first only under `NULLS FIRST`, and
  last in both directions otherwise. Ties keep scan order whatever the
  direction.
- Mixed Go types in one column, NaN values and any other type decline to the
  generic path (`typedOrderKeyKind`).

## Several columns, unbounded or nearly complete pages

`ORDER BY a, b DESC, ...` over direct column references encodes each candidate
into one byte string whose lexicographic order equals the generic comparison:

- A NULL key writes a marker: `00` under `NULLS FIRST`, `FF` otherwise. Markers
  ignore the direction.
- A value writes marker `80` followed by an order-preserving payload: eight
  bytes for an integer (sign bit flipped), eight bytes for a float (IEEE bits
  with the sign handled, and negative zero normalized to positive zero because
  the generic comparison treats them as equal), or a self-terminating string in
  which each zero byte is escaped as `00 FF` and the string ends with `00 01`.
- `DESC` inverts the payload bytes, which reverses their order.
- The scan position closes the key, so ties keep scan order.

Sorting then compares bytes. Every column must hold one value family: integers,
floats or strings. NaN, mixed families and other types decline.

"Bounded" here means a page that keeps at most 90% of the candidates. When
an ordered index cannot supply the page, these queries keep the generic heap.
Encoding every candidate costs more than the heap
comparisons it saves when only a few candidates are retained. Encoding all rows
for `LIMIT 20` made that query about 1.7 times slower during development, so
those pages decline to the generic path.

## Measurements

Apple M2 Max, darwin/arm64, Go 1.27.4, 12 CPUs. The baseline is `f481ccc`,
built from a clean worktree. Each row is the median of six 300 ms samples from
two interleaved passes of `go test -bench ... -benchmem -count=3`, on the
20,000-row fixtures in the engine's benchmark files. Run-to-run noise on this
host is about ±15%.

| Workload | Benchmark | Before | After | Ratio |
| --- | --- | ---: | ---: | ---: |
| `ORDER BY id DESC LIMIT 20`, ids ascending | `OrderIntKeyLatestLimit` | 1.211 ms | 0.489 ms | 0.40 |
| `ORDER BY age` full sort, INT | `OrderIntKeyFullSort` | 4.959 ms | 3.931 ms | 0.79 |
| `ORDER BY name LIMIT 20`, TEXT | `OrderTextKeyLimit` | 0.268 ms | 0.231 ms | 0.86 |
| `ORDER BY name` full sort, TEXT | `OrderTextKeyFullSort` | 5.85 ms | 5.37 ms | 0.92 * |
| `ORDER BY age, name DESC` full sort | `OrderMultiKeyFullSort` | 6.856 ms | 4.750 ms | 0.69 |
| `ORDER BY grp, sub, val DESC` full sort | `OrderByMultiColumnNoLimit` | 8.963 ms | 5.245 ms | 0.59 |
| Multi-column page, `LIMIT 19000` | `RawOrderPages/Multi/Large` | 8.573 ms | 4.754 ms | 0.55 |
| Multi-column page, `OFFSET 19980` | `RawOrderPages/Multi/Deep` | 6.773 ms | 3.004 ms | 0.44 |
| INT page, `LIMIT 20` | `RawOrderPages/Integer/Small` | 0.225 ms | 0.162 ms | 0.72 |
| INT page, `LIMIT 19000` | `RawOrderPages/Integer/Large` | 4.578 ms | 3.546 ms | 0.77 |
| INT page, `OFFSET 19980` | `RawOrderPages/Integer/Deep` | 2.862 ms | 1.852 ms | 0.65 |
| Multi-column top-N, `LIMIT 20` | `RawOrderPages/Multi/Small` | 0.363 ms | 0.390 ms | 1.07 † |
| Multi-column top-N, `LIMIT 20 OFFSET 5` | `OrderByMultiColumnLimit` | 0.370 ms | 0.397 ms | 1.07 † |
| `ORDER BY val` float pages (unchanged path) | `RawOrderPages/Float/*` | | | 1.00–1.01 |
| Computed ORDER BY keys (generic path, unchanged) | `RawOrderValues/*` | | | 0.99–1.01 |
| `SELECT *` full scan, no ordering | `SelectStarFullScan` | 5.329 ms | 5.355 ms | 1.00 |

\* In the two-pass run, one pass for the new binary was about 17% slower than
its other pass, and the baseline was stable in both. An interleaved rerun with
four samples each measured 5.80–5.90 ms before and 5.31–5.44 ms after, so the
row shows that rerun.

† These bounded multi-column pages decline to the generic path, so they run the
same comparisons as before. They still measure about 7% slower, consistently in
both passes. A variant in which the new multi-column function returns at once
keeps the slowdown. That points to the extra code's placement in the binary
rather than work done per row, but this is an inference; I did not confirm it
further and did not find a cheap fix.

## Validation

- Differential tests compare each typed ordering with the generic path. The
  reference orders by a select alias over arithmetic or `LOWER`, which forces
  the generic route. The cases cover ascending and descending order, every NULL
  placement, `WHERE` filters, secondary-index seeks, and page bounds on both
  sides of the bounded and full-sort cutover.
- A byte-order test compares the encoded key order with the generic comparator
  on random key tuples, including signed zeros, infinities, embedded zero bytes
  and NULLs under all placements.
- A heap test compares bounded selection with a reference built from
  `compareOrderedValueNulls`.
- Mutation checks: inverting the direction rule, or removing the negative-zero
  normalization, makes these tests fail.
- The ordering tests also run under `go test -race`.

## Reproduce

```sh
go test ./internal/engine -run 'TypedOrder|TypedMultiOrder' -count=1
```

```sh
go test ./internal/engine -run '^$' \
  -bench '^Benchmark(OrderInt|OrderText|OrderMultiKey|OrderByMultiColumn|OrderBy|RawOrderPages)' \
  -benchmem -benchtime=300ms -count=3
```

## Limits

- Computed ORDER BY terms (arithmetic, `CASE`, `COALESCE`, or an alias for an
  expression), BOOL, BLOB and date or time keys still use the generic path.
- Bounded multi-column pages (keeping at most 90% of the candidates) still use
  the generic heap, and measure about 7% slower here; see the note under the
  table.
- The row-oriented `Execute` API builds one `Row` map per result row.
