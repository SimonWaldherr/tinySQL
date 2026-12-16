# Columnar execution and compact results

tinySQL keeps tables and persistent formats row-oriented. This feature adds two
query-local optimizations: typed batches for eligible numeric aggregates and an
opt-in column-oriented result API. It does not add disk projection pushdown,
column segments, compression, or an Arrow API.

## Aggregate batching

Eligible queries with `COUNT` or direct-column `SUM`, `AVG`, `MIN` and `MAX`
use batches once the selected access path has at least 2,048 candidates.
A batch contains at most 256 rows. `MIN` and `MAX` compare the original
values and keep the first value in a tie. `SUM` and `AVG` also support
`COALESCE(column, default)`, `IFNULL` and `NVL` with a literal or bound
parameter as the default.

Filters still run once per candidate before aggregate values are extracted.
Repeated `SUM`, `AVG`, and `COUNT(column)` projections over one column share its
numeric buffer, NULL bitmap, and running state. A type bitmap tells the
executor how to read each 64-bit cell as an exact integer or a REAL.
Repeated `COUNT(*)` shares its counter. In the 131,072-row
`BenchmarkAggregateKernelAblation/multi/typed_batches` fixture with two
numeric inputs, allocated bytes fell from 10,488 to 5,880 per query.

Ungrouped `COUNT(column)` counts non-NULL cells during extraction when the
input has no `SUM` or `AVG` projection. Grouped counts use per-row validity
bitmaps. In five paired 200 ms runs with Go 1.27.5 on an Apple M2 Max and
`-cpu=1`, the 131,072-row fixture took 257 → 128 µs for one counted
column and 519 → 220 µs for multiple counts.

```sh
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkAggregateCountBatches$' -benchmem -cpu=1 -benchtime=200ms -count=5
```

Grouped queries keep existing key semantics and first-seen group order. HAVING,
sorting, LIMIT/OFFSET, decimal promotion, and floating-point accumulation order
retain the ordinary executor's behavior. Each `SUM` or `AVG` accumulator
stores its active integer or REAL total in a single 64-bit word with a type
flag. This reduces the space per accumulator from 24 to 16 bytes on arm64.
For 20,000 groups with both `SUM` and `AVG`, allocated bytes fell from 14.80
to 14.48 MB per query in `BenchmarkAggregateIntegerPairs/20000/Batch`.
`EXPLAIN` identifies a batch aggregate and the possibility of a scalar fallback.

The group arena stores keys and MIN/MAX accumulators in a shared slice.
This saves one slice header per group and reserves MIN/MAX slots when a
projection needs them. With direct column output already enabled, allocated
bytes fell from 24,777 to 22,792 per query in the in-memory
`BenchmarkParityAggregate` fixture and from 6.81 MB to 6.16 MB per query
in the 20,000-group `BenchmarkColumnarGroupBy` fixture.

Small candidate sets, DISTINCT aggregates, per-aggregate filters and other
expression arguments use scalar evaluation. A nonnumeric or exact-decimal
input to `SUM` or `AVG` moves the current batch and the remaining rows to
that path without reevaluating predicates.

An unfiltered scan grouped by one dense integer column can address groups
by their distance from the minimum key. The executor checks the key range
and occupancy before allocating slots. See the [integer grouping benchmarks](order-aggregate-performance.md#integer-keys-in-join-and-group-by)
and [aggregate and string benchmarks](standard-query-performance.md#composed-string-functions-and-numeric-aggregates).

## Compact result API

```go
result, err := tinysql.ExecSQLColumnar(ctx, db, "default",
    `SELECT id, amount FROM sales WHERE amount > 0`)
if err != nil {
    return err
}
for row := 0; row < result.RowCount; row++ {
    fmt.Println(result.Values[0][row], result.Values[1][row])
}
```

`ExecuteColumnar` accepts a parsed SELECT. `ColumnarResultSet` contains `Cols`,
`Values[column][row]`, and `RowCount`; each cell is `any` and SQL NULL is `nil`.
Simple unordered physical-table scans and eligible inner equi-joins write
directly to column slices. The columnar API transposes results that use the
ordinary row executor, including projections with alias collisions.
Eligible single-table `GROUP BY` queries with direct projections and no
`ORDER BY` write their final groups into the column slices after applying
`HAVING`, `LIMIT`, and `OFFSET`.
In the 20,000-group `BenchmarkColumnarGroupBy`, this reduced allocated bytes
from 13.69 MB to 6.81 MB per query.

`database/sql` also consumes these grouped results directly from their
columns. In the in-memory `BenchmarkParityAggregate` fixture, tinySQL's
allocated bytes per query fell from 43,193 to 24,776 and allocations fell
from 374 to 250. SQLite used 2,616 Go-allocated bytes in the same fixture.

The column API has the same authorization, locking, panic recovery, and audit
behavior as ordinary execution. It rejects non-SELECT statements. Returned
slices belong to the caller and are not reused. Nested cell values follow the
existing row API's ownership rules. Results remain fully materialized; use
`ExecuteStream` when the entire output should not stay resident.

## Unpaged ordered projections

Single-table queries with multiple `ORDER BY` terms and uniquely named direct
column projections can write the sorted result directly to output columns.
The executor uses the existing encoded-key sort and its generic fallback,
then allocates each output column to fit the sorted result. Computed
projections, colliding aliases, and paged queries use the row materializer.

`BenchmarkParityOrderedProjection` reads all 10,000 rows through
`database/sql` and checks every projected value and the order within ties.
Before the change, row projection accounted for 80% of sampled Go heap
allocation bytes. These medians use three 250 ms samples per variant on an
Apple M2 Max with Go 1.27.4 and one Go worker. The tinySQL runs against
`9b21547` and the new executor were interleaved. SQLite ran separately.

| Engine | Time per query | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| tinySQL before | 4.829 ms | 4,172,922 | 39,657 |
| tinySQL after | 2.991 ms | 1,222,594 | 19,660 |
| SQLite | 7.007 ms | 477,706 | 49,658 |

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParityOrderedProjection$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Encoded sort keys

The typed sorter keeps keys in one byte arena with a table of offsets. It
sorts a slice of 32-bit scan positions and uses those positions to break
ties. An arena growth no longer keeps older buffers alive through per-row
key slices.

The same 10,000 rows, read back and checked through `database/sql`, gave the
following medians in three interleaved 250 ms samples against `116c463` on the
same host. The SQLite samples ran separately.

| Sort keys | tinySQL time before → after | tinySQL B/op before → after | SQLite time | SQLite B/op |
| --- | ---: | ---: | ---: | ---: |
| Numeric, ID | 2.97 → 3.04 ms | 1,222,594 → 976,828 | 6.97 ms | 477,706 |
| Text, ID | 3.80 → 3.30 ms | 1,221,963 → 976,201 | 5.10 ms | 477,737 |

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParityOrdered(Text)?Projection$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

## Unpaged joins

An unpaged two-table inner equi-join with direct projections and unique
output names appends its matches to positional columns. It uses the same
hash probe, filters, and encounter order as ordinary row execution.
Column buffers start with at most 64 rows of capacity and grow as matches
arrive. When every right key has at most one match, the remaining left rows
bound the requested growth. Computed projections, stars, and colliding aliases
use the row executor.

`BenchmarkParityJoinProjection` checks the projected values and match counts
through `database/sql`. It joins 10,000 fact rows with 64 dimension rows
and runs both a full projection and a filter that returns 32 matches.
In the full-result baseline, individual projection maps accounted for 88%
of allocated Go bytes and growth of the map slice accounted for another 7%.

These are medians of three 250 ms samples on an Apple M2 Max with Go 1.27.4
and one Go worker. The two tinySQL builds were interleaved against `9352616`
with the same fixture. Ordered JOIN and ranked JOIN aggregate controls had
the same allocation counts in both builds.

| Result | Engine | Time per query | B/op | Allocations/op |
| --- | --- | ---: | ---: | ---: |
| 10,000 rows | tinySQL before | 3.635 ms | 3,826,965 | 39,665 |
| 10,000 rows | tinySQL after | 2.294 ms | 1,287,992 | 19,675 |
| 10,000 rows | SQLite | 4.076 ms | 476,489 | 49,661 |
| 32 rows | tinySQL before | 55.53 µs | 11,745 | 73 |
| 32 rows | tinySQL after | 51.34 µs | 4,065 | 13 |
| 32 rows | SQLite | 19.83 µs | 1,600 | 113 |

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./benchmarks -run '^$' \
  -bench '^BenchmarkParityJoinProjection$/^(Full|Selective)$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
```

### Exact column allocation for large joins

When a large probe has at most one right-side match per left row and has no
remaining per-row predicate, the executor records matched row positions in
small blocks. The blocks hold only matches and preserve probe order. Once the
match count is known, the executor allocates each result column once and reads
the projected values from those positions while holding the statement lock.

In `BenchmarkParityJoinProjection/Full`, column growth accounted for 85% of
allocated Go bytes before the change. Three interleaved 250 ms samples against
`32f0e51` reduced median tinySQL time from 2.028 to 1.786 ms and allocations
from 1,287,984 to 729,576 B/op. Both builds made 19,675 allocations per query.
SQLite took 4.015 ms and used 476,488 B/op at 49,661 allocations. The selective
projection, ordered JOIN page, and ranked JOIN aggregate controls varied by
less than 1% in time and had the same allocation counts in both builds.

### Integer range filters on join inputs

For a single pushed comparison of a left column with an integer bound, the
join probe compares native integers directly. The bound is read at execution
so a prepared query can rebind it. Other cell types use the compiled filter.
When a side has one pushed filter, the executor calls it directly.

In `BenchmarkParityJoinProjection/Selective`, the two filter calls accounted
for 42% of sampled CPU before the change. Three interleaved 250 ms samples
against `73ab5a0` reduced median tinySQL time from 50.80 to 32.77 µs, with
about 4,065 Go B/op and 13 allocations in both builds. SQLite took 19.42 µs
with 1,600 B/op and 113 allocations. The full projection and ordered JOIN
page controls varied by less than 1% in time and retained their allocation
counts.

### Probing an ordered integer primary key

A selective range on the left input's integer primary key can restrict the
join probe to a contiguous slice of physical rows. The executor verifies that
the whole key column contains nondecreasing native integers before it uses a
binary search. It caches the order check with the table's derived state and
checks newly appended keys against the last verified key. A structural change
rechecks the order, and statement rollback discards the proof. Mixed types,
NULLs, and unordered keys use the regular probe.

In `BenchmarkParityJoinProjection/Selective`, the probe visits 32 matching
left rows out of 10,000 once their order has been verified. Three interleaved
250 ms samples against `b62ba23` reduced median tinySQL time from 33.26 to
6.78 µs and Go allocations from 4,064 to 2,144 B/op at 13 allocations per
query. SQLite took 19.62 µs with 1,600 B/op and 113 allocations. The full
projection and ordered JOIN page controls varied by less than 1% in time.
Six separate first-query runs with `-benchtime=1x` ranged from 46 to 96 µs
before and from 44 to 107 µs with order validation.

## Verify and measure locally

The focused tests compare columnar and row results, exercise error/permission
paths and concurrent calls, and check output ownership. Run the benchmark source
against a representative schema and result shape; its output is local evidence,
not a portability guarantee.

```sh
go test ./internal/engine -run '^TestColumnar' -count=1
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkColumnar|BenchmarkColumnarOutput|BenchmarkColumnarGrowth|BenchmarkAggregateKernelAblation)$' \
  -benchmem
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkColumnarGroupBy$' -benchmem -benchtime=500ms -count=3
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityAggregate$/^(tinySQL|SQLite)/mem$' \
  -benchmem -benchtime=250ms -count=3
go test -race ./internal/engine -run '^TestColumnar' -count=1
```
