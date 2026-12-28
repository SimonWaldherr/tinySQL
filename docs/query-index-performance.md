# Query and index performance (2026-10-23)

Four focused changes reduce work in SQL parsing, text ordering, compound
SELECT execution, and secondary-index persistence snapshots.

## Measurements

Local measurements use Go 1.27.3, darwin/arm64, Apple M2 Max and
GOMAXPROCS=12. The baseline is `4c0f650`. Before/after runs use the same
fixtures and benchmark code, with original source overlays or a baseline
test binary. Timed runs were serialized to avoid competing benchmark jobs.
Values below are medians from three to five runs of 100–500 ms each.

| Workload | Before | After | Change |
| --- | ---: | ---: | ---: |
| Three-column text/numeric ORDER BY, 20,000 rows | 12.81 ms | 11.30 ms | 12% less time |
| Same ORDER BY, LIMIT 20 OFFSET 5 | 455.9 µs | 365.5 µs | 20% less time |
| UNION, 16 distinct terms of 128 rows | 2.044 ms | 0.588 ms | 3.5× faster |
| UNION, 64 distinct terms of 128 rows | 28.53 ms | 2.368 ms | 12.1× faster |
| UNION, 64 terms repeating the same 128 values | 2.720 ms | 1.553 ms | 1.8× faster |
| Warm index snapshot, 10,000 distinct keys | 745.4 µs | 368.7 µs | 51% less time |
| Lexer, lowercase query | 469.4 ns | 419.1 ns | 11% less time |
| Parser, lowercase query | 1,200 ns | 1,110 ns | 8% less time |

The 64-term distinct UNION allocates about 4.16 MB per execution instead of
28.0 MB, with about 33,600 rather than 293,000 allocations. Warm index
snapshots allocate 723,724 rather than 1,447,047 bytes and 20,005 rather than
40,006 objects. Lowercase lexing goes from five allocations to zero; the
parser benchmark goes from 28 to 20 allocations.

Controls remained approximately unchanged: numeric ORDER BY with LIMIT,
cold index snapshots, and uppercase/mixed-case parsing. The standalone
set-deduplication helper measured 595 versus 603 µs and adds two small
allocations (112 bytes) from its shared accumulator; this helper is used by
the regression tests, while compound queries benefit from reusing the state.

These are workload-specific results, not a claim that all tinySQL queries
run faster by these factors. Query benchmarks exclude parsing and fixture
construction. The index benchmark measures snapshot construction only,
excluding serialization, disk writes and fsync. Parser/lexer benchmarks
exclude execution.

## Implementation and correctness

- Text ORDER BY keys use one direct string comparison. Other types keep
  the existing comparator, including NULL placement and mixed-type handling.
  Tie-breaking, bytewise text order and ASC/DESC semantics are preserved.
- Adjacent UNION DISTINCT terms share one membership set. Each incoming
  row is hashed once instead of rehashing the growing accumulated result.
  UNION ALL, EXCEPT and INTERSECT end that run. Column alignment, first-value
  representation, result order, cancellation and later-term errors remain
  covered by regression tests.
- A warm secondary index already produces independent keys and row IDs
  during its skip-list traversal. Persistence uses that copy directly,
  avoiding an intermediate live `Entries` image and a second deep copy.
  Cold indexes still copy their persisted entries. Snapshot ownership is
  checked in both directions, including a GOB round trip; the format is
  unchanged.
- Keyword classification returns canonical string constants, so folding a
  lowercase keyword does not allocate its token value. The keyword set is
  unchanged, and retained tokens cannot alias the lexer's mutable scratch.

### Snapshot allocation for active indexes

Active and cold secondary indexes now copy keys and row IDs in bounded
blocks. Each slice has a capacity equal to its length, so appending to a
posting list cannot overwrite its neighbor. Oversized entries get separate
blocks. The persisted representation is unchanged.

On the 10,000-key warm snapshot above, a follow-up with Go 1.27.5 and
one Go worker reduced allocations from 20,005 to 85 and total allocation
from 723,744 to 698,736 bytes. This measures the independent copy made
before encoding. It excludes disk I/O.

## Reproduction

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkOrderByMultiColumn(NoLimit|Limit)$' -benchmem -benchtime=500ms -count=3
go test ./internal/engine -run '^$' -bench '^BenchmarkUnionDistinctChain$' -benchmem -benchtime=200ms -count=5
go test ./internal/engine -run '^$' -bench '^Benchmark(Lexer|Parse)KeywordCasing$/Lower$' -benchmem -benchtime=200ms -count=5
go test ./internal/storage -run '^$' -bench '^BenchmarkSecondaryIndexEncodeSnapshot$' -benchmem -benchtime=200ms -count=3

go test ./... -count=1
go test -race ./internal/engine ./internal/storage -count=1
```

The new benchmark files must also be present when measuring the baseline.
Use an original-source overlay to compare versions without reverting other
working-tree changes.

## Validation

The full root-module suite passed with `go test ./... -count=1`. Both engine
and storage passed their complete race suites. `go vet` passed for those
packages, and the separate `tests/gorm` and `tests/sqlpackages` compatibility
suites also passed. Changed Go files are gofmt-clean.

## Ordered index builds and small range pages

The in-memory builder links new ascending keys at the skip-list tails.
General insertion takes over at the first key that sorts earlier. For a
bounded ordered range, the executor copies just the requested row IDs from
sorted postings. For older unsorted postings, a bounded heap selects the
lowest row IDs, preserving table order within equal keys.

Paged-index cursors read row keys directly from the validated locator bytes
and reuse the last table leaf within each batch. The encoded posting can
still require overflow-page reads.

The following are medians of six runs per version on an Apple M2 Max with
Go 1.27.5 and `GOMAXPROCS=1`. The two page benchmarks time index access and
row decoding where needed. They exclude SQL parsing and fixture creation.

| Workload | Before | After | Allocated bytes per operation |
| --- | ---: | ---: | ---: |
| Build a unique index over 16,384 ascending keys | 2.96 ms | 1.85 ms | 1.94 MB in both runs |
| Build the same index with shuffled keys | 5.24 ms | 5.33 ms | 1.94 MB in both runs |
| Read 20 of 100,000 row IDs at one key in a live index | 121 µs | 70 ns | 802,976 → 160 |
| Same page from a cold unsorted posting | 3.20 ms | 49.6 µs | 802,976 → 160 |
| Resume a paged-index cursor for 32 of 32,768 rows at one key | 76.8 µs | 24.4 µs | 536,260 → 274,100 |

```sh
GOMAXPROCS=1 go test ./internal/storage -run '^$' \
  -bench '^Benchmark(CreateUniqueIndex|SecondaryIndexRangePage)$' -benchmem -count=6
GOMAXPROCS=1 go test ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkIndexRangeBatchLargePosting$' -benchmem -count=6
```

## Integer index ranges

For event logs, time series or versioned records, put the equality keys
before the integer used for ordering. For example, an index on
`(tenant, tick)` supports both of these queries.

```sql
CREATE INDEX timeline ON events (tenant, tick);

SELECT id, tick FROM events
WHERE tenant = 'beta' AND tick BETWEEN 5000 AND 39999
ORDER BY tick DESC LIMIT 20 OFFSET 7;

SELECT COUNT(*), MIN(tick), MAX(tick) FROM events
WHERE tenant = 'beta' AND tick BETWEEN 5000 AND 39999;
```

On loaded tables, the planner can use the following access paths.

- `INDEX RANGE PAGE` seeks from the appropriate end and stops at the page
  boundary. For exact ranges it can skip whole lists of row IDs for OFFSET.
  With extra predicates it counts only rows that pass the filter. Ties keep table
  order in both directions. Deep offsets can still visit many distinct keys.
- `INDEX RANGE AGGREGATE` seeks directly to the endpoints for scalar
  `MIN` and `MAX`. When counting, the executor adds the length of each
  matching list of row IDs. The cost then depends on the number of distinct
  keys in the range. It reads at most two table rows for the extrema.

Every preceding index column needs an equality comparison against a text
or integer literal or parameter. The final key must be an integer. A range
comparison excludes NULLs, while a page without a range requires a non-NULL
ordering column. Pages support additional type-compatible comparisons,
IN, LIKE, IS NULL and combinations of these with AND and OR. Only top-level
conjuncts can narrow the range. Aggregates still require an exact range.
Multiple ordering keys, incompatible storage types and DISTINCT use other
plans. The engine resolves bounds again for every execution, including
prepared statements.

The first check of the stored types scans the table. After pure appends,
only new rows need checking. An update, deletion or schema change invalidates
the previous check. The reverse cursor keeps a path per scan and uses the
existing index representation on disk and in memory.

### Measurements on one million events

The fixture has four tenants and five rows per tick per tenant, with rows
permuted relative to the index. The interval contains 175,000 rows for one
tenant. The latest page omits the time bounds. All pages return 20 rows
after skipping seven. The cold-profile case repeats type validation on a
loaded table. Other cases reuse it.

Medians of five runs on an Apple M2 Max, Go 1.27.5, one CPU, with the same
prepared statements and data before and after the index changes. Timings
exclude database construction, parsing and disk I/O. Bytes are total Go
allocations per operation.

| Query | Before | After | Bytes before → after |
| --- | ---: | ---: | ---: |
| Latest page, cold type profile | 22.77 ms | 5.98 ms | 10,566,814 → 7,716 |
| Latest page, warm type profile | 23.96 ms | 6.00 µs | 10,566,576 → 7,648 |
| Interval page, ascending | 16.69 ms | 5.84 µs | 6,624,664 → 7,704 |
| Interval page, descending | 16.04 ms | 5.68 µs | 6,624,664 → 7,704 |
| Interval MIN and MAX | 15.90 ms | 1.72 µs | 6,618,336 → 1,112 |
| Interval COUNT, MIN and MAX | 16.12 ms | 510 µs | 6,618,544 → 1,240 |

A separate test starts at 100,000 rows and alternates 200 single-row inserts
with a read of the latest tick. The median time per insert/read pair fell
from 1.75 ms to 2.88 µs. A fixed iteration count keeps table growth equal.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkIntegerIndex(Window|ColdProfile)$' \
  -benchtime=120ms -count=5 -cpu=1 -benchmem
go test ./internal/engine -run '^$' -bench '^BenchmarkIntegerIndexAppendRead$' \
  -benchtime=200x -count=5 -cpu=1 -benchmem
```

## Filtered joins with ordering and grouping

For example, the following query returns one page of recent readings from
selected devices. The index puts the equality column before the order key.

```sql
CREATE INDEX timeline ON readings(tenant, tick);

SELECT e.tick AS stamp, d.zone AS name
FROM readings e JOIN devices d ON e.device = d.id
WHERE e.tenant = 'north' AND e.tick BETWEEN 50000 AND 200000
  AND e.kind IN (1, 3, 7) AND (e.label LIKE 'rail%' OR e.priority >= 6)
  AND d.zone IN ('east', 'west')
ORDER BY stamp DESC LIMIT 20 OFFSET 7;
```

For a two-table inner equi-join, qualify the input columns and order by
projected names. With a larger left input eligible for hash probing,
`JOIN INDEX PAGE` walks the left index and probes a filtered lookup on the
right. Each matching pair counts toward OFFSET and LIMIT. A missing key
consumes no space, and two matching devices consume two positions. A
descending scan preserves the encounter order within ties.

For `ORDER BY name, stamp DESC`, `JOIN PROBE/TOP-N` keeps up to 27 pairs
of row positions and projects only the final 20. A grouped count can
accumulate directly as pairs match. The filtered plans require predicates
that can safely run on each input independently. An OR that references both
tables or a potentially failing expression falls back to general execution.

### Comparison with SQLite

Median elapsed time per query over three runs on an Apple M2 Max with Go
1.27.5 and one Go CPU. Both in-memory databases use the same four tenants,
1,024 devices, device primary key and timeline index. Ticks are unique
within a tenant. The interval covers approximately 15% of all readings.
The filter-only query projects the label in place of the zone. The grouped
query counts matches per zone and orders the two groups by name.

| Query | tinySQL before, 100k | tinySQL, 100k | SQLite, 100k | tinySQL, 1M | SQLite, 1M |
| --- | ---: | ---: | ---: | ---: | ---: |
| Filtered page | 1.67 ms | 16.2 µs | 103.6 µs | 9.4 µs | 92.5 µs |
| Joined page | 220.44 ms | 20.8 µs | 154.6 µs | 15.0 µs | 140.0 µs |
| Joined page, two sort keys | 228.10 ms | 1.35 ms | 9.21 ms | 16.36 ms | 105.69 ms |
| Grouped join | 220.27 ms | 1.27 ms | 9.47 ms | 15.58 ms | 102.72 ms |

The baseline includes integer range pages before support for extra predicates
and filtered ordered joins. For the joined page at 100k, Go allocations
fell from 197,083,872 to 7,584 bytes per execution. Page times depend on how
many candidates must be visited to find 27 matches.

The benchmark compares tinySQL's native Execute API with SQLite through
`database/sql` and `modernc.org/sqlite` v1.64.0. Both reuse prepared queries,
materialize Go row maps and check the full ordered result against each other
before timing. Setup, first-use type checks and initial lookup construction
are excluded. These measurements describe repeated reads with warm caches.
They include driver costs and do not measure disk or write performance.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkFilteredJoinSQLite$' \
  -benchtime=100ms -count=3 -cpu=1 -benchmem
TINYSQL_BENCH_MILLION=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkFilteredJoinSQLite$' -benchtime=100ms -count=3 -cpu=1 -benchmem
```
