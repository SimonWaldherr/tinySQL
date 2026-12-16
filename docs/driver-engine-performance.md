# Driver and engine allocation improvements

The September 2026 changes reduce temporary allocations and scheduling work in
embedding, connection admission, parameter binding, and retrieval. Public SQL
syntax, parameter validation, search ranking, and worker-count thresholds stay
unchanged.

## Driver lifecycle and connection admission

- Storage owns GOB type registration; the driver's `init` only registers the
  `database/sql` driver. Both embedding paths share the same server defaults.
- `SetDefaultDB` constructs the server before taking the global lock.
  `OpenWithDB` constructs its private connector directly without parsing a DSN.
- `OpenWithConfig` defers cancellation only when it creates a timeout context.
  Caller-owned native databases must still be closed after their SQL pools.
- Reader/writer admission checks an already canceled context before accepting
  a slot. The uncontended path avoids timer and deadline bookkeeping. If the
  context deadline precedes the busy timeout, admission waits on that context
  directly, preserving `context.DeadlineExceeded` instead of racing a second
  timer and potentially reporting a busy timeout.
- Binding SQL with no arguments and no possible placeholder characters
  (`?`, `$`, `:`) returns the original string. Other queries retain the existing
  placeholder validation and escaping path.

These changes do not introduce a background worker pool or change pool limits.
Cancellation concurrent with slot acquisition can still occur after admission;
query execution remains responsible for honoring its context.

## Retrieval memory and workers

- Parallel vector, lexical, and filtered RAG scans execute their final chunk on
  the calling goroutine after launching the other chunks. Results retain their
  per-worker slots and deterministic merge order.
- RAG allowed-ID filters size integer, float, and string maps for the actual
  number of values of each type. The integer-to-float lookup map is built only
  when a float cell needs that cross-type comparison. Integer precision and
  mixed-type SQL equality semantics remain unchanged.
- Already sorted row IDs are filtered and deduplicated into a new slice without
  a map or another sort. Unsorted inputs retain the map-based path. The output
  does not alias the input.
- Draining a complete vector or FTS top-k heap reuses its backing slice for the
  ordered result. The emptied heap drops its reference so later pushes cannot
  overwrite returned results. Partial drains retain a separate output slice.

## Local measurements

Measured on Apple M2 Max, darwin/arm64, Go 1.27.1, GOMAXPROCS=12. Each baseline
is the implementation immediately before the corresponding optimization, with
other working-tree changes retained using Go's `-overlay` option. These are
isolated microbenchmarks, not end-to-end query latency or throughput promises.

| Benchmark | Before | After | Bytes/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: | ---: |
| Free pool slot, context with deadline | 66–67 ns | 28 ns | 0 → 0 | 0 → 0 |
| Binding SQL without parameters | 133 ns | 28 ns | 64 → 0 | 1 → 0 |
| Normalize 10,000 sorted row IDs | 627–633 µs | 22–32 µs | ~377,480 → 81,920 | 34 → 1 |
| Filter 10,000 integer IDs | 619–691 µs | 249–291 µs | ~1,405,442 → 377,473 | 133 → 34 |
| Build and drain vector heap, k=100 | 1.755–1.756 µs | 1.539–1.541 µs | 3,584 → 1,792 | 2 → 1 |
| Build and drain FTS heap, k=100 | 1.692–1.715 µs | 1.532–1.540 µs | 3,584 → 1,792 | 2 → 1 |

Pool measurements used three runs, parameter-free binding one run, and the
remaining measurements two runs per implementation. Repeat on an otherwise
idle machine before interpreting small timing differences. The worker changes
were validated for correctness; no standalone speedup is claimed for them.
Explicit stack arrays for parameter bookkeeping showed no allocation advantage
and were not retained.

Reproduce current measurements from the repository root:

```sh
go test ./internal/driver -run '^$' \
  -bench '^(BenchmarkPoolUncontended|BenchmarkBindWithoutParameters)$' -benchmem -count=3
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkRAGMapSliceAllocations|BenchmarkTopKStorage)$' -benchmem -count=3
```

## Validation

Regression tests cover canceled admission with available slots, context versus
busy deadlines, slot release, binding argument-count boundaries, exact mixed-type
ID matching, sorted/unsorted row normalization, ranking ties, partial heap drains,
and result ownership after heap reuse. Existing parallel search tests verify
serial-equivalent results and worker panic handling.

```sh
go test ./driver ./internal/driver ./internal/engine ./internal/storage
go test -race ./internal/driver ./internal/engine \
  -run 'Test(Pool|ServerAcquire|Bind|PreparedStmtConcurrentBindings|TopKTransfersStorage|FTSParallel|VecSearchTopKWorker|RAGNormalizeRowIDsOwnership|RAGAllowedIDBucketsMatchExactScan)' -count=1
```

See also the [integration guide](developer-integration.md) for embedding and
ownership, and [retrieval performance](retrieval-performance.md) for earlier
end-to-end workloads.

## Bounded sorting and aggregate column resolution (2026-09-08)

Multi-column `ORDER BY … LIMIT` reuses discarded key storage, full materialized
and window sorts pack keys, and direct aggregate arguments resolve column
positions once. See [measurements and ownership details](order-aggregate-performance.md).

## Window functions, DISTINCT and deep OFFSET (2026-09-08)

Direct text window partitions use one input scan per shared shape; ordered
DISTINCT deduplicates before materialization; filtered pagination evaluates
skipped projections without allocating discarded maps. See
[measurements, eligibility and regression coverage](window-distinct-limit-performance.md).

## GOMAXPROCS 1/36 and storage modes (2026-09-08)

Disk/JSON I/O buffers and gzip compression state are reused; Hybrid/Index cache
hits avoid redundant LRU work. A SQL/reopen matrix covers Memory, Disk, Hybrid,
Index, JSON and Paged Index at both scheduler settings. See
[measurements, hardware limits and reproduction](cpu-storage-mode-performance.md).

## Query generation (2026-09-08)

Builder literals stream into one output buffer; INSERT, UPDATE and DELETE reserve
capacity before rendering. The measured 100-row INSERT needs one allocation
instead of 413. See [benchmarks and compatibility coverage](query-generation-performance.md).

## INSERT and UPDATE (2026-09-09)

Batch row storage and INSERT SELECT adaptation use blocks to reduce allocation
counts. Whole-table UPDATE benefits while point UPDATE retains its allocation
profile. See [measurements, ownership and retention tradeoffs](insert-update-performance.md).

## CTE projections and indexed SELECT (2026-09-09)

Qualified direct CTE projections avoid copying every source row to add qualifier
keys. Indexed SELECTs size output capacity using index candidates. See
[benchmarks, eligibility and regression coverage](cte-select-performance.md).

## Transaction snapshots and constraint caches

Transaction shadows share immutable scalar row slices, copy the outer row
headers and deep-copy mutable JSON/BLOB/vector cells. Writers replace stored
rows; adding a column clips row capacity before appending. Read-only snapshots
need no insertion headroom. Writable snapshots reserve modest headroom so the
first INSERT avoids reallocating the complete row-header slice.

`SnapshotForTx` also records the metadata needed for conflict detection.
Browser and Node WASM APIs instead use `SnapshotForWriteTx`: their single
connection promotes a private shadow directly without a conflict-detection
base. Rollback, concurrent live writes and later transactions remain covered
by isolation tests; WASM checks include JSON_SET, ALTER TABLE, INSERT and DELETE.

Constraint caches store singleton row IDs directly in a flat map, reserve
multi-row buckets for duplicate values and reuse collapsed bucket slots.
A cache lagging behind appended rows is extended before a point deletion,
avoiding a complete cache rebuild during INSERT/DELETE churn.

On Apple M2 Max with Go 1.27.1, three local 150 ms samples for a 10,000-row
`SnapshotForTx` changed from 312–332 µs and ~899 KB/op at commit `2ecf4a1` to
119–121 µs and ~268 KB/op. A separate three-column shadow benchmark measured
`SnapshotForWriteTx` at 107–127 µs and ~266 KB/op versus `DeepClone` at
295–298 µs and ~733 KB/op. Snapshot creation still scales with row count and
mutable-cell content; sharing does not make BEGIN constant-time.

```sh
go test ./internal/storage -run '^$' \
  -bench 'BenchmarkSnapshotForTx/rows=10000$|BenchmarkWriteTxShadow' \
  -benchtime=200ms -count=3 -benchmem
go test ./internal/driver -run '^$' -bench BenchmarkTxSmallWrite -benchmem
```

Whole-transaction samples on the same machine (single connection, one small
write per transaction, three-column table with a primary key; `BenchmarkTxSmallWrite`
in `internal/driver`) went from about 115 µs, 0.92 ms and 10.2–10.9 ms to
49 µs, 0.23 ms and 1.9 ms for tables of 1,000, 10,000 and 100,000 rows. An
INSERT followed by a point DELETE on a 100,000-row primary-key table
(`BenchmarkInsertDeleteChurnLargePKTable`) went from about 4.6 ms to 3 µs
because the key cache is no longer discarded and rebuilt each time.

## Small results without a producer goroutine

`ExecuteStream` runs the first part of a streamable `SELECT` on the calling
goroutine, under the read lock the producer would hold: up to 64 produced rows
and 2,048 examined candidates. If the query finishes inside those budgets the
returned `ResultStream` is already complete (`Done` is closed, `Next` never
blocks) and no goroutine exists. Otherwise a producer continues the scan from the
exact position the first phase reached, with the table pin or lock handed over,
so no row is repeated, skipped or reordered. Point lookups by key, small `LIMIT`s,
viewport queries and tile fetches no longer pay a goroutine start and two
scheduler wake-ups, which dominated them.

The first phase is used only when the requested stream buffer can hold its rows
(`StreamOptions{Buffer: 0}` still means strict backpressure and takes the
producer path), `ORDER BY` and `DISTINCT` are excluded as before, and an
evaluation error after earlier rows is still delivered through `Err` after those
rows. A paged (read-only on-disk) point seek on a unique index with every column
bound is answered the same way. Tests compare results, ordering, statistics,
cancellation and snapshot behavior against `Execute` and the producer path around
the budget boundaries.

Local samples (Apple M2 Max, Go 1.27.1, `go test ./benchmarks`, `database/sql`
with bound parameters, for the commit before and after; SQLite is
`modernc.org/sqlite`):

| Benchmark | Before | After | SQLite (same run) |
| --- | ---: | ---: | ---: |
| `TileLookup4k` (in memory) | 9.3 µs | 3.3 µs | 2.8 µs |
| `TileLookup64k` (in memory) | 10.1 µs | 4.3 µs | 3.6 µs |
| `TileLookupOnDisk` (paged index) | 20.1–23.4 µs | 12.9–13.7 µs | 6.0–9.0 µs |
| `ViewportIndexed` | 61–88 µs | 38 µs | 46–48 µs |
| `CategoryInViewport` | 21.5 µs | 8.5 µs | 20–22 µs |

The remaining on-disk cost is `pread` of cache-missing pages (the benchmark caps
the page cache at 32 MiB for a ~52 MB tileset). Memory-mapping read-only
artifacts would remove those system calls, but it adds SIGBUS exposure if a file
is truncated in place and is therefore not enabled.

```sh
go test ./benchmarks -run '^$' \
  -bench 'TileLookup4k|TileLookup64k|TileLookupOnDisk|ViewportIndexed|CategoryInViewport' -benchmem
go test ./internal/engine -run 'ExecuteStream' -race -count=1
```

### Read-only paged point reads

A complete unique key in `paged_index` identifies at most one row. Once the
remaining predicates and bounds pass, the driver can return one directly
selected column without building a row map. Inline BLOBs have already been
copied from the pinned page. Overflow BLOBs belong to the decoded row, so the
driver can transfer the slice with its capacity limited to the selected bytes.
Shared in-memory values still need a defensive copy.

The catalog keeps resolved index roots per tenant and table until invalidation.
Concurrent readers share a page load and allocate a notification channel only
when a second reader arrives. The last partial overflow page can reuse a
default-size read buffer after its payload has been copied into the row.

Each operation below uses two prepared queries, first resolving a tile ID from
its coordinates and then scanning the image into `[]byte`. The table shows
medians of five runs per revision on an Apple M2 Max, macOS arm64, Go 1.27.5,
`GOMAXPROCS=6`. The baseline was `c3c2ebd`.

| Workload | µs/op before → after | B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| Warm, 1 KiB, 10,000 tiles, 32 MiB cache | 4.02 → 3.71 | 4,871 → 3,670 | 57 → 48 |
| Random, 16 KiB, 1,024 tiles, 64 KiB cache | 30.48 → 27.06 | 63,616 → 37,780 | 86 → 66 |
| Same random workload in parallel | 27.94 → 20.94 | 64,646 → 38,484 | 98 → 74 |

Parallel µs/op measures elapsed time divided by total operations. The median
of the per-run parallel p95 latencies fell from 345 to 274 µs. The serial
random test still read 11 pages per operation. The OS file cache was left
intact. Results depend on the artifact layout, cache budget and host.

A separate cold-open benchmark includes opening and closing a fresh handle
per request. With a 1 MiB BLOB, allocations fell from 3,179,083 to 2,121,234
bytes per request while the pager still read 134 pages. These are medians
of three runs with 25 opens each.

```sh
GOMAXPROCS=6 go test ./internal/driver -run '^$' -benchmem -count=5 \
  -bench '^BenchmarkReadOnlyPagedIndexMBTilesLikeTwoPointReadsWarm$' -benchtime=450ms
GOMAXPROCS=6 go test ./internal/driver -run '^$' -benchmem -count=5 \
  -bench '^BenchmarkPagedTilesRandomReads$' -benchtime=10000x
GOMAXPROCS=6 go test ./internal/driver -run '^$' -benchmem -count=3 \
  -bench '^BenchmarkPagedTilesColdOpen$' -benchtime=25x
```

## JOINs and subqueries (2026-10-18)

Raw equi-JOINs index right-side row positions instead of allocating a separate
slice for every key. Buckets keep their original encounter order. A shared
link array is allocated only when duplicates occur; unique keys need none.
Prepared plain JOINs and JOIN aggregates share this representation, and
concurrent cold queries build each version's index once. Table identity and
version still control invalidation after writes or replacement.

General hash JOINs use the same principle with bucket heads and positions in
the chosen build input. Build/probe orientation and outer-JOIN padding are
unchanged. Both implementations preserve their existing key semantics and
fall back for the same unsupported join conditions as before.

Direct `IN (SELECT ...)` queries cache a compact membership set per execution.
Suitable integer, REAL, text and boolean probes use hash lookups instead of
scanning every candidate for every outer row. Integer equality stays exact;
cross-REAL comparisons use the existing rounded comparison rules. Small sets
and other probe types retain the comparison kernel. NULL, NOT IN, empty sets,
scalar-subquery cardinality and trigger/correlation cache restrictions remain
covered by regressions. The cache stores values and indices rather than
retaining one result Row map per inner row. Building the hash index allocates
additional scratch; this is a speed/retention tradeoff, not a reduction in
total allocated bytes for every IN query.

FROM/JOIN subqueries with narrow projections reuse their exclusively owned
result maps when adding source aliases. Shared CTE/table-function results
still copy. Wide projections retain the correctly sized copying path because
growing their maps in place increased temporary allocations in measurements.

Measurements below use Apple M2 Max, Go 1.27.2, darwin/arm64. Fixtures and
parsing are outside the timed section. Index-building samples used
`-cpu=1 -p=1 -benchtime=300ms -count=3`; the numbers are workload-specific.
The baseline kernels are from `736b9a2`, with other working-tree changes
present during measurement. These are development measurements rather than
comparisons of clean releases. The commands below measure the current tree;
the general hash-JOIN benchmark also retains the former slice layout as a
same-process control.

| Workload | Bytes/op before → after | Allocations before → after |
| --- | ---: | ---: |
| Raw JOIN index, 50,000 unique right keys | 4,348,336 → 2,624,112 | 50,130 → 131 |
| Raw JOIN index, 50,000 rows / 500 keys | 6,912,336 → 3,025,520 | 4,130 → 132 |
| General JOIN, 32,768 unique build keys, no matches | ~6,815,000 → ~3,757,000 | 33,042 → 274 |
| General JOIN, 32,768 build rows / 256 keys, no matches | ~860,000 → ~551,000 | 2,062 → 15 |
| FROM subquery, 50,000 rows / 2 projected columns | 34,403,364 → 17,201,980 | 200,007 → 100,006 |

Raw unique-key index construction measured median 5.85 ms before and 2.79 ms
after; repeated-key construction measured 4.21 ms and 2.62 ms. Warm prepared
JOIN-COUNT controls retained their allocation profile and showed no material
latency regression. An IN query with 4,000 outer rows and 2,000 inner values
measured 95.65 → 1.75 ms for integers and 105.24 → 4.58 ms for text in initial
local samples. The additional index scratch was about 0.18 MB and 0.25 MB per
query respectively. Concurrent host load caused substantial timing variance,
so these samples do not establish a universal speedup.

```sh
go test ./internal/engine -run 'TestRawJoin|TestCompactHashJoin|TestInSubqueryMembership|TestDerivedSubquery|TestOwnedSubqueryAliasing' -count=1
go test ./internal/engine -run '^$' -bench '^(BenchmarkRawJoinLookupBuild|BenchmarkRawJoinLargePrepared|BenchmarkGeneralHashJoinCompact|BenchmarkInSubqueryManyRows|BenchmarkDerivedSubqueryRows)$' -benchmem -benchtime=300ms -count=3 -cpu=1 -p=1
go test -race ./internal/engine -run 'TestRawJoin|TestCompactHashJoin|TestInSubqueryMembership|TestDerivedSubquery|TestOwnedSubqueryAliasing' -count=1
```

## Ordered JOIN and UNION pages

For eligible `ORDER BY … LIMIT` queries, the executor starts the bounded
heap scan at the end of the input that has the better leading sort key.
That cuts heap replacements when storage order is close to the requested
order. It still checks every candidate and breaks ties by original input
position. `UNION ALL` can use this path across any number of eligible
physical-table terms. It resolves output aliases by position and projects
only the final page. Materialized `UNION ALL` reserves the space for each
term's row pointers before appending it in batches.

For single-column `UNION` results, numeric values use the same normalized
bits as compound-select signatures, including the treatment of signed
zero and NaNs. A numeric key can go directly into the membership map.

Medians from five alternating samples against `604bbf1` on Apple M2 Max
with Go 1.27.4 and one Go worker. The ordered-page benchmarks use tinySQL's
memory mode and return 20 rows after an offset. The chain has 64 terms with
128 distinct numeric rows per term.

| Workload | Time/op before → after | Go B/op before → after |
| --- | ---: | ---: |
| Ordered JOIN page, 10,000 probe rows | 1.685 → 0.287 ms | 3,640 → 3,620 |
| Ordered UNION ALL page, two 10,000-row inputs | 1.995 → 0.316 ms | 18,238 → 18,226 |
| Numeric set membership, 10,000 rows | 0.306 → 0.211 ms | 308,480 → 229,856 |
| UNION chain, 64 terms with distinct results | 2.301 → 2.094 ms | 4,227,456 → 3,816,691 |

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(OrderedJoinPage|UnionAllPage)$/^tinySQL$/^mem$' \
  -benchmem -benchtime=300ms -count=5
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^Benchmark(DistinctSetOperationNumericRows|UnionDistinctChain)$' \
  -benchmem -benchtime=220ms -count=5
```

## BLOBs and vectors (2026-10-18)

BLOB value kernels avoid full-source decoding for byte lengths and substrings.
Vector JSON and binary codecs allocate their final result directly, and scaled
numeric fallbacks handle extreme finite magnitudes. See
[BLOB and vector execution](blob-vector-performance.md) for compatibility,
allocation measurements, the HEX concatenation tradeoff and regression commands.

## Grouped analytics and key-value lookups

Unfiltered batch aggregation reads the original row slices. Filtered and
indexed scans keep one reference per selected row. Grouped accumulators grow
in blocks, reserving 64 slots for a query with 64 groups. Batched
`COUNT(column)` uses only a validity bitmap. `SUM` and `AVG` reserve
numeric scratch only for their input columns. In the 10,000-row
`COUNT` and `SUM` fixture, the block change reduced Go allocations from about
60.8 to 48.5 KB per query. SQLite through the benchmark's Go driver used
about 2.6 KB.

Closing SQL rows releases their materialized data or stream buffer even
when the caller retains the rows handle. The detached source pointers also
serve as the close marker. Releasing a prepared execution clears its bound
literal values before reuse.

When named arguments arrive in the order their names first appear in SQL,
the driver binds values directly from the supplied slice. In a prepared
point lookup with two named arguments, median allocation fell from 784 to
715 bytes and from 16 to 15 allocations per query. Five alternating
300 ms samples used Go 1.27.5 on an Apple M2 Max with `-cpu=1`.

```sh
go test ./driver -run '^$' \
  -bench '^BenchmarkNamedPreparedQuery$' -benchmem -cpu=1 -benchtime=300ms -count=5
```

On Apple M2 Max with Go 1.27.4, `BenchmarkRowsNext` saved 16 bytes per
1,024-row result. `BenchmarkPreparedStmtParallel` went from 920 to 888
bytes and from 11 to 10 allocations per query. Five alternating samples
used `-cpu=1 -benchtime=300ms`. The baseline restores the driver files
from `72818e4` through a Go overlay and uses the same engine as the new
driver.

The prepared key-value benchmark reads 256-byte BLOBs through `database/sql`.
It covers hits and a trace that misses every eighth request. Returning a
completed stream with zero or one row inline removes two allocations from
each trace. Passing the prepared execution directly to the result stream
saves one more allocation per lookup. The SQLite comparison uses a text
primary key and `WITHOUT ROWID`.

Streaming SELECTs reuse their execution plans after the synchronous scan or
the background producer finishes. Returning a plan to the pool clears the
table, bound expressions, and candidate rows held by that execution.

Four alternating 300 ms runs on Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=1`
gave the medians below. The baseline uses `stream.go` and `stream_plan.go` from
`033f49e` through a Go overlay. SQLite timings come from the current runs.

| Workload | tinySQL ns/op | tinySQL B/op | tinySQL allocs/op | SQLite ns/op | SQLite B/op | SQLite allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All hits | 2,646 → 2,520 | 1,776 → 1,328 | 21 → 20 | 1,931 | 1,112 | 21 |
| One miss in eight | 2,576 → 2,358 | 1,709 → 1,261 | 20 → 19 | 1,901 | 1,045 | 20 |

When a streamed SELECT completes with zero or one row, the SQL driver now
stores the completed result directly. Column metadata and returned BLOBs remain
driver-owned, and a terminal error follows any row already produced. Larger
and ongoing results continue through the stream adapter.

With plan reuse enabled in both variants, this saved 304 B and three
allocations per lookup. Four 250 ms samples per variant on the same host gave
these medians with `GOMAXPROCS=1`. The baseline overlay restores the prior
stream handoff and driver adapter.

| Workload | tinySQL ns/op | tinySQL B/op | tinySQL allocs/op | SQLite ns/op | SQLite B/op | SQLite allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All hits | 2,261 → 1,997 | 1,328 → 1,024 | 20 → 17 | 1,801 | 1,112 | 21 |
| One miss in eight | 2,217 → 1,964 | 1,261 → 957 | 19 → 16 | 1,744 | 1,045 | 20 |

```sh
go test ./internal/driver -run '^$' \
  -bench '^(BenchmarkRowsNext|BenchmarkPreparedStmtParallel)$' \
  -benchmem -cpu=1 -benchtime=300ms -count=5
go test ./benchmarks -run '^$' \
  -bench '^BenchmarkParity(Aggregate|KeyValueLookup)$' -benchmem -count=3
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityKeyValueLookup$' -benchmem -benchtime=250ms -count=4
```

For a string equality matching the table's sole secondary index, a unique
single-column index, the planner now goes straight to the point seek.
Tables with fresh `ANALYZE` statistics use cost-based planning. The seek
retains the ordinary filter and an absent key produces an empty candidate set.

Five alternating 250 ms samples on the same host used a baseline overlay
with `exec_plan.go` from `9f797d4`. SQLite values are from the current runs.

| Workload | tinySQL ns/op | tinySQL B/op | tinySQL allocs/op | SQLite ns/op | SQLite B/op | SQLite allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All hits | 2,241 → 2,051 | 1,024 → 992 | 17 → 15 | 1,935 | 1,112 | 21 |
| One miss in eight | 2,222 → 2,013 | 957 → 925 | 16 → 14 | 1,877 | 1,045 | 20 |

Stream startup now goes straight to the loaded-table planner when the source
lacks paged metadata. Subquery caching is initialized on demand if startup
refreshes a materialized view. The ordinary and paged stream paths share
their existing output and ownership rules.

Five alternating 250 ms samples against `7af5234` produced these medians.
The current latency difference between engines was smaller than the timing
variation between runs.

| Workload | tinySQL ns/op | tinySQL B/op | tinySQL allocs/op | SQLite ns/op | SQLite B/op | SQLite allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All hits | 1,957 → 1,769 | 992 → 984 | 15 → 14 | 1,746 | 1,112 | 21 |
| One miss in eight | 1,957 → 1,798 | 925 → 917 | 14 → 13 | 1,777 | 1,045 | 20 |

Each pooled prepared SELECT now records whether its syntax supports
incremental streaming. Rebinding literal values preserves that decision.
The engine still plans the source at execution time, and blocking queries
such as `ORDER BY` use the synchronous materialization path.

Across 14 alternating samples against `621e703` on the same host, the
median paired change was −122 ns for hits and −69 ns for the mixed trace.
Compared with SQLite in the same processes, the paired differences were
+1 ns and −47 ns, respectively. Allocation volume and counts were
unchanged from the preceding revision.

A resident synchronous scan with at most one candidate and one direct
projected column carries the value inline. The driver distinguishes a
missing row from a SQL NULL and copies BLOBs through its usual conversion.

Five alternating 250 ms samples used an overlay restoring `stream.go` and
`completed_rows.go` from `d8996da`. SQLite figures are from the current runs.

| Workload | tinySQL ns/op | tinySQL B/op | tinySQL allocs/op | SQLite ns/op | SQLite B/op | SQLite allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| All hits | 1,752 → 1,659 | 984 → 968 | 14 | 1,747 | 1,112 | 21 |
| One miss in eight | 1,662 → 1,613 | 917 → 901 | 13 | 1,730 | 1,045 | 20 |

### Text-key point seeks

A text equality that matches the only unique secondary index can reuse
the column's existing PRIMARY KEY or UNIQUE constraint hash. A cold table
still seeks its secondary index, so a first read does not build a hash
over all rows. Fresh ANALYZE statistics still take the cost-based path.
The live secondary skip list returns an exact match as soon as it sees
it and remembers the next larger key across levels.

Five alternating samples against `75558c0` on an Apple M2 Max with Go
1.27.4 and one Go worker used the same module versions in both builds.
The prepared queries validate 256-byte BLOBs through `database/sql`.
The SQLite table uses a text primary key and `WITHOUT ROWID`.

| Workload | tinySQL before → after | tinySQL Go B/op | SQLite time | SQLite Go B/op |
| --- | ---: | ---: | ---: | ---: |
| All hits | 1,498 → 1,270 ns | 968 | 1,592 ns | 1,096 |
| One miss in eight | 1,430 → 1,245 ns | 901 | 1,560 ns | 1,029 |

With the skip-list change alone, the prepared workloads took 1,424 and
1,383 ns, respectively. Random skip-list hits took 110 → 71 ns at 1,000
keys, 221 → 153 ns at 10,000 keys and 370 → 270 ns at 100,000 keys. Those
lookups allocate zero bytes.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityKeyValueLookup$' -benchmem -benchtime=175ms -count=5
GOMAXPROCS=1 go test -p 1 ./internal/storage -run '^$' \
  -bench '^BenchmarkSkipListGet' -benchmem -benchtime=110ms -count=5
```

## Prepared single-row UPSERT

A triggerless single-row `INSERT ... ON CONFLICT ... DO UPDATE` on a tenant
without foreign keys records the original row count and metadata. If it finds
a conflict, it saves the old row just before replacing it. On a subsequent
error the rollback restores that row and its secondary indexes, or truncates
an appended row. Multi-row statements and computed `RETURNING` expressions
use the general snapshot.

The benchmark replaces 256-byte BLOBs at 4,096 existing keys using a prepared
statement and verifies the last write. Five alternating 300 ms runs against
`617e42b` on Apple M2 Max with Go 1.27.4 and one Go worker gave these medians.

| Engine | Time per write | B/op | Allocations per write |
| --- | ---: | ---: | ---: |
| tinySQL before | 1.10 ms | 2,098,412 | 24,658 |
| tinySQL after | 3.42 µs | 2,541 | 35 |
| SQLite | 2.26 µs | 236 | 9 |

The plain INSERT control took 1.46 µs and nine allocations per row in both
variants.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityKeyValueUpsert$' -benchmem -benchtime=300ms -count=5
```

Unconditional assignments such as `SET value = excluded.value` read the
proposed row's resolved column directly. Assigning a native BLOB back to
the same column can reuse the owned input copy. Assignments between
different columns still apply destination coercion and constraints.

On the same fixture, seven alternating 300 ms samples against `0936078`
gave medians of 3.58 → 2.93 µs, 2,540 → 1,780 B/op, and 35 → 23
allocations per UPSERT. SQLite used 2.34 µs, 236 B/op and nine
allocations in the current runs.

For prepared positional `[]byte` arguments, the statement checker takes the
owned copy during argument validation and transfers it into the bound AST.
Numbered placeholders can bind the same value multiple times and keep
independent copies. The early copy also protects the argument if a later
`driver.Valuer` modifies the caller's buffer.

Seven alternating 300 ms samples against `5f535c3` on the same fixture gave
medians of 2.78 → 2.72 µs, 1,781 → 1,524 B/op, and 23 → 22 allocations.
SQLite used 2.23 µs, 236 B/op and nine allocations in the current runs.

The INSERT executor keeps the conflict plan and its single assignment on
the stack. A column-level `PRIMARY KEY` or `UNIQUE` conflict target uses
the resolved column index directly. Multiple assignments still allocate
scratch space for their resolved columns.

Seven alternating 350 ms samples against `369841f` on the same fixture
gave medians of 2.59 → 2.45 µs, 1,524 → 1,333 B/op, and 22 → 18
allocations per UPSERT. SQLite used 2.22 µs, 236 B/op and nine allocations.
The plain INSERT control kept nine allocations per row.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityKeyValueUpsert$' -benchmem -benchtime=350ms -count=7
```

Single-row UPSERTs eligible for the compact rollback snapshot compare their
`SET` columns with secondary-index columns. Replacing an unindexed value in a
full-width row reuses its already validated index keys. Assignments to indexed
columns run the normal duplicate checks and update the index entries.

Seven alternating 300 ms samples against `bcdcf97` on the same fixture gave
medians of 2.64 → 2.31 µs, with 1,332 B/op and 18 allocations in both builds.
The paired latency reduction was 347 ns. SQLite used 2.29 µs, 236 B/op and
nine allocations in the current runs. The baseline uses `upsert.go` from
`bcdcf97` through a Go overlay.

The compact rollback snapshot for a single-row UPSERT comes from a pool.
The executor returns it after statement cleanup and clears the table, row,
and catalog references first.

Seven alternating 300 ms runs on the same fixture used 1,333 → 1,125 B/op
and 18 → 17 allocations per UPSERT. The baseline restores the rollback
allocation from `47bf522` through a Go overlay. SQLite used 236 B/op and nine
allocations. Timing varied across pairs, with a median paired change of
−58 ns for tinySQL. The plain INSERT control used 772 B/op and nine
allocations in each build.

The same pooled record also holds the DML plan. The executor checks compact
rollback eligibility against a stack-local plan before borrowing the record.
It clears the plan and snapshot together after rollback handling and catalog
cleanup.

Seven alternating 300 ms runs used 1,125 → 948 B/op and 17 → 16 allocations
per prepared UPSERT, with median times of 2.01 → 1.97 µs. The baseline uses
`exec_statement.go` from `0d8ff52` through a Go overlay. SQLite used 2.13 µs,
236 B/op and nine allocations in the current runs. The plain INSERT control
used 772 B/op and nine allocations in each build, with a paired median time
difference of 2 ns.

A compact UPSERT with one same-column `excluded` assignment and a full-width
old row reuses the private proposed row for the replacement. It preserves
the assignment's input cell and copies the other cells from the old row.

Seven alternating 300 ms runs used 948 → 916 B/op and 16 → 15 allocations
per prepared UPSERT, with a median time of 2.11 µs in each build. The
baseline uses `upsert.go` from `886a0bb` through a Go overlay. SQLite used
2.25 µs, 236 B/op and nine allocations in the current runs.

A driver-owned database can transfer a detached positional argument into a
native BLOB cell when the parameter appears directly in `VALUES` and the
UPSERT qualifies for compact rollback. The BLOB size check still applies.
Reusing a checked argument creates an independent copy. Embedded databases
keep the checked argument and the stored cell separate.

Seven alternating 250 ms samples against `6cc3ebe` gave medians of
1.94 → 1.84 µs, 916 → 644 B/op and 15 → 13 allocations per UPSERT.
SQLite used 2.13 µs, 236 B/op and nine allocations in the current runs.
The paired UPSERT latency dropped by 97 ns. The plain INSERT control
recorded a paired increase of 41 ns and used nine allocations in each build.

Compact UPSERT planning already checks for INSERT and UPDATE triggers. The
executor reuses that check and gathers sorted secondary-index names only when
it appends a row or must maintain index entries after a conflict.

Seven alternating 350 ms samples against `f43938e` on the same fixture gave
medians of 1,855 → 1,796 ns and 644–645 B/op at 13 allocations per UPSERT.
The paired median reduction was 49 ns. SQLite used 2,119 ns, 236 B/op and
nine allocations in the current runs. Nine alternating 15,000-operation
in-memory plain INSERT samples gave a paired median change of −5 ns for
tinySQL and +27 ns for SQLite. Both tinySQL builds used nine allocations
per INSERT. The baseline uses `exec_dml_insert.go` and `upsert.go` from
`f43938e` through a Go overlay.

With six secondary indexes, a benchmark that alternates one unindexed value
in an existing row used 1,676 → 1,435 ns, 300 → 204 B/op and 5 → 4
allocations per UPSERT. The paired median reduction was 225 ns across
seven alternating 300 ms samples against the same baseline.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkUpsertBatch$/^ValueOnlyIndexed$' -benchmem -benchtime=300ms -count=7
```

INSERT evaluates `VALUES` expressions without allocating an empty current-row
map. Nested expressions keep access to their outer and trigger bindings
through the evaluation environment.

Seven alternating 300 ms samples against `f191d91` on the same prepared
BLOB fixture gave medians of 1,929 → 1,895 ns, 644 → 596 B/op and
13 → 12 allocations per UPSERT. SQLite used 2,293 ns, 236 B/op and nine
allocations in the current runs. Seven alternating 15,000-operation
in-memory plain INSERT samples used 772 → 724 B/op and 9 → 8 allocations.
The plain INSERT paired median latency decreased by 19 ns for both engines.

Column lookup probes the lower-case name map directly. If a short ASCII name
needs case normalization, the lookup keeps the folded bytes on the stack.
Long names and non-ASCII names retain Unicode lowercasing.

On the same prepared BLOB fixture, the two lookups of the `KEY` column avoid
their temporary lower-case strings. Seven alternating 300 ms samples against
`4556a8b` gave medians of 1,892 → 1,838 ns, 596 → 581 B/op and 12 → 10
allocations per UPSERT. The paired median reduction was 61 ns. SQLite used
2,289 ns, 236 B/op and nine allocations in the current runs.
Nine alternating 100,000-operation in-memory plain INSERT samples had
medians of 1,549 ns, 695 B/op and eight allocations in both tinySQL builds.
Prepared BLOB point reads used 968 B/op and 14 allocations in both builds.

## Prepared single-row BLOB INSERT

A driver-owned database can also transfer the copy of a positional BLOB
argument into a native BLOB column for a plain single-row INSERT. The argument
must appear directly in `VALUES`. The executor checks live trigger metadata
and uses the copy path if the INSERT fires triggers or has a `RETURNING` clause.
Each reuse of the checked argument stores an independent value.

The benchmark appends distinct text keys and reuses a 256-byte input buffer.
It checks the first and last stored BLOBs after timing. Seven alternating
50,000-operation pairs against `6bd6a4e` on Apple M2 Max with Go 1.27.4 and
one Go worker gave these medians.

| Engine | Time per write | B/op | Allocations per write |
| --- | ---: | ---: | ---: |
| tinySQL before | 2,321 ns | 1,316 | 18 |
| tinySQL after | 2,306 ns | 1,044 | 16 |
| SQLite | 2,841 ns | 247 | 9 |

The prepared UPSERT control retained 580 B/op and 10 allocations. The
numeric/text INSERT control retained 692 B/op and eight allocations.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityKeyValueInsert$' -benchmem -benchtime=50000x -count=7
```

Triggerless single-row INSERTs without conflict clauses or `RETURNING` can
borrow their execution plan from the pool already used by compact UPSERTs.
The append-only rollback point stays on the stack. The plan is cleared after
statement cleanup.

Seven alternating 50,000-operation pairs against `40270a1` on the same
prepared BLOB fixture used 1,044 → 868 B/op and 16 → 15 allocations. The
numeric/text in-memory INSERT control used 692 → 516 B/op and 8 → 7
allocations. The prepared UPSERT control stayed at 580 B/op and 10 allocations.
The BLOB INSERT paired median latency increased by 50 ns in that series.
Eleven alternating 100,000-operation BLOB INSERT pairs kept the 176 B/op
saving and gave medians of 2,108 → 2,097 ns, with a paired reduction of 46 ns.
SQLite used 2,985 ns, 247 B/op and nine allocations in the longer series.

## Cold key-value UPSERTs

A compact UPSERT can find an existing text primary key in the specialized
table's sorted checkpoint index before a derived constraint hash exists. It
checks the row position and the actual text key before replacing the value.
Missing or stale postings use the normal constraint lookup.

Seven alternating 30-operation samples against `a2b8149` decoded a
20,000-key snapshot and ran the first UPSERT in each iteration. The benchmark
uses checkpoint bytes in memory and includes decoding. The median fell from
16.568 to 15.262 ms and from 10,627,871 to 9,753,733 B/op. Warm prepared UPSERTs
used 580 B/op and 10 allocations in both builds. Warm prepared BLOB INSERTs
used 911–912 B/op and 15 allocations.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkKeyValueFirstUpsertFromSnapshot$' -benchmem -benchtime=30x -count=7
```

When a first write adds a key, the mutable secondary index links the decoded
entries in order. It copies keys and postings into owned storage. If it sees
duplicate or out-of-order keys, ordinary insertion handles the remaining
entries.

Seven alternating pairs against `e2f310f` reduced hydration of 20,000
persisted keys from 3.832 to 2.486 ms. The same size checkpoint decode and
first UPSERT with an absent key fell from 20.108 to 18.959 ms. Heap
allocations held steady in both fixtures, the existing-key decode control
and the warm INSERT and UPSERT controls.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage -run '^$' \
  -bench '^BenchmarkColdIndexPoint$/^true$' -benchmem -benchtime=25x -count=7
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkKeyValueFirstUpsertMissFromSnapshot$' -benchmem -benchtime=15x -count=7
```

An index node for one row and a tower of at most two levels keeps the posting
and forward links in the node's allocation. The key still has its own copy.
Adding a second posting grows the row-ID slice independently of the links.

Seven alternating pairs against `755bf10` on Apple M2 Max with Go 1.27.4 and
one Go worker gave these medians.

| Workload | Time before → after | B/op before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| Hydrate 20,000 persisted keys | 2.451 → 2.077 ms | 2,412,571 → 2,372,420 | 80,006 → 49,988 |
| Decode checkpoint and UPSERT an absent key | 18.604 → 17.609 ms | 13,636,035 → 13,596,428 | 401,799 → 371,810 |
| Prepared 256-byte BLOB INSERT | 2,054 → 1,984 ns | 912 → 908 | 15 → 13 |

SQLite used 2,520 ns, 245 B/op and nine allocations in the current prepared
BLOB INSERT samples. Warm prepared UPSERTs kept 580 B/op and 10 allocations.
Random point reads on a 10,000-key skip list used 223.9 → 209.3 ns with zero
allocations in both builds.

The hydration samples used 25 operations, the checkpoint samples used 10,
and the prepared BLOB INSERT samples used 30,000.

### Copying cold indexes and BLOBs for a transaction

When a transaction first writes a table with a decoded secondary index, the
private copy packs the index's key bytes and row IDs into bounded blocks.
Each slice has its own capacity. Editing an entry or appending to it cannot
change the source or a neighboring entry. Cold copies made for encoding use
the same layout.

Small BLOB values copied into a transaction's private rows also use bounded
blocks. The first allocation fits one value. Subsequent allocations grow up
to 4 KiB, and every copied BLOB has its own capacity. Large values have
individual buffers.

`BenchmarkParityColdKeyValueUpsert` times one prepared BLOB replacement in a
committed transaction after opening a checkpoint with 20,000 keys. It uses
ordinary file sync on each commit for both engines. Reopening, preparing and
reading back the value are outside the timed interval. Five interleaved
tinySQL samples of 16 commits against `3dfb918`, followed by five SQLite
samples, gave these medians on Apple M2 Max with Go 1.27.4 and one Go worker.

| Engine | Time per commit | B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| tinySQL before | 3.81 ms | 3,814,131 | 80,157 |
| tinySQL with packed indexes | 3.51 ms | 3,814,097 | 40,316 |
| tinySQL with packed indexes and BLOBs | 3.23 ms | 3,817,130 | 20,479 |
| SQLite WAL | 0.140 ms | 1,223 | 23 |

Commit times varied across samples. The combined change was faster in three
of five pairs against the baseline. Allocations fell by about 74% in every
pair. Warm prepared in-memory UPSERTs used 579 B and ten allocations, and
the 64-write durable batches used 768 allocations in both builds.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityColdKeyValueUpsert$' -benchmem -benchtime=16x -count=5
```

## AdvancedWAL BLOB checksums

AdvancedWAL checksums cover a historical decimal encoding of BLOB values.
The checksum writer uses a table of the 256 byte encodings and reuses the
bounded row scratch buffer. The checksum stream, record format and commit
sync mode stay the same.

Seven alternating pairs against `f5bf4b1` on Apple M2 Max with Go 1.27.4 and
one Go worker reduced the 256-byte BLOB checksum median from 3,369 to 940 ns.
The scalar checksum control took 214 ns in both builds. Both checksum
fixtures used 68 B/op and two allocations.

An AdvancedWAL transaction containing 64 prepared UPSERTs of a 256-byte
BLOB under `wal_sync=normal` fell from 419.5 to 290.7 µs per committed batch.
The paired median reduction was 121.0 µs. Both builds used roughly 84.6 kB
and 1,096 allocations per batch. The warm in-memory UPSERT and ordinary
INSERT controls kept their allocation counts.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage -run '^$' \
  -bench '^BenchmarkAdvancedWALCalculateChecksum(Blob)?$' -benchmem -benchtime=100ms -count=7
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkAdvancedWALPreparedKeyValueUpsert$' -benchmem -benchtime=80x -count=7
```

### Zero-padded payloads

The checksum writer emits trailing groups of zero bytes from a fixed buffer
of preformatted tokens that match the legacy decimal checksum stream.

Seven alternating 100 ms pairs against `9b21547` on Apple M2 Max with Go
1.27.4 and one Go worker reduced the median from 760.7 to 277.4 ns for a
record whose before and after BLOBs each contain 248 trailing zero bytes.
The fully populated 256-byte BLOB control used 902.6 → 901.6 ns. The paired
median change was −0.4 ns for the scalar control. All three fixtures had
zero heap allocations in both builds.

Seven alternating pairs of 250 durable batches gave medians of 291.0 →
262.9 µs for 64 prepared UPSERTs of the padded BLOB per batch. The paired
median reduction was 29.7 µs, and all seven pairs were faster. The SQLite
WAL control took 107.5 µs per batch. The paired median allocation count
difference was zero.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage -run '^$' \
  -bench '^BenchmarkAdvancedWALCalculateChecksum(Blob|PaddedBlob)?$' -benchmem -benchtime=100ms -count=7
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^Benchmark(AdvancedWAL|SQLiteWAL)PreparedKeyValueUpsert$' -benchmem -benchtime=250x -count=7
```

### WAL write scratch

AdvancedWAL reuses one Gob record and one CRC scratch buffer per open log
under its existing writer lock. Each synchronous encode releases its row
image and column references as it returns, including on an encoding error.
Recovery and replication reads continue to use local checksum scratch.

Seven alternating pairs against `6e62b1e` on Apple M2 Max with Go 1.27.4 and
one Go worker reduced the median for the 64-write durable BLOB UPSERT batch
from 300.9 to 273.1 µs. The paired median reduction was 22.8 µs. Median
allocation fell from 84,597 to 68,490 B/batch and from 1,096 to 898
allocations per batch, saving three allocations per WAL record. The
in-memory prepared INSERT and UPSERT controls kept their allocation counts.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkAdvancedWALPreparedKeyValueUpsert$' -benchmem -benchtime=80x -count=7
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityKeyValue(Insert|Upsert)$/^(tinySQL|SQLite)$' -benchmem -benchtime=20000x -count=7
```

### Small transaction row copies

Transaction snapshots share scalar-only rows and copy rows with mutable
values. When a private cell chunk is needed, its size takes the remaining
rows into account. A one-row key-value table needs space for two cells.

Seven alternating pairs against `9352616` on Apple M2 Max with Go 1.27.4 and
one Go worker gave these medians for a batch of 64 prepared UPSERTs replacing
a 256-byte BLOB at a single key. Both engines use ordinary file sync on each
commit, with WAL checkpoints outside the timed workload.

| Engine | Time per batch | B/batch | Allocations per batch |
| --- | ---: | ---: | ---: |
| tinySQL before | 281.7 µs | 68,662 | 898 |
| tinySQL after | 270.9 µs | 50,292 | 898 |
| SQLite WAL | 102.4 µs | 14,864 | 525 |

The paired median reduction was 12.7 µs and 18,383 B per batch. The prepared
in-memory INSERT and UPSERT controls kept their allocation counts.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^Benchmark(AdvancedWAL|SQLiteWAL)PreparedKeyValueUpsert$' -benchmem -benchtime=100x -count=7
```

### WAL statement state

The AdvancedWAL table handle is a local value. Eligible single-row INSERTs
and UPSERTs also reuse their statement's WAL state in the existing execution
pool. The executor clears it after commit or rollback handling, before
returning the execution to the pool.

On the durable 64-write BLOB UPSERT batch above, seven alternating pairs
against `73ab5a0` reduced median heap use from 50,282 to 45,659 B and from
898 to 770 allocations per batch. Medians were 265.5 and 264.1 µs, with a
paired median reduction of 3.2 µs. The current SQLite control took 102.0 µs
and used 14,887 B and 525 allocations per batch. Prepared in-memory INSERT
and UPSERT controls kept their allocation counts.

### Shared row update history

Transaction snapshots share the directory of completed update blocks. A
snapshot keeps its original visible length. Branches with a common next
block reuse its directory slot, and a branch with a different block copies
the visible directory. Each allocation adds at most 16 slots to bound how
many later blocks an old snapshot can keep reachable.

Seven alternating pairs against `b62ba23` on Apple M2 Max with Go 1.27.4 and
one Go worker used 1,024 committed BLOB UPSERT batches per measurement. At
64 writes per batch, the fixture fills the retained row history. Median
heap use fell from 51,347 to 44,792 B/batch and allocations from 769 to 768.
Median batch times were 558.2 and 552.2 µs, with a paired median reduction
of 11.0 µs and variation across pairs. The current SQLite control took
114.8 µs and used 14,897 B and 525 allocations per batch. The prepared
in-memory INSERT control kept 869 B and 13 allocations per write. The
in-memory UPSERT control used 580 → 581 B and ten allocations per write,
with a paired median time increase of 35 ns.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^Benchmark(AdvancedWAL|SQLiteWAL)PreparedKeyValueUpsert$' -benchmem -benchtime=1024x -count=7
```

### WAL recovery and replication scans

AdvancedWAL recovery and replication reuse the writer's checksum workspace
while holding the WAL mutex. Logs of at least 128 KiB use a 32 KiB read
buffer. Smaller logs use 4 KiB. Recovery still tracks offsets by bytes the
Gob decoder consumes, including when it restarts at a concatenated stream
or trims an incomplete tail.

Five alternating pairs against `32f0e51` on Apple M2 Max with Go 1.27.4 and
one Go worker gave these medians. The feed scans 4,000 single-row
transactions and returns the last 16 rows. Recovery replays 300 single-row
transactions on top of a 4,000-row indexed table.

| Workload | Time before → after | B/op before → after | Allocations before → after |
| --- | ---: | ---: | ---: |
| Read recent committed rows | 6.486 → 6.139 ms | 2,601,201 → 1,805,870 | 84,357 → 60,357 |
| Recover many small transactions | 2.010 → 1.725 ms | 800,580 → 738,246 | 18,006 → 16,199 |

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage -run '^$' \
  -bench '^BenchmarkAdvancedWAL(ReadRecent|RecoverManySmallTx)$' -benchmem -benchtime=12x -count=5
```

## Cold paged BLOB reads

For a cold, contiguous overflow chain in a read-only archive, the pager reads
physical pages into the unused suffix of the BLOB result and compacts their
verified payloads in place. The final partial batch can still use up to two
physical pages of scratch. The pager checks each consumed page's CRC and
follows the logical links, falling back to individual reads when the chain
jumps.

On Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=1`, a 64 KiB BLOB lookup went
from 139,556 to 82,212 bytes allocated and from 26.2 to 21.9 µs in the median
of three runs. A 1 MiB lookup went from 1,319,688 to 1,065,733 bytes and from
291 to 247 µs. The sample leaves the index leaf warm and evicts the overflow
head between calls. It measures the B+Tree lookup with the OS file cache in
use. The baseline uses `btree.go` from `ca680c2` through a Go overlay.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkBTreeColdOverflowRead$' -benchmem -benchtime=250ms -count=3
```

## Page cache after artifact checkpoints

Dirty pages can temporarily exceed the cache budget while the private archive
builder writes a batch. Once the checkpoint finishes, the pager evicts excess
clean frames in LRU order and skips pinned pages. This limits the memory kept
between batches.

With 256 dirty pages of 8 KiB and a 16-page cache budget, the benchmark retained
2 MiB of cached page buffers before this change and 128 KiB afterward. The
`cache-B/op` metric counts resident page buffers after checkpointing. Go bytes
allocated during the checkpoint remained at 272,400 B/op. Three local runs on
Apple M2 Max with Go 1.27.4 gave median checkpoint times of 0.642 ms and 0.650
ms. The baseline uses `pager.go` from `033f49e` through a Go overlay.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkArtifactCheckpointRetainedPages$' -benchmem -benchtime=16x -count=3
```
