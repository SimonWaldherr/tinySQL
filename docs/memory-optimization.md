# Memory and garbage collection

tinySQL reduces GC work by avoiding unnecessary copies, limiting reusable
scratch space, and releasing references when their owners finish. It leaves
process-wide GC policy to the embedding application: opening, querying, or
closing a database does not change `GOGC` or `GOMEMLIMIT`, disable collection,
or force a collection. The host can choose those settings for its entire
workload; see the [Go GC guide](https://go.dev/doc/gc-guide).

## Virtual machines

Set the Go soft limit before starting the process. Leave room in the guest
for the OS, other services and memory outside Go. For example, a 1 GiB
guest serving one database could start with

```sh
export GOMEMLIMIT=640MiB
export TINYSQL_MAX_WORKERS=2
```

The worker setting caps each parallel search, index build or row-block
operation. The engine also checks the current `GOMAXPROCS` and uses fewer
workers for small inputs. An unset, invalid or nonpositive worker limit
leaves the runtime in control. Concurrent requests each have their own
workers. The setting does not change the embedding application's scheduler.

Inspect the effective settings from SQL.

```sql
SELECT name, value FROM sys.variables
WHERE name IN ('max_procs', 'max_workers', 'startup_memory_limit_bytes',
               'geo_cache_max_bytes', 'vector_column_cache_max_bytes');
```

Cache sizes use the Go limit at startup. Subsequent changes to the runtime
memory limit leave the budgets unchanged. At 640 MiB the following apply.

| Resource | Default at 640 MiB |
| --- | ---: |
| Vector columns, HNSW and filtered ANN | 40 MiB each |
| IVF and context indexes | 10 MiB each |
| Row filters, prepared FTS and filtered FTS plans | 5 MiB each |
| Spatial grids | 40 MiB total, up to 64 grids |
| Row-block reads and writes | Up to two workers |

The eight retrieval budgets scale proportionally below 4 GiB. Spatial
grids use one sixteenth of the limit. Set `TINYSQL_GEO_CACHE_BYTES` or
the individual [retrieval cache settings](rag-serving-performance.md)
in decimal bytes to override a budget. Zero disables retention for that
cache. These are estimates for retained data. Tables, active builds,
queries and the optional result cache can use additional memory.

New [row-block files](storage-guide.md) target 2 MiB of estimated row data
per block. A larger row gets a block of its own. Readers still accept older
32 MiB blocks, so reads and writes use at most one worker per 256 MiB of
soft limit, with a minimum of one. A single reader reuses one payload
buffer. Block boundaries and checksums remain independent of worker count.
These blocks reduce temporary memory during serialization. Loading a table
in `disk`, `index` or `hybrid` mode still needs space for its decoded rows.

### Measuring the trade-off

With a 192 MiB soft limit, 8,192 packed embeddings of 384 dimensions need
about 24 MiB when widened, exceeding the default 12 MiB column budget.
Direct cosine scans avoid the initial copy. Repeated searches can benefit
from retaining the widened column when there is room.

| Operation | Before (`2dddb75`) | With scaled defaults (`1ab3200`) |
| --- | ---: | ---: |
| First top-10 cosine scan | 8.16 ms | 1.24 ms |
| Bytes allocated on the first scan | 24.26 MiB | 3.30 KiB |
| Repeat scan without result caching | 0.57 ms | 1.24 ms |
| Bytes allocated loading 16,384 rows | 23.98 MiB | 22.57 MiB |

These are medians of five alternating runs against `2dddb75` with ten
operations per run on an Apple M2 Max, Go 1.27.5, one Go CPU and
`GOMEMLIMIT=192MiB`. The limits simulate a small guest on the host.
The load benchmark decodes in-memory frames, excluding disk latency.
Setting `TINYSQL_RAG_CACHE_VECTOR_COLUMN_BYTES=33554432` brought the
repeat scan to 0.55 ms in the same fixture.

```sh
GOMAXPROCS=1 GOMEMLIMIT=192MiB go test -p 1 ./internal/storage ./internal/engine \
  -run '^$' -bench '^Benchmark(RowBlockConstrainedLoad|VectorColdColumn|VectorWarmColumn)$' \
  -benchmem -benchtime=10x -count=5
```

### Direct scoring of packed embeddings

For widths divisible by 16, tinySQL can read packed float32 coordinates
once and accumulate the dot product and squared norm together. This avoids
allocating a 3,072-byte scratch vector per worker for the 384-dimensional
fixture above. The default 12 MiB column budget stays unchanged.

| Top-10 cosine scan | CPU time at `1ab3200` | CPU time with direct scoring | Bytes allocated per scan, before → after |
| --- | ---: | ---: | ---: |
| With cache purge after each scan | 1.54 ms | 0.59 ms | 3,379 → 307 |
| Repeated, without result caching | 1.59 ms | 0.53 ms | 3,323 → 251 |

These are medians of five alternating runs of 55 scans on the same host
with one Go CPU and `GOMEMLIMIT=192MiB`. Times measure process CPU usage
(user plus system) to limit the effect of scheduling delays. Compare them
within this table. The Go benchmarks above report elapsed time. Allocation
figures come from three alternating runs of ten operations each.

## Queries larger than memory

Open an existing artifact with
`file:./corpus?mode=paged_index&read_only=1&max_memory_bytes=2MiB`.
The cache budget covers pager frames and the table pool. Leave space for
catalog metadata, active queries, large individual rows and returned results.
The operating system may cache file contents separately.

For a single table that has not been loaded into the table pool, the
read-only planner can evaluate filters, projections and simple aggregates
on the stored rows. Use `EXPLAIN` to check for `PAGED TABLE SCAN`,
`PAGED INDEX POINT SEEK`, `PAGED INDEX RANGE SCAN` or `PAGED CATALOG COUNT`.
The scan decodes only the columns needed by the query. It still checks
page checksums, field boundaries and document validity. Selecting an ID
can therefore avoid assembling a large BLOB even when the storage layout
requires reading all of its pages.

| Query shape | What stays in memory during the scan |
| --- | --- |
| Unfiltered `COUNT(*)` | Catalog metadata, with no row scan |
| Simple unordered `SELECT` via `ResultStream` | A batch of up to 32 projected source rows plus the configured output buffer |
| `ORDER BY … LIMIT` | Up to `LIMIT + OFFSET` sort keys and row IDs, then the requested output rows |
| Scalar `SUM`, `AVG`, `COUNT(column)`, `MIN`, `MAX` | Running totals or winning values |
| `GROUP BY` | Normally one aggregate state per distinct group |
| `SELECT DISTINCT` and `COUNT(DISTINCT …)` | A set of the distinct values encountered, per group for the aggregate |

Stream batches stop after about 256 KiB of decoded values or 32 rows,
whichever comes first. One large row can exceed that target. The reader
releases page locks before waiting for the consumer. Close the stream
when stopping early. Materializing a result still costs memory proportional
to its size. Large offsets, unbounded sorts, long index posting lists,
high-cardinality groups and joins can also exceed the cache budget.

For data written in group-key order, a simple query such as
`SELECT tile, COUNT(*) FROM points GROUP BY tile ORDER BY tile LIMIT 10`
can retain the current group plus the best ten completed groups. This
works with a single monotone numeric or text key and simple aggregate
arguments. A change of direction restarts the scan with the general group
map. Filters and `HAVING` also use the general grouping path.

For numeric map coordinates, build a composite index on `(kind, x, y)`
before publishing the artifact. Use a constant prefix and a bounded range.

```sql
SELECT id FROM points
WHERE kind = 'poi' AND x BETWEEN 25 AND 74 AND y BETWEEN 40 AND 42
ORDER BY id DESC LIMIT 10;
```

Simple queries can scan eligible numeric index ranges, fetch candidate
rows in batches and recheck the SQL predicate. Signed integer bounds such as
`x >= -125` also participate in index selection on integer columns.
For each X coordinate, the cursor seeks past excluded Y ranges before
reading their row IDs. Ambiguous key types still go through the SQL filter.
With a limit, the reader ranks candidates before fetching output columns.
Multiple sort keys and supported expressions are allowed. Physical row
order breaks ties.

A unique integer index can serve a bounded range in ascending order.
For example, with a unique index on `(tile, id)`, the following query
stops after the first 32 matching rows. The fixed tile and the two
integer bounds let the reader use the index order directly.

```sql
SELECT id, score FROM features
WHERE tile = 7 AND id BETWEEN 1000 AND 9191
ORDER BY id LIMIT 32;
```

For dense IDs, insert rows in ascending order and create a unique
single-column index on the ID. The first ID can be any signed integer.
The paged writer checks every key and physical row position during a
rebuild or batch append. A gap, a non-integer key or a change in order
disables this shortcut. Existing files without this metadata continue
to use their B+Trees.

On a read-only connection, a verified sequence lets tinySQL seek the
table row directly for `WHERE id = ?`. An ordered range on the same
column can apply both bounds, `LIMIT` and `OFFSET` before reading rows.
For example, the following query seeks to the start of the requested
page, reads it forward, then reverses the results. It skips the first
128 matches without decoding them. Additional filters and other sort
keys use the regular planner.

```sql
SELECT id, score FROM features
WHERE id BETWEEN ? AND ?
ORDER BY id DESC LIMIT 32 OFFSET 128;
```

For read-only files larger than the page cache, the pager can retain
compact copies of regularly spaced branch keys and child page numbers.
A small pointer table is created at open. Each group of four branches
is allocated on demand. The full directory stays within a quarter of the
table cache budget, capped at 2 MiB. `MemoryUsedBytes` counts the pointer
table and allocated groups. Irregular branches use ordinary page lookups.
Range seeks can read nearby leaves together and still check each consumed
page's checksum.

With `database/sql`, consume ordered ranges with `Rows.Next` and check
`Rows.Err` after the loop. Close the rows when stopping early. For a verified
sequence and a direct projection (including `SELECT *`), large results use
a reusable batch. The first batch contains at most 128 rows. Later scalar
batches hold up to 1,024 rows, with a target of 2,048 cells. Short scalar
results that fit one batch can still be returned in full. Readers release
page pins and reader slots between batches.

A secondary index can also supply matches for a different sort key.
For example, a viewport query can filter on an index over `(x, y)` and
return `ORDER BY id` when a unique index proves that IDs are consecutive
in physical order. For an unbounded result the driver rechecks the
predicate and keeps matching row positions. It switches from a sparse
list to one bit per table row once the list would cost as much as the
bitmap. One million rows need about 122 KiB for the bitmap. The first
result still waits for the index scan to finish. A query returning only
the verified key needs no second fetch. Other columns are read in batches
in the requested order. Queries with `LIMIT` retain the bounded top-N path.

For variable-width columns the driver reads up to 128 rows at a time.
It stops after the row that brings text, BLOB and vector payloads to
128 KiB. A single row can exceed that target. Decoded documents, pager
scratch and values retained by the application also need memory. The
driver can switch to descending row IDs when the high end of a page
would fall outside the payload budget.

The cursor requires an immutable paged file. Queries with auditing or
role-based access control enabled keep their original execution path.
The public `ExecuteColumnar` API still returns all values to its caller.

In a filtered table scan with `ORDER BY`, the reader can defer decoding
sort keys until the row passes `WHERE`. It still checks field boundaries
and document validity on rejected rows. For a lookup by a unique key,
selecting just the columns you need also avoids assembling large unused
BLOBs stored across multiple pages.

Batch imports maintain both unique and non-unique secondary indexes.
For repeated keys each batch rewrites the affected posting lists. Larger
batches reduce this work. Older artifacts lack a coverage count for
non-unique indexes. Read-only SQL plans skip these indexes until they
are rebuilt, since older fast appends could omit rows from them.

For exact vector search over the same storage mode, keep the requested
number of neighbors small.

```sql
SELECT id, _vec_distance
FROM VEC_SEARCH('chunks', 'embedding', '[1,0,0]', 10, 'cosine')
ORDER BY _vec_rank;
```

Each uncached flat search scans encoded rows in B+Tree order and ranks
vectors as it goes. Packed float32 BLOBs, native vectors and legacy text
vectors use the existing distance metrics. The ranking heap grows with
the requested neighbor count. A cache hit reuses physical row IDs.

For direct column lists the winner lookup retains just the fields needed
by the projection and ordering. The example above can discard document
bodies and embeddings after ranking. A query for rank and distance alone
can skip the winner lookup entirely. A star or an unresolved column name
still uses the full rows.

This path also serves `VEC_TOP_K`, `VEC_SEARCH_FILTERED` and vector-only
`RAG_SEARCH`. To restrict the candidate set before ranking, use
`pre_filter.equals`, `pre_filter.allowed_row_ids`, `pre_filter.spatial`
or a combination of them.

```sql
SELECT id, _vec_distance
FROM VEC_SEARCH_FILTERED('chunks', 'embedding', '[1,0,0]', 10,
  '{"pre_filter":{"id_column":"id","allowed_row_ids":[3,7,9],"equals":{"scope":"local"}}}')
ORDER BY _vec_rank;
```

For an eligible single-column unique index on the ID, tinySQL probes
the keys, sorts the physical row positions and removes duplicates.
Otherwise it scans the encoded rows and checks the requested fields.
Every candidate must satisfy all restrictions, including after an index
lookup. An empty ID array returns no hits. Memory for the ID list and
its lookup structures grows with the number of supplied IDs.

Spatial filters evaluate a bounding box against the geometry extent, or
a radius or polygon against the geometry center. No in-memory spatial
grid is needed. Coordinates outside WGS84 can require an extra geometry
scan and a second ranking pass to match the grid's boundary behavior.

Writable databases, resident tables, context expansion, hybrid retrieval
and IVF/HNSW use the regular paths. These can still require
memory for the entire table and its derived indexes.

### Read-only benchmark

The following measurements used an Apple M2 Max, Go 1.27.5, two Go CPUs
and a 2 MiB database cache. The test fixtures were written locally before
reopening for reads. The OS file cache was warm. Timings are indicative
because host load varied.

| Workload | Before | After |
| --- | ---: | ---: |
| 1 million packed vectors, peak process RSS | 659.3 MiB | 33.1 MiB |
| Top 10 by cosine, allocated bytes per query | 642,835,456 | 296,045 |
| Top 10 by cosine, elapsed time per query | 2.04 s | 407 ms |
| Map window, allocated bytes on first query | 30,250,064 | 1,445,088 |
| Map window, full table loads | 1 | 0 |

The original vector comparison covered `08afbf0` and `cb4998c` in separate
processes with `GOMEMLIMIT=96MiB`. Each ran three different queries over
64-dimensional float32 vectors with 256 bytes of text per row. Peak RSS
includes building the fixture in batches. The Go soft limit can be exceeded
when live data remains reachable. The map query above selected 10 out of
150 matches among 100,000 points. Its control used the earlier planner
with the same pager.

On arm64 with CRC32C support, read-only range scans can check four
adjacent leaf pages together in the existing read-ahead buffer. If a
group fails verification, the scan checks individual pages as it consumes
them. A query that stops early can still return before an unrelated
damaged page. Other CPUs and `purego` builds verify pages individually.

In a follow-up against `e5a79ab`, the unfiltered million-row benchmark
above used five queries per run and three separate processes per build.
Median elapsed time fell from 179.9 to 119.9 ms per query and process CPU
time from 162.6 to 118.6 ms. Peak RSS was 33.0 and 33.2 MiB respectively.
These runs used the same 2 MiB pager cache and warm OS file cache.

```sh
TINYSQL_BENCH_MILLION=1 GOMAXPROCS=2 GOMEMLIMIT=96MiB go test ./benchmarks \
  -run '^$' -bench '^BenchmarkPagedVectorSearch$' -benchtime=5x -benchmem
GOMAXPROCS=2 go test ./internal/engine \
  -run '^$' -bench '^BenchmarkPagedNumericRangeOrdered$' -benchtime=1x -benchmem
```

### Wide rows under a small memory budget

`BenchmarkPagedWideRows` writes 1 KiB of binary payload per row in
1,024-row batches. Each query validates the returned values and row count.
The comparison with `0787b22` used 131,072 rows, two Go CPUs, a 2 MiB
database cache and `GOMEMLIMIT=64MiB`. Values are medians of three fresh
processes per build and query. Each process ran its first query on the
reopened artifact. Peak RSS includes setup. CPU time excludes setup and
helps compare the runs under varying host load.

| Query | Peak RSS before → after | CPU before → after | Allocated bytes before → after |
| --- | ---: | ---: | ---: |
| Filter and rank by two keys, top 10 after skipping 4 | 169.3 → 34.2 MiB | 298 → 38 ms | 153,594,392 → 3,348,216 |
| Count rows in 16 interleaved groups | 169.4 → 33.3 MiB | 322 → 29 ms | 153,646,256 → 1,207,264 |
| Top 10 groups with monotone keys | 169.8 → 33.4 MiB | 294 → 40 ms | 153,971,472 → 1,271,184 |
| Unfiltered count | 169.4 → 33.2 MiB | 282 → 0.44 ms | 153,641,824 → 68,664 |

With one million rows (976.6 MiB of payload alone), peak process RSS
was 34.9, 36.5, 36.2 and 38.1 MiB respectively. Each case used a separate
process and three queries, averaging 302, 258, 242 and 0.081 ms of CPU
time per query. The Go memory limit is soft. The OS could cache the files.
These runs measure the application's working set on a machine with more
physical RAM than the test data.

```sh
benchdir=$(mktemp -d)
go test -c -o "$benchdir/wide.test" ./benchmarks
for query in top groups page count; do
  GOMAXPROCS=2 GOMEMLIMIT=64MiB TINYSQL_BENCH_MILLION=1 \
    "$benchdir/wide.test" -test.run '^$' -test.bench "^BenchmarkPagedWideRows$/^$query$" \
    -test.benchtime=3x -test.benchmem
done
```

### Measuring storage I/O

[Storage I/O profiles](storage-guide.md#storage-io-profiles) change the
size and number of file requests. Compare counter deltas on your own
workload. `ReadCalls` counts attempted page-data `ReadAt` calls, while
`PageReads` includes the pages requested by read-ahead. The OS may serve
them from cache, split a request or merge several requests.

The following measurements used one million rows with 1 KiB of binary
payload each, 8 KiB pages, a 4 MiB database cache, `GOMEMLIMIT=64MiB` and
two Go CPUs. Each case reopened the same local file on an Apple M2 Max
and read the catalog before measuring one query. All profiles ran on the
same filesystem with a warm OS file cache. The numbers describe file
requests. Hardware latency and throughput depend on the actual device.
The Default column below uses the fixed `io_profile=default` setting.

| Workload | Default | HDD | SSD | NVMe | Network |
| --- | ---: | ---: | ---: | ---: | ---: |
| Full scan, read calls | 8,973 | 1,128 | 4,492 | 2,248 | 1,127 |
| First 32 rows, pages requested | 20 | 20 | 12 | 20 | 36 |
| 1,024 nearby IDs, read calls | 297 | 15 | 16 | 15 | 15 |
| 1,024 nearby IDs, pages requested | 297 | 309 | 317 | 309 | 325 |
| 512 scattered IDs, read calls | 1,027 | 1,027 | 1,027 | 1,027 | 1,027 |
| 256 adjacent dirty pages, checkpoint data writes | 8 | 2 | 8 | 4 | 2 |

The full scan requested between 143,491 and 143,493 pages. The prefix
needed five reads for every profile. Nearby IDs selected every second
row in one region. Scattered IDs followed a deterministic permutation.
The checkpoint benchmark isolates dirty page writes, excluding WAL,
metadata and sync operations. The previous WAL-backed loop in `2dc4253`
issued 256 separate writes for these same 2 MiB.

For nearby IDs, the pager copies verified leaves into unused cache frames
when the estimated range fits. It leaves existing frames in place. In this
test the second and third reads of the same range needed no additional
file requests. The following times are medians of three runs of three
queries each, including the first query. Fewer calls did not consistently
reduce elapsed time with a warm OS cache.

| Elapsed time per query | Default | HDD | SSD | NVMe | Network |
| --- | ---: | ---: | ---: | ---: | ---: |
| Million-row scan | 187 ms | 195 ms | 181 ms | 183 ms | 181 ms |
| 1,024 nearby IDs | 498 µs | 351 µs | 389 µs | 360 µs | 336 µs |

```sh
benchdir=$(mktemp -d)
go test -c -o "$benchdir/io.test" ./benchmarks
GOMAXPROCS=2 GOMEMLIMIT=64MiB TINYSQL_BENCH_MILLION=1 \
  "$benchdir/io.test" -test.run '^$' -test.bench '^BenchmarkPagedIOProfiles$' \
  -test.benchtime=1x -test.benchmem
GOMAXPROCS=2 GOMEMLIMIT=64MiB TINYSQL_BENCH_MILLION=1 \
  "$benchdir/io.test" -test.run '^$' -test.bench '^BenchmarkPagedIOProfiles$/(^scan$|^nearby$)' \
  -test.benchtime=3x -test.count=3 -test.benchmem
GOMAXPROCS=2 go test ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkCheckpointPageRuns$' -benchtime=32x -benchmem
```

Set `TMPDIR` to a directory on the target volume before running these
benchmarks. The fixtures are created under the temporary directory.

### Read-only SQL compared with SQLite

`BenchmarkPagedAutoSQLite` builds the same one million rows in each
database, with a 1 KiB BLOB per row and a unique secondary index on
`id`. Both engines use 8 KiB pages and a 4 MiB cache budget. tinySQL
splits this budget between the pager and table cache. SQLite uses
`modernc.org/sqlite` v1.64.0, immutable reads and no memory mapping.
The Go memory limit is a soft target. Other allocations and the OS file
cache are outside these cache budgets.

The table below records the I/O profile comparison at `893ea90`.
It reports median elapsed time per operation over five runs of
five operations on an Apple M2 Max with Go 1.27.5. Each run uses one
fresh `database/sql` connection and a prepared statement. Timings include
the first query, scanning and checking every result. They exclude import,
opening the database, volume detection and statement preparation. The OS
file cache was warm. All profiles ran on the same local volume.

In this run `auto` selected `nvme`. Each cell gives elapsed time followed
by process CPU time in parentheses. Background load varied between runs.
For example, the five SQLite top-ten measurements ranged from 332 to
824 ms. Use the request counts above to evaluate read-ahead and
repeat the timings on the target device.

| Work per operation | tinySQL auto | tinySQL fixed | SQLite |
| --- | ---: | ---: | ---: |
| Filter one tile, rank by score and ID, return ten rows | 222 ms (213 ms) | 360 ms (242 ms) | 360 ms (309 ms) |
| Count by tile, 16 groups | 347 ms (235 ms) | 244 ms (220 ms) | 741 ms (556 ms) |
| One ordered range, 1,024 IDs | 606 µs (654 µs) | 750 µs (795 µs) | 558 µs (559 µs) |
| Eight ordered ranges, first 32 of 8,192 IDs each | 450 µs (509 µs) | 383 µs (432 µs) | 211 µs (188 µs) |
| 128 scattered point queries | 1.72 ms (1.67 ms) | 1.63 ms (1.64 ms) | 1.01 ms (0.95 ms) |

tinySQL used less CPU on the two full scans. SQLite was faster for the
indexed reads. The automatic profile reduced file requests on long scans
and nearby IDs, with a larger scratch buffer. The fixed profile had the
lower elapsed time for grouping on this warm file.

Running the same benchmark with the engine from `9ab134c` and fixed
windows gives a separate comparison of Go allocations. Deferring sort
keys reduced the top-ten query from 1,983,494 to 124,091 allocations.
Using the unique index order reduced the eight short range queries from
67,793 to 1,979 allocations in total. Both comparisons use fixed windows
on each revision.

Run the comparison from the repository root. Set `TMPDIR` to choose
the volume. The verbose benchmark log shows the profile selected while
creating the fixture.

```sh
benchdir=$(mktemp -d)
go test -c -o "$benchdir/read.test" ./benchmarks
GOMAXPROCS=2 GOMEMLIMIT=64MiB TINYSQL_BENCH_MILLION=1 \
  "$benchdir/read.test" -test.v -test.run '^$' \
  -test.bench '^BenchmarkPagedAutoSQLite$' -test.benchtime=5x \
  -test.count=5 -test.cpu=2 -test.benchmem
```

### Point lookups and ordered pages on consecutive IDs

The following measurements use the same million-row fixture, cache budgets
and hardware as the profile comparison. The keys run from 0 to 999,999 in
physical row order. Both databases have a separate unique index on `id`.
SQLite's `INTEGER PRIMARY KEY` layout would be a different comparison.

Each cell is the median elapsed time per operation over five runs of
100 operations. The two tinySQL builds used the same benchmark source
and the automatic NVMe profile. Every query returns `id` and `score`.
The benchmark advances the probe by 7,919 between queries and checks
both values in order. The two short page cases each cover 8,192 IDs.

| Work per operation | tinySQL at `893ea90` | tinySQL with sequence metadata | SQLite |
| --- | ---: | ---: | ---: |
| 128 scattered point queries | 1.86 ms | 709.6 µs | 804.3 µs |
| One ascending `BETWEEN` range of 1,024 rows | 506.1 µs | 381.4 µs | 545.0 µs |
| Eight ascending ranges with `LIMIT 32` | 302.2 µs | 196.7 µs | 229.2 µs |
| Eight descending ranges with `LIMIT 32 OFFSET 128` | 29.22 ms | 181.5 µs | 383.8 µs |

The results apply to these prepared, read-only queries with a warm OS file
cache. Timings can vary with filesystem load. For descending pages, the
reader can use the upper bound to skip the offset and seek to the final
32 rows directly. SQLite allocated fewer Go heap bytes in all four cases.

Run just these cases using the benchmark binary built above.

```sh
GOMAXPROCS=3 GOMEMLIMIT=64MiB TINYSQL_BENCH_MILLION=1 \
  "$benchdir/read.test" -test.v -test.run '^$' \
  -test.bench '^BenchmarkPagedAutoSQLite$/(^points$|^range$|^page$|^desc$)/(^tinySQL-auto$|^SQLite$)' \
  -test.benchtime=100x -test.count=5 -test.cpu=2 -test.benchmem
```

### Memory while consuming ordered results

`BenchmarkPagedResultMemory` uses the million-row fixture above, a 4 MiB
database cache and the fixed `default` I/O profile. It samples Go's
`HeapAlloc` after garbage collection just before the prepared query and
again after the first successful `Rows.Next`. The difference estimates
the additional live Go heap while the result is open. Process RSS,
peak usage and the OS file cache are separate measurements.

The last two columns measure cumulative Go allocations during a complete
traversal. All values are medians of three runs of two traversals each,
in MiB. The baseline uses the query and pager code from `26f6837`.

| Ordered result | First row before | First row now | Full read before | Full read now |
| --- | ---: | ---: | ---: | ---: |
| 1,000,000 IDs and scores | 46.74 | 0.16 | 170.79 | 17.14 |
| 32,768 IDs and 1 KiB BLOBs, ascending | 34.17 | 0.26 | 70.92 | 34.39 |
| 32,768 IDs and 1 KiB BLOBs, descending | 34.17 | 0.26 | 70.93 | 34.26 |

```sh
GOMAXPROCS=3 GOMEMLIMIT=64MiB TINYSQL_BENCH_MILLION=1 \
  "$benchdir/read.test" -test.run '^$' \
  -test.bench '^BenchmarkPagedResultMemory$' -test.benchtime=2x \
  -test.count=3 -test.cpu=2 -test.benchmem
```

### Peak process memory for GIS and retrieval queries

`BenchmarkPagedRSS` uses separate files with one million points on a
1,000 × 1,000 grid and one million 64-dimensional float32 embeddings
with a 1 KiB BLOB per document. The build runs in a separate process.
The benchmark measures the first prepared query through the last row,
including result validation. Peak RSS covers the entire query process,
including startup, the runtime and database caches. The OS can cache
files across runs. Go's soft memory limit does not bound process RSS.

* GIS returns ordered IDs for a 16 × 16 or 500 × 500 window. tinySQL has
  unique indexes on `(x, y)` and the consecutive `id`. SQLite uses
  `rtree_i32` with identical lower and upper coordinates for each point.
  The check compares every ID in order.
* Retrieval returns the exact cosine top 10 or top 8,192. SQLite streams
  packed BLOBs through `database/sql` to a bounded Go heap using the
  same distance kernel as tinySQL. Neither path uses an approximate
  index. A separate scalar implementation computes the reference IDs
  and distances during the build.

The table shows medians of six fresh processes per case on an Apple
M2 Max with Go 1.27.5 (darwin/arm64). A warm-up round preceded the
measurements. The order of the three builds rotated across rounds.
Both engines used 8 KiB pages and a 4 MiB cache setting. tinySQL used
the default I/O profile and SQLite (modernc.org/sqlite v1.64.0) had
memory mapping disabled. The baseline uses the engine and storage
code from `752e5b1` with the same benchmark.

| Result | Previous RSS (MiB) | Current RSS (MiB) | SQLite RSS (MiB) | Previous ms | Current ms | SQLite ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 point IDs | 18.76 | 18.60 | 19.08 | 0.540 | 0.507 | 0.329 |
| 250,000 point IDs | 108.15 | 25.07 | 35.78 | 95.20 | 48.88 | 90.10 |
| Cosine top 10 | 18.81 | 18.82 | 28.66 | 189.56 | 189.48 | 485.98 |
| Cosine top 8,192 | 34.14 | 23.34 | 28.58 | 226.82 | 221.55 | 491.36 |

The largest reduction comes from dropping the sort buffer for broad
windows. SQLite's R*Tree was faster for the small window. For top 10
the scan dominates and the two tinySQL builds were effectively tied.
These results cover reads with a warm file cache. They do not measure
index construction or disk latency on a cold system.

To reproduce, use a fresh directory with about 3 GiB free. Each invocation
runs one case because peak RSS is a process lifetime measurement.

```sh
benchdir=$(mktemp -d)
go test -c -o "$benchdir/read.test" ./benchmarks
export TINYSQL_RSS_DIR="$benchdir/fixture"
"$benchdir/read.test" -test.run '^TestPreparePagedRSS$'
for work in gis-256 gis-250k rag-10 rag-8192; do
  for driver in tinysql sqlite; do
    GOMAXPROCS=3 GOMEMLIMIT=64MiB "$benchdir/read.test" -test.run '^$' \
      -test.bench "^BenchmarkPagedRSS$/^${work}$/^${driver}$" \
      -test.cpu=2 -test.benchtime=1x -test.benchmem
  done
done
unset TINYSQL_RSS_DIR
```

### Filtered vector scans

The next measurements compare the filtered path against `cb4998c` with
the same cache and Go memory settings as above. Each value is the median
of three fresh processes per build, with three top-10 queries per process.
Peak RSS includes the batched import. Each query checks its first hit,
result count and the membership of all returned IDs.

| Filter and corpus | Peak RSS before → after | CPU per query before → after | Elapsed per query before → after |
| --- | ---: | ---: | ---: |
| Text equality, 1 in 128 of 1,000,000 vectors, 64 dimensions | 2,057 → 33.2 MiB | 2,784 → 167 ms | 3,004 → 180 ms |
| 128 indexed IDs among 65,536 vectors, 384 dimensions | 441 → 33.2 MiB | 359 → 1.28 ms | 494 → 1.62 ms |

Unfiltered scans can reuse the leaf read-ahead buffer. With 65,536 vectors
of 384 dimensions, allocated bytes per query fell from 239,514 to 119,481.
Median CPU time rose from 36.6 to 38.5 ms and elapsed time from 73 to
111 ms. This control used five alternating process pairs with 12 queries
per process. Elapsed times varied considerably under concurrent host load.

```sh
TINYSQL_BENCH_MILLION=1 GOMAXPROCS=2 GOMEMLIMIT=96MiB go test ./benchmarks \
  -run '^$' -bench '^BenchmarkPagedVectorFilter$' -benchtime=3x -benchmem
GOMAXPROCS=2 GOMEMLIMIT=96MiB go test ./benchmarks \
  -run '^$' -bench '^BenchmarkPagedVectorAllowedIDs$' -benchtime=3x -benchmem
GOMAXPROCS=2 GOMEMLIMIT=96MiB go test ./benchmarks \
  -run '^$' -bench '^BenchmarkPagedVectorSearch$' -benchtime=12x -benchmem
```

### Indexed map windows

The map window above returns the same 10 IDs across repeated queries.
Compared with `cb4998c`, the first query read 127 pages instead of 407.
The reduced set fit the 2 MiB cache. Across 20 identical queries, median
pager reads per query fell from 351.9 to 6.35 and allocated bytes from
175,052 to 90,144. The read count includes the first query and measures
pager activity even when the OS satisfies a read from memory. Moving
the viewport changes the set of reusable pages.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkPagedNumericRangeOrdered$' -benchtime=20x -benchmem
```

### Row-block working memory

With 16,384 IDs and 1 KiB BLOBs, the smaller blocks in `cb4998c` reduced peak process
RSS from 115.2 to 62.4 MiB. Read allocations fell from 79.7 to 40.4 MB
per operation and write allocations from 119.9 to 88.4 MB. Writing more
blocks took longer in this test, from 62.9 to 80.7 ms. These are medians
of five alternating process runs per revision with a warm file cache.
Use a fresh process for each peak RSS measurement.

Reusing a GOB encoder per worker reduced allocations further for
uncompressed scalar and BLOB data. In seven alternating runs of the
write-only benchmark, allocated bytes per write fell from 88.4 to
12.7 MB and peak RSS from 29.6 to 23.4 MiB. The median time dropped
from 79.8 to 66.4 ms under varying host load. Each block remains an
independently decodable GOB stream. Compressed blocks, complex cells
and single-row blocks use a fresh encoder.

```sh
GOMAXPROCS=2 GOMEMLIMIT=96MiB go test ./internal/storage \
  -run '^$' -bench '^BenchmarkRowBlockWorkingSet$' -benchtime=10x -benchmem
GOMAXPROCS=2 GOMEMLIMIT=96MiB go test ./internal/storage \
  -run '^$' -bench '^BenchmarkRowBlockWorkingSet$/write$' -benchtime=10x -benchmem
```

## Measure allocation and retention separately

- **Allocation churn:** bytes and objects allocated per operation. Short-lived
  result maps and expression wrappers can increase collection frequency even
  when little survives the query.
- **Live heap:** reachable tables, snapshots, indexes, caches, results, and
  reusable buffers. Retention depends on their ownership and lifetime.
- **Scannable heap:** heap space that can contain pointers. A large numeric
  array retains bytes without adding the same scanning work as a similarly
  sized array of interfaces or row headers.

These are different measurements. Lower allocation counts do not establish a
smaller live heap, and heap usage is not peak process RSS. Clearing references
can release the objects they point to while retaining the container's backing
storage; dropping that storage may be necessary to reduce its scan footprint.

## Stored rows and transaction snapshots

Stored row slices are immutable. UPDATE builds a replacement row and replaces
its table slot; it must not overwrite an existing row's cells to save an
allocation. Existing readers, transaction snapshots, WAL before-images, and
derived indexes can still depend on the old row.

In-memory transaction shadows initially share and pin tables. A writer
detaches a pinned table before changing it, and a transaction copies a shared
table only on its first write. Backends with evictable tables use the eager
snapshot fallback. Scalar row cells can be shared; mutable BLOB, VECTOR, and
JSON contents require copying on the relevant snapshot paths.

Eligible transactions reuse row-header and constraint-index buffers after
commit. Recycling requires that the old table has no pinned readers; unsafe
cases fall back to copying. Reuse trades additional retained buffers for less
work on subsequent transactions. Commit or rollback releases the transaction's
remaining pins, so long-lived transactions can keep old table images alive.
See [transaction snapshots](transaction-snapshot-performance.md) and
[transaction buffer reuse](transaction-twin-performance.md) for the invariants
and focused benchmarks.

WAL replay clears row-header slots after DELETE compacts a table. RBAC
revocation clears discarded membership/grant slots after capturing a pending
rollback image. Buffer-pool removal and eviction also remove empty tenant
maps. These release references without waiting for their containers to die.

## Result ownership

The ordinary `Row`/`ResultSet` API returns materialized row maps. Those maps
belong to the caller and are not recycled. Qualified result keys such as
`table.column` are part of the existing API. Removing them or pooling escaped
results would require an explicit compatibility and ownership contract.

`ExecuteColumnar` and `ExecSQLColumnar` return caller-owned
`Values[column][row]` slices and `RowCount`. Simple unordered scans project
directly into these slices; more complex queries use the ordinary executor
and transpose its final output. Cells remain `any`, and nested values follow
the row API's ownership rules. See [columnar execution](columnar-execution.md).

`ExecuteStream` bounds the producer/consumer queue: its default is 64 rows,
and `ExecuteStreamWithOptions` accepts an explicit capacity, including zero
for strict backpressure. Simple scans produce rows directly; plans requiring
materialization still allocate their intermediate result. Close an abandoned
stream promptly so its producer can stop and release its snapshot.

A stream row is valid until the next `Next` call. `ReleaseRow` explicitly
ends the caller's use of the current map and makes it available for reuse;
the caller must not access it afterward. The SQL driver copies values before
releasing the map. Prepared streamed executions retain their borrowed AST
until production stops. Closing driver rows waits for that stop, clears its
stored callback reference, and invokes the resource-release callback once.

## Reusable scratch and caches

Pooling is restricted to temporary objects with exclusive ownership. Release
paths clear pointer-bearing state or detach its source/target before reuse.
For example, disk readers and writers detach their I/O objects; expression
scratch clears literal values; prepared statement slots restore their
parameter markers. HTML output buffers larger than 64 KiB are discarded.
Returned values must never alias scratch that another operation can reuse.

| Scratch | Retention rule on release |
|---|---|
| Stream row maps | Clear keys and values; retain maps with at most 256 keys, counting qualified keys. |
| HNSW candidate/result/selection arrays | Retain at most 8 MiB of combined backing capacity per scratch instance. |
| HNSW visited state | Dense epochs or a bitmap and touched-word list up to 16 MiB combined capacity. Sparse maps are retained through 16,384 touched words. |
| Routing arrays and heap | Retain at most 64 MiB of combined backing capacity, in either the hot slot or pool. |

Oversized numeric buffers are detached while their small wrapper remains
reusable. Generation marks avoid clearing every numeric element on ordinary
reuse; epoch wrap clears the full mark capacity. The map key threshold is a
width-based policy, not a precise byte limit on arbitrary caller-supplied maps.

Scratch limits apply to each released instance, rather than to the aggregate
memory of a pool. Concurrent operations can borrow several instances.
[`sync.Pool`](https://pkg.go.dev/sync#Pool) may discard entries at any time;
correctness and resource cleanup must not depend on a later `Get` returning
the same object. Repeated oversized operations may allocate again when their
buffers exceed the retention budget.

Entry-count limits on parsed-query or search caches are separate from scratch
budgets. They do not imply a byte bound: one cached table or search index can
be much larger than another. Profile the live table/index graph as well as
per-query allocations when evaluating a RAG workload.

The full vector-query analytics window reuses its event slice, and pruning
clears expired tail references. With a 128-event window, the focused benchmark
changed from 16,384 B/op and 1 alloc/op to 0 B/op and 0 alloc/op in three
10,000-operation runs (Go 1.27.3, Apple M2 Max, `GOMAXPROCS=2`; baseline
`d504ec0` with the same benchmark fixture). This measures window maintenance,
not the full cost of vector search.

The four focused warm-reuse benchmarks below retained 0 B/op and 0 allocs/op
before and after these limits in the same three-run comparison. Larger
operations remain supported; buffers above the limits are allocated again
on subsequent requests rather than kept idle in the pools.

## Large datasets

HNSW uses one 32-bit epoch per row through 4,194,304 rows. Larger corpora
use a bitmap with a list of words changed by the traversal. Reset clears
only those words. At ten million rows the bitmap reserves about 1.88 MB
including growth room, plus its touched-word list.

Once the bitmap alone would reserve 16 MiB including growth room (about
89.5 million rows), HNSW stores only the 64-bit words it visits in a map.
Each layer starts empty. Maps that grew beyond 16,384 words are discarded
on reset or release. A wide traversal can use more memory while active.

`BenchmarkVecVisitedLargeCorpus` visits 1,000 scattered IDs twice per
traversal. With a warm pool, allocations fell from 16,802,492 to 0 B/op
for a 100-million-ID range and from 31,277,832 to 0 B/op for 250 million
IDs. These are synthetic ID ranges without stored embeddings or a graph.
Measurements use five runs of 32 traversals against `896c408` with Go 1.27.5
on an Apple M2 Max and one Go worker.

For [columns larger than the vector cache](rag-serving-performance.md#vector-columns-larger-than-the-cache),
flat scans and warm ANN searches read vectors from the source table.
Segment compaction clears discarded headers so old packed vectors and norm
buffers do not stay reachable through slice capacity.

Fresh checkpoint, disk-table, and replication decoders transfer ownership of
secondary indexes, full-text postings, and statistics to the restored table.
The restored ANN graph adopts its outer headers and levels, but packs inner
layers and links into two arenas. Adopting every decoder allocation directly
would retain an extra heap object per row/layer. An opt-in 100,000-row probe
observed about 700,000 live objects with compact topology versus 850,000 with
uncompacted adoption; the final loader preserves the compact footprint. WAL
records that remain caller-owned still use the independent copying path.
Legacy nil/empty index shapes and writable omitted maps remain compatible.

Paged caches reserve bookkeeping for at most the default 1,024 pages at open,
then grow toward the configured cache limit as pages are used. The limit and
LRU policy are unchanged. Row encoding reserves each vector payload once and
preserves the existing binary format, including IEEE-754 payload bits.

Artifact imports reuse exclusively owned row cells across synchronous paged
writes and clear them after each successful full or partial batch. Tile data
borrowed from a source callback is still copied. This reuse does not apply to
generic importers whose in-memory fallback retains caller row slices. Physical
page GC uses the existing free set and marks persistent secondary-index trees,
including their overflow pages, before reclaiming unreachable pages.

The following are allocation measurements, not peak RSS. Each workload ran
three times against `e44dc47` with the same fixtures, in separate before/after
test processes (Go 1.27.3, Apple M2 Max, `GOMAXPROCS=2`):

| Workload | Before B/op | After B/op | Before → after allocs/op |
|---|---:|---:|---:|
| Warm visited set, 3 million rows, 1,000 visited nodes | 18,006,280 | 0 | 3 → 0 |
| Warm visited set, 10 million rows, 1,000 visited nodes | 60,006,664 | 0 | 3 → 0 |
| Empty page-cache bookkeeping, 131,072-page limit | 4,729,088 | 36,944 | 513 → 5 |
| Fresh row encoding, 768-dimensional vector | 24,800 | 6,560 | 12 → 2 |
| Fresh row encoding, 1,536-dimensional vector | 62,944 | 13,600 | 15 → 2 |
| Snapshot load, 10,000 rows with secondary/FTS/ANN indexes | 10,036,112 | 8,449,136 | 251,807 → 231,776 |

Warm visited-set figures exclude first allocation and assume the disposable
pool entry survives; they measure traversal bookkeeping, not an entire ANN
query. Actual cached HNSW controls at k=20/100/200 retained their allocation
counts and comparable timings. Reused encoding buffers remain allocation-free.
The complete 1,025-tile artifact workload saved approximately 1,000 allocations
per import; its file I/O and validation dominate total allocations and timing.

Reproduce the focused workloads with fixed operation counts:

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecVisitedLargeCorpus$' -benchtime=20x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/storage/pager -run '^$' \
  -bench '^Benchmark(PageBufferPoolStartup|MarshalRowEmbeddingBuffers)$' \
  -benchtime=1000x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/storage -run '^$' \
  -bench '^BenchmarkIndexedSnapshotLoadReader$' -benchtime=10x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkImportTileArtifactBatch$' -benchtime=3x -count=3 -benchmem
TINYSQL_INDEXED_LOAD_MEMORY=1 go test ./internal/storage \
  -run '^TestIndexedSnapshotLoadFootprint$' -count=1 -v
```

The last command deliberately collects a retained snapshot for observation;
it does not assert GC timing, object counts, or a memory threshold.

## Profiling a change

Record the Go version, dataset and result shape, concurrency, `GOMAXPROCS`,
`GOGC`, and `GOMEMLIMIT`. Compare the same workload in fresh processes before
and after the change. Include both a warm steady-state run and a large request
followed by ordinary small requests when evaluating a pool budget.

Use allocation benchmarks to find churn. The stream benchmark consumes rows
without calling `ReleaseRow`; `BenchmarkPooledProjectionReuse` measures the
projection/release cycle directly. The scratch benchmarks isolate warm reuse.

```sh
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkExecuteStreamAllRows$' -benchmem -count=5
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecSearchCosineTopK_HNSWCached$' -benchmem -count=5
go test ./internal/engine -run '^$' \
  -bench '^Benchmark(PooledProjectionReuse|HNSWScratchReuse|VisitedScratchReuse|RouteScratchReuse)$' \
  -benchmem -count=5
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVectorAnalyticsFullWindow$' \
  -benchtime=10000x -count=3 -benchmem
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkExecuteStreamAllRows$' \
  -memprofile=/tmp/tinysql-memory.prof
go tool pprof -top -sample_index=alloc_space /tmp/tinysql-memory.prof
go tool pprof -top -sample_index=inuse_space /tmp/tinysql-memory.prof
```

`alloc_space` reports accumulated allocation volume; `inuse_space` reports
sampled retained allocations at the profile snapshot. A test memory profile
is collected at the end of the run, so it does not show peak heap or peak RSS.
The profile's collection can also change disposable pool contents. Use a
running workload's heap profile and metrics to study retention over time.

For a host application's measurement harness, sample `runtime/metrics` around
a fixed amount of work and let GC cycles occur naturally:

| Metric | Interpretation |
|---|---|
| `/gc/heap/allocs:bytes` | Cumulative allocated bytes; compare deltas per operation. |
| `/gc/heap/allocs:objects` | Cumulative heap allocations; compare deltas per operation. |
| `/gc/heap/live:bytes` | Live heap marked by the previous collection. |
| `/gc/scan/heap:bytes` | Heap space that is scannable, not bytes scanned in the last cycle. |
| `/cpu/classes/gc/mark/assist:cpu-seconds` | Estimated cumulative GC-assist CPU; compare deltas with other CPU-class metrics. |

Keep intentionally retained results and fixtures alive through the observation.
Sample across several natural cycles rather than asserting a heap reduction
after a fixed delay. Pointer-free HNSW and routing arrays primarily affect
retained bytes; their size alone does not demonstrate a scan-byte reduction.

The existing footprint probes are useful for separate, controlled experiments:

```sh
TINYSQL_COLUMNAR_MEMORY=maps go test ./internal/engine \
  -run '^TestColumnarMemory$' -count=1 -v
TINYSQL_COLUMNAR_MEMORY=columns go test ./internal/engine \
  -run '^TestColumnarMemory$' -count=1 -v
go test ./internal/engine -run '^TestRAGCacheFootprint$' -count=1 -v
```

These probes use forced collection to report a particular retained snapshot;
their output is observational, not a GC timing or performance assertion. Test
reset rules and capacity limits directly. Do not test pool behavior by
assuming an entry survives collection or that finalization happens on time.
