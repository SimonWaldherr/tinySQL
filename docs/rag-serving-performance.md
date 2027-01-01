# RAG serving: cache reuse and result allocations

The default byte budgets below assume at least 4 GiB of Go memory or
an unset `GOMEMLIMIT`. [Smaller guests](memory-optimization.md#virtual-machines)
scale the eight retrieval caches at startup. Explicit byte settings and
the optional result cache keep their configured limits.

These changes reduce repeated work when tinySQL serves retrieval requests from
several embedded databases and when SQL qualifies the final hit rows. They also
fix document identity and authorization edge cases. SQL signatures, result
columns, ranking algorithms, and persisted index formats are unchanged.

For exact search over a corpus that exceeds RAM, see the
[read-only paged vector scan](memory-optimization.md#queries-larger-than-memory).
An exact search can check metadata while scanning rows. An explicit list of
allowed IDs with a compatible unique index can skip unrelated pages.
Budget for page reads and the largest stored row when sizing a deployment.

## Document processing

`TEXT_WORD_COUNT` and `FTS_WORD_COUNT` count whitespace-separated words
without building a word list. Word-based `TEXT_CHUNKS` keeps a single
window of words and copies the overlap into the next window. Result rows
still occupy memory proportional to the output, including repeated text.

`FTS_SNIPPET` keeps up to half the requested token count before the first
hit. It stops when the snippet is full. A miss scans the document once
and reads the opening window again. Matching still includes stemming
and wildcard processing.

The table reports median time and allocated bytes per call across three
runs on an Apple M2 Max with Go 1.27.5. Allocated bytes measure Go heap
traffic, not process RSS. The baseline is `e84f2c8` with the same benchmark.
The input repeats four lowercase words 25,000 times. Snippet tests add a
final unique word and use a 20-word window.

| Operation | Baseline | Iterator | Bytes before | Bytes after |
| --- | ---: | ---: | ---: | ---: |
| Count 100,000 words | 1.007 ms | 0.660 ms | 1,605,643 | 8 |
| 100-word chunks, overlap 20 | 2.049 ms | 2.010 ms | 2,823,168 | 1,219,329 |
| Snippet, second word | 977 µs | 0.865 µs | 1,606,154 | 680 |
| Snippet, missing word | 2.737 ms | 2.657 ms | 1,605,898 | 424 |
| Snippet, last word | 2.776 ms | 2.704 ms | 1,605,899 | 424 |

The early-hit timing depends on the hit position. Small timing differences
for chunks and late or missing hits can fall within run-to-run variation.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkDocumentText$' -benchmem -benchtime=250ms -count=3 -cpu=2
```

## Cache identity across databases

Vector-column, IVF, HNSW, context-index, and optional result-cache keys include
the source table's runtime identity. A tenant, table name, and version are
insufficient: two independent databases can have the same values for all three.

Previously, alternating between such databases replaced the column/ANN cache
entry on each request. The optional result cache could return candidate row
positions from the other database. Each table now retains its own warm entries,
including after equal-version table replacement. DROP/recreate and rollback
remain covered by cache invalidation tests.

The caches are still process-wide and bounded: 256 vector-column entries,
256 context-index entries, and 64 entries in each ANN cache. Old table instances
can remain referenced until eviction. The optional result cache has a
configurable byte limit and TTL. Warm each serving database separately with
`RAG_WARM`.

A request waiting for a concurrent IVF/HNSW build can now leave when its context
is canceled. This does not cancel another request's build or its waiters.

### Authorization filters and filtered FTS plans

For flat vector search on a read-only `paged_index` artifact, the engine
checks ID, equality and spatial predicates before computing a score.
The [paged scan](memory-optimization.md#queries-larger-than-memory) can
combine an ID list with a bounding box, polygon or radius without building
a spatial grid. Filtered searches apply `max_distance` before fetching
full result rows.
It compares stored integer IDs exactly, even above 2^53. These requests
bypass the unfiltered query cache. A physical row position is valid only
for the immutable artifact that supplied it.

Two process-wide caches have separate byte and entry limits. Set these
environment variables to unsigned decimal byte counts before starting
tinySQL. Zero disables retention for the given cache. Invalid values use the
default.

| Environment variable | Default | Entry limit |
| --- | ---: | ---: |
| `TINYSQL_RAG_CACHE_FILTER_BYTES` | 32 MiB | 256 |
| `TINYSQL_RAG_CACHE_FILTERED_FTS_QUERY_BYTES` | 32 MiB | 256 |

Filter entries account for the canonical ACL key, row-ID backing storage, and
the possible lazy FTS row IDs and cosine norms. A filtered FTS plan charges its
bound query tree, any candidate buffer it owns and up to 64
[ranked hits](rag-filtered-postings-performance.md#repeated-queries).
The shared corpus index remains under the table's usual lifecycle.

For `allowed_row_ids`, a single-column secondary index supplies matching
rows directly to the filter. A composite index still uses prefix lookups
to include every matching suffix. In `BenchmarkRAGIndexedAllowedIDs`, looking
up 512 IDs among 16,384 text keys dropped from 514 to 2 allocations and
from 8,208 to 4,112 B/op compared with `6303867`.

An oversized filter can still serve the current request. Its FTS plans,
statistics, cold hits, context indexes, and ANN graphs are private to the
request. Evicting a retained filter also releases the cache entries that use
its identity. The limits cover retained entries. Query working memory and
results already in use may temporarily use additional memory.

`BenchmarkRAGACLFilterRetention` checks the ranked row IDs returned by
filtered SQL searches. On a corpus of 24 scopes with 768 rows each and a
warm shared FTS index, a 64 KiB filter limit retained 4 filters after a sweep
through all 24 scopes. The entry limit at `116c463` retained all 24. Row-ID
backing arrays fell from 144 to 24 KiB. This count excludes lazy views and
other cache payloads.

In three interleaved 200 ms samples on Apple M2 Max with Go 1.27.4 and one Go
worker, the median sweep took 581 → 613 µs and allocated 354,551 → 359,013
B/op. A repeated query on a single warm scope allocated 3,824 B/op in both
versions.

```sh
TINYSQL_RAG_CACHE_FILTER_BYTES=65536 GOMAXPROCS=1 go test -p 1 ./internal/engine \
  -run '^$' -bench '^BenchmarkRAGACLFilterRetention$' -benchmem -benchtime=200ms -count=3
```

### Context index retention

The context index cache defaults to 64 MiB of estimated retained memory across
all open databases, with at most 256 entries. Set
`TINYSQL_RAG_CACHE_CONTEXT_BYTES` to an unsigned decimal byte count before
starting the process. Zero disables retention. Invalid values use the default.
A query can use an oversized index for its own expansion. If its entry cannot
fit, the cache leaves unrelated entries resident.

The estimate includes map slots, document identifiers, chunk slice capacities,
and filter storage reachable through the cache key. Source table data and
in-flight builds are outside the budget. The builder measures each document
while sorting its chunks. Appends update the estimate for touched documents,
and updates to unrelated columns reuse it.

In a retention probe with 24 indexes of 20,000 chunks over preloaded rows,
the default kept all 24 indexes and used an additional 25.2 MiB of Go heap
after GC. A 2 MiB budget kept one index and used 1.1 MiB. A second full pass
then took a median of 52 ms across three runs because it rebuilt indexes.

On Apple M2 Max with Go 1.27.4 and one Go worker, five alternating benchmark
samples against `621e703` put the median first lookup after an append to a
12,000-row corpus at 47.4 → 48.2 µs and the first lookup after a metadata
update to a 120,000-row corpus at 6.88 → 6.95 µs. Allocation counts were the
same in both versions.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGContextIndexAfter(Append|MetadataUpdate)$' \
  -benchmem -benchtime=140ms -count=5
```

### Vector-column retention

The packed vector-column cache has a 256 MiB estimated byte budget and a
256-entry limit across databases. Set `TINYSQL_RAG_CACHE_VECTOR_COLUMN_BYTES`
to an unsigned decimal byte count at startup. Zero disables retention.
The estimate includes packed vector capacity, row metadata, norms and
update overrides. Warm lookups read the immutable snapshot without locking.

The budget limits published entries. A packed build that exceeds its estimate
can still serve the builder and waiting callers with compatible requests.
A compact graph can retain borrowed vectors after the source column is evicted.

In the pressure benchmark, sixteen SQL searches visit distinct 4,096-row
corpora with 64-dimensional vectors. With an 8 MiB budget, retained columns
fell from 16 to 3 and their packed arrays fell from 32 MiB to 6 MiB. The
benchmark clears the caches before each cold batch and includes a control
that repeatedly searches one warm column. The median cold batch went from
3.26 to 3.39 ms. The warm control took 50.25 to 50.52 µs and used 3,288 B/op
and 26 allocations in both versions.

These are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. The baseline uses the same fixture with the column-cache
implementation from `47bf522` supplied through a Go overlay.

```sh
TINYSQL_RAG_CACHE_VECTOR_COLUMN_BYTES=8388608 GOMAXPROCS=2 \
  go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkVecColumnCachePressure$' -benchmem -benchtime=200ms -count=5
```

### Vector columns larger than the cache

When a `VECTOR` or packed float32 `BLOB` column is unlikely to fit, tinySQL reads the table
directly. It estimates the space for a dense column from the row count,
query width, a small sample of stored widths and per-row metadata. This
avoids a full counting pass before a warm ANN lookup. Sparse or mixed-width
columns can be overestimated or underestimated. The setting does not cap
total memory used by a query.

- Exact searches still score every eligible row. A concurrent flat scan
  pins the source table while its read lock is released. If a writer
  replaces the table, ranking runs again against the current version.
  Backends without snapshot pins keep the read lock.
- A warm HNSW or IVF index reads just the vectors needed for scoring.
  `VEC_WARM` can still build the index and report dimensions. It scans
  the direct column for statistics and leaves no packed copy behind.
- While constructing HNSW on a direct BLOB column, the builder borrows
  slice headers and stores a norm per node for cosine. These arrays cost
  24 or 32 bytes per row on 64-bit systems. A bounded set of float64
  buffers holds the insertion query, selected neighbors and a scoring
  scratch vector. Native vector columns use 25 or 33 bytes per row
  including validity flags. These figures exclude graph edges and nodes.
- At 4,096 physical rows and above, a newly built or reopened global HNSW
  graph shares its compact topology with the table snapshot. The runtime
  cache charges the full topology against its budget. The first append
  copies the outer arrays and records which nodes have private adjacency
  lists in a bitmap. Only nodes receiving reverse links need private
  lists. Deletion remaps edges throughout the graph and can require a
  complete copy. Saving a later snapshot can also increase peak memory.
- IVF validates packed coordinates before training. From 65,536 physical
  rows, columns with at least half the rows eligible use six bits per
  physical row for up to 64 cells. A column with gaps adds one validity
  bit per row. Training reuses the same assignment buffer. More sparsely
  populated columns keep explicit lists of eligible physical IDs.

For direct cosine searches, amd64 and NEON-capable arm64 can widen packed
coordinates in registers and accumulate both the dot product and squared
norm in one pass. This applies to widths divisible by 16 in flat scans,
filtered searches and ANN scoring. Both sums use the native dot kernel's
reduction order. Cosine similarity uses the product of the two norms as
the denominator, as it does for cached rows. Other widths and extreme
queries use the existing per-worker buffer and numeric fallback. Invalid
rows and zero vectors are excluded from cosine results. See the
[measurements under a 192 MiB soft limit](memory-optimization.md#direct-scoring-of-packed-embeddings).

On large scans each worker borrows up to 64 packed rows per call. Dense
unfiltered batches derive physical IDs from the starting offset. Mixed
or filtered batches keep explicit IDs so ties with native vectors still
favor the earlier row. The arm64 implementation prefetches
later BLOBs in the batch. Dense IVF searches collect the selected row IDs
from their cell labels before reading the embeddings. During IVF training,
when all centroid norms and the training row norm are within safe bounds,
a dot product below the current best similarity times the denominator can
skip division. Final assignments still compare rounded distances. See the
[million-embedding results](sqlite-retrieval.md#packed-vectors-and-coordinate-windows).

The figures below measure Go bytes allocated per operation, excluding
source data setup and SQL projection. They are medians of five runs
against `896c408` on an Apple M2 Max with Go 1.27.5 and four Go workers.
Flat uses the default 256 MiB budget. The smaller ANN fixtures use a
1 MiB column budget to exercise the same decision.

| Workload | Previous B/op | Current B/op |
| --- | ---: | ---: |
| First exact cosine top 10, 1,000,000 × 32 | 289,051,408 | 3,168 |
| Five exact searches, same corpus, per search | 289,040,163 | 2,464 |
| Warm HNSW, 8,192 × 96, changing queries | 6,587,557 | 192 |
| Warm IVF, same queries | 6,563,397 | 192 |
| First HNSW build and search, 4,096 × 384 | 14,391,984 | 1,803,776 |

Median time per exact search in the five-query runs fell from 62.5 to
15.9 ms. Timings varied with host load. With both the default and 1 MiB
budgets, recall@20 on 64 held-out queries against 12,000 × 128 vectors
remained 100% for IVF and 99.69% for HNSW against the exact results.

```sh
go test ./internal/engine -run '^$' -cpu=4 -count=5 -benchmem \
  -bench '^BenchmarkVecOversized(Flat|HNSWBuild)$' -benchtime=1x
go test ./internal/engine -run '^$' -cpu=4 -count=5 -benchmem \
  -bench '^BenchmarkVecOversizedFlat$' -benchtime=5x
go test ./internal/engine -run '^$' -cpu=4 -count=5 -benchmem \
  -bench '^BenchmarkVecOversizedANN$' -benchtime=100x
TINYSQL_RAG_CACHE_VECTOR_COLUMN_BYTES=1048576 go test ./internal/engine \
  -run '^$' -cpu=4 -bench '^BenchmarkVecSearchRecallByIndex$' -benchtime=64x
```

## Selective vector filters

An exact `RAG_SEARCH` or `VEC_SEARCH_FILTERED` on a native `VECTOR` column
can score the eligible rows directly. The small-filter path applies when
the filter admits at most 64 rows and at most one sixteenth of the table.
A current column cache still takes precedence. Applications that
repeatedly query a column that fits the cache can use `VEC_WARM` to amortize
cosine norms.

`BenchmarkRAGSparseVectorSQL` retrieves six hits from 8,192 vectors of 128
dimensions. An already resolved, indexed region filter admits 32 rows. The
following are medians of five 150 ms runs on an Apple M2 Max with Go 1.27.4
and `GOMAXPROCS=2`.

| State at query time | Before | After |
| --- | ---: | ---: |
| Cold vector column | 744 µs, 8,673,835 B/op | 21.35 µs, 13,027 B/op |
| Repeated query, no explicit warm-up | 13.81 µs | 15.43 µs |
| Explicitly warmed vector column | 13.76 µs | 12.77 µs |

The direct path recomputes norms for the selected rows. This accounts for
the tradeoff on repeated queries. Separately, reciprocal-rank fusion skips
building its row lookup map when the text branch returns zero or one hit.
With 256 vector candidates and 24 results, this saved 9,512 B/op in both
cases in `BenchmarkRAGFuseCandidates`.

Use `max_distance` when the caller needs to discard distant hits. The
retriever removes those candidates before allocating SQL rows for them.
In `BenchmarkVectorMaxDistance`, the exact search ranks 512 vectors of
96 dimensions, with `k=128` and two hits inside the cutoff. Compared with
the equivalent outer `WHERE`, the inclusive bound reduced bytes per
query from 247,490 to 10,601 and allocations from 1,073 to 65. These are
medians of five warmed SQL runs on the same machine.

Repeated polygon-filtered queries hash the GeoJSON as supplied when they
build a cache key. The remaining metadata is encoded separately. The
options parser also skips its second pass when the input cannot contain
an explicit JSON null.

In `BenchmarkRetrievalSpatialPolygonWarm`, six hits are selected from
1,024 rows. The polygon has 3,000 vertices. Across five paired runs the
median dropped from 6.55 to 2.82 ms and from 490,026 to 207,585 B/op.
Timings varied between runs, while the allocation reduction was consistent.

### Direct scans for filtered embeddings

When a filter admits 65 to 8,192 rows and at most one quarter of a table,
exact search can score native `VECTOR` cells directly. From 4,096 eligible
rows, workers divide the authorized positions into disjoint ranges. They
merge their local top-k lists using the same distance and row-ID ordering
as the packed column scan.

For cosine distance, a cached filter can retain one array of norms in
authorized-row order. Reuse requires the same source table, version, filter,
column and dimension. A complete array costs up to 64 KiB per filter,
charged against the existing filter cache budget. Cancellation or a legacy
JSON vector prevents publishing a partial array. Legacy vectors fall back
to the regular column lookup. A compatible warm column still takes precedence.
Explicit HNSW searches keep their existing index selection.

For repeated cosine queries with at least 64 dimensions and 128 rows per
worker, each worker reads up to 32 vector references before scoring the
batch. The references live only for that scan. Zero norms identify rows
that cosine ranking can skip, including NULLs and dimension mismatches.
Each worker carries the packed scan's cosine cutoff across batches and
converts only the winning positions back to physical row IDs. The filter
is sorted by row ID, so distance ties keep the same order.

`BenchmarkRAGAuthorizedVectorSQL` requests six hits from 16,384 embeddings
with 128 dimensions. The medium filter admits 1,024 rows and the broad
filter admits 4,096. Cold runs clear the filter and column caches before
each query. Warm runs repeat the same query.

| Filter | Median time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| Cold medium | 124.35 → 138.14 µs | 20,679 → 20,680 | 37 → 37 |
| Warm medium | 62.37 → 49.14 µs | 3,848 → 3,848 | 21 → 21 |
| Cold broad | 1,436.92 → 323.92 µs | 17,358,952 → 70,888 | 70 → 47 |
| Warm broad | 229.63 → 124.32 µs | 4,552 → 4,780 | 26 → 31 |

The largest saving comes from skipping the initial full embedding copy.
On repeat requests, the extra workers for wide vectors cost a few small
allocations. These are medians of four interleaved runs against `033cfd3`
on Apple M2 Max, Go 1.27.5. B/op measures cumulative allocations per query.
Wall times varied substantially with system load.

```sh
GOMAXPROCS=4 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGAuthorizedVectorSQL$' -benchmem -benchtime=160ms -count=4
```

### Spatial filters over a small subset

A bounding box, polygon, or radius can refine a row set already selected by
IDs or metadata. For up to 64 rows and at most one sixteenth of the table, the
spatial filter reads those rows directly. It reuses valid cached geometry
data when available. Bounding boxes that cross the antimeridian use the
spatial grid. Radius queries also use the grid if an out-of-range centroid
passes the distance check, preserving the result of the grid's geographic
candidate selection.

`BenchmarkRetrievalSpatialSubsetCold` starts without a spatial grid or
cached filter result. It retrieves six vector hits with 32 indexed IDs
from 20,000 points. The medians of five paired runs on an Apple M2 Max
with Go 1.27.4 and `GOMAXPROCS=2` were:

| Spatial selector | Before | After |
| --- | ---: | ---: |
| Bounding box | 2.26 ms, 1,909,339 B/op | 36.52 µs, 18,198 B/op |
| Polygon | 2.29 ms, 1,910,156 B/op | 38.40 µs, 19,307 B/op |

In a follow-up on the same fixture, a 50 km radius went from 2.42 ms to
39.12 µs and from 1,914,982 to 18,160 B/op. This compares the radius against
the previous version, where bounding boxes and polygons already used the
subset path.

### Regional spatial filters

When an ID or metadata filter selects at most one sixteenth of the valid
geometries, tinySQL estimates how many grid cells the window covers.
If the estimated candidate count is at least four times the selection,
it checks the selected rows directly against cached extents or centroids.
The estimate only chooses the algorithm. The exact geometry tests still
decide membership. Split bounding boxes and radii with potentially
out-of-range centroids retain the grid lookup.

For at least 256 grid candidates covering at least one sixteenth of the
table, a bitmap can replace the sort and intersection. A request with an
ID or metadata restriction walks its authorized rows in order and runs
the exact geometry check only for members of the bitmap. Unrestricted
requests can walk the set bits in row order. Small windows and already
ordered unrestricted candidates normally skip the bitmap.

`BenchmarkRetrievalSpatialScope` measures a warm grid of 20,000 points,
with every twentieth row authorized. Each iteration rebuilds the combined
filter without using a cached result. Each cell below shows allocated bytes
and CPU time per operation, using medians of five runs per implementation
on an Apple M2 Max with Go 1.27.5.

| Region | Sort and intersect | Bitmap | Direct check |
| --- | ---: | ---: | ---: |
| Bounding box | 131,072 B, 382 µs | 43,648 B, 74 µs | 0 B, 42 µs |
| Polygon | 131,496 B, 510 µs | 44,072 B, 86 µs | 424 B, 51 µs |
| 700 km radius | 172,032 B, 734 µs | 60,032 B, 102 µs | 0 B, 70 µs |

Each region ran in a separate process with one Go worker. CPU figures
include a share of process startup and grid construction, spread over 500
iterations. Allocations cover the filter step with a reusable selection
buffer. Building the index and resolving the initial IDs are separate costs.

For an unrestricted regional point query, skipping the sort cost an extra
2,688 bytes for the bitmap. The local point query stayed at 1,728 bytes.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' -benchmem -count=5 \
  -bench '^BenchmarkRetrievalSpatialScope$|^BenchmarkGISRAGIndex$/^spatial$/^polygons=false$' -benchtime=200ms

# Sum user and system time per process and divide by 500.
benchdir=$(mktemp -d)
go test -c -o "$benchdir/spatial.test" ./internal/engine
for region in bbox polygon radius; do
  GOMAXPROCS=1 /usr/bin/time -p "$benchdir/spatial.test" -test.run '^$' \
    -test.bench "^BenchmarkRetrievalSpatialScope$/^${region}$" -test.benchtime=500x
done
```

## Final hit rows

The built-in vector, FTS, hybrid, and context retrievers allocate fresh result
maps on each execution. SQL now adds qualified column names directly to these
maps instead of copying every hit map again. Extension table functions retain
the copying path because their ownership contract may allow shared results.
Noncanonical column names also use the existing conversion to preserve casing
and dotted-name behavior.

Qualification reuses the original column names and keeps up to 16 qualified
names on the stack. In `BenchmarkRetrievalRowQualification`, materializing and
qualifying six hits with eight source columns fell from 12,088 to 11,736 B/op
and from 58 to 57 allocations. With 32 source columns, it fell from 46,696 to
46,120 B/op with 82 allocations in both cases.

Tests compare the resulting maps with the copying implementation, including
qualified aliases, absent branch scores, context expansion, and repeated calls
after a caller mutates its returned map.

### RAG and hybrid projections

For a simple column list, `RAG_SEARCH` and `HYBRID_SEARCH` copy only the
requested fields and any extra `ORDER BY` keys into SQL rows. A reranker
requesting IDs and ranks can skip the embedding and body fields. Retrieval
still scores the same candidates. The calling goroutine runs vector search.
Hybrid queries start a text worker on the same snapshot unless the filtered
plan already holds the requested ranked hits.

An outer filter, a join or a star projection uses complete rows.
`HYBRID_SEARCH` writes SQL NULL directly for a missing branch score.
`RAG_SEARCH` preserves absent keys. If a source column shares the name of
a requested branch score, the executor uses the full row so a missing
branch leaves the stored value intact. Neighbor expansion continues to
use physical row IDs.

The SQL benchmarks use 20,000 chunks with 96-dimensional embeddings.
The six-hit queries select IDs, text and rank. The filtered case admits
5,000 chunks. The 128-hit queries select the chunk ID and rank. The last
query also requests three scores for a term that matches only three chunks.

| Warm query | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: |
| Hybrid, 6 hits | 32,846 → 10,704 | 138 → 68 |
| Filtered hybrid, 6 hits | 32,478 → 10,448 | 135 → 68 |
| Vector-only RAG, 128 hits | 295,432 → 98,816 | 1,317 → 534 |
| Hybrid, 128 hits | 606,044 → 186,116 | 1,427 → 554 |
| Hybrid with scores, 128 hits | 578,000 → 159,872 | 1,475 → 807 |

The table compares `033cfd3` and `6303867` using medians of four interleaved
runs on an Apple M2 Max with Go 1.27.5. Wall times varied under load.
In an isolated follow-up with `GOMAXPROCS=4` and six samples of 2,000
queries per version, the filtered six-hit query slowed from 130 to 144 µs.
Repeated scans over scattered table cells can cost more than scanning
a packed column. Use `VEC_WARM` to prepare a shared column that fits the cache.

In a separate single-worker comparison, the hybrid query with scores
used 838 → 607 µs of CPU time per query. This measures user and system
time with `getrusage(RUSAGE_SELF)` around 300 warm executions per sample,
taking the median of four alternating samples per version.

With the filtered text prefix and the shared cosine cutoff, the filtered
six-hit query used 8,820 B/op and 58 allocations, down from 10,482 B/op
and 68 allocations at `6303867`. In six alternating samples of 2,000 queries
per version with four Go workers, median time fell from 123 to 99 µs.
Shorter 200 ms runs varied enough to reverse the timing comparison.

```sh
GOMAXPROCS=4 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGHybridSearch|RAGHybridSearchPreFilterSelective|RAGCandidateProjection)$' \
  -benchmem -benchtime=160ms -count=4
GOMAXPROCS=4 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGHybridSearchPreFilterSelective$' -benchmem -benchtime=2000x -count=6
```

### Vector projections and index builds

Direct column projections from `VEC_SEARCH`, `VEC_TOP_K`, and
`VEC_SEARCH_FILTERED` can materialize only the requested page. The executor
can read the hits in either direction for a single `ORDER BY` key on
`_vec_rank`, `_vec_distance` or `_vec_similarity`, including aliases.
Reversing the score order preserves the original ranks within each tie,
even when `OFFSET` or `LIMIT` cuts through the group. Rank numbers always
refer to the original search. The SQL driver receives the same page in
columnar form. Other sort keys, expressions and outer filters use the
general projection path. See the [sorting benchmarks](vector-pruning-selection.md#sorting-benchmarks).

Flat cosine scans with bounded norms can compare the dot product
against a conservative cutoff before dividing. An outward rounding step
accounts for the subtraction used to form distance. Candidates near the
cutoff receive the original calculation, so distance bits and row-ID ties
follow the same ordering as before.

IVF builds use up to eight workers for centroid assignment from 2,048 valid
vectors onward. Each worker writes whole groups of four six-bit labels.
The build accumulates centroid sums in physical row order, preserving
the centroid values and inverted lists of the serial build. Fresh HNSW
graphs reserve fewer initial neighbor slots for nodes with short lists and
reuse released link buffers during construction. For direct cosine
searches, a beam expansion can gather the unvisited neighbors into one
batch. The heaps receive the scores in adjacency order, preserving tie
handling and the order in which the graph is explored.

The following are medians of five runs per version on an Apple M2 Max with
Go 1.27.4. The IVF build used `GOMAXPROCS=4`. The other measurements used
`GOMAXPROCS=1`.

| Workload | Before | After |
| --- | ---: | ---: |
| SQL projection, 4 source columns and 20 hits | 22.7 µs, 15,640 B/op | 16.4 µs, 7,960 B/op |
| SQL projection, 36 source columns and 200 hits | 115 µs, 150,014 B/op | 61.9 µs, 74,395 B/op |
| Filtered SQL projection, 36 source columns and 200 hits | 104 µs, 150,070 B/op | 53.8 µs, 74,451 B/op |
| IVF build, 4,096 × 64, cosine | 7.86 ms, 104,848 B/op | 2.44 ms, 107,665 B/op |
| HNSW build, 4,096 × 32, reserved link bytes | 718,976 B | 624,704 B |
| Flat cosine scan, 8,192 × 8 | 68.8 µs | 63.5 µs |
| Wide flat search with a concurrent INSERT, allocated bytes | 28,627 B/op | 21,683 B/op |

In `BenchmarkVecSearchRecallByIndex`, the 12,000 × 128 corpus uses 64
held-out cosine queries. Recall@20 was 100% for Flat and IVF and 99.69% for
HNSW before and after the changes. Warm search latency in this workload
varied by less than 2%. The graph measurement counts reserved neighbor
storage. The figures in B/op count Go allocations during the timed workload.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(VecSearchRecallByIndex|VecHNSWBuildMemory|VecSearchSQLProjection|FilteredRetrievalSQLProjection|VecSearchWithConcurrentAppend|VecCosinePackedScan)$' \
  -benchtime=200ms -count=5 -benchmem
GOMAXPROCS=4 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkIVFBuild/dims64$' -benchtime=200ms -count=5 -benchmem
```

## Identity and authorization

Context lookup and overlapping-window deduplication preserve exact `BIGINT`
document IDs. Adjacent IDs above 2^53 no longer collapse through a float64 key.
Cold scans and warmed lookups use the same equality rule; ordinary integral
values such as Go `int(7)`, `int64(7)`, and `float64(7.0)` still identify the same
document. This change is scoped to RAG context identity.

An explicit `pre_filter.allowed_row_ids: null` is rejected, including alongside
an `equals` restriction. Omitting the ID list still permits a metadata-only
filter; `[]` explicitly authorizes no rows. A null ID list must not silently
discard part of an application's authorization boundary.

Repeated retrieval calls reuse successfully decoded JSON options and their
canonical pre-filter keys. The cache keeps up to 64 exact options strings,
each at most 1,024 bytes. Resolving allowed rows still uses the source table's
identity and version.

On Apple M2 Max with Go 1.27.4 and one Go worker, median warm filtered FTS
went from 21,504 to 20,008 B/op and from 166 to 146 allocations per request.
Selective hybrid search went from 36,256 to 34,632 B/op and from 159 to 138
allocations, with a median of 186 µs in both versions. These are three
150 ms samples per variant against `617e42b`.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkRAGFTSFilteredBranch|BenchmarkRAGHybridSearchPreFilterSelective)$' \
  -benchmem -benchtime=150ms -count=3
```

For literal terms joined by `OR`, filtered FTS can stop building a postings
union when its estimated size exceeds the authorized set or half of the
corpus. The query then scores the authorized rows with local BM25 weights.
See [preparing a filtered query](rag-filtered-postings-performance.md#preparing-a-filtered-query)
for measurements with the corpus index warm and the query plans evicted.

### Cold FTS with a narrow authorization set

When a table of at least 1,024 rows has no shared index for the requested
columns, an ACL of up to 32 rows can search just the authorized text. The
private path accepts at most 64 KiB of text and computes BM25 statistics
from those rows. Ranked hits keep their physical row IDs and tie order.
The cache holds up to 128 immutable results keyed by table version, column
set, authorization set, and query. A new query can build another private
answer, while exact repeats reuse the ranked hits across different result
limits. A persistent index can still rehydrate through the shared path,
which also handles broader ACLs.

The SQL fixture has 20,000 chunks. The narrow request authorizes 12 chunks
from one document and the broad control authorizes 5,000. The eight-query
workload starts cold and issues eight distinct queries over the same ACL.

| Workload | Median time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| Cold narrow FTS | 70.45 → 0.36 ms | 53,612,320 → 505,523 | 4,749 → 2,245 |
| Eight distinct narrow queries from a cold start | 70.29 → 2.76 ms | 53,659,861 → 4,041,892 | 5,183 → 17,915 |
| Warm repeat, narrow ACL | 3.03 → 2.46 µs | 5,128 → 4,872 | 42 → 40 |
| Warm shared index, narrow ACL | 3.01 → 3.00 µs | 5,128 → 5,128 | 42 → 42 |
| Cold broad FTS | 70.00 → 70.75 ms | 53,669,506 → 53,669,672 | 4,683 → 4,684 |

Results are medians of five alternating 160 ms runs on Apple M2 Max with Go
1.27.4 and `GOMAXPROCS=2`. The baseline used `755bf10`.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGAuthorizedFTS$' -benchmem -benchtime=160ms -count=5
```

#### Literal terms in narrow filters

Cold queries with up to eight distinct literal terms count just those terms
in the authorized rows. All tokens still contribute to document lengths,
and the existing bound-node scorer uses the authorized document frequencies
for BM25. Phrase, wildcard, and larger literal queries use the private index.
The same ranked-hit cache serves exact repeats.

| Workload | Median time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| Cold narrow FTS | 352.38 → 59.52 µs | 505,585 → 11,505 | 2,245 → 73 |
| Eight distinct narrow queries from a cold start | 2.74 → 0.44 ms | 4,041,958 → 89,429 | 17,915 → 535 |
| Warm repeat, narrow ACL | 2.52 → 2.55 µs | 4,872 → 4,872 | 40 → 40 |
| Warm shared index, narrow ACL | 3.06 → 3.02 µs | 5,128 → 5,128 | 42 → 42 |
| Cold broad FTS | 70.15 → 71.71 ms | 53,669,842 → 53,669,928 | 4,683 → 4,684 |

In the `6e62b1e` cold narrow profile, private index construction accounted
for 94.5% of sampled Go allocation. The table reports five alternating
160 ms runs using the SQL fixture and command above on Apple M2 Max with
Go 1.27.4 and `GOMAXPROCS=2`.

#### Literal terms in medium authorization sets

On a cold corpus with no shared index for the selected columns, literal
Boolean queries can score 33–1,024 authorized rows directly if those rows
cover at most 1/16 of the corpus. The path accepts up to eight distinct terms,
1 MiB of authorized text in total, 64 KiB per row, and a requested limit of at
most 64. All authorized tokens count towards document length. The result
cache holds up to 64 ranked hits per query, and distinct queries tokenize
the authorized text again. Warm shared indexes take precedence, and a
persisted index can rehydrate on a cache miss. Broader filters, larger
limits, phrases, and wildcards fall back to the shared index for sets in
this size range.

The medium SQL fixture authorizes 625 of 20,000 chunks using an indexed
equality filter. In the baseline profile, building the shared index
accounted for 83.7% of sampled allocated bytes, including fixture setup
in the denominator. The shared build workers used 74.1% of sampled CPU time.

| Workload | Median time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| Cold medium FTS | 70.35 → 2.32 ms | 53,617,498 → 71,073 | 4,692 → 84 |
| Eight distinct medium queries from a cold start | 70.23 → 18.56 ms | 53,690,514 → 529,640 | 5,366 → 607 |
| Warm repeat, medium authorization set | 28.29 → 2.63 µs | 5,048 → 4,872 | 44 → 40 |
| Warm shared index, medium authorization set | 27.92 → 27.90 µs | 5,048 → 5,048 | 44 → 44 |
| Cold narrow FTS | 56.82 → 56.28 µs | 11,536 → 11,536 | 74 → 74 |
| Cold broad FTS | 69.98 → 70.38 ms | 53,668,970 → 53,669,536 | 4,683 → 4,684 |

Medians are from five alternating 160 ms runs on Apple M2 Max with Go
1.27.4 and `GOMAXPROCS=2`. Both versions used the expanded SQL fixture.
The baseline restored the cold FTS implementation and tests from `9352616`.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGAuthorizedFTS$/^(cold_narrow|cold_medium|cold_medium_eight_queries|warm_medium|warm_medium_shared_index|cold_broad)$' \
  -benchmem -benchtime=160ms -count=5
```

## Measurements

Measured locally on Apple M2 Max, darwin/arm64, Go 1.27.3, GOMAXPROCS=12.
Values are medians of three warm runs. Baseline: `c2c484a`.

Full SQL retrieval uses 20,000 chunks, 96-dimensional vectors, six final hits,
and 24 candidates per hybrid branch. The vector branch uses exact flat cosine
search. The following allocation counts include SQL result materialization:

| Query | Bytes/op, before → after | Allocs/op, before → after |
| --- | ---: | ---: |
| Hybrid RAG | 45,333 → 42,697 | 198 → 181 |
| Hybrid with neighbor expansion | 61,465 → 59,917 | 305 → 270 |
| Hybrid with selective pre-filter | 41,729 → 39,105 | 198 → 181 |
| Vector-only RAG | 21,939 → 21,000 | 144 → 129 |

End-to-end timings varied substantially between runs and do not establish a
latency improvement. The allocation reduction is consistent across the runs.

A separate candidate-only benchmark alternates between two databases with the
same table/tenant names, each containing 1,024 synthetic 32-dimensional vectors,
with k=20. It excludes SQL result maps and disables the optional result cache:

| Mode | Alternating databases, bytes/op before → after | Allocs/op before → after |
| --- | ---: | ---: |
| Flat | 300,178 → 368 | 12 → 2 |
| IVF | 336,880 → 624 | 153 → 3 |
| HNSW | 390,082 → 368 | 20 → 2 |

After the change, allocation counts match the corresponding single-database
case. The synthetic vectors are highly correlated, so these results establish
cache reuse, not ANN recall or a representative production speedup. Regression
tests also assert reuse of the actual column buffers and ANN objects.

Run the current workloads with:

```sh
go test ./internal/engine -run '^$' \
  -bench '^(BenchmarkRAGHybridSearch|BenchmarkRAGVectorOnly|BenchmarkRAGHybridSearchPreFilterSelective|BenchmarkRAGHybridSearchWithExpansion)$' \
  -benchmem -benchtime=300ms -count=3

go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecSearchDatabaseReuse$' \
  -benchmem -benchtime=200ms -count=3

go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRetrievalRowQualification$' \
  -benchmem -benchtime=300ms -count=3
```

The last benchmark isolates six-hit materialization and qualification at eight
and 32 source columns. Compare repeated runs on an idle machine; evaluate
recall@k, tail latency, warm-up time, and resident memory on the actual corpus
before choosing a vector index mode.

## Context indexes after ingestion

An unrestricted physical-table context index now extends after pure appends.
It reads only new rows, clones the document directory, and replaces the chunk
slices of affected documents. Unaffected slices remain shared with the old
immutable index. Stable sorting preserves physical-row order for duplicate
chunk positions, even when ingestion arrives out of chunk order.

The table's structural-change counter gates this path. UPDATE, DELETE, schema
changes, and table replacement require a full rebuild. ACL-scoped indexes keep
their version-specific rebuild because appended rows can change authorization
membership. CTE sources also continue to build from their current result rows.
Context indexes built during a failed statement are purged on rollback: a later
write may reuse both the restored table pointer and the failed version number.
A trigger regression test demonstrates that otherwise an out-of-window row
could inherit a rolled-back neighbor's physical position.

The following follow-up measurement compares against `fa51a40`, on the same
machine and Go version as above. Each iteration starts with a warm index over
100 or 1,000 documents of 12 chunks each, appends 12 chunks to one existing
document, then measures index refresh and one 12-neighbor lookup. Ingestion,
SQL execution, and result-map materialization are excluded. Values are medians
of three 200ms runs:

| Existing rows | Time/op, before → after | Bytes/op, before → after | Allocs/op, before → after |
| --- | ---: | ---: | ---: |
| 1,200 | 88.35 µs → 4.74 µs | 121,304 → 12,120 | 612 → 14 |
| 12,000 | 852.15 µs → 21.44 µs | 1,316,457 → 150,144 | 6,023 → 16 |

This is a small-batch context-index benchmark, not a full RAG latency claim.
Directory cloning still scales with document count, and copying/sorting touched
documents scales with their chunk count. Large ingestion batches and a corpus
dominated by one huge document need their own measurements.

```sh
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGContextIndexAfterAppend$' \
  -benchmem -benchtime=200ms -count=3
```

The benchmark harness was added with this change; copy its file to the baseline
checkout to reproduce the comparison.

## Filtered vector selection and query keys (2026-11-11)

Filtered HNSW now copies the requested prefix of its already sorted candidate
list instead of rebuilding and sorting another top-k heap. The copy owns its
storage after pooled traversal scratch is released. When fewer than k candidates
exist, the same exact authorized-row fallback runs directly, without building
a heap that would immediately be discarded. Graph traversal, search breadth,
distance arithmetic and tie ordering are unchanged.

Exact filtered scans reserve each worker's heap for at most its allowed input
positions; the parallel merge reserves at most the whole allowed set. Requested
k remains unchanged. Invalid rows and dimensions can reduce the final count
further. This also permits very large k without a correspondingly large
reservation when the authorized set is small. Public filters still resolve
stable IDs and metadata restrictions before ranking.

The opt-in result cache hashes query components in batches of 32 rather than
one hash-writer call per component. The SHA-256 byte stream remains the exact
little-endian IEEE-754 bits in their original order, including signed zero and
NaN payloads. The final digest writes into its existing fixed buffer, removing
one 32-byte allocation per key. Disabled result caching still skips hashing.

Allocation measurements compare the working tree immediately before these
vector changes with the resulting tree, using source overlays for
`rag_filtered_ann.go`, `rag_prefilter.go` and `vector_query_cache.go`. Earlier
uncommitted CTE/WHERE/text changes remain fixed. Both executables contain the
same fixtures. Go 1.27.3, darwin/arm64, Apple M2 Max, GOMAXPROCS=2; medians of
three runs of three operations. Fixture setup and ANN graph construction are
outside the timed region. The HNSW fixture has 1,280 source rows, 960 allowed
positions and 64-dimensional embeddings, using cosine distance.

| Workload | Bytes/op before → after |
| --- | ---: |
| Exact filtered scan, 8 allowed positions, k=20 | 357 → 165 |
| Same subset, k=100000 | 1,605,669 → 165 |
| Exact filtered scan, 4,096 allowed positions, k=100000 | ~4,817,834 → ~131,653 |
| Same 4,096 positions, k=20 control | ~1,738 → ~1,738 |
| Filtered HNSW, k=20 | 320 → 320 |
| Filtered HNSW, k=1000 with insufficient graph candidates | 32,816 → 16,432 |
| Query key, 32/768/1,536 components | 32 → 0 |

Successful HNSW prefix selection still allocates the same owned result slice;
its improvement is removing repeated heap work. The insufficient-candidate
fixture drops from three allocations to two. Key hashing drops from one to
zero allocations. Parallel startup can vary small setup costs. These figures
measure allocation volume, not peak live memory or complete RAG request cost.

A separate warm timing check uses before/after/after/before rounds, with three
200 ms samples per workload in each round. Medians of all six samples:

| Workload | Time/op before → after |
| --- | ---: |
| Filtered HNSW, k=20 | 3.204 → 2.744 µs |
| Filtered HNSW, k=400 | 61.845 → 40.306 µs |
| Query key, 32 components | 287.75 → 171.65 ns |
| Query key, 1,536 components | 10.588 → 5.276 µs |
| Exact filtered scan, 4,096 positions, k=20 control | 35.346 → 33.384 µs |

The unchanged control differs by 5.6%, and some sample ranges are wide. Treat
these as local observations rather than a precise production speedup estimate.
In particular, neither table measures index construction, complete SQL/RAG
execution, client transfer or recall differences; the candidate algorithm and
search breadth are retained.

Differential tests compare filtered ANN selection with the former heap path
across all four metrics, tied distances, invalid/zero/NaN vectors and varied k.
Other checks cover sparse authorization, oversized k, serial/parallel scans,
segmented/updated caches, cancellation, output ownership, public RAG queries
and index invalidation after UPDATE. Hash tests compare the complete key with
SHA-256 of the original bit stream at batch boundaries and exercise concurrent
readers. The root Go suite, targeted vector/RAG race checks, SQL-library
compatibility, go vet and all four browser/Node WASM profiles pass. WASM also
checks large-k filtered queries and physical-order tie ranking.

```sh
go test ./internal/engine \
  -run '^Test(FilteredANNSelection|FilteredVectorHeap|VecQueryKey)' -count=1
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(FilteredANNSelection|FilteredVectorHeapCapacity|VecQueryKeyBatches)$' \
  -benchmem -benchtime=3x -count=3
```

## Parallel heap reuse and IVF bounds (2026-11-11)

Parallel exact vector scans, including authorized-row scans, now consume one
request-owned worker heap as the merge heap when its reserved capacity can
hold the final top-k. This avoids allocating another k-entry buffer and
reinserting that worker's entries. Large k retains a new bounded buffer when
the worker capacity is insufficient. Worker errors retain their original
priority, and the final result owns its storage. Distance calculations, NaN
exclusion, tied-row order and cancellation checks are unchanged.

IVF also bounds its initial result heap by the cached source row count. The
requested k and probe budget remain intact, including continuation through
additional lists when the initial probes yield too few results. Large k can
therefore return every valid row without reserving space for nonexistent hits.

Allocation checks use the working tree before this follow-up as baseline,
overlaying `vector_search.go`, `rag_prefilter.go` and `vector_index.go`; earlier
vector improvements remain fixed. Go 1.27.3, darwin/arm64, Apple M2 Max,
GOMAXPROCS=2; medians of three runs of three operations. Parsing, corpus/cache
construction and IVF training are excluded. The exact fixture has 8,192
three-dimensional source rows; its filtered case allows 4,096 positions.

| Fixture | Bytes/op before → after |
| --- | ---: |
| Parallel exact scan, k=400 | ~20,330 → ~13,605 |
| Parallel filtered scan, k=400 | 20,165 → 13,637 |
| Exact scan, k=10000 control | 262,693 → 262,693 |
| Filtered scan, k=10000 control | 131,653 → 131,653 |
| IVF over 48 source rows, k=100000 | 1,605,733 → 869 |
| Same IVF fixture, k=20 control | 421 → 421 |

The filtered k=400 case drops from seven allocations to six. Small parallel
startup costs vary across runs. These are allocation-volume measurements,
not end-to-end latency or peak-memory claims. Regression tests compare the
merge with an independent result heap and exhaustive scoring for all metrics,
covering ties, infinities, nonpositive k, large k, worker error priority and
IVF requests up to math.MaxInt. WASM exercises oversized explicit IVF queries.

```sh
go test ./internal/engine -run 'TestVector(Merge|ParallelMerge|IVFOversized)' -count=1
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVector(ParallelHeapMerge|IVFHeapCapacity)$' \
  -benchmem -benchtime=3x -count=3
```

## Large filtered graphs and incremental ingestion

Selective filtered ANN graphs now size their levels, adjacency headers and
vector-header cache to the allowed row set. The compact layout applies when
that set covers at most a quarter of the source corpus. Sorted local IDs map
back to physical rows, preserving physical-ID level seeds, topology, distance
bits and tie order. Broad or noncanonical row sets retain the previous layout;
an insufficient ANN frontier still falls back to exact allowed-row scoring.

With a warm column, the compact graph borrows immutable vector payloads.
A cold selective search on a native VECTOR column packs only the allowed
rows. If the graph needs exact fallback, the compact vectors also serve
that scan. A later full-column lookup can populate a separate cache for the
whole corpus. New publications remove obsolete graph versions for the same
source-table object.

On the filtered SQL fixture with 4,096 allowed 64-dimensional vectors out
of 32,768, cold median time fell from 24.75 to 19.74 ms and Go allocation
volume from 18.58 to 3.18 MB per query. The warm control used 8,488 B/op
and 61 allocations in both versions. These are medians of five matched
200 ms runs against `5f535c3` on Apple M2 Max with Go 1.27.4 and one Go
worker. The cold run retains the SQL and row-filter inputs and clears
the graph and vector-column caches.

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkFilteredANNSelectiveSQL$' -benchmem -benchtime=200ms -count=5
```

New HNSW neighbor lists start with room for 16 links. A layer-zero list
grows toward its 32-link limit only when reverse links need the space.
On 4,096 clustered 32-dimensional cosine vectors, reserved link storage
fell from 1,159,520 to 718,976 bytes with 55,984 links in both graphs.
The link metric excludes slice headers, vectors, and allocator rounding.
Median allocated bytes per build fell from 1,506,986 to 1,084,445, while
allocation count rose from 8,786 to 9,729 because some lists grew.
Median build time was about 96 ms in both versions.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecHNSWBuildMemory$' -benchmem -benchtime=3x -count=3
```

Append-only HNSW maintenance now publishes a persistent topology image after
`min(1024, max(32, stored_rows/16))` new indexed rows. Refresh remains lazy:
the next HNSW query or `VEC_WARM` first makes the runtime index current.
Initial builds, incompatible snapshots and the first valid graph entry publish
immediately. The existing file format already supports older append-only
prefixes: reopening validates and clones that prefix, then inserts the missing
tail through the same deterministic path. The unpublished indexed tail is
bounded after a successful refresh; later writes without a refresh can add
more rows. UPDATE-delta graphs keep their
existing persistence rules. Rows retain their ordinary storage/WAL durability.

Exact scans over adjacent append-only column segments now validate their
layout once and walk each segment directly. UPDATE overrides, gaps, overlaps
or malformed layouts retain the general resolver. Absolute cancellation check
positions, result ownership and metric semantics remain unchanged.

Allocation measurements compare `b29f4ad` with the same benchmark fixtures in
separate before/after processes: Go 1.27.3, Apple M2 Max, `GOMAXPROCS=2`, medians
of three fixed-count runs. These measure allocated bytes, not peak RSS:

| Workload | B/op before → after | Allocs/op before → after |
| --- | ---: | ---: |
| Filtered graph build, 4,096 allowed positions in a million-row address space | 35,387,802 → 1,685,677 | 8,806 → 8,803 |
| One-row append/refresh, starting from 10,000 vectors | 2,944,049 → 18,775 | 32 → 26 |

The graph-build fixture materializes only the selected 16-dimensional vectors
as sparse cache overrides. It isolates corpus-sized graph bookkeeping rather
than database loading or payload memory. The 4,096-row subset exercises the
production filtered-ANN size range. Warm search uses a separate contiguous
million-row header fixture with the same selected payloads.

The append benchmark includes column-cache extension, graph insertion and
publication. Its 1,100 operations cross the publication threshold, so the
measurement includes full topology snapshots rather than only a short burst
that defers them. Context-sensitive wall-clock results varied with host load;
the allocation reductions were consistent. Single-segment and UPDATE-override
scan controls retain their one 320-byte heap allocation.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkFilteredANNSelectiveBuild$' -benchtime=3x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkFilteredANNSelectiveSearch$' -benchtime=1000x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecHNSWIncrementalInsert_10k$' -benchtime=1100x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecSegmentedFlatScan$' -benchtime=50x -count=3 -benchmem
```

Regression coverage compares compact graphs and all four metrics with the
physical-ID implementation, including ties, invalid vectors, exact fallback,
ACL mutations and concurrent cold queries. Persistence tests cover immutable
prior snapshots, threshold crossings, actual close/reopen, hydration and
current warm-up results. Segmented scans are compared bit-for-bit with the
resolver path across partial ranges, invalid data and cancellation points.

### Compact filtered HNSW graph memory

Compact filtered builds allocate adjacency slice headers in batches and reuse
link buffers released when reverse links grow. Nodes that select at most four
neighbors from a frontier of at least sixteen start with four slots. The graph
preserves its allowed row set, links and neighbor order.

The graph benchmark uses 4,096 allowed 32-dimensional cosine vectors with
clustered and uniformly distributed inputs. The SQL benchmark selects from
4,096 allowed 64-dimensional vectors out of 32,768 and clears the graph and
vector-column caches before each cold query.

| Workload | Go B/op before → after | Allocs/op before → after | Median time before → after |
| --- | ---: | ---: | ---: |
| Clustered graph build | 1,019,993 → 742,560 | 8,831 → 5,644 | 35.56 → 35.15 ms |
| Uniform graph build | 1,994,248 → 1,682,792 | 12,638 → 6,055 | 171.79 → 177.36 ms |
| Cold filtered SQL | 3,181,972 → 2,750,254 | 8,857 → 4,775 | 19.90 → 20.44 ms |
| Warm filtered SQL | 8,488 → 8,488 | 61 → 61 | 10.40 → 10.61 µs |

Retained neighbor capacity fell from 75,336 to 32,156 slots in the clustered
graph, which kept 21,432 links. The uniform graph kept 103,018 links and
roughly 136,200 slots in both builds. A slot holds one neighbor ID.

These are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4. The
baseline uses the same fixtures with a Go overlay supplying
`rag_filtered_ann.go` and `vector_index.go` from `369841f`.

```sh
GOMAXPROCS=1 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkFilteredANN(GraphBuild|SelectiveSQL)$' -benchmem -benchtime=200ms -count=5
```

### Filtered ANN retention

The filtered HNSW cache has a 256 MiB estimated byte budget and a 64-graph
limit across databases. Set `TINYSQL_RAG_CACHE_FILTERED_ANN_BYTES` to an
unsigned decimal byte count at startup. Zero disables retention.

The estimate includes graph headers and link capacities, the authorization
filter, and the graph's vector storage. A cold compact graph packs the
allowed vectors when they fit the column budget. Otherwise it uses the
graph's physical row IDs to read the allowed cells directly. A compact graph
built from a warm column is charged for each source segment it touches and
each borrowed update payload, including spare capacity. Graphs sharing a
segment can each be charged for it. Different query dimensions use separate
graphs even for the same filter and metric.

An oversized graph serves its caller and compatible requests already waiting
for that build. Publishing or bypassing a new version retires obsolete
generations for that table and tenant. The budget covers retained graph entries
after a build.

The pressure benchmark runs eight distinct filtered SQL queries against
32,768 vectors of 64 dimensions. Each filter permits 4,096 rows. With an
8 MiB budget, retained graphs fell from eight to two, and their packed vector
arrays fell from 16 MiB to 4 MiB. The cold batch starts with the row filters
warm and the graphs cold. The warm control repeats one query against a
retained graph. Median cold batch time went from 160.86 to 163.66 ms. The
warm query took 8.75 to 8.70 µs and used about 5,465 B/op and 40 allocations.

These are medians of five 250 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. The same SQL fixture runs against the `6cc3ebe` cache
implementation through a Go overlay for the baseline.

```sh
TINYSQL_RAG_CACHE_FILTERED_ANN_BYTES=8388608 GOMAXPROCS=2 \
  go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkFilteredANNRetentionPressure$' -benchmem -benchtime=250ms -count=5
```

### Global HNSW retention

The global HNSW runtime cache has a 256 MiB estimated byte limit and a
64-graph cap. Set `TINYSQL_RAG_CACHE_HNSW_BYTES` to an unsigned decimal
byte count at startup. Zero disables retention, and invalid values use
the default.

The charge covers runtime levels, neighbor links, delta rows, and cache
bookkeeping. Persisted topology is owned by the table. Hydration and its
memory accounting run outside the global cache lock. Requests already
waiting on the same build can use a successfully hydrated or built graph
that exceeds the limit.

Appends update the charge as lists grow, and removals deduct the standalone
buffers they release. A hydrated graph keeps the original packed arenas in
its charge, since a remaining list can still pin the entire arena after
other lists have moved. The estimate can therefore exceed the live heap for
graphs with a long mutation history. An evicted or oversized graph must be
hydrated or rebuilt for a later request. The limit applies when the build
completes, including the updated footprint of a resumable canceled append.

The retention fixture runs an eight-hit SQL query in each of eight
independent databases, with 4,096 16-dimensional vectors per database.
It prepares the persisted topologies and vector columns before timing.
Retained heap is the Go heap increase after refilling the runtime cache
and running GC.

| Workload | Median time before → after | Cached graphs before → after | Retained heap before → after |
| --- | ---: | ---: | ---: |
| Eight SQL hydrations, 1 MiB runtime limit | 528.33 → 581.42 µs | 8 → 3 | 2,623,680 → 955,104 B |
| Eight SQL hydrations, default runtime limit | 525.92 → 559.75 µs | 8 → 8 | 2,622,512 → 2,623,280 B |
| Warm SQL, 1 MiB runtime limit | 5.657 → 5.686 µs | | |
| Single-row append, starting from 10,000 rows | 129.60 → 127.99 µs | | |

Cold accounting added about 6.6 µs per hydration in the 1 MiB fixture.
Warm SQL allocated 6,504 bytes and 50 objects per query in both versions.
The benchmark used five alternating runs on Apple M2 Max with Go 1.27.4
and `GOMAXPROCS=2`, plus three runs at the default limit. The baseline was
`32f0e51`. Both binaries used identical benchmark sources and compiler
settings, with unrelated tests omitted.

```sh
TINYSQL_RAG_CACHE_HNSW_BYTES=1048576 GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' \
  ./internal/engine -run '^$' -bench '^BenchmarkHNSWCacheBudget$/^retention$' \
  -benchmem -benchtime=1x -count=5
TINYSQL_RAG_CACHE_HNSW_BYTES=1048576 GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' \
  ./internal/engine -run '^$' -bench '^BenchmarkHNSWCacheBudget$/^warm$' \
  -benchmem -benchtime=160ms -count=5
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkVecHNSWIncrementalInsert_10k$' -benchmem -benchtime=256x -count=5
```

#### Hydration uses the packing counts

The topology clone already counts layer headers and links to size its packed
arenas. Hydration uses those counts for the initial runtime cache charge.
The cloned graph owns independent storage and preserves the same capacity
boundaries between neighbor lists.

| Workload | Median time before → after | Cached graphs before → after |
| --- | ---: | ---: |
| Eight SQL hydrations, 1 MiB runtime limit | 612.13 → 564.88 µs | 3 → 3 |
| Eight SQL hydrations, default runtime limit | 585.83 → 573.92 µs | 8 → 8 |
| Warm SQL, 1 MiB runtime limit | 6.080 → 6.145 µs | |
| Single-row append, starting from 10,000 rows | 143.60 → 146.11 µs | |

Retained heap at the 1 MiB limit was about 984 KB in both versions.
The comparison used the same fixture and run counts as above on Apple M2
Max with Go 1.27.4 and `GOMAXPROCS=2`. The baseline was `9b21547`.

## Column summaries, override reuse and IVF storage

Repeated warm-up calls reuse a small, synchronized column-shape summary rather
than scanning every cached vector again. The summary preserves the first
nonzero dimension, distinct lengths and exclusion counts, including admitted
empty vectors. A pointer-owned `sync.Once` permits concurrent readers without
copying locks. Append/UPDATE/rebuild paths create new summary state; norm-only
upgrades reuse the existing classification. The first statistics request still
scans the column, and ANN warm-up still performs any required index build.

Append-only column-cache views now share immutable UPDATE-override maps.
Applying another UPDATE copies the map before writing; computing previously
missing cosine norms also produces a private map. Existing cache views and
filtered graphs retain their original vectors and norm values.

Exact flat scans use the ordered override row IDs to read each packed segment
in contiguous stretches. Only a changed row needs an override lookup.
`BenchmarkVecSegmentedFlatScan` covers 65,536 vectors in eight segments with a
single update. At 64 dimensions the median went from 6.46 to 4.62 ms at 320
B/op and one allocation in both runs. The timing samples varied considerably.

IVF construction counts admitted rows before allocating a temporary
ID list. Dense and empty inputs need no list. Final centroid assignments
use bytes (at most 64 centroids), then scatter physical row IDs stably into
disjoint, capacity-clipped slices of one integer arena. Training arithmetic, centroid assignments, nil empty lists and
query ordering remain unchanged. Row collection from noncanonical caches keeps
the existing resolver path.
HNSW validation also resolves each row once, using direct contiguous reads
where available, while retaining its format, version and neighbor checks.

Fixed-work allocation comparisons against `3c4d741`, using identical fixtures
in separate processes, Go 1.27.3, Apple M2 Max and `GOMAXPROCS=2`. Values are
medians of three runs and describe allocation volume, not peak RSS:

| Workload | B/op before → after | Allocs/op before → after |
| --- | ---: | ---: |
| Append view with 1,024 overrides and cached norms | 115,688 → 920 | 12 → 7 |
| Same append without overrides | 872 → 920 | 6 → 7 |
| IVF build, 32,768 valid vectors | 908,949 → 571,541 | 730 → 76 |
| IVF build, one million rows / 1,000 valid vectors | 8,030,048 → 20,949 | 137 → 27 |
| IVF build, one million rows / no valid vectors | 8,003,696 → 112 | 2 → 1 |

The append fixture repeatedly extends the same immutable 16,384-row base by
one 64-dimensional vector; it excludes cumulative ingestion growth. The empty
override control exposes the summary state's 48-byte, one-allocation cost per
new cache image. Ordinary queries reuse an existing image. A norm-upgrade
control still copies its override map, with the same added summary-state cost.

The IVF build fixture uses eight dimensions and excludes column-cache setup.
The row-ID collector alone changes from 8,003,584 to 8,192 B/op for the sparse
million-row case, and to zero for an empty column. The dense-million-row control
at that revision used 8,003,584 B/op. The current collector skips that
allocation.

The repeated flat warm-statistics helper excludes cache construction, its first
summary scan, ANN work and SQL result maps. With a million four-dimensional
vectors it changed from a full scan (roughly 11 ms locally) to a cached lookup
(roughly 0.2 µs), both allocation-free. This demonstrates the removal of repeated
O(rows) work; the host was heavily loaded, so these timings are not a general
request-latency claim.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecWarmRepeatedStats$' -benchtime=20x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkVecColumnAppendWithOverrides$' -benchtime=100x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(IVFPackedBuild|IVFValidRows)$' -benchtime=3x -count=3 -benchmem
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(VectorRowValidity|PersistentVectorValidation)$' \
  -benchtime=20x -count=3 -benchmem
```

Tests compare IVF centroid bits, partitions and query results with the previous
builder for all four metrics. They also cover sparse/invalid vectors, list
ownership, cancellation, immutable override views, norm transitions, unchanged
warm statistics after row changes, and concurrent first use of the summary.

## Packed cosine scans

Exact cosine scans over packed vectors check dimensions once per row and
call the native equal-length dot kernel directly when both norms are between
`2^-256` and `2^256`. Their product is always finite and normal in that
range. Other norms use the existing numeric checks and scaled fallback.
The scorer uses the same dot reduction, division and distance formula.

The packed benchmark ranks 8,192 rows and keeps 20 hits. Each scan used
320 B/op and one allocation in both versions.

| Workload | Median time before → after |
| --- | ---: |
| Packed cosine, 8 dimensions | 90.94 → 68.59 µs |
| Packed cosine, 96 dimensions | 173.38 → 166.98 µs |
| Packed cosine, 768 dimensions | 993.94 → 983.60 µs |
| Exact cosine VEC_SEARCH, 64 dimensions | 48.44 → 48.27 µs |
| Wide hybrid SQL | 625.77 → 610.06 µs |
| Exact L2 VEC_SEARCH control | 53.35 → 54.55 µs |

These are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. The pre-change run used the `f43938e` cosine implementation.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(VecCosinePackedScan|VecSearch(Cosine|L2)TopK|RAGHybridSearch(Wide|PreFilterSelective)?)$' \
  -benchmem -benchtime=200ms -count=5
```

## Fusion without text hits

When text retrieval returns no hits, a nonnegative reciprocal-rank fusion
constant leaves the vector rank order intact. Fusion constructs only the
first `k` valid candidates. It keeps original rank numbers, including gaps
from invalid row IDs.

In the 256-candidate benchmark with no text hits, Go allocations dropped
from 33,600 to 18,536 bytes per query.

```sh
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGFuseCandidates/candidate_k_256_no_text$' -benchmem
```

## Hybrid candidate fusion

Reciprocal-rank fusion stores a pair of branch ranks for each candidate.
Those ranks point to the source vector distance and text score, so full
diagnostic records are built only for the selected hits. The ranking heap
keeps at most `k` entries and uses the original candidate order to break
ties. Small candidate windows keep the rank pairs on the stack.

The SQL workloads search 20,000 chunks with 96-dimensional vectors and
return six hits. The wide query requests up to 1,024 candidates per branch.
The default query and the authorized pre-filter control request 24.

| Workload | Go B/op before → after | Allocs/op before → after | Median time before → after |
| --- | ---: | ---: | ---: |
| Hybrid SQL, 24 candidates | 35,416 → 32,704 | 143 → 142 | 295.46 → 288.06 µs |
| Hybrid SQL, 1,024 candidates | 410,088 → 310,096 | 173 → 173 | 724.99 → 733.67 µs |
| Filtered hybrid SQL, 24 candidates | 35,432 → 32,720 | 142 → 141 | 130.59 → 134.90 µs |
| Fusion and output, 4,096 candidates per branch | 837,010 → 445,305 | 232 → 232 | 235.75 → 157.27 µs |

These are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. The baseline uses the same SQL fixtures with the fusion
implementation from `0d8ff52` supplied through a Go overlay.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGFuseCandidates|RAGHybridSearch(Wide|PreFilterSelective)?)$' \
  -benchmem -benchtime=200ms -count=5
```

### Direct row lookup for wider fusion windows

Fusion uses two-byte row slots when the combined input fits in 65,535 slots
and the table has at most twelve rows per input candidate. Wider or sparser
inputs use a hash map. The direct lookup preserves candidate encounter order
and duplicate-row handling.

| Workload | Go B/op before → after | Allocs/op before → after | Median time before → after |
| --- | ---: | ---: | ---: |
| Hybrid SQL, 1,024 candidates per branch | 238,840 → 205,912 | 149 → 141 | 629.82 → 609.17 µs |
| Hybrid SQL, 24 candidates per branch | 31,856 → 31,856 | 137 → 137 | 289.85 → 291.45 µs |
| Filtered hybrid SQL, 24 candidates per branch | 31,872 → 31,872 | 136 → 136 | 129.58 → 131.33 µs |
| Fusion and output, 4,096 candidates per branch | 445,304 → 166,136 | 232 → 200 | 147.47 → 49.11 µs |
| Fusion and output, 256 candidates per branch over 65,536 rows | 45,336 → 45,336 | 201 → 201 | 16.40 → 16.59 µs |

These are medians of five 200 ms runs with the command above on Apple M2 Max
with Go 1.27.4. The pre-change run used the `d8996da` fusion implementation.

### Compact branch ranks

Fusion stores each pair of branch ranks in four bytes when the combined
window fits in 65,535 entries. On 64-bit systems that reduces the rank
scratch for 1,024 candidates per branch from 32 KiB to 8 KiB. Larger
windows use native-width ranks. Both paths use the original one-based ranks
for RRF scoring and candidate encounter order to break score ties.

| Workload | Go B/op before → after | Allocs/op before → after | Median time before → after |
| --- | ---: | ---: | ---: |
| Warm hybrid SQL, 1,024 candidates per branch | 193,448 → 168,872 | 134 → 134 | 566.69 → 578.02 µs |
| Fusion and output, 4,096 candidates per branch | 166,136 → 67,832 | 200 → 200 | 32.83 → 31.28 µs |
| Sparse fusion and output, 256 candidates per branch | 45,336 → 39,192 | 201 → 201 | 12.83 → 12.76 µs |
| Fusion and output, 24 candidates per branch | 4,848 → 4,848 | 53 → 53 | 2.11 → 2.22 µs |
| Warm hybrid SQL, 24 candidates per branch | 31,856 → 31,856 | 137 → 137 | 280.99 → 259.82 µs |
| Filtered hybrid SQL, 24 candidates per branch | 31,872 → 31,872 | 136 → 136 | 126.52 → 128.22 µs |
| Cold hybrid SQL, 24 candidates per branch | 75,845,352 → 75,845,352 | 4,765 → 4,765 | 80.35 → 82.04 ms |

Results are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. The baseline used `4556a8b`.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGHybridSearch(Wide|PreFilterSelective)?|RAGHybridColdCache|RAGFuseCandidates)$' \
  -benchmem -benchtime=200ms -count=5
```

### Rank cutoffs in wide fusion

When a candidate loses to the full result heap, later candidates with the
same number of contributions and no better ranks can skip scoring. A losing
single-branch rank supplies the single-branch cutoff. The larger rank of a
losing pair supplies the cutoff for both ranks of a later pair. This works
because larger ranks yield equal or lower contributions for a nonnegative
RRF constant, and encounter order breaks ties. Fusion uses these cutoffs
with at least 512 candidates and an output window no larger than one quarter
of that count.

| Workload | Median time before → after |
| --- | ---: |
| Fusion and output, 4,096 candidates per branch | 31.84 → 25.60 µs |
| Warm hybrid SQL, 1,024 candidates per branch | 584.72 → 578.26 µs |
| Fusion and output, 24 candidates per branch | 2.15 → 2.15 µs |
| Warm hybrid SQL, 24 candidates per branch | 279.52 → 278.35 µs |
| Filtered hybrid SQL, 24 candidates per branch | 129.83 → 129.70 µs |
| Cold hybrid SQL, 24 candidates per branch | 81.91 → 81.05 ms |

Wide hybrid SQL used 168,872 Go B/op and 134 allocations per query in both
arms. Results are medians of five alternating 200 ms runs on Apple M2 Max
with Go 1.27.4 and `GOMAXPROCS=2`. The baseline supplied `rag_search.go`
from `6bd6a4e` through a Go overlay.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGHybridSearch(Wide|PreFilterSelective)?|RAGHybridColdCache|RAGFuseCandidates)$' \
  -skip 'BenchmarkRAGFuseCandidates/candidate_k_256_.*' \
  -benchmem -benchtime=200ms -count=5
```

## Context index memory

The context index stores document identity in its directory. Each chunk
entry stores only the source row and chunk positions. In a fixture with
20,000 chunks in 4,000 text-keyed documents, retained chunk-slice capacity
fell from 1,024,000 to 512,000 bytes. This figure excludes the table and
directory map. Total Go allocation volume during index construction fell
from 3.20 to 2.24 MB per build. Binary document IDs use their contents for
both lookup and candidate deduplication.

When consecutive chunks share a binary document ID, index construction
compares the bytes with the last owned key and reuses it on a match. Stable
chunk sorting uses typed slices to avoid one interface allocation per
document. On the same 20,000-chunk fixture with 16-byte binary IDs grouped
by document, build allocations fell from 2,560,520 to 2,208,520 bytes and
from 40,048 to 20,048 allocations. With text IDs, they fell from 2,240,520
to 2,144,520 bytes and from 20,048 to 16,048 allocations. Both cases
retained 512,000 bytes for the chunk slices.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGContext(Binary)?IndexMemory$' -benchmem -benchtime=250ms -count=5
```

### Extending a cached context index

The append path merges sorted chunk lists for documents touched by new
rows. An ordered append copies the existing list in bulk. For overlapping
positions, the merge keeps older rows ahead of new rows at the same
position. Previously published lists stay available to concurrent readers.

The benchmark appends 12 chunks to a 32,768-chunk document. With the compact
chunk representation in both versions, median extension time fell from
231 to 134 µs for ordered appends and from 269 to 132 µs for overlapping
positions. Five paired 200 ms runs used Go 1.27.4 and one logical processor on
an Apple M2 Max. The timed operation includes copying the index for the
touched document. It excludes ingestion and cache lookup.

```sh
go test ./internal/engine -run '^$' \
  -bench '^BenchmarkRAGContextIndexExtendLargeDocument$' -benchmem -benchtime=200ms -count=5 -cpu=1
```

## Parallel FTS term runs

For eligible runs of 64 to 255 tokens, the parallel builder counts repeated
terms with a worker-local frequency table and sorts only distinct IDs. A
temporary 32-bit value holds the global term ID and its frequency in the
existing token scratch. The builder uses this path for dense chunks when
the IDs fit in 23 bits. It writes the original token order to the index for
phrase matching and emits the same term and posting arrays as the sequential
build. Other runs use the full token sort.

| Workload | Median time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| Cold FTS, rebuild index | 78.45 → 70.56 ms | 59,784,030 → 59,792,998 | 4,602 → 4,604 |
| Cold hybrid, rebuild vector and FTS indexes | 81.34 → 72.26 ms | 75,845,302 → 75,854,560 | 4,766 → 4,769 |
| FTS rehydrate from the persistent index | 5.86 → 5.87 µs | 5,352 → 5,352 | 34 → 34 |
| Warm selective FTS | 1.88 → 1.89 µs | 2,984 → 2,984 | 27 → 27 |
| Small sparse sequential FTS build | 181.73 → 179.77 µs | 192,857 → 192,856 | 218 → 218 |

The RAG workloads use 20,000 documents with about 120 tokens each. Results
are medians of five alternating 250 ms runs on Apple M2 Max with Go 1.27.4
and `GOMAXPROCS=2`. The baseline used `40270a1`.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAG(FTS(ColdCache|Rehydrate|SelectiveTerm)|HybridColdCache)|FTSPersistentSparseBuild)$' \
  -benchmem -benchtime=250ms -count=5
```

### Compact token staging

While a chunk's terms are all distinct, their dictionary insertion order
is also their token order. The first repeat materializes that prefix into
16-bit local IDs, or 32-bit IDs if the vocabulary exceeds 65,536 terms.
Workers remap local IDs into the final token arena and count each row's
distinct terms in the same pass, outside string tokenization. An all-distinct
chunk can copy its dictionary's remap directly and reuse its token counts.

Each worker releases its temporary token buffer before the final term
arenas allocate. Sorting then reads the final token order. The persisted
index keeps its 32-bit IDs, original token order, and append capacity.

The comparison follows the original 32-bit staging (`a2b8149`), the first
compact implementation (`e2f310f`), and the revised build. The revised path
saves about 6.2 MB per cold query against 32-bit staging. Its cold median
latencies are about 1.2% higher than 32-bit staging and 3.4% to 4.0% lower
than the first compact implementation.

| Workload | Go B/op, original → initial compact → revised | Median time, original → initial compact → revised |
| --- | ---: | ---: |
| Cold hybrid, rebuild vector and FTS indexes | 75,854,184 → 69,724,216 → 69,659,554 | 73.42 → 76.90 → 74.29 ms |
| Cold FTS, rebuild index | 59,793,016 → 53,662,320 → 53,598,338 | 68.43 → 72.16 → 69.24 ms |
| FTS rehydrate from the persistent index | 5,352 → 5,352 → 5,352 | 5.98 → 6.07 → 6.01 µs |
| Warm selective FTS | 2,984 → 2,984 → 2,984 | 1.88 → 1.89 → 1.90 µs |
| Small sparse sequential FTS build | 192,857 → 192,859 → 192,856 | 181.91 → 181.44 → 180.65 µs |
| Tokenize one chunk with 65,536 distinct tokens | 12,919,724 → 13,327,772 → 12,533,804 | 7.16 → 7.54 → 7.17 ms |
| Tokenize one chunk with 65,537 distinct tokens | 12,920,488 → 13,673,368 → 12,534,572 | 6.98 → 7.38 → 7.21 ms |

The complete all-distinct builds use two chunks with the same vocabulary and
include indexing and posting construction. Against 32-bit staging, allocations
fell by about 0.78 MB for each build. At 65,536 distinct terms per chunk the
median time was 38.08 → 37.86 ms. At 65,537 it was 36.83 → 37.69 ms.

Results are medians of three interleaved 180 ms runs on Apple M2 Max with Go
1.27.4 and `GOMAXPROCS=2`. The original arm supplied `fts_parallel_build.go`
from `a2b8149` through a Go overlay.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAG(FTS(ColdCache|Rehydrate|SelectiveTerm)|HybridColdCache)|FTSPersistentSparseBuild|FTSParallelHighDistinctTokens)$' \
  -benchmem -benchtime=180ms -count=3
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSParallelHighDistinctBuild$' -benchmem -benchtime=180ms -count=3
```

## Sequential FTS build memory

The sequential builder reserves token and term storage from the number of
entries per physical row in its sample. The sample ends at the 64th
nonempty document and includes any rows that produced no searchable tokens.
The estimate keeps 25% spare capacity for variation and later appends.

With 1,000 physical rows and text in every tenth row,
`BenchmarkFTSPersistentSparseBuild` reduced retained capacity across the
three document arenas from 380,000 to 37,008 bytes. Total Go allocation
volume fell from 545,113 to 192,856 bytes per build, with 218 allocations
in both versions. The retained figure covers the token IDs, term IDs, and
term counts.

In `BenchmarkParityFTSIngest`, which indexes text in all 1,000 rows and
includes prepared inserts and commit, tinySQL allocated 1,023,134 B/op
before and 1,014,940 B/op after. SQLite FTS5 allocated 195,617 B/op in the
same run. This benchmark reports Go allocation volume. The measurements
are medians of five runs on an Apple M2 Max with Go 1.27.4 and one logical
processor.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSPersistentSparseBuild$' -benchmem -benchtime=250ms -count=5
GOMAXPROCS=1 go test ./benchmarks -run '^TestFTSSQLiteParityFixture$' \
  -bench '^BenchmarkParityFTSIngest$' -benchmem -benchtime=250ms -count=5
```

## Prepared FTS plan-cache retention

The prepared FTS plan cache has a 32 MiB estimated byte budget and a
256-entry limit. Set `TINYSQL_RAG_CACHE_FTS_PREPARED_BYTES` to an unsigned
decimal byte count before startup. A value of zero disables plan retention.
The charge includes the cache and snapshot entries, key strings, bound query
trees and candidate slice capacities. A plan that borrows a posting list is
charged for that list's capacity.

Warm hits read the immutable snapshot without locking. If a plan exceeds the
budget, the current query uses it privately. It retires any obsolete plan at
the same key for the same table object. Admission evicts entries until both
limits can accommodate the new plan. Invalidation for table drops and
rollbacks releases the corresponding charges.

On an 80,000-document corpus, 240 query variants each prepared an owned
40,000-row candidate union from warm postings. Retained plans fell from
240 to 207, and their candidate backing arrays fell from 38,400,000 to
33,120,000 bytes. Median batch time was 16.41 versus 15.51 ms, with 45.76
versus 46.39 MB allocated per batch. Warm search used 2,592 B/op and 18
allocations in both runs. The cold search control rose from 6,176 to
6,304 B/op at 48 allocations.

These are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. For the baseline, a Go overlay supplies
`fts_query_plan_cache.go` from `bcdcf97` while keeping the benchmark fixture fixed.

```sh
TINYSQL_RAG_CACHE_FTS_PREPARED_BYTES=33554432 GOMAXPROCS=2 \
  go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSPreparedQueryPlan(Warm|Cold|Retention)$' -benchmem -benchtime=200ms -count=5
```

## Prepared INSERT rollback memory

On the dense FTS ingest fixture, a separate phase measurement attributed
686,030 B/op to tinySQL's 1,000 prepared INSERT calls, 323,347 B/op to
`FTS_WARM`, 5,411 B/op to starting the transaction and preparing the
statement, and 157 B/op to commit. SQLite FTS5 allocated 194,892 B/op in
its INSERT calls, which also maintain its index. These are medians of
three runs at 100 iterations per phase.

For triggerless INSERTs that only append rows, the executor now keeps the
rollback record in statement-local storage. The insert rollback still
restores table metadata, removes appended secondary index entries, and
tracks catalog changes. In five 250 ms runs of `BenchmarkParityFTSIngest`
on the same machine, tinySQL went from 1,014,944 to 838,927 B/op and from
11,458 to 10,457 allocations per ingest. SQLite FTS5 used 195,618 B/op
and 8,502 allocations in the new run.

## Result-cache byte budget

The optional `VEC_SEARCH` result cache now applies an estimated byte budget
alongside its entry count and TTL. It counts the retained candidate copies,
key strings, and per-entry overhead. A result larger than the total budget
skips the cache copy and leaves other cached results alone. Shrinking the
budget trims existing entries immediately.

In a cache-only probe with an entry limit of 128 and 64 distinct keys holding
32,768 candidates each, the default 16 MiB budget retained 31 results
(15.5 MiB estimated), down from 64 (32 MiB estimated). Repeated admission
attempts for one result with 1.1 million candidates went from 17.6 MB per
attempt to zero cache allocations. A 20-candidate hit still allocated 320 B
for its caller's copy. These measurements cover the cache operations alone on
an Apple M2 Max with Go 1.27.4. They exclude vector ranking and SQL results.

Set `ResultCacheBytes` when embedding tinySQL, or use `-vector-cache-bytes`
with either server. The analytics snapshot reports `approx_bytes`,
`max_bytes`, and `oversize_rejections` alongside hits and misses. These
estimates cover cache entries. Table data and ANN or vector-column indexes
have separate memory costs.

## Context expansion candidates

Each group of equal chunk positions has the same first source row in every
overlapping window. Expansion uses that row number to find its candidate,
then adds the duplicate count and compares hit provenance. This preserves the
chosen row and ranking while using smaller map keys.

In `BenchmarkRAGContextFromHitColumns`, warm expansion with six table hits
fell from 13,144 to 10,936 B/op and 64 hits from 35,864 to 30,712 B/op.
CTE-backed hits saved the same 2,208 and 5,152 B/op. Allocation counts stayed
the same. Host load made the latency measurements inconclusive.

## FTS stop words during tokenization

The tokenizer checks its fixed stop-word list with a switch, avoiding a hash
lookup for each content token. Tokenization, stemming and persisted postings
stay identical. Median cold FTS build time across five 250 ms samples fell
from 2.90 to 2.09 ms for one dense column, from 6.36 to 5.29 ms for three
columns, and from 266 to 211 µs for the sparse fixture. The full SQL ingest
fixture remained around 1.84 ms and 839 KB/op for tinySQL. That fixture
includes statement execution, index build and commit.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSPersistent(Sparse)?Build$' -benchmem -benchtime=250ms -count=5
```

## Packed posting blocks for large vocabularies

A fresh full-text index knows how many postings and score-bound blocks
each term needs. It sizes the posting maps once and allocates their blocks
in a shared buffer. During the transpose from document terms to posting
lists, the term-size array becomes the write cursor array. Each term gets
capacity-limited slices, so growing its postings, counts or blocks leaves
its neighbors intact. This applies to sequential and parallel cold builds.

Five alternating samples against `bb1a1b4` used an Apple M2 Max with Go
1.27.4 and the same dependency versions in both builds. The SQL fixture
loads 1,000 documents with 32 additional distinct terms per document
through prepared INSERTs. Its timing includes commit and tinySQL's
`FTS_WARM`. SQLite FTS5 maintains its index during INSERT. Numbers are
medians. B/op counts Go allocations and excludes allocations outside the
Go heap.

| Workload | Time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| SQL ingest, large vocabulary | 19.49 → 10.71 ms | 30,407,974 → 19,189,592 | 41,623 → 9,179 |
| SQLite FTS5, same SQL fixture | 8.63 ms | 172,785 | 6,504 |
| Parallel cold build, 65,536 terms | 37.03 → 31.53 ms | 84,208,901 → 61,666,584 | 68,833 → 2,474 |
| Sequential cold build, one column | 1.91 → 1.88 ms | 1,354,720 → 1,021,256 | 1,172 → 117 |
| Sequential cold build, three columns | 4.76 → 5.10 ms | 2,076,896 → 1,743,432 | 1,176 → 121 |

The small-vocabulary SQL control stayed near 1.54 ms and 615 kB per
ingest. A second three-column comparison measured 4.83 → 4.87 ms with the
same allocation savings.

```sh
GOMAXPROCS=1 go test -p 1 ./benchmarks -run '^$' \
  -bench '^BenchmarkParityFTS(HighVocabulary)?Ingest$' -benchmem -benchtime=140ms -count=5
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSPersistent(Sparse)?Build$' -benchmem -benchtime=130ms -count=5
GOMAXPROCS=2 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSParallelHighDistinctBuild$' -benchmem -benchtime=3x -count=5
```

### Posting metadata by term ID

Packed FTS builds store frequencies and block bounds in one slice indexed
by the existing term ID. Candidate selection and prefix queries still use
the term-to-row map. Derived indexes with the previous format-2 layout
can still be read and maintained. Fresh packed builds write format 3.
Both disk and paged-index storage preserve the metadata across reopen.

Five alternating samples against `4e06034` on an Apple M2 Max with Go
1.27.4 used the same fixtures and dependencies. These are medians.

| Workload | Time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| SQL ingest, large vocabulary | 11.42 → 9.33 ms | 19,189,577 → 14,433,046 | 9,179 → 8,921 |
| SQLite FTS5, same SQL fixture | 8.68 ms | 172,764 | 6,504 |
| Parallel cold build, 65,536 terms | 31.30 → 20.04 ms | 61,666,936 → 52,218,936 | 2,475 → 1,960 |
| Sequential cold build, three columns | 5.14 → 4.45 ms | 1,743,432 → 1,595,736 | 121 → 110 |
| Warm BM25 ranking with block bounds | 4.844 → 4.851 µs | 544 → 544 | 2 → 2 |

Use the commands above with 130 ms SQL ingest samples and 120 ms
sequential build samples. The warm ranking control uses
`BenchmarkFTSPostingMetadata/frequencies_blocks` with 120 ms samples.

## FTS hit projection

For eligible column-list SELECTs over `FTS_SEARCH`, the resolver fetches only
the fields requested by SELECT and ORDER BY after ranking. Queries that
require complete rows use the full materializer on the same candidates.

For `FTS_SEARCH` and `FTS_SEARCH_FILTERED`, a simple column list can use
the native hit order directly. This includes `ORDER BY _fts_rank` and
`ORDER BY _fts_score DESC`, also through aliases. The executor checks
the requested columns on all hits, then materializes only the page selected
by `LIMIT` and `OFFSET`. Ranks remain one-based within the original result.
The SQL driver can read the page in columnar form. Other sort orders reuse
the same scored hits in the general executor.

`BenchmarkFilteredFTSPage` returns ranks 201–210 of 512 hits. The table
has 4,096 rows and the filter admits 1,024. The requested 512 candidates
exceed the 64-hit cache limit, so every iteration runs the scorer.

| Filtered search | Time before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| 10-row page | 263.8 → 36.0 µs | 377,602 → 12,356 | 2,831 → 38 |
| Same page, columnar | 246.6 → 36.6 µs | 378,266 → 9,522 | 2,837 → 22 |
| All 200 hits, 36 source columns | 67.6 → 35.4 µs | 150,016 → 74,392 | 1,012 → 607 |
| Repeated text query, 24 hits | 19.1 → 4.0 µs | 18,880 → 9,072 | 137 → 79 |

These are medians of four interleaved runs against `6303867` on Apple M2
Max with Go 1.27.5. Only the 24-hit query reuses cached text scores.

```sh
GOMAXPROCS=4 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(FilteredFTSPage|FilteredRetrievalSQLProjection|RAGFTSFilteredBranch)$' \
  -benchmem -benchtime=200ms -count=4
```

### Earlier projection benchmarks

On Apple M2 Max with Go 1.27.4 and one Go worker, warm SQL queries used these
median times and Go allocation volumes.

| Fixture | Time before → after | Go B/op before → after |
| --- | ---: | ---: |
| 4 columns, 20 hits | 30.7 → 20.7 µs | 28,833 → 15,984 |
| 36 columns, 200 hits | 1,099 → 117 µs | 1,543,220 → 150,355 |

The selective ten-hit SQLite parity workload used 8.02 µs and 9,216 B/op in
tinySQL. SQLite FTS5 used 136 µs and 1,280 B/op. These measurements cover the
warm query through the public SQL driver, including result consumption.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkFTSSearchSQLProjection$' -benchmem
GOMAXPROCS=1 go test ./benchmarks -run '^TestFTSSQLiteParityFixture$' \
  -bench '^BenchmarkParityFTSWarm$' -benchmem
```

The same projection applies to `FTS_SEARCH_FILTERED` and
`VEC_SEARCH_FILTERED`. Both build the authorized row set and rank candidates
as usual, then materialize the requested columns and any hidden sort keys.
The vector path also applies its distance cutoff before projection.

On the 36-column fixture with 200 hits, median Go allocation volume fell
from 1,544,528 to 151,688 B/op for filtered FTS and from 1,546,848 to
151,736 B/op for filtered vector search. Median times were 600 → 66 µs and
551 → 62 µs, respectively. The warm filtered FTS branch fixture went from
58,688 to 21,504 B/op and 49.5 to 25.8 µs. Unfiltered controls used the same
allocation volume in both versions.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^Benchmark(FilteredRetrievalSQLProjection|RAGFTSFilteredBranch)$' -benchmem
```

## FTS disjunction ranking

The ranked-list OR path ranks each term's best postings and merges the
ranked lists until it has `k` distinct rows. The first occurrence of a row
in the merge carries its highest term score. Ties use ascending row IDs.
The deduplication set tracks only emitted rows, and the merge reuses its
output buffers.
Filtered queries apply their authorized row set before ranking the postings.

The wide benchmarks request 1,024 candidates over 20,000 documents. The
hybrid SQL query returns six fused hits. The postings benchmark measures the
lexical ranking alone against a prepared query and warm document index.

| Workload | Go B/op before → after | Allocs/op before → after | Median time before → after |
| --- | ---: | ---: | ---: |
| Wide FTS posting ranking | 141,152 → 69,896 | 36 → 12 | 145.49 → 64.38 µs |
| Wide hybrid SQL | 310,096 → 238,840 | 173 → 149 | 734.72 → 635.95 µs |
| Filtered hybrid SQL, 24 candidates | 32,720 → 31,872 | 141 → 136 | 137.04 → 129.17 µs |
| Selective single-term SQL | 2,984 → 2,984 | 27 → 27 | 1.97 → 1.98 µs |

These are medians of five 200 ms runs on Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`. The pre-change run used the `886a0bb` FTS implementation
and the same benchmark fixture.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGFTS(DisjunctionWide|SearchBranch|SelectiveOR|SelectiveTerm)|RAGHybridSearch(Wide|PreFilterSelective)?)$' \
  -benchmem -benchtime=200ms -count=5
```

### Posting seeks for filtered ranking

The filtered ranker skips ranges of postings between authorized row IDs.
It walks short gaps and seeks when the next eight postings are also outside
the authorized set. Because posting IDs are sorted and distinct, the
difference between the current and target row bounds the search and gives
the exact posting position for consecutive IDs. BM25 scoring still uses the
authorized corpus statistics and the original posting frequencies. The seek
needs no additional buffers or cache entries.

On the warm shared-index SQL fixture, 625 of 20,000 chunks are authorized
and six hits are returned. The baseline profile attributed 0.53 of 0.63
sampled CPU seconds in the SQL executor to filtered posting ranking.

| Workload | Median time before → after | Go B/op | Allocs/op |
| --- | ---: | ---: | ---: |
| Shared-index SQL, 625 authorized rows | 27.79 → 9.53 µs | 5,048 | 44 |
| Shared-index SQL, 12 authorized rows | 3.12 → 3.08 µs | 5,128 | 42 |
| Shared-index SQL, 5,000 authorized rows | 16.69 → 15.86 µs | 18,968 | 140 |
| Filtered common term, every fourth row authorized | 54.01 → 49.99 µs | 400 | 3 |
| Filtered disjunction, every row authorized | 27.86 → 22.20 µs | 1,584 | 12 |
| Unfiltered common term SQL | 33.96 → 33.95 µs | 7,968 | 62 |

These are medians of five alternating runs on Apple M2 Max with Go 1.27.4
and `GOMAXPROCS=2`. The baseline used `73ab5a0`.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^(BenchmarkRAGAuthorizedFTS|BenchmarkRAGFilteredPostingSelectivity)$/^(warm_medium_shared_index|warm_shared_index|stride1|stride4)$' \
  -benchmem -benchtime=140ms -count=5
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGFTSFilteredBranch|RAGFTSCommonTerm)$' \
  -benchmem -benchtime=10000x -count=5
```

### Indexed heap for wide FTS disjunctions

Wide unfiltered OR queries can rank postings directly in one top-k heap.
A compact row-to-slot table tracks the current winners and lets a later term
improve an existing row's score. The heap's cutoff applies across terms,
so posting blocks can be skipped when their score bound falls below it.
The indexed path requires at least two populated postings and a candidate
window of at least 512 rows. The corpus can have up to 24 rows per candidate
in that window. Smaller, sparse, and filtered queries use the ranked-list
merge.

| Workload | Go B/op before → after | Allocs/op before → after | Median time before → after |
| --- | ---: | ---: | ---: |
| Wide FTS posting ranking | 69,896 → 57,432 | 12 → 5 | 61.88 → 44.10 µs |
| Wide hybrid SQL | 205,912 → 193,448 | 141 → 134 | 578.48 → 584.19 µs |
| Wide FTS OR with one populated posting | 16,456 → 16,456 | 4 → 4 | 341.24 → 326.16 µs |

Each workload uses the 20,000-document warm corpus and a 1,024-candidate
window. Results are medians of five 200 ms runs on Apple M2 Max with Go
1.27.4 and `GOMAXPROCS=2`. The baseline used `fts_index.go` from `f191d91`.

```sh
GOMAXPROCS=2 go test -p 1 -ldflags='-s -w' ./internal/engine -run '^$' \
  -bench '^Benchmark(RAGFTSDisjunctionWide(SinglePosting)?|RAGHybridSearchWide)$' \
  -benchmem -benchtime=200ms -count=5
```
