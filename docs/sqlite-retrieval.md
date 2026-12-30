# Migrating local GIS and RAG stores from SQLite

Use a **new tinySQL store** for a local, single-process search index. Keep
the SQLite source available for comparison and rollback. A SQLite database
or an MBTiles file cannot be opened as a native tinySQL database. For
interchange archives see [tile serving](tiles-routing-serving.md).

Try the [viewport query](../demos/README.md#map-viewport) and
[filtered vector search](../demos/README.md#filtered-vector-retrieval)
on small in-memory tables before adapting them to your data.

## Copy content and establish keys

1. Open a consistent read snapshot of the source. Create the target with
   the [Go driver](developer-integration.md) and a separate path, for example
   `file:features.db?mode=advanced_wal&tenant=default`. Select persistence
   and durability through [storage settings](storage-guide.md). Omit SQLite
   journal, page-cache, mmap and busy-timeout pragmas.
2. Copy ordinary content rows with explicit IDs and prepared inserts inside
   a transaction. Preserve NULLs, signed 64-bit IDs, the coordinate reference
   system, model identifiers and the original embedding bytes. Skip FTS5
   shadow tables, synchronization triggers and vec0 indexes. Check
   [sequence high-water marks](sql-semantics.md#generated-integer-keys)
   when migrating generated IDs.
3. Compare row counts, keys, payload bytes and representative search results.
   Close and reopen the new store and repeat the checks. Measure first-query
   memory and latency separately from warm queries. Switch readers only
   after verifying coverage, ranking, access filters and recovery. Reconcile
   new writes before reverting a writable store.

The [driver migration test](../internal/driver/sqlite_retrieval_migration_test.go)
copies an SQLite fixture through `database/sql`, including identifiers above
2^53. It verifies both searches and the original bytes after a restart.

```sql
CREATE TABLE features (
    source TEXT NOT NULL, feature_id INTEGER NOT NULL,
    label TEXT, geom TEXT, embedding BLOB,
    PRIMARY KEY (source, feature_id)
);
INSERT INTO features VALUES (?, ?, ?, ?, ?)
ON CONFLICT (source, feature_id) DO UPDATE SET
    label = excluded.label, geom = excluded.geom, embedding = excluded.embedding;
```

All components of a [composite primary key](sql-semantics.md#composite-primary-keys)
are required. Check for NULL keys in the source first. If records may match
several unique identifiers, use [ordered conflict targets](sql-semantics.md#ordered-upsert-targets).
For separate latitude and longitude columns, index `(lat, lon)` or
`(category, lat, lon)` for a category equality followed by two numeric
ranges. See [GIS measurements](geospatial-performance.md).

## Adapt MATCH and BM25 queries

Search the content table directly. Pass only indexed text fields, in a
stable order. Leave out columns previously declared `UNINDEXED`. Bind the
search expression as one string and the positive hit count as an integer.

```sql
SELECT source, feature_id, label, -_fts_score AS bm25_score
FROM FTS5_SEARCH('features', ?, ?, 'label')
ORDER BY _fts_rank;
```

For example, bind `("café"* OR bistro*) AND park`. The tokenizer lowercases
Unicode letters and removes combining accents from Latin letters. It keeps
numbers, one-character terms and stop words. It uses Go's Unicode tables,
so differences from SQLite's `unicode61 remove_diacritics 2` are possible.
Supply spelling alternatives explicitly, for example `straße OR strasse`.

- Supported expressions include words, double-quoted phrases, trailing
  `*` on a word or phrase, uppercase `AND` and `OR`, and parentheses. Adjacent
  words imply AND. Use explicit operators next to groups. Phrases cannot
  cross column boundaries. The parser limits queries to 256 atoms and
  64 levels of parser recursion.
- The unweighted BM25 score is positive for better matches. Negate it
  for SQLite's ascending convention. Rank starts at one. Ties use physical
  row order, so preserve insertion order when comparing tied results.
- The first search builds an inverted index per column list. Inserts,
  updates and deletes share the native index maintenance path. The Unicode
  index is separate from the stemmed `FTS_SEARCH` index.
- This is a query adaptation. It does not implement virtual FTS5 DDL, infix
  `MATCH`, column filters, NEAR, NOT, per-column weights or custom tokenizers.
  Existing `FTS_SEARCH` and the lexical branch of `HYBRID_SEARCH` retain their
  original syntax and scoring. For FTS5-style lexical results in a hybrid
  pipeline, combine the two ranked lists by stable key in the application.

## Filter before ranking

Store GeoJSON in `geom`. Bind the same options JSON to both queries. The
bounding box is west, south, east, north in WGS84 longitude and latitude.

```json
{"pre_filter":{"equals":{"source":"survey"},"spatial":{"geometry_column":"geom","bbox":[3,4,5,6]}}}
```

```sql
SELECT source, feature_id, _fts_score
FROM FTS5_SEARCH_FILTERED('features', ?, 10, ?, 'label')
ORDER BY _fts_rank;

SELECT source, feature_id, _vec_distance
FROM VEC_SEARCH_FILTERED('features', 'embedding', ?, 10, ?)
ORDER BY _vec_rank;
```

The filter restricts eligible rows before top-k selection and restricts
the corpus used for lexical scores. An outer WHERE runs after top-k and
can leave a short page. Include model and dimension in `pre_filter.equals`
for mixed embedding collections. Bind a binary query as a Go `[]byte` of
[headerless little-endian float32 values](blob-vector-performance.md#packed-embeddings).
Convert other encodings explicitly before importing. A BLOB contains no
format marker.

## Million-row comparison

One million rows in memory, one `database/sql` connection, prepared
statements and an untimed warm-up before steady-state measurements.
The timed loop includes parameter binding, scanning and checking the
ordered results. Unless indicated otherwise, each table
reports the median of three run averages and their range. Go B/query
measures allocation volume during the query, excluding retained indexes.
It does not measure total process memory.

Apple M2 Max, Go 1.27.5, `GOMAXPROCS=4`, SQLite 3.54.1 via
`modernc.org/sqlite` v1.64.0. Each round ran the same fixtures on the
tinySQL baseline, the updated engine and SQLite in sequence where
applicable. The final two-term scorer was retested separately after
matching the general evaluator’s floating-point rounding. Host load
varied considerably. Compare medians within each set of runs, with the
same data distribution, index state and drivers.

### Direct scans and index memory

The [packed vector benchmark](../benchmarks/packed_vector_benchmark_test.go)
generates 1,000,000 unclustered BLOBs with 64 float32 components each.
Sixteen probes have independently computed top tens. The exact queries
check each ID and distance. Each cell below shows the median of three
processes, with 64 warm SQL requests per process and alternating build
order. The baseline uses the same benchmark with the engine at `e5a79ab`.

| Unfiltered top ten | Elapsed ms before → after | CPU ms before → after |
| --- | ---: | ---: |
| Exact cosine | 8.38 → 7.78 | 32.14 → 28.82 |
| Exact dot product | 12.10 → 8.19 | 45.57 → 30.57 |
| Exact Euclidean distance | 11.78 → 8.11 | 44.92 → 30.48 |
| IVF cosine | 6.19 → 6.01 | 23.52 → 22.67 |

Dot product and L2 improved in every pair. Cosine and IVF times overlapped
between builds and varied with host load. A separate SQLite run streamed
every BLOB to a Go cosine scorer through `database/sql` in 331.72 ms per
query over 16 queries. That measurement includes row transfer and uses
no SQLite vector extension.

The first IVF request took 1.08 → 1.13 s including training. Allocation
volume fell from 1,139,656 to 850,600 bytes. The live Go heap added by
that request fell from 0.947 to 0.702 MiB. Both builds recovered 149 of
160 exact neighbors. The smaller labels saved about a quarter of a MiB
against a process peak above 500 MiB including the input table.

For HNSW the same probes recovered only **13 of 160 neighbors** in
both builds at the default search width of 40. Use flat search when
exact neighbors matter. HNSW performance depends on the distribution
of the embeddings and the required recall.

| HNSW cosine, 1,000,000 rows | `e5a79ab` | Batched neighbors and shared topology |
| --- | ---: | ---: |
| Additional live Go heap after the first query | 576.8 MiB | 268.5 MiB |
| Peak process RSS | 1,545 MiB | 1,101 MiB |
| Allocated during the first query | 1,189 MB | 790 MB |
| First query including build, elapsed | 535.0 s | 238.4 s |
| First query including build, CPU | 466.6 s | 237.1 s |
| Warm top ten, elapsed per query | 318 µs | 76.7 µs |

Each HNSW process built one graph with a 512 MiB cache budget. The
baseline cycled through the same 16 probes for 256 warm requests and
the updated build for 2,048 requests. Other work overlapped the builds
on this host. Treat the single-run timings as indicative. The graph
was unchanged during the probes. [Inserts and deletes](rag-serving-performance.md#vector-columns-larger-than-the-cache)
can require private copies of shared data.

The benchmark runs a garbage collection immediately before and after
the first ANN request, outside the timer. `retained-MiB` is the change
in live Go heap. `B/first` counts cumulative allocations during that
request. `peak-MiB` measures peak process RSS including ingestion on
macOS and Linux. Run each index in a fresh process for comparable peaks.
For [read-only paged scans](memory-optimization.md#read-only-benchmark)
the fixture is written to disk in batches and queried with a 2 MiB cache.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(Cosine|Dot|L2)$/^tinySQL$' \
  -benchtime=64x -benchmem -cpu=4
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionIVFCosine$/^tinySQL$' \
  -benchtime=64x -benchmem -cpu=4
TINYSQL_RAG_CACHE_HNSW_BYTES=536870912 go test ./benchmarks -run '^$' \
  -bench '^BenchmarkMillionHNSWCosine$/^tinySQL$' -benchtime=2048x -benchmem -cpu=4 -timeout=60m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionCosine$/^SQLite-Go$' \
  -benchtime=16x -benchmem -cpu=4
```

### Packed vectors and coordinate windows

The [vector fixture](../benchmarks/packed_vector_benchmark_test.go) uses
1,000,000 unclustered embeddings with 64 little-endian float32 components
each. Each run checks 16 different top-ten queries against an independent
exhaustive calculation. SQLite streams the rows through `database/sql`
to a Go scorer without a vector extension. tinySQL runs `VEC_SEARCH` in
the engine. Both exact methods returned all 160 IDs and distances. IVF
recovered 149 of 160 neighbors (93.125%) in both tinySQL versions.

The [viewport fixture](../benchmarks/large_retrieval_benchmark_test.go)
contains 1,000,000 scattered points. A run cycles through 64 bounding
boxes for 16,384 reads and checks every ordered page of 64 IDs. tinySQL
uses an index over `(lat, lon)`. SQLite uses an R*Tree and rechecks the
original double-precision coordinates after joining on rowid.

The following comparisons use the same host and driver versions as
above. Each figure is the median of five runs per tinySQL version and
three SQLite runs. The tinySQL runs alternate the build order. The
baseline uses the engine at `553ab40` with the same timing code. The
benchmarks report process CPU time across threads on macOS and Linux
alongside elapsed time. The latter includes scheduling delays on a
heavily loaded host. Allocation figures exclude fixture setup.

| Operation | CPU at `553ab40` | tinySQL CPU | SQLite CPU |
| --- | ---: | ---: | ---: |
| Exact cosine top ten | 38.73 ms | 30.93 ms | 590.42 ms |
| IVF top ten, warm | 34.69 ms | 26.05 ms | — |
| First IVF request including training | 5.327 s | 4.541 s | — |
| Ordered viewport | 21.71 µs | 18.75 µs | 118.18 µs |
| Coordinate index build | 639.1 ms | 559.8 ms | 9,650 ms |

| Warm query | Elapsed at `553ab40` | tinySQL elapsed (range) | SQLite elapsed (range) |
| --- | ---: | ---: | ---: |
| Exact cosine | 45.99 ms | 26.98 ms (20.68–71.91) | 1,098.12 ms (1,024.78–1,395.62) |
| IVF cosine | 26.31 ms | 23.54 ms (12.78–59.17) | — |
| Ordered viewport | 53.89 µs | 66.21 µs (22.54–86.26) | 447.53 µs (174.36–477.83) |

The viewport used 14% less CPU but took longer in elapsed time than
the baseline. It allocated 4,248 Go bytes per query, down from 5,783.
SQLite R*Tree allocated 624. Exact cosine allocated 7,450 Go bytes
per query in tinySQL, up from 7,283. The SQLite streaming loop
allocated 280,003,288 bytes per query.
The vector comparison includes the cost of transferring a million
BLOBs to Go and scoring them sequentially. A SQLite vector extension
would have a different execution path.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(IVF)?Cosine$/^tinySQL$' \
  -benchtime=16x -benchmem -count=5 -cpu=4 -timeout=35m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionCosine$/^SQLite-Go$' \
  -benchtime=16x -benchmem -count=3 -cpu=4 -timeout=35m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionScatteredViewport$/^tinySQL$' \
  -benchtime=16384x -benchmem -count=5 -cpu=4 -timeout=35m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionScatteredViewport$/^SQLite-RTree$' \
  -benchtime=16384x -benchmem -count=3 -cpu=4 -timeout=35m
```

### Ranking and grouping one million features

The [feature benchmark](../benchmarks/feature_ranking_benchmark_test.go)
uses one million unindexed rows spread over 128 × 128 tiles. Each query
returns 32 rows after skipping eight. A separate Go sort checks all three
values in each result row. The baseline for these and the following FTS
measurements is `4e94729`. Times are ms/query over eight reads per run.

| Query | tinySQL baseline | tinySQL | SQLite |
| --- | ---: | ---: | ---: |
| Priority page | 14.96 (14.73–16.85) | 10.23 (9.69–10.78) | 91.95 (90.90–94.80) |
| Busiest tiles | 21.47 (20.99–23.36) | 13.52 (13.15–16.43) | 630.43 (630.25–662.85) |

```sql
SELECT id, x, y FROM items
ORDER BY priority DESC, id LIMIT 32 OFFSET 8;

SELECT x, y, COUNT(*) AS hits FROM items
GROUP BY x, y ORDER BY hits DESC, x, y LIMIT 32 OFFSET 8;
```

A bounded sort can reject a row on the first direct column before copying
the remaining sort keys. A tie still needs the full comparison. For
unfiltered batched aggregates over two integer columns, a compact grid
can replace pair hashing. It uses at most 65,536 pointer slots and at most
one slot per four input rows. Sparse ranges, mixed types and NULLs keep
the general grouping path. The priority page allocated 8,868 Go bytes
per query, down from 18,206. Grouping allocated 2.06 MB, down from
3.67 MB. An index matching the ordering can change these comparisons.

### FTS5 phrases and two-term queries

The [text fixtures](../benchmarks/large_retrieval_benchmark_test.go)
check ten ranked IDs per search over 64 queries per run. SQLite uses
`ORDER BY rank, rowid LIMIT 10` to break ties in insertion order. Both
engines have warm text indexes. Times are ms/query.

| Search | tinySQL baseline | tinySQL | SQLite FTS5 |
| --- | ---: | ---: | ---: |
| Two-word phrase | 0.119 (0.102–0.129) | 0.089 (0.085–0.093) | 10.39 (10.13–10.57) |
| Two terms joined by OR | 2.87 (2.51–2.93) | 2.29 (2.01–2.30) | 226.51 (223.08–227.24) |

The two-word phrase matches 1,000 documents. The OR fixture uses two
disjoint terms that each match 125,000 documents. tinySQL merges their
postings while ranking, reducing Go allocation from 1,009,760 to 2,145
bytes per query. When both words appear in one document, the engine adds
the two BM25 contributions before offering that document to the heap.
Filtered and nested expressions still use the general evaluator.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionFeaturePages$' \
  -benchtime=8x -benchmem -count=3 -cpu=4 -timeout=15m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(Disjunction|Phrase)$' \
  -benchtime=64x -benchmem -count=3 -cpu=4 -timeout=15m
```

### Exact and approximate search on one million embeddings

This earlier comparison predates batched direct scoring. See the
[updated flat, IVF and HNSW results](#direct-scans-and-index-memory)
for the same corpus with separate CPU and elapsed times.

The [vector benchmark](../benchmarks/packed_vector_benchmark_test.go)
uses the same 16 queries and one million synthetic, unclustered vectors
for each method. Each BLOB holds 64 little-endian float32 components.
The decoded column exceeds the default 256 MiB budget. Integer components
allow an independent exhaustive calculation of all ten expected IDs and
distances per query during ingestion. The approximate searches check
repeatability and report the fraction of those 160 neighbors recovered.

| Cosine top ten | Warm ms/query (range) | Go B/query | Recall@10 |
| --- | ---: | ---: | ---: |
| tinySQL flat | 13.95 (13.62–15.84) | 9,093 | 100% |
| tinySQL IVF at `91a826d` | 14.17 (14.08–16.34) | 7,813 | 58.75% |
| tinySQL IVF | 10.68 (9.91–11.22) | 7,580 | 93.125% |
| tinySQL HNSW (one run) | 0.370 | 3,457 | 8.125% |
| SQLite plus Go scan | 341.16 (325.43–395.05) | 280,001,563 | 100% |

SQLite streams every BLOB to one Go scorer without a vector extension.
The comparison includes row transfer and parallelism. Compare both exact
scans for workloads that require all ten neighbors. Measure recall on the
target embeddings before choosing an approximate index.

For tables with at least 65,536 rows, IVF now probes at least half the
centroids. On this corpus that raises the initial probe count from 8 to
32 of 64. In this earlier build, dense columns retained one byte per
row for the final training labels and the population of each cell.
Workers read selected vectors in physical row order. Sparse columns
kept explicit lists of eligible rows.
The first request includes training, index creation and one query.
Allocation volume uses Go's cumulative `TotalAlloc` change, excluding
ingestion. Peak memory can differ substantially.

IVF recovered 149 of 160 neighbors, up from 94. The median first request
took 1.310 s (1.188–1.481), compared with 1.286 s (1.190–2.253) at
`91a826d`. First-request allocations fell from 9.14 MB to 1.14 MB.

HNSW recovered only 13 of 160 neighbors at its default search width of
40. On this distribution use IVF for higher recall or flat for exact
answers. The first HNSW request took 434.07 seconds and allocated 1.19 GB
in total. The graph build overlapped other tests on the same host, so
treat the build time as indicative. The HNSW implementation was unchanged
from `91a826d` for this comparison.

The exact benchmarks run 16 warm queries per trial and IVF runs 32.
HNSW uses one build and 256 warm requests. Set a 512 MiB graph cache so
the index can stay resident between queries. The benchmark skips HNSW
unless that budget is explicitly configured.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionCosine$' \
  -benchtime=16x -benchmem -count=3 -cpu=4 -timeout=15m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionIVFCosine$' \
  -benchtime=32x -benchmem -count=3 -cpu=4 -timeout=15m
TINYSQL_RAG_CACHE_HNSW_BYTES=536870912 go test ./benchmarks -run '^$' \
  -bench '^BenchmarkMillionHNSWCosine$' -benchtime=256x -benchmem -cpu=4 -timeout=60m
```

### Scattered map points

In an earlier run with the same million-point layout, 4,096
prepared reads per run took **16.83 µs** (14.23–18.19) in tinySQL and
**86.79 µs** (86.20–87.17) in SQLite R*Tree. Each read checks all 64
IDs in order. The tinySQL index on `(lat, lon)` took 0.364 seconds to
build versus 7.219 seconds for the R*Tree. Go allocation volume was
6,151 and 624 bytes per query, respectively. These measurements cover
point-in-box queries with exact coordinate checks, not polygon operations.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionScatteredViewport$/(tinySQL|SQLite-RTree)$' \
  -benchtime=4096x -benchmem -count=3 -cpu=4 -timeout=15m
```

## Earlier million-row measurements

The following historical comparisons used four distinct vector queries.
The current benchmark rotates 16 queries and generates a new corpus
from the same seed after sampling the queries.

### Ordered map results and frequent search terms

These [benchmarks](../benchmarks/large_retrieval_benchmark_test.go)
compare the engine at `f6a64af` with direct result columns for unpaged
single-key sorts and block pruning for exact FTS5 terms.

The scattered map fixture runs 8,192 prepared reads across 64 boxes.
The post-insert variant adds one point before timing and checks its ID
in the first box. Both queries order by ID. SQLite joins R*Tree hits
back to the original coordinates and rechecks the double-precision bounds.

| Viewport | tinySQL baseline | tinySQL | SQLite R*Tree |
| --- | ---: | ---: | ---: |
| Scattered, µs/query | 52.4 (51.6–64.9) | 52.1 (35.0–154.5) | 105.3 (103.6–520.4) |
| After insert, µs/query | 53.1 (53.0–76.6) | 29.7 (29.0–62.6) | 373.9 (109.8–838.2) |
| Scattered, Go B/query | 26,976 | 6,151 | 624 |
| After insert, Go B/query | 27,002 | 6,172 | 624 |

The clearest change is the 77% reduction in Go allocation volume across
both layouts. The driver can read the sorted columns without one map per
hit. The scattered table showed little change in median latency. Host
load varied sharply, particularly during the SQLite runs.

The text fixture rotates eight exact terms for 128 queries. Each term
matches 125,000 documents of varying lengths and frequencies. The ten
highest-ranked IDs are checked in order. Both engines prefer earlier
rows when scores tie. SQLite uses `ORDER BY rank, rowid LIMIT 10`, which
can cost more than ordering by rank alone. tinySQL bounds the best
possible BM25 score per block of 128 postings and skips blocks that
cannot improve the heap. This applies to unfiltered single terms.
Phrases, prefixes and filtered searches keep their own scoring paths.

| Term search | ms/query (range) | Go B/query |
| --- | ---: | ---: |
| tinySQL baseline | 2.812 (2.246–3.341) | 1,889 |
| tinySQL | 0.641 (0.541–0.847) | 1,888 |
| SQLite FTS5 | 235.473 (222.263–554.539) | 521 |

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(Scattered|Appended)Viewport$/(tinySQL|SQLite-RTree)$' \
  -benchtime=8192x -benchmem -count=3 -cpu=4 -timeout=15m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionTerm$' \
  -benchtime=128x -benchmem -count=3 -cpu=4 -timeout=15m
```

### Viewports after an insert and packed cosine scans

The baseline for these runs was `efbc8d0`. The scattered viewport test
below also ran with a new point inserted **after** index creation. The
first box then returns 65 IDs and the other 63 boxes still return 64.
Both engines index the new point before timing the 512 reads. These
numbers exclude insert and transaction costs.

| Workload | tinySQL baseline | tinySQL | SQLite R*Tree |
| --- | ---: | ---: | ---: |
| Scattered, µs/query | 40.2 (35.5–52.6) | 35.8 (33.0–225.6) | — |
| After insert, µs/query | 111.5 (106.5–142.5) | 67.1 (34.5–67.2) | 104.3 (102.2–155.3) |
| After insert, Go B/query | 27,002 | 27,002 | 624 |

The unmodified index showed high variance. After the insert the updated
index kept its second-axis ordering in all three runs. SQLite R*Tree
allocated less Go memory per query.

The same rounds included 16 exact top-ten searches over one million
64-dimensional BLOBs per run, using the cosine fixture described below.
The ARM64 decoder handles 16 coordinates at a time with NEON. Scoring
still uses the same float64 arithmetic. SQLite streamed BLOBs to a
single Go scorer without a vector extension.

| Engine and scoring | ms/query (range) | Go B/query |
| --- | ---: | ---: |
| tinySQL baseline, flat | 36.1 (35.0–78.7) | 8,850 |
| tinySQL, flat | 24.1 (20.2–53.0) | 8,870 |
| SQLite plus Go scan | 400.4 (347.3–492.2) | 280,001,451 |

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(Appended|Scattered)Viewport$/(tinySQL|SQLite-RTree)$' \
  -benchtime=512x -benchmem -count=3 -cpu=4 -timeout=15m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionCosine$' \
  -benchtime=16x -benchmem -count=3 -cpu=4 -timeout=15m
```

The following viewport and cosine tables cover the earlier change from
`0e943ad` to `efbc8d0`.

### Viewports

The [viewport benchmarks](../benchmarks/large_retrieval_benchmark_test.go)
load a shuffled 1,000 × 1,000 grid. The scattered variant moves each point
independently within its cell so few points share a latitude. Each run
visits 64 boxes eight times and checks all 64 IDs per box in ascending
order. tinySQL uses an index on `(lat, lon)`. SQLite R*Tree joins back by
rowid to check original coordinates after outward rounding. Build time
includes populating each spatial index from the loaded table.

| Layout and engine | µs/query (range) | Go B/query | Index build |
| --- | ---: | ---: | ---: |
| Grid, tinySQL baseline | 93.8 (93.2–105.5) | 26,976 | 0.294 s |
| Grid, tinySQL | 27.0 (26.0–46.2) | 26,976 | 0.400 s |
| Grid, SQLite R*Tree | 168.3 (95.7–235.5) | 624 | 10.19 s |
| Scattered, tinySQL baseline | 127.8 (114.2–157.3) | 26,975 | 0.315 s |
| Scattered, tinySQL | 32.4 (30.6–37.0) | 26,975 | 0.460 s |
| Scattered, SQLite R*Tree | 122.1 (91.3–157.2) | 624 | 12.03 s |

For bulk loads, create the index after loading the rows. Sorting disordered
pairs during the build can require 40 temporary bytes per row.

The current engine groups adjacent keys into bands once the live index
reaches 4,096 distinct pairs with consistent numeric types. A fresh build
groups up to 1,024 keys per band. Within a band, references to the keys
are sorted by the second coordinate. A query seeks the overlapping bands,
then searches the second coordinate within each one. On a 64-bit host a
fresh directory for a million keys uses about 8.1 MB before allocator
rounding, including spare slots and 56 bytes of metadata per band.

Inserts maintain the affected band and split it at 2,048 keys. Updating
an existing posting is visible through its node reference. Removing
a key can leave conservative bounds, and empty bands are discarded.
Spare capacity and the number of bands vary with writes. A transaction
that needs a private copy rebuilds the directory over its own nodes.
Mixed encodings use the general range walk. Reopened persisted entries
keep their existing read path until the index is materialized for writes.

### Exact cosine search

The [vector benchmark](../benchmarks/packed_vector_benchmark_test.go)
uses 64-dimensional little-endian float32 BLOBs, four queries and eight
searches per run. It checks all ten IDs and distances against scores
calculated from the original vectors at load time. Integer-valued
components make dot products and squared norms exact in float64.

| Engine and scoring | ms/query (range) | Go B/query |
| --- | ---: | ---: |
| tinySQL baseline, flat | 133.0 (125.2–174.2) | 512,008,162 |
| tinySQL, flat | 40.0 (37.6–40.4) | 8,994 |
| SQLite plus Go scan | 450.2 (354.8–821.0) | 280,001,388 |

The decoded column exceeds tinySQL's default 256 MiB cache budget.
Each flat-scan worker validates and widens [packed embeddings](blob-vector-performance.md#packed-embeddings)
into one reusable buffer. The SQLite configuration has no vector extension.
It streams every BLOB to a single Go scorer that keeps a bounded top ten.
This comparison includes that transfer and the difference in parallelism.
It makes no claim about ANN indexes, SQLite vector extensions or model inference.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillion(Scattered)?Viewport$/(tinySQL|SQLite-RTree)$' \
  -benchtime=512x -benchmem -count=3 -cpu=4 -timeout=15m
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionCosine$' \
  -benchtime=8x -benchmem -count=3 -cpu=4 -timeout=15m
```

### Earlier grid and phrase measurements

An earlier grid run with 64 queries per sample also measured an ordinary
SQLite B-tree on `(lat, lon)`. Its median was 1.595 ms/query with a
2.24 s build. The corresponding medians were 1.162 ms and 1.66 s for
tinySQL at `8a981f4`, 0.208 ms and 0.41 s at `0e943ad`, and 0.156 ms
and 14.06 s for SQLite R*Tree. Omit the sub-benchmark filter from the
viewport command to include SQLite B-tree in a new run.

The [phrase benchmark](../benchmarks/large_retrieval_benchmark_test.go)
used 64 different queries per run on the same host.

| Engine | ms/query (range) | Go B/query |
| --- | ---: | ---: |
| tinySQL at `8a981f4` | 349.006 (333.519–424.337) | 496,028,381 |
| tinySQL at `0e943ad` | 0.341 (0.301–0.501) | 27,772 |
| SQLite FTS5 | 13.980 (12.223–15.600) | 520 |

**Lexical retrieval.** Every chunk contains `trail`. Only one in 1,000
contains a given second word in a phrase such as `"trail marker7"`.
Scores tie by construction, so both engines return the first ten hits in
insertion order. tinySQL starts with the rarest exact word and checks
ordered token IDs. Multi-column searches verify positive matches against
each field to prevent phrases crossing boundaries. Expect a smaller gain
when every word is common. This measures `FTS5_SEARCH` only. Vector search,
hybrid fusion and model inference are outside the comparison.

```sh
go test ./benchmarks -run '^$' -bench '^BenchmarkMillionPhrase$' \
  -benchtime=64x -benchmem -count=3 -cpu=4 -timeout=15m
```

## Verify locally

```sh
go test ./internal/driver -run 'Test(SQLiteRetrievalMigration|FTS5Search|SearchPackedVectorBlob|SQLPreparedUpsertChain)'
go test ./internal/storage -run 'Test(NumericBox|NumericBands|BulkNumericPairs)'
go test ./internal/engine -run 'Test(DirectPackedScan|CompositePrimaryKey|FTS5|ViewportPrefersCompositeIndex|RetrievalViewportMetadata)'
go test ./internal/engine -run '^$' -bench 'Benchmark(FTS5Prefix|ViewportRangePlan|RetrievalViewportMetadata)$' -benchmem -count=3 -cpu=1
```
