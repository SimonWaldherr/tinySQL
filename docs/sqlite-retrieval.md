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
statements and one untimed warm-up per case. The timed loop includes
parameter binding, scanning and checking the ordered results. Each table
reports the median of three run averages and their range. Go B/query
measures allocation volume during the query, excluding retained indexes.
It does not measure total process memory.

Apple M2 Max, Go 1.27.5, `GOMAXPROCS=4`, SQLite 3.54.1 via
`modernc.org/sqlite` v1.64.0. Each round ran the same fixtures on the
tinySQL baseline (`0e943ad`), the updated engine and SQLite in sequence.
Host load varied considerably. These numbers apply to the given data
distribution, index state and drivers.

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

For read-heavy maps, **load the rows before creating the index**.
Bulk builds with at least 4,096 distinct pairs of consistent numeric
types group up to 1,024 adjacent keys per band. Within a band, references
to the keys are sorted by the second coordinate. A query seeks the
overlapping bands, then searches the second coordinate within each one.
The extra work at build time buys faster reads. On a 64-bit host the
directory uses one pointer per distinct key and about 40 bytes per band,
roughly 8.04 MB for one million keys. Sorting disordered pairs can also
require 40 temporary bytes per row.

The directory is local to the live skip list. Adding or removing a
distinct key or renumbering rows drops it. The mutable index can still
skip runs of excluded longitudes at a fixed latitude. Mixed encodings
use the general range walk. Reopened persisted entries keep their
existing read path. Measure those cases separately for frequently
updated or disk-backed maps.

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
