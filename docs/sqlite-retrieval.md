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

## Verify locally

```sh
go test ./internal/driver -run 'Test(SQLiteRetrievalMigration|FTS5Search|SearchPackedVectorBlob|SQLPreparedUpsertChain)'
go test ./internal/engine -run 'Test(CompositePrimaryKey|FTS5|ViewportPrefersCompositeIndex|RetrievalViewportMetadata)'
go test ./internal/engine -run '^$' -bench 'Benchmark(FTS5Prefix|ViewportRangePlan|RetrievalViewportMetadata)$' -benchmem -count=3 -cpu=1
```
