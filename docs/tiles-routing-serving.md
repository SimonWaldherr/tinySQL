# Using tinySQL for tile serving and routing

## Supported scope

| Use case | Available now | Application/preprocessing work still required |
| --- | --- | --- |
| Tile server | `cmd/tinyTiles`: immutable artifacts, pooled readers, XYZ HTTP, TileJSON, revisioned TMS sync, ETags and a bounded payload cache | Generate styled raster/MVT tiles; configure the application's deployment |
| Routing engine | Directed/undirected weighted graphs, Dijkstra, validated A*, shortest-path steps, distances, distance matrices, reachable nodes and warm-up | Use the new `routing` package and `cmd/tinyroute` for OSM snapping, car/bicycle/foot profiles, turn restrictions and HTTP; see [OSM routing](osm-routing.md) |

A tile artifact contains rendering output, not a routable road network. Build
and version the route graph separately, ideally recording the same source
revision. tinyTiles does not become a routing server merely by loading a map.
The current routing graph is held in memory; there is no CH/MLD preprocessing
or validated country-scale navigation performance claim.

The OSM routing implementation and its supported scope are documented in
[OSM routing API](osm-routing.md). It computes fresh answers on every request.

## Read an existing MBTiles file

Default native builds read MBTiles directly in Go without a SQLite driver.
`tiles.OpenMBTiles` follows the on-disk B-trees with a lazy 4 MiB general
page cache and a size-dependent index cache for large normalized
archives. The reader locates columns by name and accepts extra columns,
descending keys, composite primary keys and `WITHOUT ROWID` tables.

- Flat `tiles` and `tiles_with_hash` store `zoom_level`, `tile_column`,
  `tile_row` and `tile_data`. A unique coordinate key enables indexed reads.
  A lookup without a usable key scans for matches and rejects duplicates.
- Normalized files store coordinates and `tile_id` in `map` and payloads
  in `images`. Bulk scans require an indexed image ID. The reader joins the
  tables directly, including archives that expose a standard `tiles` view.

The native reader accepts UTF-8 archives with standard page headers.
It limits each record to 32 MiB and preloads up to 4 MiB of metadata.
`importer.OpenMBTiles` restricts the rows copied into tinySQL with
`Zooms` and `MaxTiles`. Use `WithoutTileData` to keep sizes and hashes.
The importer hashes each tile while its bytes are available and can reuse
the payload buffer on the next row. Retained tiles always own their bytes.
`MBTILES_METADATA` reads metadata without visiting tile payloads.

The source archive is always read-only. To protect the imported `tiles` and
`tiles_metadata` tables as well, pass `ReadOnly: true` to `OpenMBTiles`.
This takes effect after loading both tables. Other tables stay writable
under the default database settings. See [table access](storage-guide.md#table-access)
for how to apply the same rules when reopening a saved database.

```go
_, err := importer.OpenMBTiles(ctx, db, "default", "region.mbtiles",
    &importer.OpenMBTilesOptions{
        Zooms: []int{0, 1, 2, 3, 4, 5},
        WithoutTileData: true,
        ReadOnly: true,
    })
if err != nil {
    return err
}
```

For a batch of XYZ requests, use a single query to share the archive reader
and its page cache across rows. The reader closes when the path changes or
the statement finishes. Close a streaming result promptly when stopping
early. Running the same prepared statement again opens the archive afresh.

```sql
SELECT z, x, y, MBTILES_TILE('region.mbtiles', z, x, y) AS tile_data
FROM requests;
```

For fast overview queries, use a unique coordinate key starting with
`zoom_level`. On `WITHOUT ROWID` tables the native reader seeks to each
requested range and skips unrelated subtrees. For a separate coordinate
index, the reader fetches matching rows in storage order. A constant stride
between successive row IDs (including descending IDs) needs only a few
integers. Irregular gaps trigger a sorted list. The index walk and table
lookups reuse one page buffer per tree level. The reader switches to a
sequential scan above 32,768 matches, or sooner on small files.
Keys starting with another column also use a sequential scan. Duplicate
or out-of-order zoom arguments leave result order unchanged.

`MBTILES_TILES` builds the SQL result directly from the archive and
materializes up to 200,000 matching tiles. Pass a zoom range to restrict
both the scan and the result size.

```sql
SELECT zoom_level, COUNT(*) AS tiles, SUM(tile_size) AS bytes
FROM MBTILES_TILES('region.mbtiles', 0, 5)
GROUP BY zoom_level ORDER BY zoom_level;
```

For other layouts, register the [optional SQLite driver](dependencies.md#optional-sqlite-driver)
and build with `-tags=sqliteimport`. `OpenNativeMBTiles` always selects
the built-in reader, including in comparison builds.

Open a finalized, checkpointed file and keep it unchanged until close. The
reader rejects a nonempty WAL or rollback journal. Share one native handle
across request goroutines. `Lookup`, `LookupXYZ` and `Metadata` can run
concurrently. `Close` waits for active lookups. The optional SQLite adapter
uses one connection per handle.

The native reader shares a read-only query plan and up to 4 MiB of general
page data per open archive. On a cache collision, a point lookup first reads
the new page into private scratch. A repeat miss for that page in the same
slot can promote it into the cache. This protects frequently reused pages
during scattered reads. Allow additional memory for each active lookup's
coordinate page, optional image page, overflow window and returned bytes.

For a normalized archive with an indexed `WITHOUT ROWID` coordinate table
and an integer rowid alias for the image ID, point lookups also share
decoded coordinate pages and internal image nodes. This cache starts at
16,384 archive pages and holds at most one page per 256 file pages, up to
24 MiB of page data plus bookkeeping. Entries fill on demand. A full
16-slot set replaces entries in rotation. Image leaves stay in the general
cache. Scans do not populate the additional index.

These point lookups read adjacent overflow pages in windows of up to
256 KiB. After a nonadjacent link, the reader follows the chain one page
at a time until adjacency resumes and limits subsequent windows to 64 KiB.
Other reads keep the 64 KiB limit. Fragmentation can increase read-ahead.
Pooled windows can outlive a lookup.

To measure the tradeoff, set `MBTILES_BENCH_PATH` to an absolute path
to a finalized archive matching that layout and run the following command
from the repository root.

```sh
go test ./internal/mbfile -run '^$' -bench '^BenchmarkPointIndex$' -benchtime=1x -benchmem
```

The `fresh` case opens a reader for every pass. The `reused` case reads
the batch once before timing and keeps the handle open across subsequent
passes. Both modes use the same deterministic
sample of up to 16,000 random coordinates and up to 16,000 entries at
zooms 5 through 10 in index order. The `general` control disables both the
extra cache and larger windows. The `reads/pass` and `bytes/pass` metrics
count file requests after opening. The OS may satisfy them from memory.

```go
reader, err := tiles.OpenMBTiles(ctx, path)
if err != nil {
    return err
}
defer reader.Close()
format, hasFormat, err := reader.Metadata(ctx, "format")
if err != nil {
    return err
}
data, found, err := reader.LookupXYZ(ctx, z, x, y)
```

Use `Lookup` for TMS keys. Only `LookupXYZ` flips the row. A missing tile
returns false and no error. Invalid coordinates and
missing or empty referenced images return errors. The caller owns the bytes.
Direct lookups check individual matches. For a validated artifact that can
be served without SQLite, use `tiles.ImportMBTiles`. Normalized imports
count and copy only images referenced by the map.

To compare every coordinate with the source's standard `tiles` relation and
benchmark repeated reads of a single tile, run from the module root

```sh
TINYSQL_MBTILES_FIXTURE=/path/to/region.mbtiles scripts/with-sqlite.sh go test -tags=sqliteimport ./tiles \
  -run '^TestMBTilesArchiveParity$' -bench '^BenchmarkMBTilesReuse$' -benchmem -count=1
```

The following benchmarks generate their own archives. `MBTilesZoom` reads
256 zoom-4 tiles from 1,049,857 records, measuring the native reader and
a prepared SQLite query through `database/sql`. Both return owned payloads.
`MBTilesHashScan` compares owned and borrowed PNG data while computing the
same SHA-256 hashes. Fixture creation and database opening are untimed.

```sh
cd benchmarks/sqlite
go test -run '^$' -bench '^BenchmarkMBTiles(Zoom|HashScan)$' -benchmem -count=3
```

### Measure secondary index memory

Run each reader in its own process to measure peak resident memory, including
the runtime and linked driver. The fixture has 10,506,496 tiles with 96-byte
payloads. Zoom 4 is contiguous in reverse order, zoom 6 has permuted keys
and zoom 7 occupies every 641st row in the main part of the archive.
The timer starts after one warm-up scan. Compare the counts, byte totals
and coordinate checksums across readers. For Linux, replace `time -l` with
`time -v` and read the maximum RSS in KiB. macOS reports bytes.

```sh
# From benchmarks/sqlite
dir=$(mktemp -d)
export MBTILES_BENCH_PATH="$dir/tiles.mbtiles" GOMAXPROCS=2
sqlite3 "$MBTILES_BENCH_PATH" < zoomrss/fixture.sql
go build -o "$dir/native" ./zoomrss
go build -tags sqlite -o "$dir/sqlite" ./zoomrss
for reader in native sqlite; do
  for zoom in 4 6 7; do
    case "$zoom" in
      4) n=3000 ;;
      6) n=150 ;;
      7) n=20 ;;
    esac
    /usr/bin/time -l "$dir/$reader" -zoom "$zoom" -n "$n" "$MBTILES_BENCH_PATH"
  done
done
go test -bench BenchmarkZoom -benchmem -benchtime=10x ./zoomrss
go test -tags sqlite -bench BenchmarkZoom -benchmem -benchtime=10x ./zoomrss
```

The Go benchmarks report cumulative heap allocation per scan. A page may
be reclaimed during a scan, so allocated bytes can exceed peak RSS.

On an Apple M2 Max with Go 1.27.5, the median of three fresh processes
per reader gave the following warm scan times and peak RSS. The SQLite
build uses a prepared statement through `database/sql` and the optional
Go SQLite driver. Both readers return owned bytes. This scan comparison
measured `758b67f` against `ff44513` with the same benchmark harness.

| Zoom | Tiles | Previous time / MiB | Native time / MiB | SQLite time / MiB |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 256 | 39.4 µs / 11.53 | 34.9 µs / 9.67 | 176.2 µs / 12.91 |
| 6 | 4,096 | 590 µs / 9.28 | 550 µs / 9.30 | 3,230 µs / 13.20 |
| 7 | 16,384 | 26.38 ms / 9.72 | 19.90 ms / 9.27 | 31.07 ms / 15.67 |

Zoom 7 allocated 1.52 MiB per scan, down from 72.30 MiB, versus 3.38 MiB
for SQLite. Zoom 6 roughly halved cumulative allocation while peak RSS
remained effectively unchanged. The small synthetic payloads emphasize
index traversal and page reuse. Large raster payloads can shift the cost
toward copying and overflow reads.

### Concurrent MBTiles queries

Use the fixture and binaries above. In point mode, `-n` is the total number
of queries across all workers. The warm-up visits each coordinate once.
The timed loop repeats the same permutation for all worker counts.
`-dedicated` opens one handle per worker. By default all workers share
one native reader or one SQLite statement with up to one connection per
worker. The second benchmark scans the complete zoom-4 overview in parallel.

```sh
export GOMAXPROCS=8
for reader in native sqlite; do
  for zoom in 4 7; do
    for workers in 1 8; do
      /usr/bin/time -l "$dir/$reader" -workers "$workers" -zoom "$zoom" -n 196608 "$MBTILES_BENCH_PATH"
    done
    /usr/bin/time -l "$dir/$reader" -workers 8 -dedicated -zoom "$zoom" -n 196608 "$MBTILES_BENCH_PATH"
  done
done
go test -bench BenchmarkParallelZoom -benchtime=500ms -count=3 ./zoomrss
go test -tags sqlite -bench BenchmarkParallelZoom -benchtime=500ms -count=3 ./zoomrss
```

On an Apple M2 Max with Go 1.27.5, the median of three alternating runs
gave the following point lookup rates and peak process RSS for the same
10,506,496-tile fixture. Each cell shows **queries/s and MiB**. The baseline
was `758b67f`. SQLite used the optional Go driver through `database/sql`.

| Reader | Workers | Zoom 4, cached | Zoom 7, scattered |
| --- | ---: | ---: | ---: |
| Previous native | 1 | 835,867 / 9.64 | 278,611 / 15.31 |
| Native | 1 | 804,246 / 9.69 | 373,596 / 15.22 |
| SQLite | 1 | 478,072 / 14.84 | 213,187 / 17.17 |
| Previous native, shared | 8 | 617,466 / 10.61 | 235,466 / 15.91 |
| Previous native, dedicated | 8 | 5,371,192 / 11.52 | 694,897 / 74.52 |
| Native, shared | 8 | 5,093,494 / 11.33 | 810,542 / 17.13 |
| SQLite, shared | 8 | 216,488 / 18.50 | 129,486 / 38.52 |
| SQLite, dedicated | 8 | 223,303 / 17.75 | 138,861 / 37.97 |

For scattered reads, sharing the native cache cut peak RSS by 77% compared
with eight previous dedicated handles. For the small cached overview, eight
previous dedicated handles were about 5% faster. These measurements include
the cost of returning an owned 96-byte payload. Disk-bound workloads and
large tiles can give different results.

For eight workers scanning all 256 zoom-4 tiles, aggregate throughput rose
from 45,710 to 59,916 scans/s. Go heap allocation fell from 45,330 to
24,972 bytes per scan. SQLite reached 2,853 scans/s at 56,055 bytes per
scan. These are aggregate rates derived from the median benchmark time
per operation. They do not measure individual request latency.

## Run the tile server

`cmd/tinyTiles` is a separate Go module within this workspace. From the tinySQL
repository root:

```sh
cd cmd/tinyTiles
go build -tags sqliteimport -o /tmp/tinytiles ./cmd/tinytiles
go build -o /tmp/tinytiles-server ./cmd/tinytiles-server
/tmp/tinytiles import source.mbtiles region.ttiles/
/tmp/tinytiles-server -artifact region.ttiles/ -dataset region \
  -addr 127.0.0.1:8080 -public-base http://127.0.0.1:8080 \
  -readers 4 -max-memory 16777216 -tile-cache 33554432
```

The importer needs `sqliteimport`; the serving binary does not. Point a map
client at `/tilejson.json`, whose tile URLs include the dataset revision.
`/tiles/{z}/{x}/{y}.mvt` is XYZ; `/sync/tiles/{revision}/{z}/{x}/{y}` is TMS.
The row is flipped exactly once at the XYZ boundary.

The standalone server's shared payload/checksum cache defaults to 32 MiB and
4096 entries. `-tile-cache 0` disables it. In the embeddable `server.Config`,
`TileCacheBytes: 0` is disabled; explicitly opt in to the desired budget.
The payload budget excludes map/LRU bookkeeping, which is bounded by the entry
cap. It is additional to each reader's page-cache budget and other process
memory. Large tiles exceeding the budget bypass the payload cache.

The cache is scoped to a Server and its immutable dataset revision; XYZ and
TMS hits reuse the same raw bytes and checksum. Repeated requests for an
absent coordinate share a cached miss and skip the reader pool. Misses count
toward the same entry cap as payloads. Tile ETags are issued only for
existing tiles. Restart/replace the Server
when publishing a new artifact. Do not modify an artifact being served.
Revisioned URLs get immutable HTTP caching, while bare XYZ URLs revalidate.
Requests naming an obsolete revision return 404. Cache hits do not avoid
network transfer unless the client's ETag permits a 304 response.

When admitting a tile requires eviction, the cache reuses the last evicted
LRU entry. On an Apple M2 Max with Go 1.27.4, both the byte-limited and
entry-limited benchmarks went from 128 bytes and two allocations per
insertion to zero. The benchmark supplies the payload and starts with a
full cache, so it measures the cache bookkeeping.

```sh
cd cmd/tinyTiles
GOMAXPROCS=1 go test ./server -run '^$' \
  -bench '^BenchmarkTileCacheEviction$' -benchmem -benchtime=250ms -count=5
```

## Optional directory for normalized tiles

For a validated normalized artifact, type-assert the result of
`tiles.OpenArtifact` to `tiles.IndexedReader` and call
`PrepareMBTiles(ctx, 4<<20)` once per reader before sharing the pool.
This keeps the normal publication audit, key validation and TMS semantics.
Flat artifacts use their existing single-index lookup. Readers remain
single-user. The directory accelerates both existence checks and tile reads.

For a separate `database/sql` projection, use `driver.MBTilesLookup` inside
`sql.Conn.Raw` on a `mode=paged_index&read_only=1` pool. The required column
order is `map(zoom_level INT, tile_column INT, tile_row INT, tile_id TEXT)`
and `images(tile_id TEXT, tile_data BLOB)`, with unique indexes on the
first three map columns and the first images column. Only use this path for
immutable published projections. It does not validate an archive manifest.
Transactions, mutable databases, active RBAC and unsupported schemas must
use ordinary queries. Handle `database/sql/driver.ErrSkip` by releasing
the connection and using those queries. Propagate other errors. A missing
tile returns `found=false` and successful reads transfer ownership of the bytes.
Never keep the physical connection outside the callback.

```go
// conn is a *sql.Conn. Optionally call PrepareMBTiles once at startup
// via the same Raw pattern. Lookup also works without a directory.
var data []byte
var found bool
err := conn.Raw(func(raw any) error {
    lookup, ok := raw.(driver.MBTilesLookup) // tinySQL/driver
    if !ok {
        return sqldriver.ErrSkip // database/sql/driver
    }
    var err error
    data, found, err = lookup.LookupMBTile(ctx, z, x, tmsY)
    return err
})
```

Preparation scans at most 1,048,576 ordered coordinates and resolves image
row IDs without fetching image data. The builder resolves temporary keys
in windows and resumes at the first unconsumed key. Adjacent runs of identical
images or consecutive row IDs share one span. Gaps in the scanned prefix are
known misses. Further coordinates
use the B-trees. The SQL pool shares one directory, while each physical
connection retains its own leaf cursors. The budget limits the logical
capacity of spans and temporary keys. Only spans (at most half the budget)
are retained. Allow extra space for growth during preparation, GC, the pager,
pinned leaves and responses. Cold read-only overflow reads may use a 128 KiB
scratch buffer per active read. The process retains up to four idle buffers.
The head is cached normally and each linked page still undergoes CRC checks.

For normalized database/sql projections the direct lookup also keeps one
image per physical connection if it covers the longest constant run and is
at most 1 KiB. It fills on demand, after the normal immutable, tenant and
access checks. Responses are independent copies. A run of distinct, sequential
image rows never qualifies. Benchmark with `go test ./internal/driver -run
'^TestMBTileWindows$' -bench '^BenchmarkMBTileDirectoryWindow$' -benchmem`.

### Directory lookup cost

The search keeps overlapping halves for odd widths. The next offset comes
from the high bit of the unsigned difference between two 61-bit positions.
This removes a hard-to-predict branch without allocating another index.
`TestDirectoryLowerBound` checks the result against a linear scan at zoom 30.

On an Apple M2 Max with Go 1.27.5, the median hit in six alternating runs
fell from 67.6 ns to 40.3 ns compared with `0f6b004`. Requests beyond the
indexed prefix took about 3.3 ns in both versions. These numbers measure
only the directory. Disk reads and HTTP handling have separate costs.

```sh
GOMAXPROCS=4 go test ./internal/tileindex -run TestDirectoryLowerBound \
  -bench BenchmarkDirectoryFind -benchmem -benchtime=200ms -count=6
```

### Streaming a private paged projection

For a custom normalized projection, start with a `tinysql.StorageConfig`
using `ModePagedIndex`, a new path below a private staging directory and
optionally `CompactIntegerRows: true`. Its `CreatePagedArtifact()` method
exclusively creates the directory. It uses the artifact builder's packed
pages and omits the write-ahead log. A failed build must be discarded.
Never use this writer for a live database.

Create each empty table with its unique indexes using `Put`, then call
`DiscardCachedTable` for that tenant and table before appending. Pass bounded
batches of typed rows to `AppendRowsFast`. Treat a false result, an error or
a failed `Close` as a failed build. Reopen read-only, verify coverage, metadata
and payloads against the input, then publish the whole directory atomically.
This creates an ordinary paged database. The separate `tiles.ImportTiles`
API handles manifests and publication for managed tile artifacts.

## Route over an explicit graph

This minimal directed example uses metres as edge weights:

```sql
CREATE TABLE roads (edge_id TEXT, source TEXT, target TEXT, cost FLOAT64);
INSERT INTO roads VALUES
  ('ab', 'A', 'B', 120000),
  ('bc', 'B', 'C', 120000),
  ('ac', 'A', 'C', 300000);
CREATE TABLE road_nodes (node_id TEXT, lat FLOAT64, lon FLOAT64);
INSERT INTO road_nodes VALUES ('A',0,0), ('B',0,1), ('C',0,2);

SELECT * FROM ROUTE_WARM('roads','source','target','cost','directed');
SELECT * FROM ROUTE_SHORTEST_PATH_ASTAR(
  'roads','source','target','cost',
  'road_nodes','node_id','lat','lon','A','C',1);
SELECT * FROM ROUTE_DISTANCE_MATRIX(
  'roads','source','target','cost','["A","B"]','["B","C"]');
SELECT * FROM ROUTE_REACHABLE('roads','source','target','cost','A',240000);
```

The A* scale is a lower bound on cost per metre. With travel time in seconds,
use a sound seconds-per-metre lower bound, not `1`. The implementation checks
it against edge costs and coordinates; `0` disables the heuristic. Directed
edges preserve one-way topology only when the input models it correctly.
Reachability returns nodes/costs, not an isochrone polygon.

Call `ROUTE_WARM` after ingestion/bulk changes, and execute a representative
A* query before admitting traffic to populate coordinate bindings. Keep the DB
open across requests, bind origin/destination parameters through the driver,
and use `ROUTE_DISTANCE_MATRIX` for shared-origin batches rather than one SQL
call per matrix cell. Graph/coordinate version changes invalidate the relevant
caches. Distance-only queries reuse a bounded pair cache; shortest paths still
run the search.

This optimization memoizes the goal heuristic per discovered node inside
query-private pooled scratch memory. Changed origins, goals, scales, graphs
and concurrent requests do not reuse another query's estimates. A* needs an
additional eight bytes per node in its scratch buffer; Dijkstra does not
allocate that buffer itself. Path reconstruction reverses its owned slice in
place instead of allocating a second path.

## Archive import and publication

Tile imports build a fresh database in a sibling temporary directory. They
flush dirty pages after each batch, writing adjacent pages in runs of up to
32. The builder syncs the completed database before validation. Mutable
paged-index databases use WAL-backed writes.

### WAL space during mutable table rebuilds

A full `SaveTable` rebuild appends increasing row IDs to a new B-tree.
Its builder writes each leaf to the WAL once, after filling the leaf and
setting its sibling links. Secondary indexes use the same path for strictly
increasing keys. Recovery applies the completed full-page images after the
transaction commits.
The pager also skips LRU rescans while every cached frame is dirty or pinned.

`BenchmarkPageBackendSaveTileTable` rebuilds and checkpoints a 1,536-row
BLOB table with a secondary index and a 4 MiB page cache. Five alternating
samples of three rebuilds against `9352616` on Apple M2 Max with Go 1.27.4
and one Go worker measured 44,497,414 → 19,230,214 WAL bytes just before
checkpoint. Both runs produced an 18,079,744-byte page file. Median time
was 664 → 247 ms, with 326–2,049 ms before and 238–439 ms after. The
file sizes were identical across the samples within each build.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkPageBackendSaveTileTable$' -benchmem -benchtime=3x -count=5
```

The regional regression uses 6,646 map rows and 11,465 image rows. It
checkpoints the initial rebuild, runs SQL UPDATE, DELETE and INSERT, then
reopens the database and verifies the remaining tiles byte for byte.

```sh
go test ./internal/engine -run '^TestPagedIndexRegionalMBTilesReplaceDeleteInsert$' -count=1
```

### WAL memory during crash recovery

The pager scans the valid WAL prefix for transaction outcomes and retains
offsets for page images newer than the checkpoint. It then reads the
latest committed version of each changed page in WAL order. Recovery
groups consecutive images into reads of at most 128 KiB and verifies their
checksums again before writing. The page buffers stay bounded as the log
grows. The replay metadata grows with the number of records and changed
pages.

`BenchmarkRecoverTileTable` measures reopening a file with 4,096 tile
images and a 51,233,623-byte WAL. Five alternating samples of two reopens
against `73ab5a0` on Apple M2 Max with Go 1.27.4 and one Go worker measured
52,520,720 → 1,706,336 allocated bytes and 25,039 → 103 allocations per
reopen. Median time fell from 403 to 193 ms. Times ranged from 397 to
3,453 ms before and 183 to 2,125 ms after.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkRecoverTileTable$' -benchmem -benchtime=2x -count=5
```

### Compact page images in new WAL files

New paged-index WAL files use version 2. A page image is stored as a Snappy
block when that saves at least 256 bytes. Otherwise the writer stores the
full page. The main database uses the same page format and page checksums.
WAL records cover the stored bytes with their own CRC. Recovery validates
the compressed blocks with one page buffer before writing any changes.
It then checks the CRC again after rereading each chosen frame and
reconstructs the page for writing.

The current reader accepts version 1 and version 2, and existing version-1
sidecars continue to use full pages. A writable open with an older tinySQL
binary rejects a version-2 sidecar at its header.

Five alternating samples of two operations on Apple M2 Max with Go 1.27.4
and one Go worker measured the following medians. The rebuild and recovery
benchmarks use their existing patterned fixtures against `9b21547`. The
random-data control rebuilds the same 1,536 rows with random BLOB bytes
using both WAL versions in the same build.

| Workload | WAL bytes before → after | Go B/op before → after |
| --- | ---: | ---: |
| Rebuild 1,536 tiles | 19,230,214 → 1,727,678 | 18,678,300 → 18,788,380 |
| Reopen a committed WAL with 4,096 tiles | 51,233,623 → 4,950,424 | 1,706,368 → 2,005,912 |
| Rebuild 1,536 tiles with random BLOBs | 19,230,214 → 13,748,456 | 18,678,380 → 18,713,836 |

Both rebuilds produced the same 18,079,744-byte database file in each
version. The random-data control also saves page padding. Median rebuild
time was 290 → 184 ms for patterned tiles and 261 → 160 ms for random
tiles. Reopen times varied from 2.25 to 4.55 s before and 0.29 to 1.03 s
after the change.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/storage/pager -run '^$' \
  -bench '^(BenchmarkPageBackendSave(TileTable|RandomTileTable)|BenchmarkRecoverTileTable)$' \
  -benchmem -benchtime=2x -count=5
```

### Archive validation

The manifest and checksum sidecar share the initial file digests. The
publication audit independently recomputes them from disk, verifies the
indexes and checks the logical digests. For conversion from normalized
MBTiles to a flat archive, the disk estimate counts the image bytes for
every coordinate that will store them.

A native source passed to `tiles.ImportTiles` can select
`tiles.SchemaNormalized` to share identical encoded payloads across
coordinates. The writer uses the hex SHA-256 digest of the bytes as the
image ID and verifies the bytes before it reuses an ID. It tracks new
images for one batch in memory and looks up earlier images in the
destination index. Preflight plans for one image per tile. The manifest
records the actual image count, and import progress counts written image
bytes once and written coordinates individually. The zero schema and
`SchemaAuto` use the flat layout.

`BenchmarkDirectTileArtifactLayout` imports and audits 2,048 tiles of
4,097 bytes in batches of 128. The shared fixture uses 32 distinct
payloads. The medians below use five four-import samples on Apple M2 Max
with Go 1.27.4 and one Go worker. Pager size excludes the manifest and
other small archive files.

| Payloads | Import time flat → normalized | Pager bytes flat → normalized | Go B/op flat → normalized |
| --- | ---: | ---: | ---: |
| Shared | 100.3 → 33.8 ms | 17,014,784 → 696,320 | 10,682,116 → 2,979,140 |
| Distinct | 110.0 → 119.1 ms | 17,014,784 → 17,530,880 | 10,682,076 → 13,290,516 |

```sh
GOMAXPROCS=1 go test -p 1 ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkDirectTileArtifactLayout$' -benchmem -benchtime=4x -count=5
```

The flat MBTiles converter uses the same content IDs when the destination
is normalized. The ordered source scan hashes the logical tiles in the
same order as a flat import. A normalized MBTiles source retains its
original image IDs. Preflight allows for one image per source coordinate.

`BenchmarkFlatMBTilesToNormalizedArtifact` uses the same two payload
distributions from a flat SQLite source with a coordinate primary key.
Five alternating three-import samples against `6e62b1e` on Apple M2 Max
with Go 1.27.4 and one Go worker include the complete publication audit.
The SQLite size control stores the same data in compact normalized
`WITHOUT ROWID` tables with eight-character image IDs.

| Payloads | Import time before → after | Go B/op before → after | Pager bytes before → after | SQLite bytes |
| --- | ---: | ---: | ---: | ---: |
| Shared | 77.8 → 45.6 ms | 22,090,461 → 13,032,325 | 17,252,352 → 696,320 | 204,800 |
| Distinct | 78.8 → 88.4 ms | 21,988,077 → 23,241,301 | 17,252,352 → 17,530,880 | 9,498,624 |

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -p 1 -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkFlatMBTilesToNormalizedArtifact$' -benchmem -benchtime=3x -count=5
```

For a flat MBTiles source whose BLOBs all fall between 4 and 5 KiB, preflight
selects 4 KiB pages. Each row in that band fits in one overflow page with
its final bytes in the leaf. The native importer makes the same choice
when its declared total and maximum establish one uniform size in the
band. The pager reads the page size from the existing superblock field.

Five alternating three-import samples against `1bd7802` used the same
fixture and command as above. The published archives passed the usual
checksums and logical audit.

| Payloads | Import time with 8 → 4 KiB pages | Go B/op | Pager bytes |
| --- | ---: | ---: | ---: |
| Shared | 44.4 → 44.4 ms | 13,032,168 → 12,761,216 | 696,320 → 544,768 |
| Distinct | 91.4 → 78.0 ms | 23,243,080 → 24,034,632 | 17,530,880 → 9,367,552 |

The compact SQLite files were 204,800 and 9,498,624 bytes, respectively.
The tinySQL numbers report only the pager file. The distinct import used
31,161 allocations with 4 KiB pages, up from 26,191 with 8 KiB pages.

On the 2,048-distinct-payload archive, fully warmed point reads took
2.13 → 2.19 µs and used 4,864 Go B/op and one allocation in both layouts.
The benchmark used two builds with automatic page selection enabled or
forced to the default, with five alternating 140 ms samples.

```sh
GOMAXPROCS=1 go test -p 1 ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkMediumTileArtifactPoint$' -benchmem -benchtime=140ms -count=5
```

The publisher syncs the archive files and, on Unix, the directories inside
the archive and its parent. When replacing an archive, it holds the previous
version at `<target>.rollback` until the new version is installed and synced.
The target path can be briefly absent between the two renames. An existing
rollback blocks replacement. After an interruption or an error reported
after installation, check which version is present and validate the rollback
before restoring it.

An immediate open in the importing process can reuse the audit if the file
identities, sizes and modification times still match. A separate serving
process runs its own first-open audit.

The audit checks the identity of the files it reads, including the pager
used for the logical checks. A reader pool reuses one audit and compares
each opened pager's file identity against that revision. A replacement
during startup can cause the open to fail before any reader is published.

After import has cached a valid audit, `BenchmarkDatasetOpenPool` opens and
closes a pool on the same artifact with 4,093 flat 900-byte tiles. Five
alternating 140 ms samples against `755bf10` on Apple M2 Max with Go 1.27.4
and one Go worker gave these medians.

| Pool size | Open and close | Go B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| One reader | 63.3 → 66.4 µs | 16,350 → 16,582 | 152 → 155 |
| Eight readers | 463.0 → 292.1 µs | 112,844 → 76,168 | 1,020 → 722 |

```sh
cd cmd/tinyTiles
GOMAXPROCS=1 go test . -run '^$' -bench '^BenchmarkDatasetOpenPool$' \
  -benchmem -benchtime=140ms -cpu=1 -count=5
```

When opening a paged file, the reader uses the stored page size to verify
the complete superblock and convert the cache's byte budget into frames.
The pager needs at least one frame at the stored size.

The import benchmark uses 4,096 synthetic tiles with mixed BLOB sizes. On an
Apple M2 Max with Go 1.27.4 and one Go worker, median import time over three
samples (five imports each) fell from 271 ms with individual page writes to
116 ms with grouped writes. The SQLite copy took 64 ms and produced a 13.1 MB
file. The tinySQL archive was 15.8 MB and included the publication audit.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesArtifactAgainstSQLite$' -benchmem -benchtime=5x -count=3
```

For a flat MBTiles table with an accessible SQLite row ID and no full index
starting with `zoom_level`, the importer sorts coordinates and row IDs, then
reads each BLOB by row ID. XY indexes and partial indexes do not provide the
start of a full ZXY scan. Tables with a usable index prefix or without an
accessible row ID use the ordered scan.

Three paired runs on the same host used a fresh benchmark process with one
iteration per dataset and engine. tinySQL times include archive validation
and publication. SQLite times include the transactional copy and index build.

| Tiles | tinySQL before | tinySQL after | SQLite copy |
| ---: | ---: | ---: | ---: |
| 4,096 | 175 ms | 93 ms | 52 ms |
| 32,768 | 1,026 ms | 507 ms | 751 ms |

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesArtifactAgainstSQLite(32K)?$' -benchmem -benchtime=1x
```

### Page cache during import

The private builder now keeps at most 8 MiB of clean page buffers after each
batch when the configured budget allows it. Smaller budgets still apply.
Dirty pages can temporarily exceed that target during the current batch.
The cap applies to imports. Published archives use the reader's configured
cache.

A separate process imported each variant from the same prebuilt,
32,768-tile SQLite database with a 512-row batch and a 64 MiB import budget.
The fixture contained mixed-size payloads in descending coordinate order.
Across five alternating samples on Apple M2 Max with Go 1.27.4 and one Go
worker, peak RSS fell from 151.2 to 87.5 MB for flat destinations and from
145.9 to 92.2 MB for normalized destinations. These measurements include
validation and publication. Import times varied between samples.

When its page cache is full, the private builder can clear and reuse the
clean, unpinned frame it would otherwise evict for a new allocation. A
pinned or dirty frame remains resident until it becomes eligible for eviction.

Five alternating single-import processes per version against `4556a8b`
on the same host used the flat mixed-payload fixture and included the audit
and publication. These are medians.

| Tiles | Go B/op | Allocations | Import time |
| ---: | ---: | ---: | ---: |
| 4,096 | 39,846,536 → 35,793,128 | 33,790 → 32,810 | 84.6 → 87.8 ms |
| 32,768 | 265,798,776 → 175,432,904 | 255,957 → 234,073 | 493.8 → 488.7 ms |

The archive size was the same in both variants. The 32,768-tile peak process
RSS was 64.7 → 63.9 MB, including SQLite fixture creation. The byte counts
in the table measure Go allocation traffic during import.

With an additional `(tile_column, tile_row)` index, a source-only scan of
4,096 tiles with 3,200-byte payloads fell from 293 to 17.5 ms. The full import
with mixed payload sizes fell from 304 to 154 ms, including the same audit
and publication. These are medians of three runs per version. The SQLite copy
control ranged from 87 to 294 ms, so the import measurements show the effect
of avoiding the BLOB sort on this fixture, with substantial I/O variation in
the cross-engine comparison.

The CLI also verified all 341 tiles and nine metadata entries after importing
an XY-indexed copy of the bundled demo MBTiles.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesArtifactWithXYIndexAgainstSQLite$' -benchmem -benchtime=3x -count=3
```

For normalized input with a tile-ID index on the images table and no complete
coordinate index on the map, the source query sorts coordinates and image IDs
before looking up the payloads. SQLite's temporary-buffer spill counter fell
from 20.8 MB to zero for 8,192 coordinates sharing 1,024 images. Both queries
read the same tile bytes in the same coordinate order.

Five alternating single-import processes per variant on the same host gave
these medians. Time includes archive validation and publication. Peak RSS
also includes fixture creation.

| Destination | Import time before → after | Peak RSS before → after |
| --- | ---: | ---: |
| Flat | 204 → 139 ms | 79.0 → 75.1 MB |
| Normalized | 149 → 82 ms | 39.0 → 34.9 MB |

With a complete map coordinate index, the importer uses the existing ordered
join. Indexed-map control imports were within about 4 ms of the baseline.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesNormalizedSourceImport$/^unindexed-map$/^normalized$' \
  -benchmem -benchtime=1x -count=1
```

The importer copies source-owned tile bytes into reusable batch chunks.
The retained payload buffer is capped at 1 MiB per payload batch. Larger
tiles and bytes beyond the buffer receive individual copies. The SQLite
source and the paged writer release their caches before artifact validation.

Compared with `72818e4`, median Go allocation volume fell from 424 to
365 MB per import of 32,768 mixed-size tiles. Median peak RSS fell from
175 to 157 MB across three fresh processes per version on an Apple M2 Max
running Go 1.27.4 with `GOMAXPROCS=1`. Peak RSS includes SQLite fixture
creation and archive validation. Import times varied across the runs.

Compile the benchmark once, then run a fresh process for each RSS sample
on macOS.

```sh
benchdir=$(mktemp -d)
scripts/with-sqlite.sh go test -c -tags sqliteimport -o "$benchdir/mbtiles.test" ./benchmarks
GOMAXPROCS=1 /usr/bin/time -l "$benchdir/mbtiles.test" -test.run '^$' \
  -test.bench '^BenchmarkMBTilesArtifactAgainstSQLite32K/tinySQL' \
  -test.benchmem -test.benchtime=1x
```

## Measured serving improvements

The first validation of a tile archive checks that each scanned table row has
a unique index entry pointing to that row. Adjacent keys can reuse a pinned
index leaf. The audit scans each table once, checks file checksums and logical digests,
and accepts tiles stored in arbitrary row order. Concurrent opens share a
successful audit per artifact path. Opens of different paths can proceed in
parallel, and readers can cancel while waiting for an audit.

For an archive of 8,192 900-byte tiles, the median full audit fell from
22.2 ms to 17.5 ms and from 19.83 MB to 10.63 MB of allocations. These are
five alternating runs for each version on an Apple M2 Max with Go 1.27.4
and `GOMAXPROCS=2`. The benchmark bypasses the process's validation cache,
uses warm filesystem reads, and excludes fixture creation and serving-reader
setup.

```sh
go test ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkValidateTileArtifact$' -benchmem -cpu=2
```

For a second 8,192-tile fixture, every fifth payload is 9,000 bytes and
spans overflow pages. The audit reuses its assembly and page-read buffers
within the scan. Four single-worker runs on the same host measured medians
of 53.7 ms and 51.2 MB allocated before the change, and 39.8 ms and 22.3 MB
after it. Point lookups still return caller-owned bytes.

```sh
GOMAXPROCS=1 go test ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkValidateTileArtifactOverflow$' -benchmem -benchtime=250ms -count=4
```

The normalized archive audit follows each map row to its image. It hashes
inline payloads while their pages are pinned and reuses bounded overflow
buffers and a single hash callback for the image lookups. With 8,192 mixed-size
tiles in a normalized archive, median Go allocation volume fell from 73.4 to
37.8 MB and allocations fell from 124,126 to 114,292 per audit across three
single-worker runs on the same host.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkValidateNormalizedMBTilesArtifact$' -benchmem -benchtime=3x -count=3
```

Import and validation reuse the 32-byte tile digest header across a scan.
On the 8,192-tile inline fixture, this reduced allocations from 46,458 to
38,267 and Go allocation volume from 10.07 to 9.80 MB per audit. These are
medians of three five-iteration runs with one Go worker on the same host.
Decoding stored integer coordinates as integers subsequently cut the
same audit to 13,972 allocations and 9.60 MB per run.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkValidateTileArtifact$' -benchmem -benchtime=5x -count=3
```

Large TMS rectangles seek through the stored `(z,x,y)` keys. Empty X columns
require no individual lookup. When the scan reaches a key outside the requested
Y interval, it seeks to the next possible match before decoding a table row or
reading the image BLOB. Flat and normalized artifacts both use this path.

The sparse-range benchmarks use 1,024 stored tiles across 32 columns at zoom
12. Each warm scan covers 4,096 columns, visits 64 tiles and checks the full
900-byte payload of each tile. SQLite runs the same scan against an MBTiles
table with a composite primary key and `WITHOUT ROWID`. Both timings exclude
fixture creation and reader setup.

Five local runs on an Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=2` gave
these medians for the range scan and ordered leaf packing changes.

| Reader | Time per scan | Allocated bytes per scan | Allocations per scan |
| --- | ---: | ---: | ---: |
| tinySQL before | 21.0 ms | 6,962,353 | 90,062 |
| tinySQL after | 65.8 µs | 73,267 | 444 |
| SQLite | 209.0 µs | 135,869 | 283 |

```sh
scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkSparseTileRange(SQLite)?$' -benchmem -cpu=2
```

The range reader now reuses a row slice and decodes integer coordinates
directly. Tile payloads still belong to the caller. On the same fixture,
three 250 ms runs with `GOMAXPROCS=1` reduced tinySQL from 444 to 251
allocations per scan. Medians were 45.0 µs and 68,292 B/op for tinySQL,
and 152.2 µs, 135,816 B/op and 283 allocations for SQLite.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkSparseTileRange(SQLite)?$' -benchmem -benchtime=250ms -count=3
```

The range reader keeps one table leaf pinned while its row locators stay on
that leaf. It checks the next slot first and seeks from the root when a
locator crosses leaf bounds. The index verification pass uses the same seek.

On the sparse fixture above, five alternating 250 ms samples against
`617e42b` with Go 1.27.4 and one Go worker gave a median of 45.4 → 37.9 µs.
Allocation volume stayed near 68.3 KB per scan. SQLite took 148.2 µs and
allocated 135.9 KB in the current runs.

For normalized point reads, the reader builds the image lookup key from the
text bytes in the pinned map row. Those bytes are copied into the key buffer
before the row is released. Returned tile bytes still belong to the caller.

The fixture has 4,096 coordinates and 512 shared images of 900 or 9,000
bytes. Both readers verify each tile against the same payload. SQLite uses
one prepared join over `WITHOUT ROWID` tables. Five alternating 200 ms
samples against `0936078` on Apple M2 Max with Go 1.27.4 and one Go worker
gave these medians.

| Reader | Time per lookup | B/op | Allocations per lookup |
| --- | ---: | ---: | ---: |
| tinySQL before | 1.67 µs | 2,157 | 4 |
| tinySQL after | 1.63 µs | 2,093 | 1 |
| SQLite | 7.61 µs | 5,401 | 28 |

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkNormalizedTilePoint$' -benchmem -benchtime=200ms -count=5
```

For range scans, the reader decodes coordinates in place and checks them
against the index key. It uses the stored image ID bytes to build the
normalized lookup key. Flat and normalized scans return owned tile bytes.

On the same fixture, each warm scan visits 128 tiles across 64 columns and
verifies their coordinates and payloads. Five alternating 160 ms samples
against `5f535c3` on the same host with one Go worker gave these medians.

| Scan | tinySQL time | tinySQL B/op | tinySQL allocs/op | SQLite time |
| --- | ---: | ---: | ---: | ---: |
| Inline | 145 → 134 µs | 140,054 → 131,705 | 514 → 129 | 648 µs |
| Mixed inline and overflow | 252 → 244 µs | 681,347 → 672,976 | 514 → 129 | 944 µs |

The flat sparse-range control fell from 251 to 126 allocations per scan.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkNormalizedTileRange|BenchmarkSparseTileRange)$' \
  -benchmem -benchtime=160ms -count=5
```

Normalized rectangles that use the ordered scan retain the image index
and table leaves between lookups. Adjacent image IDs can reuse those leaves.
Each result owns its payload, including when several coordinates refer to
the same image.

Five alternating 160 ms samples against `f191d91` with one Go worker gave
these medians for the same 128-tile windows.

| Window | tinySQL time | tinySQL Go B/op | SQLite time |
| --- | ---: | ---: | ---: |
| Inline | 133.2 → 102.8 µs | 131,519 → 131,903 | 664.9 µs |
| Mixed | 244.4 → 225.3 µs | 672,627 → 673,039 | 955.0 µs |

Both windows went from 129 to 135 allocations per scan. The flat sparse
range still used 66,108 B and 126 allocations, and the normalized point
lookup still used 2,093 B and one allocation.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkNormalizedTileRange|BenchmarkNormalizedTilePoint|BenchmarkSparseTileRange)$' \
  -benchmem -benchtime=160ms -count=5
```

Rectangles of three or more coordinate positions use the ordered scan, so
holes do not require individual lookups. A window of one or two positions
uses exact lookups. Normalized scans keep the image lookup state local to the
scan, and tile coordinates use the typed encoder for the same on-disk keys.

Five alternating 130 ms samples against `6bd6a4e` on an Apple M2 Max with
one Go worker measured the following warm scans. The flat fixture uses
900-byte tiles at zoom 12 with X and Y above 255. The normalized fixture
contains both inline and overflow images.

| Window | Median time | Go B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| Flat 1×1 | 0.63 → 0.61 µs | 1,040 → 1,024 | 3 → 1 |
| Flat 8×8 | 42.4 → 17.4 µs | 66,560 → 65,600 | 192 → 65 |
| Flat sparse 8×8 | 21.8 → 4.99 µs | 17,408 → 16,448 | 144 → 17 |
| Flat empty 8×8 | 12.0 → 0.24 µs | 1,024 → 64 | 128 → 1 |
| Normalized 2×1 | 2.37 → 2.34 µs | 2,048 → 2,048 | 2 → 2 |
| Normalized 8×8 | 89.6 → 37.6 µs | 133,178 → 133,208 | 64 → 65 |
| Normalized empty 8×8 | 11.4 → 0.30 µs | 0 → 64 | 0 → 1 |

The wide flat sparse control went from 126 to 65 allocations per scan and
from 31.6 to 32.5 µs. The 128-tile normalized controls dropped to 129 median
allocations per scan, from 135 for inline tiles and 136 for mixed tiles.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkSmall(Flat|Normalized)TileRange|BenchmarkSparseTileRange)$' \
  -benchmem -benchtime=130ms -count=5
```

The archive audit decodes coordinates and borrows image IDs and BLOBs
directly from stored rows. It checks row framing, exact index locators,
payload digests, and file checksums. Overflow rows use the scan's reusable
buffer.

Three alternating 140 ms samples against `369841f` on the same host with
one Go worker gave the following medians. `B/op` is Go allocation volume.

| Audit or first read | Time | B/op | Allocations |
| --- | ---: | ---: | ---: |
| Full normalized audit, 8,192 tiles | 36.44 → 34.69 ms | 25,196,956 → 24,336,563 | 71,926 → 14,575 |
| Full flat audit, 8,192 tiles | 11.21 → 10.99 ms | 9,603,940 → 9,407,208 | 13,968 → 5,775 |
| Open and read, uncached audit | 7.42 → 7.71 ms | 2,431,888 → 2,124,131 | 16,004 → 1,664 |
| Open and read, cached audit | 187 → 187 µs | 139,606 → 139,606 | 302 → 302 |
| SQLite immutable open and read | 92 µs | 24,754 | 88 |

The first-read benchmark uses warm filesystem reads on the normalized
4,096-coordinate fixture. It opens the reader, verifies the same 9,000-byte
tile and closes the reader on each iteration. SQLite's immutable open
skips the full archive audit that tinySQL performs on its first open.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkFirstNormalizedTileRead|BenchmarkValidateNormalizedMBTilesArtifact|BenchmarkValidateTileArtifact)$' \
  -benchmem -benchtime=140ms -count=3
```

When a normalized audit follows tile IDs to their images, it can reuse the
pinned index and image-table leaves for nearby keys. The reader releases both
pins when the audit returns. Catalog lookup decodes JSON on the borrowed page.
Read-only page maps start at up to 32 entries and grow to the configured
cache ceiling.

Five alternating 140 ms samples against `bcdcf97` gave these medians on
the same fixtures with one Go worker. Set `-count=5` in the command above
to reproduce the sample count.

| Audit or first read | Time | Go B/op | Allocations |
| --- | ---: | ---: | ---: |
| Full normalized audit | 35.90 → 32.79 ms | 24,337,458 → 24,372,259 | 14,580 → 14,589 |
| Full flat audit | 11.63 → 11.79 ms | 9,407,214 → 9,443,308 | 5,775 → 5,786 |
| Open and read, uncached audit | 7.96 → 6.10 ms | 2,124,131 → 2,085,522 | 1,664 → 1,665 |
| Open and read, cached audit | 197 → 192 µs | 139,606 → 130,230 | 302 → 299 |
| SQLite immutable open and read | 95 µs | 24,731 | 88 |

The longer scans grow their page maps as they read additional leaves.

After a successful audit, an unchanged archive can reuse the list of files
and directories it already inspected. On Linux and macOS, the validator
checks file identity, mode, size, modification time and filesystem change
time. It checks every recorded directory as well, including nested ones, so
added files trigger a fresh inventory. Platforms without observable
subsecond change times and larger directory trees use the full walk.

Five alternating 140 ms samples against `47bf522` on the same host measured
187 → 137 µs and 130,230 → 125,894 Go B/op for opening with a cached audit
and verifying the first tile. Allocation count fell from 299 to 272. The
uncached control stayed at 5.87 ms and still ran the full archive audit.
SQLite's immutable open and first read took 92 µs and 24,741 Go B/op in
the current runs.

After the inventory still matches, the reader can reuse the parsed manifest.
The audit cache only retains manifests of up to 16 KiB on disk. Public
manifest results remain independently mutable. Read-only opens check for a
missing file as part of opening it. The pager reuses common superblock read
buffers and applies the same page CRC without allocating a checksum writer.

Five alternating 140 ms samples against `0d8ff52` on the same host gave these
medians. The normalized fixture and first-tile parity check are the same as
above.

| Audit or first read | Time | Go B/op | Allocations |
| --- | ---: | ---: | ---: |
| Open and read, uncached audit | 6.19 → 6.23 ms | 2,084,722 → 2,065,491 | 1,658 → 1,423 |
| Open and read, cached audit | 146 → 95 µs | 125,894 → 110,363 | 272 → 196 |
| SQLite immutable open and read | 97 µs | 24,743 | 88 |

Read-only pagers share a reserve of up to 32 default-size page buffers
(256 KiB). Eviction and close return unpinned buffers to the reserve. Cold
read waiters reserve their pins before the loader publishes the frame, and
pages that cannot enter a full cache stay readable until their last unpin.
Physical index locators cache catalog roots and defer constructing a SQL
table schema until a caller requests it.

Five alternating 140 ms samples against `886a0bb` on the same host gave these
medians. The allocation counts measure Go allocations per operation and the
pagers reuse buffers across opens. The warm point and range timings stayed
within a few percent of their baselines.

| Audit or first read | Time | Go B/op | Allocations |
| --- | ---: | ---: | ---: |
| Open and read, uncached audit | 6.02 → 5.85 ms | 2,065,198 → 1,716,768 | 1,419 → 1,328 |
| Open and read, cached audit | 101 → 81 µs | 110,356 → 24,073 | 196 → 141 |
| SQLite immutable open and read | 93 µs | 24,488 | 87 |

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkFirstNormalizedTileRead|BenchmarkNormalizedTilePoint|BenchmarkNormalizedTileRange|BenchmarkValidateNormalizedMBTilesArtifact)$' \
  -benchmem -benchtime=140ms -count=5
```

### Read-ahead during the full archive audit

For files of at least 4 MiB, the audit can read nearby overflow pages into a
128 KiB window per scan after observing forward access. Overflow pages read
this way stay out of the pager cache. Revisits outside the window use the
ordinary cache, which handles multiple tile coordinates referring to one
image. The audit still checks the CRC of each page it consumes, validates
the overflow chain and index locators, and hashes the complete tile payloads.
Short reads fall back to individual page reads.

Five alternating 160 ms samples against `6cc3ebe` on Apple M2 Max with Go
1.27.4 and one Go worker gave these medians. Each full-audit fixture has
8,192 tiles. The first-read control has 4,096 coordinates and 512 images.

| Workload | Time | Go B/op | Allocations |
| --- | ---: | ---: | ---: |
| Normalized full audit | 32.09 → 31.75 ms | 24,093,108 → 10,505,184 | 11,705 → 5,183 |
| Flat full audit with overflow | 30.40 → 27.83 ms | 23,102,226 → 9,316,901 | 11,225 → 4,654 |
| Flat full audit with inline tiles | 12.02 → 12.21 ms | 9,166,311 → 9,166,372 | 4,642 → 4,644 |
| Open and read, uncached audit | 5.96 → 5.87 ms | 1,716,752 → 1,716,774 | 1,328 → 1,328 |
| Open and read, cached audit | 86.9 → 83.5 µs | 24,073 → 24,073 | 141 → 141 |

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkValidate(TileArtifact|TileArtifactOverflow|NormalizedMBTilesArtifact)|BenchmarkFirstNormalizedTileRead|BenchmarkNormalizedTilePoint)$' \
  -benchmem -benchtime=160ms -count=5
```

The sequential table scan also has its own 128 KiB window for nearby
B-tree leaves. Separating the windows keeps a leaf's borrowed row and key
valid while reading overflow pages. The scan follows the stored leaf links
and checks each leaf's CRC before decoding any rows. Unrelated or distant
leaves still use the pager cache.

On the same fixtures, five alternating samples of six audits against
`32f0e51` on Apple M2 Max with Go 1.27.4 and one Go worker measured these
medians. Each audit checks both the file hashes and the logical contents.

| Archive | Time before → after | Go B/op before → after | Allocations/op before → after |
| --- | ---: | ---: | ---: |
| Flat, inline tiles | 11.39 → 9.87 ms | 9,108,476 → 519,945 | 4,660 → 535 |
| Flat, mixed inline and overflow | 25.24 → 23.78 ms | 9,257,596 → 669,065 | 4,666 → 541 |
| Normalized, mixed inline and overflow | 30.99 → 30.59 ms | 10,171,230 → 9,846,037 | 5,066 → 4,850 |

With two Go workers, three alternating samples measured 11.66 → 9.95 ms
for flat inline, 15.76 → 14.15 ms for flat mixed and 20.55 → 20.90 ms for
normalized mixed. The normalized audit spends most of its page allocations
on the image lookups for each coordinate.

During a normalized audit of a page file of at least 4 MiB, image-row
lookups can also borrow nearby pages from a private 128 KiB read window.
It is separate from the window for overflow payloads, so both remain valid
while the current tile is hashed. Each page consumed from the window still
passes its CRC check. The audit uses normal pager reads for scattered pages.

On the 8,192-image mixed-size fixture, three interleaved samples of six
audits against `116c463` with one Go worker reduced the median Go allocation
volume from 9.84 to 7.19 MB per audit and allocations from 4,845 to 3,474.
Median audit times were 30.63 and 30.43 ms, respectively.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -p 1 -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^BenchmarkValidate(TileArtifact|TileArtifactOverflow|NormalizedMBTilesArtifact)$' \
  -benchmem -benchtime=6x -count=5
```

### Concurrent file and content checks

With at least two Go workers and a page file of at least 16 MiB, the audit
can hash the archive files while it checks the table records and indexes.
It accepts the result after both checks succeed and the page file still
matches its identity at the start of the audit. A checksum error cancels
the content check and takes precedence in the returned error. Smaller
archives and single-worker runs check the files first.

Five alternating 140 ms samples against `f43938e` on the same host measured
the following medians at `GOMAXPROCS=2`.

| Workload | Time | Go B/op |
| --- | ---: | ---: |
| Normalized full audit | 33.47 → 22.70 ms | 10,507,462 → 10,509,878 |
| Flat full audit with overflow | 27.22 → 16.59 ms | 9,325,249 → 9,329,151 |
| Flat full audit with inline tiles | 11.77 → 11.67 ms | 9,175,728 → 9,175,336 |
| Open and read, uncached audit | 6.06 → 6.06 ms | 1,722,273 → 1,721,216 |

With one Go worker, the two large audits measured 31.36 → 30.99 ms and
25.03 → 25.20 ms. Corruption tests cover mismatched tile digests with valid
file hashes, bad file hashes, cancellation and successful revalidation.

Each pass that hashes several files now reuses a single 32 KiB read buffer.
In five further alternating runs against `e507b1c` at `GOMAXPROCS=2`, the
uncached first read allocated 1,720,740 → 1,656,698 B/op at 6.10 → 6.15 ms.
The normalized full audit allocated 10,511,973 → 10,446,437 B/op at
23.00 → 22.61 ms. Import uses the same buffer size when writing the archive's
file hashes.

```sh
GOMAXPROCS=2 scripts/with-sqlite.sh go test -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^(BenchmarkValidate(TileArtifact|TileArtifactOverflow|NormalizedMBTilesArtifact)|BenchmarkFirstNormalizedTileRead)$' \
  -benchmem -benchtime=140ms -count=5
```

Ordered imports can leave a nearly full rightmost B-tree leaf intact when
starting a new one.
Importing the repository's `cmd/query_files_wasm/demo.mbtiles` (341 PNG tiles,
479,232 bytes) produced a 583,792-byte artifact, down from 870,512 bytes.
The tinyTiles CLI benchmark confirmed parity for all 341 tiles and all nine
metadata entries.

When building a streaming tile archive, table records with an encoded size
of up to half the usable leaf capacity can stay inline. When a rightmost
leaf fills, the next row starts a new leaf. Regular paged-index databases
use their default overflow policy. Published archives use the standard
page format and open with the usual read-only reader.

Inline packing reduced the complete demo artifact from 583,792 to 510,063
bytes, about 6.4% above the source MBTiles. A fresh import passed the tinyTiles
benchmark's byte-for-byte checks for all 341 tiles and all nine metadata
entries. The current reader also opened demo artifacts built before inline
packing.

For a tile record spanning multiple overflow pages, a short final chunk can
now fit in the leaf's overflow reference. The archive keeps at least one
overflow page and uses the same leaf footprint limit as its inline records.
Page checksums and the publication audit cover the complete payload.

The pager sets the overflow-tail feature flag only when it writes a packed
record. A reader that predates the flag rejects such an archive during open.
Current readers accept existing archives and both packed destination schemas.
The CLI verified all 1,024 tiles and two metadata entries in a compatibility
fixture imported by the old writer and by the new flat and normalized writers.

Matched tests against `7af5234` used an Apple M2 Max with Go 1.27.4 and one Go
worker. The following numbers include publication and validation.

| Tiles | tinySQL size before → after | SQLite size | tinySQL import time before → after |
| ---: | ---: | ---: | ---: |
| 4,096 | 15.81 → 12.41 MB | 13.14 MB | 95 → 81 ms |
| 32,768 | 125.22 → 97.89 MB | 104.97 MB | 555 → 507 ms |

The 4,096-tile runs had three samples of three imports. The 32,768-tile runs
had three fresh one-import samples per tinySQL variant and one SQLite copy.
Median peak process RSS rose from 52.5 to 55.5 MB for the smaller fixture and
from 154.9 to 159.8 MB for the larger fixture. These peaks include SQLite
fixture creation. Go allocation volume declined from 46.6 to 43.9 MB and
from 361.9 to 341.0 MB per import, respectively.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesArtifactAgainstSQLite(32K)?$' -benchmem -benchtime=1x
```

### Overflow writes during private archive builds

The private builder seals overflow pages as it encodes them and collects
consecutive pages in a 128 KiB write buffer. It writes the run when the
buffer fills, a page ID breaks the run, or the batch checkpoints. Each
checkpoint writes any pending run before flushing the page cache. A read
of a pending page gets a separate buffer so it can remain pinned across
the next write. The builder still uses the same overflow chains, page
checksums and final publication audit.

Five alternating samples of three imports against `b62ba23` on Apple M2
Max with Go 1.27.4 and one Go worker measured the following Go allocation
volume. Both import fixtures use 2,048 tiles of 4,097 bytes each.

| Fixture | Layout | Go B/op before → after | Allocations/op before → after |
| --- | --- | ---: | ---: |
| SQLite source, distinct payloads | Normalized | 24,035,080 → 16,459,709 | 31,171 → 27,554 |
| SQLite source, 32 shared payloads | Normalized | 12,761,616 → 12,834,864 | 15,060 → 15,122 |
| Native stream, distinct payloads | Flat | 11,005,269 → 2,718,514 | 10,843 → 6,892 |
| Native stream, distinct payloads | Normalized | 14,045,266 → 6,434,069 | 25,669 → 22,027 |

Page-file sizes were identical within each fixture. For the distinct
SQLite-source import, elapsed times ranged from 88 to 271 ms before the
change and from 96 to 218 ms after it. The inline-only native batch
control retained 2,669 allocations per import.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -p 1 -tags sqliteimport ./internal/tileartifact -run '^$' \
  -bench '^Benchmark(FlatMBTilesToNormalizedArtifact|DirectTileArtifactLayout|ImportTileArtifactBatch)$' \
  -benchmem -benchtime=3x -count=5
```

### Leaf reuse during ordered imports

During a private archive build, each compact row batch keeps the rightmost
table leaf pinned until it fills or the batch ends. A unique secondary index
uses the same path when its batch keys are strictly increasing and start above
the existing maximum. Other index batches use ordinary inserts. Unique keys are
checked before writing any rows or index entries. Each batch still checkpoints
the pager, and publication still checks the archive digest and indexes.

Five paired runs against `b99503c` on an Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=1` gave these medians. Each small sample imported the fixture five
times, and each large sample imported it once. The SQLite copy with index
creation was measured separately and skips tinySQL's full publication audit.

| Tiles | tinySQL time before → after | Go B/op before → after | Allocations/op before → after | SQLite copy |
| ---: | ---: | ---: | ---: | ---: |
| 4,096 | 73 → 78 ms | 27,415,652 → 26,716,796 | 28,429 → 22,769 | 28 ms |
| 32,768 | 459 → 427 ms | 150,948,408 → 145,336,280 | 209,170 → 165,021 | 278 ms |

The small run was faster in three of five pairs and the large run was faster
in all five. Both builds produced 12.41 MB and 97.89 MB archives, respectively.
Three paired runs of an 8,192-tile normalized source also allocated about
1.26 MB less per import for both output layouts, with or without a source map
index.

```sh
GOMAXPROCS=1 scripts/with-sqlite.sh go test -p 1 -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesArtifactAgainstSQLite$/tinySQL' -benchmem -benchtime=5x -count=5
GOMAXPROCS=1 scripts/with-sqlite.sh go test -p 1 -tags sqliteimport ./benchmarks -run '^$' \
  -bench '^BenchmarkMBTilesArtifactAgainstSQLite32K$/tinySQL' -benchmem -benchtime=1x -count=5
```

### Reusable tile payload buffers

Each import batch can reuse up to 2 MiB of payload storage, allocated on
demand in 64 KiB chunks. Individual payloads larger than 32 KiB and tiles
that arrive after the buffer fills still receive their own copies. A batch
reuses its chunks only after the pager finishes encoding the rows.

Five paired runs against `d5dfac1` on an Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=1` used batches of 512 tiles. Small samples imported three
archives each and large samples imported two. Peak RSS includes SQLite
fixture creation. Values are medians.

| Tiles | Go B/op before → after | Allocations/op before → after | Peak RSS before → after | Import time before → after |
| ---: | ---: | ---: | ---: | ---: |
| 4,096 | 26,757,882 → 24,060,090 | 22,853 → 21,812 | 42.8 → 43.9 MB | 78 → 74 ms |
| 32,768 | 145,178,664 → 116,163,256 | 164,696 → 161,618 | 60.5 → 61.8 MB | 473 → 482 ms |

Paired import times varied in both directions. Use the same benchmarks as
above with `-benchtime=3x` for 4,096 tiles and `-benchtime=2x` for 32,768.

For a read-only `paged_index` database, a prepared point lookup on a complete
unique key seeks directly to its row in the B-tree. This covers both steps
in a normalized MBTiles read, from `(zoom_level, tile_column, tile_row)` in
`map` to the BLOB for `tile_id` in `images`.

`BenchmarkReadOnlyPagedIndexMBTilesLikeTwoPointReadsWarm` reads 1 KiB tiles
from a 10,000-tile fixture through both prepared SQL statements. With the
pages warm, the median time per complete tile fell from 12.51 to 5.63 µs,
allocated bytes from 11,175 to 6,950, and allocations from 118 to 91.
These are three paired runs of 10,000 reads on an Apple M2 Max with
Go 1.27.4 and `GOMAXPROCS=2`, measured at the SQL driver.
Reusing the encoded key as both inclusive bounds of the cursor removed two
more allocations per tile (6,886 B/op, 89 allocs/op in five paired runs).

Local Apple M2 Max, Go 1.27.1, darwin/arm64; medians of three 700ms runs:

| Benchmark | Before / cache disabled | After / cache enabled |
| --- | ---: | ---: |
| A* core, 10,000-node four-neighbour grid, distance only | 2.748 ms | 1.998 ms |
| A* core, same grid, path included | 2.902 ms | 2.107 ms |
| Path result allocation | 17,104 bytes; 9 allocations | 12,240 bytes; 8 allocations |
| HTTP handler, repeated 36,000-byte tile | 60.461 µs | 2.279 µs |
| HTTP handler allocation | 41,985 bytes | 896 bytes |

Routing measurements bypass the pair-result cache. Tile measurements compare
cache disabled/enabled against the same warm artifact; the HTTP writer discards
the body and excludes network latency. Cold requests and workloads with little
tile reuse will not see the cache-hit speedup. Neither benchmark represents
real-world road routing or a deployment load test.

```sh
# Repository root
go test ./internal/engine -run '^$' -bench '^BenchmarkRouteServingAStar$' \
  -benchmem -benchtime=700ms -count=3
# Nested module
cd cmd/tinyTiles
go test ./server -run '^$' -bench '^BenchmarkTileServerCache$' \
  -benchmem -benchtime=700ms -count=3
```

Conditional tile requests use the artifact revision and coordinate for the
validator. On a match, the server checks that the tile exists before sending
`304`. The lookup skips assembling overflow BLOBs and hashing payloads.
With the HTTP cache enabled, the lookup can reuse a cached presence result.

Five alternating 130 ms samples against `40270a1` on an Apple M2 Max with
Go 1.27.4 and one Go worker used a warm flat artifact with a 36,000-byte
tile. The HTTP writer discards the body and excludes network latency.

| Request | Median time | Go B/op | Allocations/op |
| --- | ---: | ---: | ---: |
| XYZ 304, HTTP cache disabled | 21.29 → 1.05 µs | 41,913 → 744 | 15 → 11 |
| TMS 304, HTTP cache disabled | 20.66 → 1.63 µs | 42,055 → 880 | 17 → 12 |
| XYZ 304, HTTP cache enabled | 0.79 → 0.76 µs | 824 → 744 | 12 → 11 |
| TMS 304, HTTP cache enabled | 1.47 → 1.33 µs | 965 → 880 | 14 → 12 |

The unconditional XYZ GET with the HTTP cache disabled stayed at 21.3 µs.
The missing-XYZ control stayed within 12 ns and used 648 B/op in both versions.

```sh
cd cmd/tinyTiles
GOMAXPROCS=1 go test ./server -run '^$' \
  -bench '^(BenchmarkTileServer(Conditional|Cache|MissingTile)|BenchmarkTileCacheEviction)$' \
  -benchmem -benchtime=130ms -count=5
```

With the HTTP cache enabled, concurrent XYZ and TMS requests that resolve to
the same TMS tile can use one payload read and checksum. The cache tracks up to
4,096 pending keys for sharing. Reads for additional keys proceed independently.
An overlapping request can use the completed bytes even when the payload
exceeds the cache budget and cannot remain resident.

Five alternating 140 ms samples against `e2f310f` used batches of 16 requests
for 256 KiB tiles on Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=8`. The
HTTP cache budget was one byte to force misses between batches. The response
writer discarded the bodies and the benchmark excluded network time.

| Requests per batch | Median time | Go B/op per batch | Allocations/op |
| --- | ---: | ---: | ---: |
| 16 for the same coordinate | 0.673 → 0.171 ms | 4,352,573 → 288,571 | 335 → 286 |
| 16 for distinct coordinates | 0.457 → 0.464 ms | 4,442,417 → 4,445,285 | 375 → 377 |

The single-request cache hit, oversized tile, and missing-tile controls used
the same Go allocation counts and volumes in both versions.

```sh
cd cmd/tinyTiles
GOMAXPROCS=8 go test ./server -run '^$' \
  -bench '^BenchmarkTileServer(Burst|Cache|MissingTile)$' \
  -benchmem -benchtime=140ms -cpu=8 -count=5
```

The tinyTiles pool borrows the most recently returned reader first. Serial
requests reuse one hot page cache. A request waits for a notification only
when every reader is busy.

Five alternating 140 ms samples against `a2b8149` on an Apple M2 Max with
Go 1.27.4 used 4,093 flat 900-byte tiles. The serial setup reads the full
working set once per configured reader, then measures additional live Go
heap after GC. The parallel setup warms all eight caches before timing.

| Workload | Median time | Additional live Go heap |
| --- | ---: | ---: |
| Serial, one reader, `GOMAXPROCS=4` | 0.884 → 0.819 µs | 4.11 → 4.11 MiB |
| Serial, eight readers, `GOMAXPROCS=4` | 1.149 → 0.790 µs | 34.54 → 4.21 MiB |
| Four workers, eight readers | 0.536 → 0.407 µs | |
| Eight workers, eight readers | 1.036 → 0.751 µs | |
| Sixteen workers, eight readers | 2.436 → 1.113 µs | |

Each lookup still allocated one owned payload of 1,024 B in Go.

```sh
cd cmd/tinyTiles
GOMAXPROCS=8 go test . -run '^$' -bench '^BenchmarkDatasetReaderPool$' \
  -benchmem -benchtime=140ms -cpu=4,8 -count=5
```
