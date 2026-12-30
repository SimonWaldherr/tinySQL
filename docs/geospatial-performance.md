# Geospatial execution notes

This page records import and query optimizations for GIS operations. The
[geospatial standards guide](geospatial-standards.md) describes the supported
formats and coordinate systems.

## Route measurements and polygon indexing

The line decoder reads compact GeoJSON in either key order into a caller-owned
buffer. Tracks of up to 32 two-dimensional positions fit in that buffer.
Length, perimeter and interpolation reuse each interior vertex's latitude
cosine. The summation order stays the same. Longer tracks allocate storage
for their vertices and, when needed, segment lengths.

For plain Polygon and MultiPolygon text, `GEO_SEARCH` and `GEO_CENTROID`
accumulate bounding boxes and planar area moments while reading the
coordinates. The outer ring contributes positive area and holes subtract
area regardless of winding. Degenerate polygons retain the existing fallback
to the mean of stored positions. Unsupported layouts use the general decoder.

Median Go heap allocations over five alternating runs against `898b7f6`
on an Apple M2 Max with Go 1.27.5. The SQL scans cover 2,000 rows of
32-position lines or 16-edge polygons. Each cold index build covers 20,000
eight-edge polygons. Elapsed times varied with host load.

| Workload | Bytes/op before → after | Allocations/op before → after |
| --- | ---: | ---: |
| `GEO_LENGTH` | 3,649,289 → 704,980 | 12,006 → 6,003 |
| `GEO_LINE_INTERPOLATE` | 4,593,374 → 1,137,011 | 18,006 → 10,003 |
| `GEO_CENTROID` | 7,825,431 → 1,136,878 | 206,007 → 10,003 |
| Cold `GEO_SEARCH` build | 44,126,290 → 2,044,694 | 1,249,513 → 9,499 |

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' -benchmem -count=5 -benchtime=250ms \
  -bench '^(BenchmarkGeoSQL|BenchmarkGeoSearch)$/(GEO_LENGTH|GEO_LINE_INTERPOLATE|GEO_PERIMETER|GEO_CENTROID|cold-build)$'
```

## Feature imports and result projection

KML and Shapefile feed their parsed features to the common GeoJSON table
importer. Each geometry is encoded once, before the destination is created or
truncated. Type inference reads the parsed attributes directly. DBF fields
with invalid UTF-8 use the same replacement and key handling as JSON decoding.

Simple `GEO_SEARCH` column lists materialize only the requested source columns,
metadata and any additional `ORDER BY` keys. The grid and exact residual checks
still produce the hit list before projection. Joins, filters, computed
projections and ambiguous columns use the general materialization path.

Medians of five alternating runs on Apple M2 Max, Go 1.27.4, `GOMAXPROCS=1`.
The import fixture contains 4,096 KML placemarks. The viewport benchmark
selects IDs for 9,821 matches from a warm 20,000-point grid.

| Workload | Time/op before → after | Go B/op before → after | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| KML import | 34.76 → 20.22 ms | 25,743,830 → 15,288,510 | 469,888 → 309,815 |
| Warm `GEO_SEARCH` viewport | 3.91 → 2.97 ms | 6,882,180 → 6,805,255 | 48,865 → 39,294 |

```sh
GOMAXPROCS=1 go test -p 1 ./internal/importer -run '^$' \
  -bench '^BenchmarkImportKML$' -benchmem -benchtime=200ms -count=5
GOMAXPROCS=1 go test -p 1 ./internal/engine -run '^$' \
  -bench '^BenchmarkGeoSearchWarm$' -benchmem -benchtime=200ms -count=5
```

## Geometry predicates

Planar line/line, line/polygon, and polygon-boundary tests reject disjoint
axis-aligned bounds before comparing every segment pair. Segment tests make the
same cheap rejection before their orientation calculation. Touching bounds still
match; exact predicates remain authoritative; NaN/Inf bounds disable the
shortcut. Containment and polygon-hole behavior is unchanged.

Disjoint paths take O(n+m) bound work; overlapping bounds can still require
O(n×m) exact segment tests. No geodesic, antimeridian, or CRS semantics changed.
On Apple M2 Max with Go 1.27.1, two disjoint 1,000-segment ring boundaries
changed from 4.56–4.64 ms to about 2.35 µs, with zero allocations in both cases.
This is a predicate microbenchmark, not a spatial-SQL latency claim.

## Spatial candidate windows

`GEO_SEARCH` and spatial RAG filters share the same grid. On a point
layer each valid row occurs once. The builder counts the points per cell,
computes offsets and fills one array of row IDs in column order. A viewport
can then copy a single span per intersecting longitude column. The dimensions
of the grid depend on the point count, so widely separated clusters do not
require an array proportional to the distance between them.

On a 262,144-point layer the build allocated 18.23 MB, down from 26.85 MB
at `1ab3200`. The estimated cache charge fell from 21.47 to 18.22 MB.
Median process CPU time on an Apple M2 Max with one Go CPU fell from
63.85 to 44.45 ms for a build and from 215 to 52 ns for candidate selection
in a small window. These measurements cover three alternating runs per
build and exclude the exact geometry test and SQL projection. The Go
benchmark below reports elapsed time and allocation counts.

```sh
GOMAXPROCS=1 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkSpatialPointGrid$' -benchmem -count=3
```

For general geometries the engine looks up individual cells for small
windows and scans occupied cells for broad sparse windows.
Overflow geometries, deduplication, exact
residual predicates, and final row ordering are retained. Built indexes scan
their sorted occupied columns once a window covers more than 16 cells; the
sparse-map fallback uses the occupied-cell ratio only when those columns are
unavailable.

In a synthetic 128×128 grid with 128 occupied diagonal cells and one overflow
row, broad-window candidate selection changed from 105–107 µs to about 1.38 µs;
a small window remained about 64 ns. These measurements exclude index building,
exact distance checks, and SQL result materialization.

For a window covering the complete indexed extent, the candidate list is
sized from the number of valid geometries. A fully populated layer emits row
IDs directly in source order. On Apple M2 Max with Go 1.27.4 and
`GOMAXPROCS=2`, candidate selection for a complete 20,000-point layer fell
from 19.81 to 14.66 µs. For 100,000 rows with 5,000 valid points, allocated
bytes fell from 401,408 to 20,480 per selection. Both figures are medians of
five runs. The benchmarks time candidate selection with the index built.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkGeoGrid(Candidates|FullExtentSparse)$' \
  -benchtime=150ms -count=5 -benchmem
```

### Nearest features within a radius

```sql
SELECT name, _geo_distance_m
FROM GEO_SEARCH('pois', 'geometry', 'nearest', 11.575, 48.137, 5000, 20)
ORDER BY _geo_rank;
```

`nearest` ranks up to 20 geometries within an inclusive 5,000-meter
radius in this example. Distance is measured on a sphere to each point
or geometry centroid. Equal distances follow the source row order.
The spatial grid narrows the candidates and a bounded heap keeps the
closest matches, so result rows are built only for the winners.

For small limits on layers where each geometry occupies one cell, the
engine first tries a smaller circle based on the grid resolution and the
requested count. It accepts this result only if the circle contains enough
exact distance matches. All omitted points are then farther away. Sparse
areas fall back to the full requested radius.

`BenchmarkGeoSearchNearest` uses 20,000 points and requests the 20 closest
within 125 km. The warm query allocated 64 KB with `nearest` versus
7.16 MB for `radius` followed by `ORDER BY GEO_DISTANCE(...)` and `LIMIT`.
`BenchmarkGeoGridPointBuild` measures cold grid construction for the same
layer. Decoding compact GeoJSON points directly reduced allocation from
10.69 MB to 1.89 MB per build. Figures are medians of five runs on
an Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=2`.

Warm radius queries reuse the cosine of each indexed centroid's latitude.
`GEO_SEARCH` also qualifies its own result maps directly. In a follow-up
using the same nearest benchmark, allocations fell from 161 to 120 per
query and allocated bytes from 64,171 to 57,292. For a viewport returning
9,821 points, `BenchmarkGeoSearchWarm` fell from 10.26 to 6.88 MB per query.
The cold point build retained 7,701 allocations.

With the smaller initial circle, the same 125 km query went from 56,673
to 16,608 allocated bytes and from 340 to 21 µs per call. These are medians
of seven alternating runs on an M2 Max with Go 1.27.5, `-cpu=1` and
`-benchtime=500ms`. Timings varied with host load. The 10 km and
outside-layer controls retained their allocation counts.

### Cold grid builds from text columns

The spatial grid decodes compact GeoJSON points directly when `"type":"Point"`
appears before the coordinates, as well as in the sorted-key layout produced
by `GEOMETRY`. This also covers `TEXT` columns imported without geometry type
conversion. The general decoder handles point objects with additional members.

`BenchmarkGeoSearchTextGridCold` runs a bounding-box query that returns 1,066
of 20,000 text points and rebuilds the grid each time. Median latency fell from
5.79 to 2.43 ms and allocation from 11.44 to 2.64 MB per query. The regular
geometry point build varied by less than 1%. These are seven alternating runs
on Apple M2 Max with Go 1.27.4 and `GOMAXPROCS=2`.

```sh
GOMAXPROCS=2 go test ./internal/engine -run '^$' \
  -bench '^BenchmarkGeo(SearchTextGridCold|GridPointBuild)$' \
  -benchtime=220ms -count=7 -benchmem
```

For wider warm-query measurements and their limits, see
[retrieval performance](retrieval-performance.md). Reproduce the focused checks
with:

```sh
go test ./internal/engine -run '^Test.*(Geo|Spatial)' \
  -bench '^(BenchmarkDisjointRingBoundaries|BenchmarkSparseGridCandidates)$' -benchmem
```

Randomized differential tests compare optimized predicates with the original
orientation test; existing GIS relation tests cover crossings, containment,
holes, boundaries, and spatial-search ordering.

## GeoJSON decoding and encoding

Compact Point, LineString, Polygon and MultiPolygon inputs decode directly to
geometry values. Other ordinary JSON objects use a small generic decoder.
Escaped strings, invalid UTF-8 and unsupported forms retain the original
`encoding/json` path. Number parsing and output formatting preserve float64
rounding, negative zero and JSON error behavior. Differential tests, randomized
inputs and `FuzzFastJSONObject` check compatibility with the standard decoder.

Geometry output avoids reflection for coordinates and metadata, including
CRS axes (`[]string`) and GeoPackage version/SRID fields (`byte`/`int32`).
Unsupported values still use `json.Marshal`, including its base64 treatment of
BLOBs and rejection of NaN/Inf.

Local samples on Apple M2 Max, Go 1.27.1, darwin/arm64, GOMAXPROCS=12, three
150 ms runs compared against commit `2ecf4a1` using the same SQL benchmark:

| Full scan of 2,000 rows | Before | After | Allocs/op before → after |
| --- | ---: | ---: | ---: |
| GEO_LON | 2.77–2.89 ms | 0.63–0.67 ms | 38,007 → 6,005 |
| GEO_DISTANCE | 5.34–5.40 ms | 0.93–1.04 ms | ~70,008 → 6,005 |
| GEO_BUFFER (16 segments) | 15.77–15.91 ms | 9.87–10.23 ms | ~166,045 → ~90,007 |

CRS metadata encoding took about 320 ns and one allocation versus 1,030 ns and
13 allocations with `json.Marshal`; GeoPackage metadata took 482–599 ns and one
allocation versus 1,416–1,426 ns and 18 allocations. These are local samples,
not throughput guarantees; repeat on an idle machine for precise comparisons.

```sh
go test ./internal/engine -run '^$' \
  -bench 'BenchmarkGeoSQL/(GEO_LON|GEO_DISTANCE|GEO_BUFFER)$' \
  -benchtime=150ms -count=3 -benchmem
go test ./internal/engine -run '^$' -bench BenchmarkMarshalGeoMetadata \
  -benchtime=200ms -count=3 -benchmem
```

## Box queries on a composite index

`WHERE lat BETWEEN ? AND ? AND lon BETWEEN ? AND ?` on an index over `(lat, lon)`
walks the latitude band, and the longitude bounds are now applied to each entry's
key during that walk (`LookupSecondaryIndexRangeNext`). Only entries the residual
`WHERE` would reject anyway are skipped: an entry whose next component has another
type tag, is NULL or is shorter than a numeric component is always kept, bounds
use the same kind conversion and signed-zero normalization as the range column,
and the residual filter still runs on everything returned. Randomized tests
compare indexed and unindexed answers over NULLs, signed zeros, integers mixed
into float columns and integer or float bound spellings.

With 50,000 points and a 0.05° box (about 250 rows in the latitude band, 1.25
hits) `ViewportIndexed` went from 87 µs to 15 µs per query; SQLite with the same
two-column B-tree measured 46–48 µs in the same runs.

When the same latitude range can use either `(lat)` or `(lat, lon)`, the
planner prefers the composite index if it can check longitude. This also
applies after an equality prefix such as `(category, lat, lon)`. The scan
compares the sortable 64-bit payloads of numeric keys directly.

For a bulk build over two numeric columns, tinySQL sorts the two ordered
payloads, their type tags and the original row ID. It encodes each distinct
key once and allocates neighboring index nodes in blocks of up to 128.
Each posting list has its own capacity limit, so adding a duplicate cannot
overwrite the next key's row ID. Removing a node clears its links to other
blocks.

With 65,536 scattered points, building the index took 2,189 allocations
instead of 163,949 at `553ab40`. Allocated bytes fell from 12.64 to
11.58 MB. These are medians of three runs of six builds on an Apple M2 Max.
For the [million-point comparison with SQLite R*Tree](sqlite-retrieval.md#packed-vectors-and-coordinate-windows),
each viewport returns 64 sorted IDs. Small unpaged sorts keep up to 128
typed keys in a local buffer. Every range candidate still passes the SQL
coordinate checks.

```sh
go test ./internal/storage -run '^$' -bench '^BenchmarkBulkNumericPairs$' \
  -benchtime=6x -count=3 -benchmem -cpu=1
```

`BenchmarkViewportRangePlan` uses 50,000 synthetic points, 2,001 latitude
candidates and 12 matches. With both indexes present, query time fell from
87.0 to 29.3 µs and allocations fell from 65,568 to 5,400 bytes per query.
With only the composite index, time fell from 33.7 to 21.7 µs. These are
medians of three local runs on an Apple M2 Max under varying load.

```sh
go test ./internal/engine -run '^$' -bench '^BenchmarkViewportRangePlan$' \
  -benchtime=250ms -count=3 -benchmem -cpu=1
```

## Constant regions

`ST_WITHIN(pt, <region>)`, `ST_CONTAINS(<region>, pt)`, `ST_INTERSECTS`, `ST_AREA`
and `ST_PERIMETER` receive the region as an ordinary argument and used to decode
its GeoJSON for every row. The last eight large texts (160 bytes to 1 MiB) are
now kept with their parsed polygons and bounding boxes in a small lock-free cache;
a repeated string with the same backing storage is an O(1) hit; equal text
with different storage still requires a byte comparison. Point containment rejects points outside the
bounding box immediately. A second cache of decoded objects (256 bytes to 1 MiB)
with a memoized typed polygon serves the map-based functions (`ST_COVERS`,
`ST_TOUCHES`, `ST_EQUALS`, `ST_CLIP`, WKT). Cached values are shared and
read-only: `TestGeoObjectCacheIsNeverMutated` runs every registered geometry
function against cached values and compares them with a fresh decode. Functions
that edit geometry still decode their own copy.

Two thousand points against one constant region, Apple M2 Max, Go 1.27.1:

| Region vertices | `ST_WITHIN` | `ST_INTERSECTS` | `ST_COVERS` | `ST_TOUCHES` |
| ---: | ---: | ---: | ---: | ---: |
| 16 | 3.7 → 0.68 ms | 5.4 → 0.76 ms | 1.7 → 1.3 ms | 1.7 → 1.2 ms |
| 500 | 78 → 1.1 ms | 97 → 1.4 ms | 10.5 → 3.3 ms | 13.1 → 6.1 ms |
| 5,000 | 766 → 5.3 ms | 954 → 7.4 ms | 92 → 25 ms | 118 → 52 ms |

(`ST_COVERS` and `ST_TOUCHES` are compared with the state after the decode cache
and before the typed memo.) The 5,000-vertex `ST_INTERSECTS` case allocated 1.4 GB
and 40 million objects before and 0.74 MB afterwards.

## Direct paths for common conversions

Geometry text that holds only plain coordinates is processed in one pass without
building maps; anything else (extra members, escapes, non-ASCII, Features,
GeometryCollections, malformed input) takes the previous route, so results and
error messages are unchanged.

- `canonicalGeoJSON` -- every `INSERT` into a `GEOMETRY` column, `GEO_FROM_GEOJSON`,
  `CAST(... AS GEOMETRY)` and `GEO_AS_GEOJSON(geom)` -- copies a number verbatim
  when it is already its shortest round-trip form (at most 15 significant digits,
  no trailing zero, no exponent, not below 1e-6) and otherwise parses and formats it.
- `GEO_BBOX` and `GEO_ENVELOPE` scan the coordinates directly; the envelope text
  is written without a marshal/unmarshal round trip.
- `GEO_AS_WKT` writes WKT straight from the GeoJSON text, including the `Z` tag,
  zero-filled `z`, `EMPTY` and the `g`/`f` number rule.
- `ST_INTERSECTS`/`ST_DISJOINT` decode points, lines and polygons to typed values,
  and run the unchanged pairwise algorithms on them.

Each has a differential test against the previous implementation over random
documents (whitespace variants, exponents, trailing zeros, signed zeros, mixed
`z`, empty groups) plus a fuzz target (`FuzzCanonicalGeoJSON`, `FuzzFastJSONObject`).
Two thousand 17-vertex polygons, per full scan: `GEO_AS_GEOJSON` 28 → 2.8 ms,
`GEO_AS_WKT` 26 → 3.8 ms, `GEO_BBOX` 22 → 3.3 ms, `GEO_ENVELOPE` 27 → 3.5 ms,
`GEO_POLYGON_AREA` 21 → 4.0 ms, `ST_CONTAINS(poly, pt)` 24 → 3.8 ms, `GEO_LENGTH`
(32 vertices) 38 → 6.9 ms.

## Point queries against detailed regions

For repeated point queries against a cached region, tinySQL records the
latitude range of each group of 32 consecutive edges in rings of at least
128 edges. A point can skip groups outside its latitude. The remaining
edges use the usual crossing and boundary tests, including for holes.

`BenchmarkGeoSQLRegion` scans 2,000 points against one constant polygon.
With 5,000 vertices, the median times across five 100 ms runs were:

| SQL predicate | Before | After |
| --- | ---: | ---: |
| `ST_WITHIN` | 5.14 ms | 0.82 ms |
| `ST_INTERSECTS` | 12.66 ms | 6.13 ms |
| `ST_COVERS` | 25.79 ms | 1.72 ms |
| `ST_TOUCHES` | 52.83 ms | 7.77 ms |

Measurements used Go 1.27.4 on an Apple M2 Max with `GOMAXPROCS=2`. Each
prepared block uses 16 bytes, and geometries of short rings skip the index.
Storing the optional index once per geometry restored the original
per-polygon layout. In a follow-up benchmark of 2,000 distinct 16-edge
polygons, that saved 16 KB per `ST_CONTAINS(poly, pt)` scan.

Point and multipoint `ST_COVERS` now check the polygon directly and save
one allocation per row. `ST_TOUCHES` evaluates boundary contact once per
point. For the 5,000-vertex region, four paired runs measured another
drop from 7.96 to 7.53 ms for `ST_TOUCHES`.

With the Oberbayern feature from Karte.Bayern's
`data/boundaries/bayern-bezirke-simple.geojson` (revision `7166102b`), a
prepared `SELECT id FROM sample WHERE ST_WITHIN(pt, ?) ORDER BY id` went
from 3.64 to 1.03 ms, including reading all 422 IDs via `database/sql`.
This is the median of five paired runs of 100 queries after warming the
region. The 64 × 64 grid starts at (8.8, 47.1) and advances by 0.08771°
longitude and 0.05721° latitude. The IDs matched an independent ray-crossing
calculation.

## Spatial index build

The first pass of the `GEO_SEARCH` grid index (bounding box and centroid of every
row) runs on several goroutines from 4,096 rows. Rows are independent and write
only their own slots, and the union box is merged afterwards, so the index is
identical to the sequential build (tested bit for bit). A cold build over 20,000
polygons went from 33 ms to 11 ms on a 12-core machine; warm queries are unchanged.

```sh
go test ./internal/engine -run '^$' -bench 'BenchmarkGeoSQL|BenchmarkGeoSQLRegion|BenchmarkGeoSearch' -benchmem
go test ./internal/engine -run 'Fast|Canonical|BBox|WKT|GeoObjectCache|GeoPolygon|TypedIntersects|SpatialIndexParallel|RangeIndexNext'
go test ./internal/engine -run '^$' -fuzz FuzzCanonicalGeoJSON -fuzztime 30s
```

## Point expressions in table scans

Compiled point functions decode a fixed GeoJSON text literal once per
plan. Stored values and point parameters are read at execution time.
Distance, radius, bearing, coordinate access and bounding-box tests use
the same geometry routines as the interpreter. Invalid literals stay
on the interpreter path so skipped branches do not raise errors.

The [document scan benchmark](json-and-set-performance.md#reading-and-updating-json-paths)
evaluates each expression over 10,000 GeoJSON points stored as text.
`COUNT(expression)` consumes every non-NULL result, including false
predicates. These measurements cover scalar evaluation during a full
scan and exclude spatial index lookups. Preparing the evaluators adds
three to five allocations per query in these cases.

| Expression | Time before → after | Bytes/op before → after |
| --- | ---: | ---: |
| GEO_DISTANCE with a fixed point | 3.137 → 1.585 ms | 81,413 → 81,565 |
| ST_DWITHIN with a fixed point and radius | 3.124 → 1.478 ms | 1,414 → 1,569 |
| ST_X | 1.726 → 1.084 ms | 81,413 → 81,498 |
| GEO_WITHIN_BBOX with fixed bounds | 2.079 → 0.957 ms | 1,414 → 1,520 |
