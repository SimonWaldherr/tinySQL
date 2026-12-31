# Geospatial standards and profiles

tinySQL's geospatial APIs are designed around published encodings and
identifier rules, not around individual portals, vendors, or service URLs. A
dataset from a Bavarian authority, a German federal service, an INSPIRE node,
or a self-hosted pipeline follows the same code path when it uses the same
standard.

## Compatibility principles

1. **Preserve before converting.** Native CRS geometry stays native unless a
   caller requests and can perform an explicit reprojection. In particular,
   projected metre coordinates are never relabelled as GeoJSON longitude and
   latitude.
2. **Discover from standard metadata.** GeoPackage layers come from
   `gpkg_contents`, `gpkg_geometry_columns`, and `gpkg_spatial_ref_sys`; tile
   calculations use TileMatrix parameters rather than endpoint-specific
   presets.
3. **Keep identifiers portable.** CRS labels, OGC URNs, and OGC definition
   URIs normalize to one canonical identifier. Provider aliases do not become
   engine APIs.
4. **Make ambiguity explicit.** Multi-layer packages require a layer choice;
   unknown WMS 1.3 axis order can be supplied explicitly as `xy` or `yx`.
5. **Keep heavy capabilities optional.** The native reader scans finalized
   MBTiles and GeoPackage tables directly. SQLite views outside the supported
   MBTiles layouts require the [optional driver](dependencies.md#optional-sqlite-driver).
   Scalar GeoPackageBinary, CRS, WKB, WMS and TileMatrix functions remain
   dependency-free.

## Implemented standards

| Area | Standard/profile | tinySQL support |
| --- | --- | --- |
| Feature JSON | RFC 7946 GeoJSON | Import, export, validated `GEOMETRY`, predicates and editing |
| Simple features | OGC WKT/WKB and EWKT/EWKB interoperability | 2D, Z, M and ZM decoding; M is intentionally dropped when converting to GeoJSON |
| Portable GIS container | OGC GeoPackage 1.x | Catalog inspection, selected feature-layer import, GeoPackageBinary inspection, WKB extraction, WGS84-to-GeoJSON conversion |
| Map services | OGC WMS 1.1/1.3 | Version-aware BBOX formatting and CRS axis order |
| Tiled maps | OGC WMTS / Two Dimensional Tile Matrix Set | Scale/resolution helpers plus arbitrary top-left or bottom-left TileMatrix addressing |
| CRS identifiers | OGC definition URI and URN conventions, EPSG labels | Normalization, canonical URI, axis metadata and JSON description |
| European profiles | INSPIRE ETRS89-LAEA/LCC and north-east UTM variants | Recognized CRS identifiers and normative axis order (for example EPSG:3034, 3035, 3044, 3045) |
| German profiles | AdV/BKG ETRS89/DREF91, UTM and DHDN/Gauss-Krüger variants | Recognized east/north and north/east variants, including current DREF91/2016 identifiers |
| Virtual globes | OGC KML | Placemark, ExtendedData and common geometry import |
| Tile archives | MBTiles | Import/export, metadata, TMS/XYZ conversion and read-only artifacts |

Recognition of a CRS means identifier and axis-order interoperability. It does
not imply that `ST_TRANSFORM` implements that projection. The built-in
reprojection remains deliberately limited to EPSG:4326 and EPSG:3857; other
coordinate operations should use an explicit PROJ/GDAL step so datum grids and
accuracy metadata are not approximated invisibly.

## Inspecting features and measuring routes

`ST_GeometryType`, `ST_NPoints`, `ST_NumGeometries` and `ST_GeometryN` accept
a geometry or a GeoJSON Feature. A Feature with null geometry gives SQL
`NULL`. Point counts include all stored positions in nested collections,
holes and ring closures. Member counts and one-based indices refer to the
immediate children. A nonempty simple geometry has one member. Use
`GEO_GEOMETRY_TYPE` for names such as `LineString` and `ST_GeometryType` for
names such as `ST_LineString`.

The following query extracts the middle half of the second track, with the
bend and interpolated heights preserved. It returns
`LINESTRING Z(1 0 15,2 0 20,2 1 25)`.

```sql
SELECT ST_AsText(ST_LineSubstring(
    ST_GeometryN(ST_GeomFromText(
        'MULTILINESTRING Z((0 0 5,0 1 10),(0 0 10,2 0 20,2 2 30))'
    ), 2), 0.25, 0.75
)) AS middle;
```

- `ST_Length` adds great-circle segment lengths in metres, skipping gaps
  between parts of a MultiLineString. The other route functions operate on a
  single LineString. Use longitude and latitude in degrees for length fractions.
- `ST_ClosestPoint(line, point)` projects onto straight XY segments in the
  input coordinate plane. `ST_LineLocatePoint(line, point)` returns the
  corresponding fraction of the total length. Ties use the first occurrence.
  Split tracks at the antimeridian before projection.
- `ST_LineSubstring(line, start, end)` requires `0 <= start <= end <= 1`.
  Equal fractions produce a Point. At a repeated interior vertex the first
  matching height wins. A zero-length track returns its first Point and has
  location fraction zero.
- `ST_StartPoint`, `ST_EndPoint` and `ST_PointN` preserve Z. A negative point
  index counts from the end, so `-1` selects the last vertex. Both
  `ST_PointN` and `ST_GeometryN` return `NULL` for zero or an out-of-range
  index. `ST_IsClosed` compares XY only. New positions
  from projection and slicing interpolate Z when both endpoints have it.
  `ST_Z` returns SQL `NULL` for a 2D point. The existing
  `GEO_LINE_INTERPOLATE` and its aliases return 2D points.

See the [SQL examples](reference/functions.sql) for the corresponding
`GEO_*` names.

## GeoPackage geometry modes

`ImportOptions.GeoPackageGeometryMode` controls only the geometry column:

| Mode | Behavior |
| --- | --- |
| `auto` | Decode EPSG:4326 to GeoJSON; preserve every other CRS as GeoPackageBinary |
| `geojson` | Require EPSG:4326 and decode; reject other or unknown CRSs |
| `wkb` | Remove the GeoPackage header, retain native OGC WKB coordinates |
| `gpkg` / `native` | Preserve the complete GeoPackageBinary BLOB |

Use `InspectGeoPackage` before importing a multi-layer file. The selected
layer's standard catalog metadata is written to `<target>_metadata`, including
source layer, geometry type, SRS definition, bounds, timestamp and encoding
mode. SRS identifiers `0` and `-1` retain their GeoPackage meaning as
undefined geographic and Cartesian systems; neither is interpreted as WGS84.
For standard GeoPackageBinary rows, the importer rejects EWKB SRID flags and
checks that the decoded geometry is assignable to the catalog geometry type.
In tolerant mode invalid rows are reported and skipped. With
`StrictTypes: true` the import aborts immediately.

For large feature layers, `gpkg` and `wkb` validate standard coordinates
without allocating a second geometry tree. The `geojson` mode writes each
geometry directly into a JSON buffer during validation. All three paths
check nested geometry types, SRID flags, coordinate counts and finite
ordinates. Use `BatchSize` to bound the number of rows awaiting insertion.

To measure a native import of 4,096 points with 512-byte attributes, run
the following command. The optional driver generates the test archive
before timing starts.

```sh
scripts/with-sqlite.sh go test -tags=sqliteimport,sqlitecompare -run '^$' -bench '^BenchmarkNativeGeoPackageImport$' -benchmem ./internal/importer
```

## Priorities for further interoperability

The next additions should continue in standards order:

1. GML 3.2 Simple Features streaming as the common foundation for WFS 2.0,
   INSPIRE application schemas, XPlanGML and NAS/AAA exchange data.
2. ISO 19115/19139 and GeoDCAT-AP metadata extraction into a normalized source
   catalog with licence, lineage, temporal extent and quality fields.
3. OGC API - Features/Tiles/Maps landing-page and conformance parsing based on
   advertised links, without hard-coded hosts.
4. Cloud Optimized GeoTIFF window/overview metadata and coverage reads, while
   keeping raster rendering outside the SQL core.
5. Optional PROJ-backed coordinate operations with declared source/target CRS,
   grid availability and reported transformation accuracy.
