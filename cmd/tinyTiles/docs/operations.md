# Operations and artifact lifecycle

## Build inputs and storage planning

`tinytiles import` treats MBTiles data as untrusted input. Before creating a
destination it opens the source read-only, detects its flat or normalized
shape, counts source rows, measures the largest tile blob and computes a
resource estimate.

```bash
tinytiles import \
  --batch 2048 \
  --max-memory $((256 * 1024 * 1024)) \
  --min-free $((8 * 1024 * 1024 * 1024)) \
  source.mbtiles dataset.ttiles/
```

The preflight line reports the source byte size, tiles, estimated output/working
disk, configured working set, free disk and batch size. An import aborts before
the first destination write when:

- the estimated working set exceeds `--max-memory`;
- available disk is below estimated output plus `--min-free`;
- source schema or metadata is invalid;
- the destination already exists without `--replace`.

Set `--min-free` to a real operational reserve. `--min-free 0` is useful only
for small test fixtures.

For a flat MBTiles source with repeated tile payloads, use
`tinytiles import --schema normalized source.mbtiles dataset.ttiles/`.
The archive stores one image per distinct byte sequence. The preflight
charges for one image per source coordinate, and the published manifest
gives the actual image count. Use the default `--schema auto` to retain
the source layout.

For a host that only validates or serves an existing artifact, `make
build-reader-cli` produces `tinytiles-reader` without SQLite. It retains only
the `validate`, `inspect`, `tile` and `scan` commands. Import, build and
benchmark require the SQLite-enabled CLI.

## Artifact publication and rollback

Import prepares the archive in a temporary sibling directory.

```text
parent/
  .tinysql-artifact-.../      ← import, page/index flush and full validation
  dataset.ttiles/             ← existing published artifact, if any
  dataset.ttiles.rollback/    ← previous artifact during replacement
```

The importer publishes the archive in this order.

1. Stream bounded batches into the temporary paged-index database.
2. Write index configuration, manifest and checksums.
3. Validate tables, unique keys, index completeness, data digests, checksums
   and required directories.
4. Write `COMPLETE` after validation, then sync the archive files and, on
   Unix, its directories.
5. Rename the temporary artifact into place and sync the parent directory
   on Unix.

Replacement first renames the old archive to `.rollback`, then installs the
new archive. The destination path is briefly absent between those renames.
If the installation rename fails, the importer attempts to restore the old
archive. It removes the rollback directory after installation and sync
succeed. An existing `.rollback` blocks replacement and is preserved for
recovery. After an interruption, inspect the destination and validate the
rollback before restoring it.

No reader should open a path without a valid `COMPLETE` marker. The reader
performs the same integrity checks on opening, so manually copied, partial or
corrupted directories fail closed.

## Reader process model

A `tiles.Reader` owns one read-only tinySQL pager handle behind the stable
public API. Share a pool of independent readers across request handlers rather
than one mutable handle. `tinytiles-server`'s `-readers` flag creates that
pool; choose it based on CPU, file descriptor and cache budget:

```bash
tinytiles-server \
  -artifact /srv/tiles/dach.ttiles \
  -dataset dach \
  -readers 8 -max-memory $((32 * 1024 * 1024)) \
  -public-base https://tiles.example
```

`-max-memory` is **per reader**, so eight readers at 32 MiB have a 256 MiB
cache-budget ceiling before process/runtime overhead. The pool reuses the
last returned reader first. Serial traffic warms one page cache. Overlapping
requests can borrow additional readers up to `-readers`.

Startup checks every opened pager against the same audited revision. If a
publication replaces the artifact while the pool is opening and a reader
would use a different page file, startup returns an error. A running pool
continues to serve the revision it opened.

Put authentication, TLS termination, rate limits, request timeouts,
observability and deployment policy in the surrounding application or proxy.
`-public-base` is strongly recommended behind a reverse proxy.

Tile and metadata endpoints support `If-None-Match` on GET and HEAD with a
single tag, a list of tags, or `*`. Matching uses weak comparison, so a client
can send the tag with a `W/` prefix. A match for an existing representation
returns an empty `304 Not Modified` response. Missing tiles keep their normal
responses (`204` for XYZ and `404` for TMS sync). [HTTP cache validators](https://www.rfc-editor.org/rfc/rfc9110.html#section-13.1.2)

A matching tile validator checks the TMS index and row locator before the
server sends `304`. Normalized artifacts also resolve the image locator.
The server skips loading tile bytes and computing a checksum on this path.
When the HTTP cache is enabled, a presence check can reuse a cached payload
or keep just the presence result within the same entry limit. A subsequent
request for the payload can fill that entry.

With the HTTP cache enabled, requests for the same tile can share an ongoing
payload read and checksum. Each request can cancel its own wait. If the
request that started the read is canceled, a remaining request can retry.

For the long-term boundary, SQL-driver policy and the separate routing decision,
see [tinySQL integration API](tinysql-api.md).

## Offline cache operations

The [offline synchronization protocol](offline-sync.md) is the canonical wire
and client-update contract. Operationally: keep `dataset` stable, mint a new
immutable `revision` for every change to tile bytes, media type, or raw encoding,
and set fetch/store size limits from the largest expected tile. Start rollouts
without `PrunePrevious`; a `PruneError` is cleanup debt after an already-active
revision, not a failed update. FileStore records are internal: move the whole
cache or resynchronize it, never edit its names or bytes.

## Recovery checklist

| Situation | Safe action |
|---|---|
| Import was interrupted | Validate the destination if present. If it is absent during replacement, check and validate `dataset.ttiles.rollback` before restoring it. Remove a leftover temporary build only after identifying the archive to keep. |
| `validate` fails | Do not serve the artifact. Rebuild into a fresh destination and compare source/digest information. |
| Replacement failed | Inspect `dataset.ttiles.rollback`; the importer attempts restoration automatically. Do not delete it until a known-good artifact is validated. |
| Offline sync failed | Keep using the active local revision. Retry the same manifest; valid inactive tiles are reused. |
| Browser storage quota failure | Surface the sync error, offer a smaller range or explicit old-revision cleanup, and retry. |
| Server revision changed | Resynchronize selected ranges; never rewrite bytes in an active local revision. |

## Observability

The CLI emits stable phase-oriented lines: `phase=generate`, `phase=import`,
`preflight`, `published` and elapsed time. Capture these together with input
hashes, artifact manifest, tinySQL version, generator version and resource
configuration. The sync library returns tile totals, downloads, cache reuses,
revision and optional prune error; record them in application metrics.

Useful service-level signals are reader-pool wait time, tile hit/miss/error
count, HTTP status by endpoint, sync duration, sync bytes, active revision,
cache quota errors and validation failures. Do not log raw tile payloads or
unbounded request URLs.
