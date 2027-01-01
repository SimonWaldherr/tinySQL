# Storage & Persistence Guide

Choose a storage mode based on durability, memory use, and access patterns.
Configure it with `tinysql.StorageConfig` or a `database/sql` DSN. See
[developer integration](developer-integration.md) for pooling and transactions.

## `database/sql` driver

```go
import (
    "context"
    "database/sql"

    _ "github.com/SimonWaldherr/tinySQL/driver"
)

func open() (*sql.DB, error) {
    return sql.Open("tinysql", "mem://?tenant=default")
}

func run(db *sql.DB) error {
    _, err := db.ExecContext(context.Background(), `CREATE TABLE t (id INT, name TEXT)`)
    return err
}
```

| DSN | Use |
|---|---|
| `mem://?tenant=default` | In-memory database |
| `file:/path/to/db.gob?tenant=default&mode=memory` | In-memory database with a GOB snapshot on close |
| `file:/path/to/dbdir?tenant=default&mode=json` | JSON table files |
| `file:/path/to/db.wal?tenant=default&mode=advanced_wal` | Row-level WAL with a separate `db.wal.checkpoint` file |

### Connection ownership and DSN validation

`tinysql` implements `database/sql/driver.DriverContext`. For a named DSN,
`sql.Open("tinysql", dsn)` creates a connector that opens one tinySQL database
on first use. All physical connections in that pool share the database.
Transactions, prepared statements, and cursors belong to their connection.
A second `sql.Open` with the same named DSN opens a separate instance.
Pass one `*sql.DB` to the components that should share the database.

Use `driver.OpenWithDB` to bind a pool to a database you already opened. The
caller owns that database and closes it after the pool. `driver.SetDefaultDB`
sets the legacy process-wide database for empty DSNs only. Named `mem://`
and `file:` DSNs open their own databases.

Use each DSN query option at most once. The driver URL-decodes values and
rejects unknown options and malformed values.

| Option | Accepted value | Meaning |
|---|---|---|
| `tenant` | non-empty string | Tenant/catalog namespace |
| `autosave` | `0/1`, `true/false`, `yes/no`, `on/off` | Legacy GOB snapshot persistence |
| `pool_readers`, `pool_writers` | non-negative integer | Driver admission limit (`0` = no driver limit) |
| `busy_timeout` | Go duration or integer milliseconds | Wait bound for the driver pool |
| `mode` | `memory`, `disk`, `json`, `index`, `hybrid`, `wal`, `advanced_wal`, `paged_index`, `sqlite` | Storage backend |
| `max_memory_bytes` | bytes, `KiB`/`MiB`/`GiB`, or decimal `KB`/`MB`/`GB` | Cache budget for `hybrid`, `index` and `paged_index` |
| `io_profile` | `auto` (when omitted), `default`, `hdd`, `ssd`, `nvme`, `network` | [Read-ahead and checkpoint writes](#storage-io-profiles) for `paged_index` |
| `read_only` | strict boolean | Reject mutations and persistence actions |
| `append_only` | strict boolean | Allow new tables and inserts, reject destructive writes. See [table access](#table-access). |
| `sync_on_mutate`, `compress_files` | strict boolean | Storage behaviour |
| `persist_debounce_ms` | non-negative integer milliseconds (`0` by default) | Coalesce driver-triggered persistence into a background sync. See [durability and recovery](#durability-and-recovery). |
| `skip_search_index_persistence` | strict boolean | Keep FTS/vector index images out of table files (`disk`/`json`/`hybrid`/`index`) |
| `row_block_files` | strict boolean | Write table files as independent CRC-checked row blocks (`disk`/`hybrid`/`index`, unencrypted) |
| `compact_integer_rows` | strict boolean | Use compact integer encoding in a new `paged_index` database |
| `checkpoint_every` | unsigned integer | WAL checkpoint cadence (transactions in `wal`; row-operation records in `advanced_wal`) |
| `checkpoint_interval` | non-negative Go duration | WAL checkpoint interval |
| `checkpoint_max_bytes` | size, or `-1` to disable | WAL size trigger |
| `wal_sync` | `full` (default) or `normal` | WAL commit flush strength; `normal` is ordinary fsync on every commit, not SQLite `synchronous=NORMAL` |

For a read-only open, specify both a backend and `read_only=1`, for example
`mode=disk&read_only=1`. The SQLite URI spellings `mode=ro`, `mode=rw`, and
`mode=rwc` are rejected.

## Durability and recovery

`advanced_wal` logs row operations and replays committed transactions from
the latest checkpoint on reopen. `wal` uses table changes and row deltas.
Both keep the working dataset in memory and use `wal_sync` to control the
commit flush. Use a separate [backup](#online-snapshots-and-backups) when you
need to retain an older state.

In an explicit `advanced_wal` transaction, a statement error after a row-log
write was attempted leaves the transaction rollback-only. Roll it back and
retry the complete transaction after resolving the error. A subsequent
`COMMIT` discards the pending changes and returns an error. An error before
row logging, such as an unknown table, leaves the transaction usable.

The `database/sql` driver normally waits for its persistence step before
returning from `Exec` or `Commit`. A positive `persist_debounce_ms` schedules
snapshot and table-file writes in the background. A crash before that sync
can lose acknowledged changes in those files. Closing the pool flushes any
pending sync. WAL commit flushes are governed by `wal_sync`.

## Storage modes

`StorageMode` selects where table data lives and how it is stored. Configure
access, commit flushes, checkpoint cadence, and compression through the
[backend settings](#orthogonal-settings-not-modes).

### Which mode should I use?

| Requirement | Starting point |
| --- | --- |
| Tests, temporary analytics, or a rebuildable cache | `memory` uses RAM. Persist a snapshot with `SaveToFile` or configure a `Path` to save on close. |
| A dataset that fits in RAM and needs crash recovery | `advanced_wal` replays committed row operations. Use `wal` to reopen databases written in that format. |
| Cold tables loaded on demand | `disk` stores one GOB file per table. `json` uses inspectable JSON files. |
| Keep a working set of tables in a bounded cache | Use `index` or `hybrid`. A cache miss can still decode a whole table. See [cache residency](#bounded-modeindexhybrid-residency). |
| Publish a read-mostly artifact larger than RAM | `paged_index` uses a page cache. See [indexed ranges and exact vector scans](memory-optimization.md#queries-larger-than-memory). |
| Open the data from SQLite tools | `sqlite` produces a SQLite database and requires the [optional driver](dependencies.md#optional-sqlite-driver). |

### Storage I/O profiles

When you open a `paged_index` database, tinySQL chooses an I/O profile
from the volume of the open data file. This follows symlinks and mount
points. The choice lasts until close. Reopening a database after moving it
lets tinySQL adapt to its new location.

Omit `io_profile` or use `io_profile=auto` to enable detection. Go callers
can leave `StorageConfig.IOProfile` or `driver.OpenConfig.IOProfile` at
its zero value, `tinysql.IOProfileAuto`. Check `db.BackendStats().IOProfile`
for the effective profile. `db.Config().IOProfile` retains the requested
setting. In the CLI shell, use `.stats`.

| Platform | Information used at open |
| --- | --- |
| Linux | Network filesystem type, block device, partition parent, rotational flag and NVMe transport in sysfs. Stacked devices require agreement among visible members. |
| macOS | The open file descriptor supplies the filesystem type via `fstatfs`. NFS, SMB, AFP and WebDAV use `network`. Local and unknown filesystems use `default`. |
| Windows | Remote protocol on the file handle, or the backing volume's storage bus and seek penalty. |

Opening a database never launches an external storage utility. On macOS,
select an explicit local device profile if you know the backing medium.

Unknown media, unavailable metadata and unsupported platforms use the fixed
`default` profile. A VM can report virtual device characteristics that
differ from the host. To bypass probing and keep the previous fixed windows,
choose `io_profile=default` or `tinysql.IOProfileDefault`. You can also
override detection for a known device. For example, use the following DSN
for a read-only dataset on a rotating drive.

```text
file:./corpus?mode=paged_index&read_only=1&max_memory_bytes=16MiB&io_profile=hdd
```

The corresponding device constants in Go are
`tinysql.IOProfileHDD`, `tinysql.IOProfileSSD`, `tinysql.IOProfileNVMe`
and `tinysql.IOProfileNetwork`.

| Profile | Suggested use | Initial read | Maximum read | Maximum checkpoint write |
| --- | --- | ---: | ---: | ---: |
| `default` | Fixed windows or unknown storage | 128 KiB | 128 KiB | 256 KiB |
| `hdd` | Rotating media with costly seeks | 128 KiB | 1 MiB | 1 MiB |
| `ssd` | Flash storage with frequent short scans | 64 KiB | 256 KiB | 256 KiB |
| `nvme` | Local high-throughput flash | 128 KiB | 512 KiB | 512 KiB |
| `network` | High request latency, such as a mounted read-only archive | 256 KiB | 1 MiB | 1 MiB |

The table describes sequential read-only scans and WAL-backed checkpoints
with 8 KiB pages and a sufficiently large cache. All four device profiles
cap each run at half the pager cache, rounded down to whole pages with a
one-page minimum. Read-ahead needs at least two pages. A scan can hold
separate leaf and overflow buffers outside the cache. Streams and batches
of nearby row IDs cap their leaf reads at 256 KiB.

After consuming at least three quarters of a run and advancing to its end,
the scan can double its read size up to the profile limit. A large jump
breaks the run. Scattered row IDs keep ordinary point reads. Larger windows
can save requests on a long scan but read unused pages when a query stops
early. Check both `BackendStats().ReadCalls` and `PageReads` before and
after a representative query. See the [request counts and benchmark](memory-optimization.md#measuring-storage-io).

Checkpoints write dirty pages in physical order, joining adjacent pages
without writing across clean gaps. `BackendStats().CheckpointWrites`
counts these data writes. Profiles preserve the file format, page checksums,
WAL protocol and sync points. The network profile only tunes request sizes.
It does not add multi-host writer coordination or alter filesystem durability.

### Pager crash recovery

The page-based pager replays the newest committed WAL image for each page,
chosen by its log sequence number (LSN). Aborted and uncommitted images and
images at or below the checkpoint watermark are ignored. Repeated updates to
one page therefore require only one recovery write and cannot overwrite the
latest committed version through unordered transaction iteration.

After reopening a checkpointed database, new WAL sequence numbers advance past
the persisted checkpoint even when the WAL is empty. This prevents later
recovery from skipping newly committed changes as if they were already
checkpointed. The file format is unchanged. This is the pager's WAL protocol;
the `wal` and `advanced_wal` storage modes have separate recovery paths.

The pager reads and writes the same Snappy page blocks in version 2 WAL files
using Go code built into tinySQL. Existing compressed logs can be reopened
directly.

Regression tests simulate commits followed by a crash without checkpointing,
including the sequence close, reopen, commit, crash, reopen:

```sh
go test ./internal/storage/pager -run TestRecovery -count=3
go test -race ./internal/storage/pager -run TestRecovery -count=3
```

### Free-list space during checkpoints

The pager keeps the existing free-list chain when the set of reusable pages
has not changed. Repeated checkpoints then append no free-list pages, even
after reopening the database. A changed set is written as a new chain so the
previous superblock can still address its old chain. Allocation continues to
reuse freed pages. Existing files use the same format, and their size on disk
stays at its current high-water mark until it needs to grow again.

With 8,192 free pages and no changes, the benchmark file used to grow by about
40 KiB per checkpoint over 100 checkpoints. It now adds zero bytes. The
benchmark uses the private-build pager to measure file growth without
including WAL sync times.

```sh
go test ./internal/storage/pager -run '^$' \
  -bench '^BenchmarkCheckpointWithFreePages$' -benchmem -benchtime=100x
```

### Compact integer rows in paged files

Set `StorageConfig.CompactIntegerRows` when creating a `ModePagedIndex`
database, or open a DSN such as
`file:./readings?mode=paged_index&compact_integer_rows=1`. The encoder uses
signed variable-length integers when the payload fits in one to seven bytes,
and eight-byte integers for the rest. The row decoder preserves signed
64-bit integers through scans, index reads, and table rewrites.

The superblock records the format. Reopen compact databases with the usual
options, including read-only mode. Older readers reject the compact format
at open. Legacy files retain their original format, and switching a legacy
database to the compact encoding requires copying its data into a new one.

With 8 KiB pages, a table of 32,768 rows containing a sequence, timestamp,
sensor ID, and signed measurement occupied 1,171,456 bytes instead of
1,875,968 bytes, a 37.6% reduction. The measurement covers the database
file. Savings depend on the share of small and medium integers in the rows.

```sh
go test ./internal/storage -run '^TestPagedIndexCompactIntegerFileSize$' -v
```

### Importing large coordinate tables

For a new file, define the unique index on the empty table and use
[the private paged writer](tiles-routing-serving.md#streaming-a-private-paged-projection).
For example, stream a `(z, x, y)` tile index in strips with increasing
`(z, x)`. The rows within one strip can arrive in any order. Keep batches
small enough for the keys, row values and payloads to fit in memory.

- `AppendRowsFast` resolves the indexed columns once per batch. A database
  keeps at most one idle key buffer, capped at the smaller of 512 KiB and
  one sixteenth of its memory budget. Larger batches use temporary space.
- Each unique index checks for duplicate keys before writing. Ordered keys
  need no permutation. Otherwise the writer sorts row positions, keeping
  payloads in input order. If the smallest key exceeds the previous maximum,
  the writer can fill leaves sequentially. Overlapping batches still check
  the existing tree for conflicts.
- During a private build, the pager writes completed pages in runs and
  reuses clean frames. Sealed overflow chains use a separate write buffer.
  These early writes are safe only for disposable builds. Publish after a
  successful close and validation. Ordinary WAL transactions retain their
  existing recovery rules.

For an already resident table, `CREATE UNIQUE INDEX` on at least three
integer columns and 4,096 or more rows builds the sorted entries directly
when every indexed value is an `int` or `int64`. Point and range reads use
these entries. The first index mutation builds the mutable skip list, so
allow for additional memory and latency on that write. For continuing
writes, consider creating the index before the load.

The Go implementation uses `atomic.Pointer` to lend the encoding buffer
to one append at a time. `slices.Grow` reserves capacity for the batch,
`clear` removes encoded values and slice references before reuse, and
`slices.SortFunc` orders positions by canonical key. Three-index slice
expressions cap each view at the end of its key or row ID, so appending
cannot overwrite the next entry.

#### Measuring imports and index builds

Medians of three runs in separate processes on an Apple M2 Max, macOS
arm64, Go 1.27.5, `GOMAXPROCS=2`, SQLite via `modernc.org/sqlite` v1.64.0.
The baseline is `730da89` with the same benchmark. The file tests measure
the two bulk-loading APIs end to end. Times varied under system load.
One ordered tinySQL build took 4.30 s, the other two took 214–215 ms.

| One million coordinates | Baseline time / peak RSS | tinySQL time / peak RSS | SQLite time / peak RSS |
|---|---:|---:|---:|
| File, no index | 127 ms / 31.3 MiB | 122 ms / 21.6 MiB | 313 ms / 31.4 MiB |
| File, ordered unique index | 249 ms / 32.1 MiB | 215 ms / 22.1 MiB | 635 ms / 31.8 MiB |
| File, shuffled strips, unique index | 1,162 ms / 32.9 MiB | 295 ms / 22.2 MiB | 1,013 ms / 31.4 MiB |

For eligible resident unique integer indexes, tinySQL checks whether
the product of the column ranges equals the row count. For a complete
grid, the column offsets give the sorted position directly. Each slot
holds one row ID. A collision fails the build as a duplicate key. The
index stores no per-row key and needs no comparison sort. A point lookup
uses the same arithmetic. This also works for negative coordinates.

When at least one quarter of the grid is occupied, missing cells use a
bitmap with one count per 64 cells. The count gives the number of row IDs
in preceding words. Counting the set bits below a cell within its word
gives its exact position in the sorted ID array. No comparison sort is
needed. Both grid layouts can use these positions to skip an OFFSET in
either direction for integer range pages. Snapshots share the arrays,
and the first indexed write builds a private mutable index.

Grids below 25% occupancy use offsets from each column minimum. Constant columns take
zero bits. The combined width selects an 8-, 16-, 32- or 64-bit unsigned
Go slice. Wider keys retain the canonical byte representation.

After 4,096 rows, individual inserts grow the row header array in two
steps per doubling. This reduces copying and the number of obsolete
arrays waiting for collection. Stopping just after a growth step can
leave up to 50% extra header capacity relative to the row count.
The cell storage itself is unchanged.

#### Resident index measurements

Both resident benchmarks load one million permuted coordinates using a
prepared single-row insert in one transaction. The dense case fills a
1,000 by 1,000 grid. The sparse case shifts alternate strips by 1,000
to leave half the grid empty. Each cell below is the median of three
fresh processes on the same host with the settings above. Load time
includes preparing the insert and committing. The index column times
`CREATE UNIQUE INDEX coords ON points(z,x,y)`.

The dense measurements compare the original sorted codes to direct
addressing. The sparse measurements are a later run comparing the
bitmap and lazy UPSERT preparation with the immediately preceding code.
Compare within each grid shape because the two runs use different builds.

| Grid | Engine | Load | Index | Load peak RSS | Overall peak RSS |
|---|---|---:|---:|---:|---:|
| Dense | tinySQL `e84f2c8` | 854.3 ms | 93.9 ms | 190.5 MiB | 190.7 MiB |
| Dense | tinySQL `4520079` | 842.4 ms | 15.4 ms | 168.1 MiB | 175.9 MiB |
| Dense | SQLite | 621.8 ms | 693.9 ms | 47.5 MiB | 71.5 MiB |
| Sparse | tinySQL `51ffff2` | 1,062 ms | 104.9 ms | 213.6 MiB | 213.9 MiB |
| Sparse | tinySQL with bitmap | 929.1 ms | 27.3 ms | 171.6 MiB | 179.8 MiB |
| Sparse | SQLite | 687.2 ms | 744.6 ms | 47.7 MiB | 72.1 MiB |

On arm64 the dense index needs an 8-byte row ID per point. At half
occupancy the bitmap and counts add about half a byte per row. In the
sparse run, index build allocations fell from 11.5 to 8.1 MiB and the
live Go heap after GC fell from 111.9 to 108.5 MiB. Ordinary INSERTs
now skip allocating UPSERT state, so the load improves before indexing
starts. Use RSS for cross-engine comparisons because the Go heap omits
SQLite's native allocations. SQLite loaded faster and used less RAM.

`BenchmarkGridPage` measures only the storage layer. It reads 20 row IDs
in descending order after skipping 90,000 of 100,000 matches on a
half-full grid. The median fell from 1.87 ms to 164 ns over three runs
with a reused output buffer. This excludes SQL parsing and row retrieval.

```sh
go test ./internal/storage -run '^$' -bench '^BenchmarkGridPage$' -benchmem -cpu=2 -benchtime=250ms -count=3
```

#### Reproducing the database benchmarks

The file benchmark builds a fresh database of one million rows with four
integer columns. Both engines have an 8 KiB page size and a 6 MiB page
cache ceiling. tinySQL streams batches of 1,000 through `AppendRowsFast`.
SQLite uses one transaction with a prepared 100-row insert, journaling
disabled for the disposable file and full synchronization at commit.
The timed interval includes opening, loading, maintaining the index and
closing. Each run then reopens the file and checks the row count and sample
indexed lookups. The shuffled case permutes `y` within each strip of 1,000
rows. It does not measure globally random updates.

Both resident benchmarks use `database/sql`. The benchmark timer covers
index creation. The separate `load-ms` metric covers the load.
Run each case in a fresh process because the operating system reports a
lifetime high-water mark. The optional SQLite driver is only needed for
the comparison.

```sh
scripts/with-sqlite.sh go test -tags sqlitecompare -c -o /tmp/gis-build ./benchmarks
export GOMAXPROCS=2
for engine in tinysql sqlite; do
  for input in plain ordered shuffled; do
    /tmp/gis-build -test.run '^$' -test.benchtime=1x -test.benchmem \
      -test.bench "^BenchmarkGISArtifactBuild$/^${input}$/^${engine}$"
  done
  for benchmark in BenchmarkGISResidentIndex BenchmarkGISResidentSparseIndex; do
    /tmp/gis-build -test.run '^$' -test.benchtime=1x -test.benchmem \
      -test.bench "^${benchmark}$/^${engine}$"
  done
done
```

### Online snapshots and backups

`SaveToFile`, `SaveToWriter`, and `SaveToBytes` capture tables and catalog as
one detached image. The database read lock is held only while copying that
image; GOB encoding, optional gzip compression, filesystem flushes, and a slow
`io.Writer` run after the lock is released. `SaveToFile` writes a unique
temporary sibling, fsyncs it, renames it over the destination, and syncs the
directory, so concurrent backup calls cannot share a partial temporary file.

For a database with an attached WAL, checkpoint through the WAL manager
when writing its own checkpoint path. This records the replay
watermark together with the snapshot. `SaveToFile` remains suitable for a
separate backup destination.

For in-memory backups, `SaveToBytes` writes directly into the destination
buffer. `LoadFromBytes` probes the format on the input slice. These paths
avoid separate 64 KiB write and read buffers. On a 100-row table,
`BenchmarkSnapshotBytesRoundTrip` fell from 254 to 129 KB allocated per
save and restore. Runtime was similar at 273 and 268 µs.

Backends without a separate table pool also skip the duplicate lookup
when `DB.Sync` scans the resident tables. With 1,000 unchanged tables,
`BenchmarkSyncCleanDirectory` went from 132 KB to zero allocations per
scan. This benchmark isolates the directory scan and excludes disk I/O.
Both figures are medians of five paired runs on an M2 Max with Go 1.27.5.

```sh
GOMAXPROCS=1 go test ./internal/storage -run '^$' -benchmem -count=5 \
  -bench '^Benchmark(SnapshotBytesRoundTrip|SyncCleanDirectory)$' -benchtime=200ms
```

#### Compact GOB snapshots

For `memory`, `wal`, and `advanced_wal`, use
`tinysql.SaveCompactToFile(db, "backup.gob")` or run
`.save backup.gob --compact` in the tinySQL REPL. The snapshot stores
homogeneous columns as typed GOB slices in bounded row blocks. Blocks with
mixed or custom values use ordinary GOB rows. The snapshot carries all
resident tables, their persisted indexes and the catalog.

The reader detects the format on open. Files already saved as compact
snapshots retain that format on later file saves and checkpoints. Use a
reader with compact snapshot support to reopen them. A `.gob.gz` destination
also applies gzip compression.

For large tables, the writer reuses typed column buffers across blocks. The
loader builds each table's row directory from decoded blocks once the row
count has been verified. See [large-table benchmarks](./cpu-storage-mode-performance.md#large-tables-and-database-snapshots)
for the measured cost of loading and saving.

In a test with 32,768 readings containing integer IDs and timestamps,
nullable labels, and booleans, the compact GOB file shrank from 1,601,022
to 501,012 bytes (68.7%). With gzip, it shrank from 189,015 to 161,936 bytes
(14.3%). Results depend on the column types and values.

```sh
go test ./internal/storage -run '^TestCompactSnapshotSizeAndRoundTrip$' -v
```

### Reference table

| Mode | String | RAM usage | Crash durability | Best for | Main tradeoff |
|---|---|---|---|---|---|
| `ModeMemory` | `memory` | Whole dataset | Latest saved snapshot, if any | Analytics, tests, caches, short-lived processes | A crash loses writes since the last snapshot |
| `ModeAdvancedWAL` | `advanced_wal` | Whole dataset | Row-level commit log and periodic checkpoints | Crash recovery for a resident dataset | Row-log encoding and a commit flush |
| `ModeWAL` | `wal` | Whole dataset | Table changes or row deltas with periodic checkpoints | Existing basic WAL databases | Some mutations log a full table image |
| `ModeDisk` | `disk` | Tables loaded on demand | One durable GOB file per table | Minimizing idle RAM, simplicity | Whole table decoded on every cold access |
| `ModeJSON` | `json` | Tables loaded on demand | One durable JSON file per table | Inspectable table files | Larger files and string serialization for some types |
| `ModeIndex` | `index` | Schema and bounded table cache | One durable file per table | Many tables with a small hot subset | A cold access can decode an entire table |
| `ModeHybrid` | `hybrid` | Bounded (`max_memory_bytes`) | One durable file per table | Mixed/unpredictable workloads bigger than you want fully resident | LRU eviction — a working set that thrashes the budget re-decodes often |
| `ModePagedIndex` | `paged_index` | Bounded page cache | Durable paged files | Read-mostly data far larger than RAM, including tile artifacts | Indexed seeks, eligible numeric ranges and flat vector scans avoid loading the full table |
| `ModeSQLite` | `sqlite` | Tables loaded on demand | Durable `.sqlite` file | Interop with other SQLite tooling | Requires the SQLite driver and stores some types as JSON text |

See [storage-mode benchmarks](./cpu-storage-mode-performance.md#snapshot-reopen-and-cache-admission)
for measured snapshot, reopen, and cache-miss costs.

### Orthogonal settings (not modes)

These apply *within* whichever mode you picked above; they are configuration
knobs, not alternative backends:

- **`read_only`** — reject all mutations; see
  ["Read-only serving"](#read-only-serving) below. Works with every mode
  except `wal`/`advanced_wal`, whose recovery code needs write access to the
  WAL sidecar files.
- **`wal_sync`: `full` (default) or `normal`** — how hard `ModeWAL`/
  `ModeAdvancedWAL` push each commit to disk. `full` asks the OS for its
  strongest available flush (`F_FULLFSYNC` on macOS); `normal` is an
  ordinary `fsync` — faster, but its power-loss guarantee then depends on
  the filesystem and hardware write cache, same distinction as SQLite's
  `synchronous` pragma (though the exact levels don't map 1:1 — see the
  driver's DSN option table above).
  Each changed autocommit waits for its WAL flush. Checkpoint and close
  reuse a successful flush only while the same log remains unchanged.
  A write, rotation or failed sync requires a fresh barrier.
  Advanced WAL starts an implicit transaction at the first row record,
  so a missed DELETE produces no empty commit.
  A single-row UPSERT with identical stored values can avoid logging
  while preserving validation, matched counts and direct RETURNING.
  Trigger, cascade, auto-increment and transaction-shadow paths retain
  their normal handling, including conflict detection.
  To measure real file-backed operations, run
  `go test ./internal/driver -run '^$' -bench '^BenchmarkWALSingleWrite' -benchmem -benchtime=30x -count=3`.
  Compare changed writes separately from repeated values and misses.
  InsertWide includes 64 unrelated tables.
- **`checkpoint_every` / `checkpoint_interval` / `checkpoint_max_bytes`** —
  how often a WAL mode folds its log into a fresh snapshot. Tuning, not a
  mode choice.
- **`compress_files`** — gzip the on-disk files (`disk`/`hybrid`/`index`/
  `json`) or, for `advanced_wal`, only the periodic checkpoint snapshot
  (never the live log). Smaller files, more CPU per write.
- **`SkipSearchIndexPersistence`** (DSN `skip_search_index_persistence`) —
  table files of `disk`/`json`/`hybrid`/`index` carry no FTS or vector (ANN)
  index image, and a search that merely builds such an index no longer makes
  `Sync` rewrite the table. The indexes are rebuilt from the rows on first use
  after a reopen. On a large retrieval corpus those images are roughly a third
  of the file and dominate `Sync`'s memory and CPU. Ignored by `paged_index`,
  `sqlite` and the log/checkpoint modes. Secondary (`CREATE INDEX`) indexes are
  always persisted. Files stay readable by older versions.
- **`RowBlockFiles`** (DSN `row_block_files`) — a table file becomes a header
  (schema, secondary indexes, FTS/ANN images, statistics) followed by
  independent blocks targeting 2 MiB of rows, each framed with its length and a
  CRC-32C and, with `compress_files`, gzipped on its own. Blocks are encoded on
  up to `GOMAXPROCS` workers (the bytes do not depend on the worker count) and
  decoded in parallel. A row larger than the target gets its own block.
  Readers also accept older files with larger blocks.
  The classic layout is one GOB message per table, built
  completely in memory before the first byte is written, single-threaded, and
  `encoding/gob` refuses messages of 8 GiB or more, so a table of that size can
  neither be saved nor loaded; row blocks have no such limit and save with
  memory for a few blocks. The layout is recognised on read by its magic, so
  both layouts open whatever the setting and it can be switched off again.
  **A file written with it cannot be read by binaries that predate the option.**
  Not used with `EncryptionKey` (one AEAD blob, classic layout; opening with
  both set returns an error rather than silently keeping the 8 GiB limit),
  `json` mode (also an error) or the other backends (ignored). **The header is
  still one message**: schema, secondary indexes, statistics and, unless
  `SkipSearchIndexPersistence` is set, the FTS/ANN images (about a third of a
  retrieval table). The 8 GiB limit and the whole-message memory bound therefore
  apply to the header, so they are removed for the *rows* only; for a corpus whose
  images are large, combine the option with `SkipSearchIndexPersistence`. A table
  file that has already grown past 8 GiB in the classic layout can no longer be
  loaded at all, so switch the option on, and let a `Sync` rewrite the file,
  *before* the table gets there. Each block's checksum covers its position and the
  header's checksum, so reordered or foreign blocks are rejected as well as
  damaged ones.
- **`EncryptionKey`** — enables AES-256-GCM for table files and the catalog
  sidecar in `disk`, `json`, `hybrid` and `index`. These modes also support
  gzip compression before encryption. Other modes reject a supplied key.

The catalog sidecar `.catalog.gob` includes schema, saved queries and RBAC
metadata. With encryption enabled, the next successful `Sync` or `Close`
rewrites a legacy plaintext sidecar as a versioned authenticated file. A
read-only open can still read legacy metadata. Once encrypted, the sidecar
requires the original key and a reader supporting the encrypted format.
Keep the key and, for passphrase-derived keys, the original salt with the
database's recovery materials. This migration covers the catalog sidecar.
For existing plaintext table data, use an export and re-import or a staged
migration to a new encrypted database. Storage manifests, directory and
table names, and historic plaintext backups remain visible.

Compressed table and checkpoint readers verify the gzip trailer before
returning decoded data. The gzip format stays compatible with existing
files. Checkpoint saves and row-block encoding reuse compressor workspaces
between calls.

In an isolated benchmark encoding one 64 KiB synthetic row-block payload,
the median changed from 153 to 105 µs and allocated bytes from 1,152,392 to
76,794 per frame. This was three alternating runs of each implementation
on an Apple M2 Max with Go 1.27.4 and two logical Go processors. The
benchmark excludes file writes and fsync.

```sh
go test ./internal/storage -run '^$' -bench '^BenchmarkCompressedRowBlockFrame$' \
  -benchmem -benchtime=250ms -cpu=2 -count=3
```

**`Sync` does not block statements** (`disk`/`json`/`hybrid`/`index`). It copies
each dirty table's row headers and schema under the engine's content read lock
(a few milliseconds even for a million rows; secondary indexes are lent, not
copied), then encodes and writes the copy with no engine lock held, replacing
each table file atomically (temporary file, fsync, rename). Statements and DML
on the table being written run meanwhile; what they change stays dirty for the
next `Sync`. A `Sync` that returns nil means the state each table had when it was
copied is on disk (every table that was dirty when `Sync` started is written; one
that first changed after the search-index images were copied is left for the
next `Sync`); a failed one leaves the previous files intact. `Sync` calls
are serialized, and `Sync` must not be called from a goroutine that holds the
content lock itself. Peak memory is still the encoded table (the GOB encoder
builds one message per table file).

Four things can still make a statement wait or cost more during a `Sync`, all
bounded and none a stop-the-world:

- With the FTS/ANN images persisted (the default), `Sync` deep-copies them
  *before* it takes the content lock, holding the table's derived-state lock,
  which an INSERT/UPDATE/DELETE that uses a PRIMARY KEY or UNIQUE constraint
  index, and every FTS or vector search that has to follow a change, on that
  table also take. Such a statement waits for the copy (`DB.LastSyncImageCopy`
  reports its length; it grows with the size of the images, seconds on a
  million-chunk corpus), and while it waits it holds the content write lock, so
  every other statement queues behind it. If a committed explicit transaction (or
  a statement issued while a direct SELECT stream is open, or a `Replace`) swaps
  the table's object during that copy, the copy belongs to the old object and is
  not used: that `Sync` still writes the table, but without FTS/ANN images (the
  file carries rows and secondary indexes only; the images are derived and are
  rebuilt on first use after a reopen), and flags the images so that the next
  `Sync` writes them. A table whose object is swapped during the image copy of
  every `Sync` therefore keeps its rows durable each time but its images out of
  the file for as long as that goes on. A table without a PRIMARY KEY or
  UNIQUE constraint (a RAG chunk table) pays nothing for INSERT, UPDATE and DELETE
  statements, failed ones included: they find the constraint cache empty and
  never touch the lock. Every statement on other tables is unaffected.
  `SkipSearchIndexPersistence` removes the copy and the wait (the engine still
  keeps its own in-memory copy of the HNSW topology that no file will carry; that
  is a few hundred MB at a million rows and is refreshed after each followed
  removal).
- The skip lists of the secondary indexes are lent to the snapshot, not copied,
  and stay lent until the snapshot's table file has been written (minutes for a
  large table). The first INSERT, UPDATE or DELETE that touches an index in that
  window deep-copies the list (hundreds of milliseconds for a million keys) under
  the content write lock, and the copy is held next to the lent list until the
  `Sync` is done. In-place renumbering by DELETE (see `insert-update-performance.md`)
  therefore saves nothing for the first statement after a `Sync` started; it does
  for the others. With `Sync` calls issued back to back, that is every cycle.
- Every `Sync` rewrites the whole file of every table that changed, however few
  rows changed: it is off the lock now, but still O(table) in I/O, index
  materialisation and memory. At a million 768-dimensional chunks that is 8 to
  10 GB per `Sync`, which is also where the classic file layout reaches its 8 GiB
  limit; use `RowBlockFiles` (and `SkipSearchIndexPersistence`) from there on, and
  do not call `Sync` more often than a table of that size can be written.
- A table that was saved by someone else (a pool eviction, `SyncTable`, a
  `Replace`) between the copy and the write is snapshotted again, up to five
  times; if it keeps being superseded `Sync` returns an error, leaves every
  table it did write intact and the others dirty, and the caller calls `Sync`
  again. It never falls back to writing under the content lock. A pool eviction
  does not wait for a snapshot write of the same table either: the table stays
  cached until the write is done.

The new options are available through `StorageConfig`, `driver.OpenConfig` and
the DSN only; the `tinysql`/`tinysqld` command line flags and the language
bindings do not expose them yet.

JSON mode example:

```go
db, err := tsql.OpenDB(tsql.StorageConfig{
    Mode: tsql.ModeJSON,
    Path: "./data/tinysql",
})
```

For SQLite mode, [register the driver](dependencies.md#optional-sqlite-driver)
and build with `-tags=sqliteimport`. Set `Path` to a file.

```go
db, err := tsql.OpenDB(tsql.StorageConfig{
    Mode: tsql.ModeSQLite,
    Path: "./data/tinysql.sqlite",
})
```

Or via a DSN: `file:./data/tinysql.sqlite?tenant=default&mode=sqlite`.

Columns whose values map cleanly onto SQLite's native storage classes
(integers, floats, strings, booleans, blobs) are stored as native
INTEGER/REAL/TEXT/BLOB columns, so `sqlite3`/DB Browser for SQLite/etc. can
query the file directly. Types with no native SQLite equivalent — Decimal,
UUID, time values, JSON, vectors, geometry — are stored as JSON-encoded text
in the same table, the same lossy-to-string convention `ModeJSON` already
uses for those types. Views, RBAC, and other catalog state are persisted to
a `<path>.catalog.gob` sidecar file next to the `.sqlite` file, the same
mechanism `ModeDisk`/`ModeJSON` use.

## In-memory shutdown

Open `ModeMemory` with a `Path` to save a snapshot on `DB.Close`. Check the
returned error so the application can report a failed save or retry. Close
waits for an active SQL writer before taking the snapshot and rejects later
SQL writes and transaction commits. The CLI also follows this shutdown path
on `SIGTERM` when started with `-storage memory` and a database path.

New files use compact GOB row blocks. If a database opened an existing legacy
or compact file, Close keeps that encoding. A `.gz` suffix enables gzip in
either case. Close reads rows directly from the database while SQL writers
are excluded. The compact writer normalizes JSON one block at a time. Close
writes and syncs a temporary file, renames it over the destination, and syncs
the directory where supported. An interrupted encode leaves any previous
snapshot in place. A process killed before a successful close can lose writes
made since the last snapshot.

`BenchmarkMemoryClose` measures the full close, including file sync, and
verifies that the file reopens. These are medians from six runs per variant on
an Apple M2 Max using Go 1.27.5. Go allocation is per close.

| Workload | Close time before → after | Go allocation before → after | File size before → after |
| --- | --- | --- | --- |
| New file, 1,024 rows | 12.22 → 10.32 ms | 444 → 191 kB | 79 → 27 kB |
| New file, 131,072 rows | 161.32 → 26.15 ms | 56.65 → 1.32 MB | 9.66 → 2.92 MB |
| New gzip file, 16,384 rows | 30.41 → 13.02 ms | 7.36 → 1.35 MB | 130 → 96 kB |
| Existing legacy file, 65,536 rows | Variable | 28.76 → 27.18 MB | 4.81 MB in both runs |

During normal operation, the row change log stores its first pending event
inline. For `BenchmarkPointCRUD` with one table, this reduces allocations
from 6,609 to 4,272 bytes per operation. The inline slot costs 32 bytes per
table on 64-bit systems.

```sh
GOMAXPROCS=2 go test ./internal/storage -run '^$' -bench '^BenchmarkMemoryClose$' -benchmem -benchtime=400ms -count=6
GOMAXPROCS=2 go test ./internal/engine -run '^$' -bench '^BenchmarkPointCRUD$' -benchmem -benchtime=250ms -count=4
```

## Read-only serving

Load once (e.g. a nightly bulk import), then reopen the same snapshot
read-only for serving traffic:

```go
// Load phase: write a snapshot.
db, _ := tsql.OpenDB(tsql.StorageConfig{Mode: tsql.ModeMemory, Path: "./data/db.gob"})
// ... bulk INSERT/UPDATE via tsql.Execute ...
db.Close()

// Serve phase: reopen the same snapshot read-only.
serveDB, _ := tsql.OpenDB(tsql.StorageConfig{
    Mode:     tsql.ModeMemory,
    Path:     "./data/db.gob",
    ReadOnly: true,
})
defer serveDB.Close()

warmStmt, _ := tsql.ParseSQL(`SELECT * FROM VEC_WARM('docs', 'embedding', 'cosine', 'hnsw')`)
tsql.Execute(context.Background(), serveDB, "default", warmStmt)
```

`ReadOnly` rejects `INSERT`, `UPDATE`, `DELETE`, and DDL. `SELECT`, `EXPLAIN`,
and `PRAGMA` still run. This pairs with
[RAG serving](./rag-guide.md#4-embedding-and-ingestion): `VEC_WARM`
prebuilds ANN indexes at startup instead of on the first query.

For `disk`, `json`, `index`, and `hybrid`, a read-only open requires an existing
directory and never creates a manifest, table file, checkpoint, or WAL file.
In `memory` mode, closing a read-only database skips the snapshot write.
The disk backend independently rejects direct persistence calls too. `wal` and
`advanced_wal` are intentionally rejected in read-only mode at present because
their recovery code opens and can repair/truncate WAL sidecars; use a published
checkpointed artifact for serving instead.

### Table access

Use `StorageConfig.TableAccess` to serve static data and record new events in
one database. Unlisted tables keep the database default. The stricter rule
wins, and tenant and table names are case-insensitive.

```go
cfg := tsql.DefaultStorageConfig(tsql.ModeDisk)
cfg.Path = "./data"
cfg.TableAccess = map[tsql.TableRef]tsql.AccessMode{
    {Tenant: "default", Table: "tiles"}:          tsql.AccessReadOnly,
    {Tenant: "default", Table: "tiles_metadata"}: tsql.AccessReadOnly,
    {Tenant: "default", Table: "events"}:         tsql.AccessAppendOnly,
}
db, err := tsql.OpenDB(cfg)
if err != nil {
    return err
}
defer db.Close()
```

Pass the handle to `driver.OpenWithDB(db)` for `database/sql`. Use
`db.TableAccess("default", "tiles")` to inspect the effective rule.

- `AccessReadOnly` rejects SQL mutations, including changes to indexes.
  Full statement rollback snapshots can share the original table and skip
  copying its rows and BLOBs.
- `AccessAppendOnly` allows table creation, inserts, cached insert flushes and
  `ON CONFLICT DO NOTHING`. It rejects updates, deletes, schema changes and
  `ON CONFLICT DO UPDATE`, even when the keys would be new.

The checks cover trigger writes and foreign key actions. Use
`errors.Is` with `tsql.ErrReadOnlyStorage` or `tsql.ErrAppendOnly` for
direct writes denied by a table rule.

For a whole append-only database, set `StorageConfig.AppendOnly` or
`driver.OpenConfig.AppendOnly`, or use `file:./events?mode=disk&append_only=1`.
This also restricts catalog changes. Set up indexes and triggers before
enabling this mode. Enabling both `read_only` and `append_only` is an error.

After an import, call `db.RestrictTables("default", tsql.AccessReadOnly, "roads")`
and check the returned error, or use `db.EnableAppendOnly()` for the whole
database. Apply these restrictions between statements. They can only be
tightened on this handle. A driver transaction with pending writes started
under an older policy fails to commit with `driver.ErrTransactionConflict`.

Reapply table and append-only rules on every open. These rules govern SQL
and checked database operations. Code with direct access to mutable Go rows
or a storage backend can bypass them. The backend may still rewrite files
during persistence. Use a database-wide `ReadOnly` open for a published
snapshot that must remain unchanged.

### Bounded ModeIndex/Hybrid residency

On reopen, `ModeIndex` and `ModeHybrid` do not put backend-loaded tables in the
DB tenant catalog. Their only long-lived owner is the bounded buffer pool; an
oversized table is returned for the current statement but is not admitted to
that pool. If the table exceeds the entire budget, the pool refuses it before
evicting anything, preserving the existing working set. This keeps memory from
growing with every *different* table looked up and makes `max_memory_bytes` a
hard pool-admission bound.

The legacy table-file codec still decodes one complete table for a cache miss,
so `max_memory_bytes` bounds retained cache residency, not the temporary
allocation for one oversized table. It is safe against the former catalog leak,
but it is not yet a page/record-level MBTiles serving format.

### Telling a cold cache from a budget that can never fit

A low `CacheHitRate` has two very different causes, and picking the wrong one
wastes a tuning cycle:

- The working set is simply **colder or larger than the budget**. Raising
  `max_memory_bytes` helps proportionally.
- One table **exceeds the budget outright**. No eviction can make room for it,
  so it is refused by the pool and decoded from disk on *every* access, forever.
  Raising the budget helps only once it clears that one table's size.

`BackendStats` separates them. `AdmissionRejects` counts refusals, and
`LargestRejectedBytes` is the largest size refused — i.e. the budget floor that
would make the worst offender cacheable:

```go
st := db.BackendStats()
if st.AdmissionRejects > 0 {
    log.Printf("raise max_memory_bytes past %d bytes: %d cache admissions refused",
        st.LargestRejectedBytes, st.AdmissionRejects)
}
```

Both are zero for backends without a table cache. `tinysqld` exposes them on
`/status` as `admission_rejects` and `largest_rejected_bytes`, and the backend
also logs the first refusal per table with the table's estimated size.

Two caveats when reading the numbers. The size is `EstimateTableSize`, which
extrapolates from the table's first row, so a table with widely varying row
widths (long `TEXT` values in some rows only) can be mis-estimated in either
direction — treat `LargestRejectedBytes` as a starting point, then confirm
`AdmissionRejects` stops climbing. For tables that fit within the total budget,
admission also checks how much space remains after evicting eligible tables.
A table comfortably below the total budget can still be refused when pinned
tables hold most of it.
The `EvictionThreshold` (0.85) only decides when eviction kicks in; with
eviction enabled, as `ModeHybrid`/`ModeIndex` always have it, the full
`MaxMemoryBytes` remains usable.

### Serving MBTiles

For a tileset that fits in memory, the per-request query is a point lookup on
`(zoom_level, tile_column, tile_row)`. With a composite index on those columns
it is an index seek. Create the index explicitly; a declared `PRIMARY KEY` does
not create one:

```sql
CREATE INDEX tile_index ON tiles (zoom_level, tile_column, tile_row);
```

`cmd/tinysqld -tiles` then serves `/tiles/{tileset}/{z}/{x}/{y}.{ext}` plus
TileJSON, handling the XYZ-to-TMS row conversion.

For a tileset **larger than memory**, use `ModePagedIndex`. It is an immutable
page store, and a complete composite equality predicate — exactly a tile lookup —
resolves its B+Tree and materializes only the located row, so it never decodes the
whole table the way the `ModeIndex`/`ModeHybrid` GOB codec does:

```bash
# Build the artifact once (writable), then serve it read-only.
tinysqld -data /srv/tiles -storage paged_index -tiles
```

Size the page budget for the hot zoom levels. Read-only handles share in-flight
page loads and refill unpinned cache frames on a miss. Repeated reads promote
pages into a protected segment of up to half the cache. Long sequences of misses
gradually release these slots when the working set changes. A miss can still
require I/O. Large BLOBs also need space to assemble the row and to return the
caller's copy when scanning into `[]byte`. See the
[paged point read measurements](driver-engine-performance.md#read-only-paged-point-reads).

For one tile per coordinate, use a unique index on the complete key so a
single-column query can finish synchronously. Read-only streaming queries also
support indexed ranges on eligible integer and real columns. They recheck the
predicate on candidate rows. Other range predicates may require a table scan.

`importer.OpenMBTiles` remains the option when you would rather query an existing
`.mbtiles` in place; its `Zooms` and `WithoutTileData` options read only the zoom
levels or only the tile index you need.

### B+Tree leaf/internal splits are byte-balanced, not count-balanced

A `ModePagedIndex` table with variable-size records — the `images` half of an
MBTiles projection is the case that surfaced it — used to split a full leaf
page at the entry-count midpoint (`len(merged) / 2`). With records of very
different encoded size, a count midpoint can leave one side of the split
holding several large records whose combined bytes exceed a fresh page, even
though the two sides together fit in two pages. A real regional tileset (158
MiB, 11,465 `images` rows, mixed BLOB sizes in the 1.4–2.5 KiB range) failed
importing into `ModePagedIndex` with exactly this shape of error:

```
insert row 10784: split right insert: btree page full: need 1569, have 1536 free
```

`internal/storage/pager/btree.go` now splits both leaf and internal pages by
*encoded byte footprint* (`leafSplitIndex`/`internalSplitIndex`): the split
point is chosen so both sides fit within one page's capacity, minimizing the
byte-size skew between them rather than the entry-count skew. The overflow
decision (inline value vs. a page-reference record) is a dedicated,
pageSize-only function, `leafEntryNeedsOverflow`, so it never depends on how
full any particular page happens to be at insert time — the same key/value
pair overflows (or doesn't) the same way regardless of insertion order. A
related gap in the same area is also fixed: replacing the *sole* record in a
single-entry leaf with a larger value used to be handled by the same
count-based split path and could fail outright (a one-entry set has no second
side to split into); an oversized replace or insert first tries a from-scratch
compaction of the leaf's live entries — which reclaims dead space earlier
in-place updates never free — and only allocates a sibling page if the live
content genuinely does not fit one page.

**File-format compatibility:** this is a write-path *algorithm* change, not a
page-layout change. Every on-disk structure — page header, slotted-page
layout, leaf/internal record encoding, overflow-page chains, the free list,
the superblock — is byte-for-byte identical to before; `CurrentFormatVersion`
(`internal/storage/pager/superblock.go`) is unchanged. A `paged_index`
artifact published by an older tinySQL build opens and reads correctly under
the fixed code, and an artifact written by the fixed code reads correctly
under older code too — the fix only changes *which* keys a writer places on
which page during a split, never how a page's bytes are interpreted. There is
nothing to migrate; rebuilding an artifact is only useful to get the more
balanced page layout itself (marginally better fill and fewer future splits),
not for correctness.

Regression coverage: `internal/storage/pager/btree_split_regression_test.go`
(exact boundary sizes from the report, all three key orders, replace/delete/
insert cycles checked for leaked overflow pages, and multi-level internal-split
invariants) and `internal/engine/paged_index_mbtiles_regression_test.go` (the
same failure reproduced and fixed at the SQL/engine layer, including a real
`UPDATE`/`DELETE`/`INSERT` sequence against overflow-sized BLOBs and a
durable close + read-only reopen). Measure the MBTiles `map`→`tile_id`→`images`
access shape with the target tile sizes, reader count, and page-cache budget.
