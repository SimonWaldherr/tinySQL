# tinySQL DBMS daemon (`tinysqld`)

Part of [tinySQL](../../README.md). See the root storage and map-tile sections
before deploying this durable server profile.

The enterprise DBMS entry point, separate from `cmd/server` so the older
HTTP/gRPC API server stays compatible. It opens the `OpenEnterprise` product
profile, requires durable storage, starts the job scheduler through that
profile, exposes a minimal HTTP DBMS API for DB health, storage, scheduler, WAL
and recovery state, and shuts down gracefully on a signal.

For a live primary/replica cluster, use the HTTP/gRPC
[`cmd/server` deployment](../../docs/cluster.md). Multiple `tinysqld -read-only`
processes can also serve copies of an immutable artifact behind a load balancer.

```bash
go build ./cmd/tinysqld

./tinysqld -data ./tinysqld-data -storage disk -tenant default -http 127.0.0.1:8088
```

Keep the default loopback binding for local use. If the API is reachable from
other machines, configure `-auth` and terminate TLS before exposing it.

## Flags

| Flag | Default | Description |
|---|---|---|
| `-data` | — | Durable database path or directory |
| `-storage` | `disk` | Storage mode: `memory`, `disk`, `json`, `hybrid`, `index`, `wal`, `advanced_wal`, `paged_index` |
| `-tenant` | `default` | Default tenant |
| `-http` | `127.0.0.1:8088` | HTTP listen address; empty disables HTTP |
| `-auth` | — | Optional bearer token for API endpoints |
| `-allow-sql-host-io` | `false` | Enable SQL `FILE()` and `HTTP()` for trusted clients that need to read server files or fetch URLs |
| `-read-only` | `false` | Reject mutations; suitable for serving immutable artifact copies behind a load balancer (unsupported with WAL modes) |
| `-request-timeout` | `30s` | Maximum SQL request duration |
| `-http-read-timeout` | `10s` | HTTP read timeout |
| `-http-write-timeout` | `30s` | HTTP write timeout |
| `-shutdown-timeout` | `10s` | Graceful shutdown timeout |
| `-analytics` | `false` | Enable the vector-cache analytics endpoint and event window |
| `-vector-cache-entries` | `0` | `VEC_SEARCH` result-cache entries (0 disables) |
| `-vector-cache-bytes` | `0` | Estimated byte budget for cached results and keys (0 uses 16 MiB) |
| `-vector-cache-ttl` | `30s` | `VEC_SEARCH` result-cache TTL once entries are enabled |
| `-tiles` | `false` | Enable public XYZ, TileJSON, and metadata tile routes |
| `-check` | `false` | Open the runtime, print status, then exit |

## Tilesets

`-tiles` enables an intentionally public map endpoint for an MBTiles-shaped
table named `{tileset}` and its optional `{tileset}_metadata` table:

```text
GET /tiles/{tileset}/{z}/{x}/{y}.{ext}
GET /tiles/{tileset}.json
GET /tiles/{tileset}/metadata
```

The tile route accepts XYZ coordinates and converts the row to MBTiles/TMS
internally. It sends the appropriate content type/encoding from tileset
metadata, ETags, and `Cache-Control` headers. Keep it disabled unless needed;
put an authenticating proxy in front when a tileset must not be public.

SQL clients can calculate TileMatrix positions, WMS bounding boxes, and CRS
axis order with `TILE_MATRIX_BBOX`, `TILE_MATRIX_POSITION`, `WMS_BBOX`, and
the CRS identifier functions. See the
[geospatial standards guide](../../docs/geospatial-standards.md) for supported
profiles and coordinate conventions.

For a tileset larger than memory, use `-storage paged_index` for the published
tile artifact. See the [storage guide](../../docs/storage-guide.md) for
persistence and indexing workflow.

## HTTP API

Unauthenticated:

- `GET /healthz` — DB health snapshot; `503` if storage is closed or closing.
- `GET /readyz` — readiness plus health; `503` while not ready or unhealthy.

Authenticated when `-auth` is set, via `Authorization: Bearer <token>` or
`X-tinySQL-Auth: <token>`:

- `GET /api/status` — runtime status, backend stats, DB health.
- `GET /metrics` — Prometheus text metrics for readiness and backend storage.
- `POST /api/admin/flush` — flush dirty table files or checkpoint the WAL.
- `GET /api/analytics/vector` — vector-cache analytics (requires `-analytics`).
- `POST /api/exec`, `POST /api/query`
- `GET /api/catalog/tables`
- `GET /api/catalog/columns` (real table schemas from `sys.columns`)
- `GET /api/jobs`, `GET /api/job-history`
- `POST /api/jobs/run`

### Flush storage

Send a POST with no body to persist pending storage changes. Table-file
backends run `DB.Sync`. The `wal` and `advanced_wal` modes write a checkpoint
and may compact their logs. On success the response gives `operation`
(`sync` or `checkpoint`), `storage_mode`, and `elapsed_ms`.

```sh
curl --fail-with-body -X POST http://127.0.0.1:8088/api/admin/flush \
  -H "Authorization: Bearer $TINYSQL_TOKEN"
```

Read-only instances return `403`. A concurrent administrative flush or
active advanced WAL transactions return `409`. An unready daemon returns
`503`. Schedule the request with enough time for checkpoint I/O. Once the
operation starts, a client disconnect does not cancel it.

### Scrape metrics

Configure Prometheus to scrape `/metrics` with the daemon's bearer token
when `-auth` is configured. `tinysql_ready` tracks readiness, including
shutdown. Cache budgets, disk use, syncs, table writes, and cache-admission
rejections come from the database backend. A backend reports zero for
statistics it does not collect.

```yaml
scrape_configs:
  - job_name: tinysqld
    authorization:
      credentials_file: /etc/prometheus/secrets/tinysql-token
    static_configs:
      - targets: ['tinysqld:8088']
```

### SQL and jobs

SQL request body; `POST /api/jobs/run` takes `name` instead of `sql`:

```json
{
  "tenant": "default",
  "sql": "SELECT name FROM users",
  "timeout_ms": 5000
}
```

Status responses include a `health` object:

```json
{
  "ok": true,
  "storage_mode": "disk",
  "scheduler_running": true,
  "wal_active": false,
  "advanced_wal_active": false,
  "recovery": {
    "mode": "memory",
    "recovered_transactions": 0,
    "recovered_operations": 0,
    "truncated": false
  }
}
```
