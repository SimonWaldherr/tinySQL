# Focused demos

Run these commands from the repository root with the [Go toolchain](../README.md#get-started).
Start with the SQL files to inspect a small result, or use the
[playground](../cmd/demo/README.md) to edit queries interactively.

## Run SQL in memory

Each file creates its own tables. Run it in a fresh database. The samples
need no external data, model or running service.

### Map viewport

[viewport.sql](sql/viewport.sql) finds water stops inside a rectangle.
`BETWEEN` includes the edges, `IN` selects two categories and `LIKE` matches
the name prefix. A join supplies the category labels. `GEO_DISTANCE` takes
latitude before longitude and returns meters.

```sh
go run ./cmd/tinysql -batch -mode csv :memory: < demos/sql/viewport.sql
```

```csv
id,name,category,meters
20,Water Station,refill,111
10,Water Garden,fountain,334
15,Water Park,refill,334
```

The two stops on the northern edge share a location. Their IDs break the
tie. Change the upper latitude from `48.140` to `48.139` in the predicate
to keep only Water Station.

### Filtered vector retrieval

[retrieval.sql](sql/retrieval.sql) uses three-dimensional sample vectors.
The closest match is a draft. The collection filter runs before the top two
hits are selected, so both results come from the published guide.

```sh
go run ./cmd/tinysql -batch -mode csv :memory: < demos/sql/retrieval.sql
```

```csv
hit_rank,id,title
1,3,Trail map
2,4,Trail markers
```

Change `guide` to `drafts` in `pre_filter` to retrieve the single draft.
See [filtering before ranking](../docs/sqlite-retrieval.md#filter-before-ranking)
for combined spatial and metadata filters.

### Views and catalog

[showcase.sql](sql/showcase.sql) covers functions, views, materialized views,
metadata and a scheduled refresh. Look for paid totals of 10 and 7 for
customers 1 and 2. Timestamps vary between runs.

```sh
go run ./cmd/tinysql -batch :memory: < demos/sql/showcase.sql
```

## Explore from the terminal

```sh
go run ./cmd/demo -interactive
```

To pipe one query against the playground's sample tables, use stdin.

```sh
printf '%s\n' 'SELECT id, name FROM users ORDER BY id;' |
  go run ./cmd/demo -script - -output ndjson -quiet
```

| Demo | Run | What to look for |
| --- | --- | --- |
| [SQL feature tour](../cmd/demo/README.md) | `go run ./cmd/demo -timer` | SQL, results and elapsed time per statement |
| [Offline POI explorer](../cmd/offline_demo/README.md) | `go run ./cmd/offline_demo -near 11.5756,48.1372 -radius-m 1000` | Nearby places in a sample snapshot. This flag takes longitude first. |
| [OSM routing](../cmd/routingdemo/README.md) | `go run ./cmd/routingdemo` | Profile-specific routes on an embedded road network |
| [RAG retrieval](../cmd/ragdemo/README.md) | `go run ./cmd/ragdemo -offline` | Repository documents ranked using deterministic word features. Model evaluation requires LM Studio. |
| [Prepared pagination](../driver/example_test.go) | `go test ./driver -run '^ExampleOpenInMemory_pagination$' -v` | Page through nonconsecutive IDs using one prepared statement |
| [Stored procedures](../cmd/procedure_demo/README.md) | `go run ./cmd/procedure_demo` | Procedure calls |
| [tinyORM places](../cmd/tinyorm_demo/README.md) | `go run ./cmd/tinyorm_demo -country CH -include-inactive` | Named parameters and migrations |
| [Game of Life](../cmd/gameoflife/README.md) | `go run ./cmd/gameoflife -pattern glider -plain -steps 4 -interval 0` | Four steps of a glider |
| [Output formats](../scripts/demo-formats.sh) | `bash scripts/demo-formats.sh` | The same query in multiple formats |

## Browser apps and additional tools

Stop local servers with Ctrl+C. The linked guides list storage and port options.

| Demo | Start | Data or prerequisite |
| --- | --- | --- |
| [Catalog and scheduler](../cmd/catalog_demo/README.md) | `go run ./cmd/catalog_demo -web` | In-memory sample |
| [Support desk](../cmd/supportdesk/README.md) | `go run ./cmd/supportdesk -web` | Persistent tickets and knowledge base |
| [Geofence service](../cmd/geofence-service/README.md) | `go run ./cmd/geofence-service` | Persistent sample vehicles and zones |
| [Document search](../cmd/docsearch/README.md) | `go run ./cmd/docsearch -docs ./docs` | Persistent index of the documentation |
| [CSV import validation](../cmd/import-validate/README.md) | `go run ./cmd/import-validate` | A CSV file for import |
| [Worklog](../cmd/worklog/README.md) | `go run ./cmd/worklog` | Persistent time records |
| [Tiles and offline sync](../cmd/tinyTiles/examples/README.md) | Follow the nested module's build and serve commands | A `.ttiles` artifact and a WASM build for browser use. Offline sync stores tiles in IndexedDB. |
| [TinyGo embedding](../examples/tinygo-smoke/main.go) | `tinygo run -target=wasm ./examples/tinygo-smoke` | TinyGo |
