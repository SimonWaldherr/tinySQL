# tinySQL

[![CI](https://github.com/SimonWaldherr/tinySQL/actions/workflows/ci.yml/badge.svg)](https://github.com/SimonWaldherr/tinySQL/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/SimonWaldherr/tinySQL.svg)](https://pkg.go.dev/github.com/SimonWaldherr/tinySQL)
[![DOI](https://zenodo.org/badge/1065449861.svg)](https://doi.org/10.5281/zenodo.17216339)

tinySQL is an embedded SQL engine with in-memory and persistent storage.
It supports joins, recursive CTEs, window functions, full-text and vector
search, and geospatial queries. Use it from Go, C, Python, Rust, or Swift, or
run it in the browser with WebAssembly.

[Browser playground](https://simonwaldherr.github.io/tinySQL/) ·
[Documentation](docs/README.md)

## Get started

Building or embedding tinySQL requires Go **1.27.3 or newer**.

### Run a query from a checkout

```sh
go run ./cmd/tinysql -mode csv :memory: "SELECT 'hello' AS message;"
```

Try the [map viewport](demos/README.md#map-viewport) or
[filtered vector retrieval](demos/README.md#filtered-vector-retrieval)
examples in memory. Both include the expected rows. See the
[CLI guide](docs/cli-guide.md#run-a-script) for script execution, output
formats and persistent databases.

### Embed in a Go application

From your Go module, add tinySQL.

```bash
go get github.com/SimonWaldherr/tinySQL@latest
```

This program creates an in-memory database and queries it with a bound
parameter.

```go
package main

import (
	"context"
	"fmt"

	tinysql "github.com/SimonWaldherr/tinySQL"
)

func main() {
	ctx := context.Background()
	db := tinysql.NewDB()
	defer db.Close()

	if _, err := tinysql.ExecScript(ctx, db, "default", `
		CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
		INSERT INTO users VALUES (1, 'Ada'), (2, 'Grace');`); err != nil {
		panic(err)
	}

	// Bind values with ?, $1 or :1 instead of formatting SQL text.
	result, err := tinysql.ExecSQLArgs(ctx, db, "default",
		"SELECT id, name FROM users WHERE id >= ? ORDER BY id", 1)
	if err != nil {
		panic(err)
	}
	for _, row := range result.Rows {
		fmt.Println(row["id"], row["name"])
	}
}
```

`ExecScript` applies each statement in order and stops at the first error.
Use `database/sql` when the statements need to commit or roll back together.
See the [transaction example](docs/developer-integration.md#transactions-and-savepoints)
and the [language bindings guide](docs/language-bindings.md).

## Explore

| Task | Guides |
| --- | --- |
| Write and inspect SQL | [SQL examples](demos/sql/showcase.sql), [function reference](https://simonwaldherr.github.io/tinySQL/docs/reference/functions.html), [query analyzer](docs/query-analyzer.md) |
| Import, batch, and analyze data | [Supported file formats](docs/file-formats.md), [file queries](cmd/query_files/README.md), [cached inserts](docs/cached-inserts.md), [analytical snapshots](docs/analytical-snapshots.md) |
| Store binary files and verify checksums | [BLOB storage, encoding and digest compatibility](docs/blob-vector-performance.md#images-audio-and-other-binary-files) |
| Migrate local GIS and RAG stores | [SQLite content, FTS5 queries and binary embeddings](docs/sqlite-retrieval.md) |
| Build a search or RAG pipeline | [BM25, vector search, and hybrid retrieval](docs/rag-guide.md) |
| Run on a memory-limited VM | [Worker limits, cache sizing and benchmarks](docs/memory-optimization.md#virtual-machines) |
| Persist and serve a database | [Storage modes and backups](docs/storage-guide.md), [HTTP/gRPC server](cmd/server/README.md) |
| Validate scripts and operate a daemon | [SQL checks in CI](docs/cli-guide.md#run-a-script), [Admin flush and Prometheus metrics](cmd/tinysqld/README.md#http-api) |
| Schedule work or deliver events | [Jobs and transactional event log](docs/async-runtime.md), [delayed inserts](docs/delayed-inserts.md) |
| Work with maps and routing | [Geospatial formats](docs/geospatial-standards.md), [geometry and route queries](docs/geospatial-standards.md#inspecting-features-and-measuring-routes), [tile serving](docs/tiles-routing-serving.md), [OSM routing](docs/osm-routing.md) |

Find more runnable examples in the [demo index](demos/README.md) and more
tools in the [command index](cmd/README.md).

Native builds read MBTiles and GeoPackage files directly. SQLite storage,
MBTiles export and tile artifact creation use the
[optional SQLite driver](docs/dependencies.md#optional-sqlite-driver).
The `shapefile` build tag enables the Shapefile importer for `.shp` files and ZIP archives
with an optional `.dbf` sidecar and imports XY coordinates from Z and M shapes.
The minimal [browser](cmd/wasm_browser/README.md) and [Node](cmd/wasm_node/README.md)
builds use only tinySQL and the Go standard library. Select the full profile
for password support, HTTP, templates, YAML and TOML. See the
[dependency inventory and offline build instructions](docs/dependencies.md).

## Develop

```bash
go test ./...
go vet ./...
make docs-check
make test-bindings   # C ABI, Python and Rust
```

[Development](docs/development-guide.md) covers builds and tests. See
[architecture](docs/architecture.md), [API stability](docs/api-stability.md),
and the [performance notes](docs/README.md#design-and-performance-notes) for
internals, compatibility, and workload-specific benchmarks.

## Limitations

- Use one writer process per database. [Server replicas](docs/cluster.md) are
  asynchronous; sharding, automatic failover, multi-primary writes, and
  distributed transactions are not supported.
- Composite FOREIGN KEY constraints, ATTACH/DETACH, VACUUM,
  generated columns, and data-modifying CTE bodies are not supported. Composite UNIQUE,
  partial indexes with deterministic row predicates, CHECK,
  `ON CONFLICT (target) DO UPDATE` and SAVEPOINT work, with the limits described
  in [SQL feature gaps](docs/sql-feature-gaps.md#constraints-upserts-and-savepoints).
- Secondary indexes accelerate equality/prefix seeks and numeric ranges. Use
  GEO_SEARCH for indexed point-column bbox/radius queries; ordinary
  WHERE GEO_DWITHIN(...) predicates are not planner-accelerated.
- GIS validity is structural rather than full topology validation.
  GEO_DISSOLVE/GEO_UNION_AGG require clean, vertex-aligned adjacent polygons;
  they are not general polygon-boolean union operations.
- RBAC is coarse and single-table oriented. Table and catalog encryption
  covers the disk, JSON, Hybrid and Index modes. Operational metadata such as
  storage manifests remains visible.

See [SQL feature gaps](docs/sql-feature-gaps.md) for details and current coverage.
