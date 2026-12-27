# tinySQL SQL Playground (`demo`)

Part of [tinySQL](../../README.md). Use the root guide for the current feature,
GIS, storage, and import overview.

Seeds sample data into an in-memory or file-backed tinySQL database and lets you
explore it via a guided feature tour, a SQL script, or an interactive REPL.

## Try a query

Run from the repository root. The first command uses sample tables. The
second runs a [standalone script](../../demos/README.md#map-viewport)
that creates its own schema.

```sh
printf '%s\n' 'SELECT id, name FROM users ORDER BY id;' |
  go run ./cmd/demo -script - -quiet -output ndjson
go run ./cmd/demo -seed=false -script demos/sql/viewport.sql -quiet -output csv
```

## Build

```bash
go build -o bin/demo ./cmd/demo
```

## Usage

```
demo [OPTIONS]

Options:
  -dsn string       Storage DSN (default: mem://?tenant=default)
                      file:/tmp/mydb.db?tenant=main&autosave=1
  -seed             Populate sample tables (default: true)
  -script FILE      Execute SQL statements from FILE; use - for stdin
  -interactive      Start interactive SQL shell after setup
  -timer            Print execution time for every statement
  -quiet            Suppress SQL echoes, tour headings and confirmations
  -output string    Output format: table (default), csv, json, ndjson
```

Without `-script` or `-interactive`, the default run is a feature tour covering
joins and APPLY, PIVOT and window functions, JSON, date and regex functions,
triggers, full-text and vector search, CTEs, geospatial distance and bearing,
temp tables, and UPDATE/DELETE.

## Examples

```bash
bin/demo                                   # feature tour on freshly seeded data
bin/demo -interactive                      # seed, then open a REPL
bin/demo -seed=false -timer -script demos/sql/retrieval.sql

# Create a new file, then reuse it without reseeding
bin/demo -dsn "file:playground.db?tenant=main&autosave=1" -interactive
printf '%s\n' 'SELECT COUNT(*) AS n FROM users;' |
  bin/demo -dsn "file:playground.db?tenant=main&autosave=1" -seed=false -script - -quiet
```

Scripts accept multiple statements on a line, multiline triggers and a final
statement without a semicolon. A failed statement stops the script and reports
its position on stderr. Earlier successful statements may already be committed.

In script and tour modes, CSV, JSON and NDJSON write results to stdout and
diagnostics to stderr. Use `-quiet` to skip SQL echoes and confirmations.
Errors and explicitly requested timings remain visible. For a single JSON
array or CSV header, use one result-producing statement. NDJSON emits one
object per row across all results.

## Interactive shell

```
tinySQL playground — type SQL ending with ';' to execute, '.quit' to exit.
  .help for commands

sql> SELECT name, email FROM users WHERE active = TRUE;
name   email
-----  -----------------
Alice  alice@example.com
Bob    NULL
(2 row(s))

sql> .quit
Bye.
```

## Sample data

Seeding creates all six tables in one transaction. If a table already
exists, setup rolls back and the program exits before running your script.
Use `-seed=false` to work with an existing schema.

| Table | Initial rows | Try |
| --- | ---: | --- |
| `users` | 3 | Filter nullable fields such as `email` and `active` |
| `orders` | 4 | Join `user_id` to `users.id` and inspect `meta` with `JSON_GET` |
| `order_audit` | 4 | Insert an order and inspect the row written by the trigger |
| `sales` | 6 | Group by region or rank amounts with window functions |
| `articles` | 3 | Search titles and bodies with `FTS_SEARCH` |
| `docs` | 3 | Search three-dimensional sample vectors with `VEC_SEARCH` |

The default tour inserts order 105, updates Alice and deletes Carol. Start
with `-interactive` or `-script` to query the initial rows directly.
