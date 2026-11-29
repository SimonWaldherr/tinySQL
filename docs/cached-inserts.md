# Cached inserts

Use `INSERT CACHED` to collect rows across autocommit calls. `FLUSH INSERTS`
applies the pending rows as one statement.

## Stage and flush a batch

```sql
CREATE TABLE documents (id INT PRIMARY KEY, body TEXT);
INSERT CACHED INTO documents VALUES (1, 'first'), (2, 'second');
INSERT CACHED INTO documents VALUES (3, 'third');
SELECT COUNT(*) AS visible_rows FROM documents; -- 0
FLUSH INSERTS INTO documents;
SELECT COUNT(*) AS visible_rows FROM documents; -- 3
```

Staging evaluates `VALUES` expressions and `INSERT ... SELECT` immediately,
converts values to the destination types, and fills defaults for omitted
columns. An explicit `NULL` stays `NULL`. The destination's constraints,
triggers, and indexes are applied during the flush.

Use `DISCARD INSERTS FROM documents` to drop the pending rows. Both control
commands return zero when the batch is empty. `INTO` in `FLUSH INSERTS` and
`FROM` in `DISCARD INSERTS` are optional.

## Failures and ownership

- A constraint, trigger, or WAL error during the flush rolls back the
  destination changes and preserves the pending rows. A schema change or a
  failed cache admission also leaves the pending rows available for discard.
- A `database/sql` persistence error can occur after tinySQL applied the
  batch in memory. Check the destination before retrying a write after such
  an error.

Connections with the same database instance, tenant, destination, and user
share the batch. Pending rows occupy RAM and are lost on close or restart.
Vector data uses eight bytes per coordinate, plus slice and row overhead.
A flush into an empty destination without triggers or `CHECK`
constraints can reuse the staged row headers. For persisted scheduled work,
see [delayed inserts](delayed-inserts.md).

## SQL and Go usage

Run cached insert commands outside explicit transactions, procedure and
trigger bodies, and `EXPLAIN ANALYZE`. `INSERT CACHED` supports named columns,
multi-row `VALUES` and `SELECT` sources. `RETURNING` and `ON CONFLICT` are
unavailable for this form. In `database/sql`, `Exec` reports how many rows were
staged, inserted or discarded via `RowsAffected`.
