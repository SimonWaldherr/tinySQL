# SQL semantics and compatibility

tinySQL supports selected spellings from several SQL dialects. A shared
function name does not imply complete compatibility with that database.
These contracts apply equally to ordinary results, streaming and columnar
results; unsupported optimization shapes use the general evaluator.

[Executable examples](../internal/engine/testdata/sql_semantics.json) lock these
contracts across native results, streams, columns and WASM. The
[compatibility policy](api-stability.md#sql-behavior) applies to changes in their
meaning as well as to changes in SQL syntax.

SQL integer arithmetic retains 64-bit precision. JavaScript's JSON/Number
representation can round integers above 2^53; use CAST(value AS TEXT) when an
exact large integer must cross that boundary. The contracts include the signed
nanosecond limits transported as text.

## Composite primary keys

Declare a key after its columns. Each component is required, and the full
tuple must be unique. A table-local index supports lookups, prefix scans
and conflict handling. Use the same column order in the conflict target.

```sql
CREATE TABLE tiles (
    zoom INT, x INT, y INT, payload BLOB,
    PRIMARY KEY (zoom, x, y)
);
INSERT INTO tiles VALUES (8, 120, 71, X'01')
    ON CONFLICT (zoom, x, y) DO UPDATE SET payload = excluded.payload;
```

`PRAGMA table_info(tiles)` reports the one-based position of each key
column in `pk`. Use `UNIQUE(a,b)` in the table definition or create a
separate unique index. A NULL in any component permits repeated tuples
under UNIQUE. Generated IDs require a single integer key.

## SQLite-compatible writes and migrations

```sql
CREATE TABLE events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant TEXT NOT NULL, token TEXT, external_id TEXT,
    created DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(tenant, external_id)
);
CREATE UNIQUE INDEX retry_token ON events(token) WHERE token != '';
INSERT INTO events(tenant,token) VALUES ('east','request-1')
    ON CONFLICT(token) WHERE token != '' DO NOTHING;
```

- A partial index stores only rows where its predicate is TRUE. Both FALSE
  and NULL exclude the row. Conditions can use any column in the same row,
  comparisons, arithmetic, boolean operators, CASE, IS NULL, IN lists,
  BETWEEN and LIKE. Supported scalar functions include LOWER, UPPER,
  LENGTH, TRIM, ABS, NULLIF, IFNULL and COALESCE. Parameters, subqueries,
  aggregates, window functions and nondeterministic calls are rejected.
  Drop the index before renaming a column used in its predicate.
- Use the same parsed predicate on an explicit conflict target. A leading
  key equality can prove `IS NOT NULL`, `!= ''` or `<> ''` directly.
  For other predicates, the planner looks for matching AND terms in the
  query before using a partial index. An unproved match falls back to
  other access paths. The `paged_index` format rejects partial indexes.
  ASC and DESC in index definitions are metadata. Use ORDER BY for output.
- `INSERT OR IGNORE` skips duplicate keys, failed CHECKs and required NULL
  values. Type conversion and foreign key errors still fail the statement.
  Use either OR IGNORE or ON CONFLICT in a statement. For an update-only
  upsert use RETURNING to obtain the existing key.
- `DEFAULT CURRENT_TIMESTAMP` uses the statement clock in UTC at second
  precision. The quoted string stays literal. DATETIME columns accept
  RFC3339 timestamps for Go time.Time round trips. An ALTER TABLE ADD COLUMN
  backfills prior rows with the default. Duplicate names return an error
  containing `duplicate column`.
- The Go driver's parameter-free Exec accepts a sequence of ordinary
  CREATE TABLE and CREATE INDEX statements. It parses the complete batch
  first and wraps it in a transaction in autocommit mode. Inside an existing
  transaction the caller controls rollback. Mixed DDL and DML batches are
  rejected. The single-statement parser remains strict.
- Inspect defaults with PRAGMA table_info and filters with PRAGMA index_list
  and sqlite_schema. Table-level tuple constraints use internal indexes.
  SQL aggregates support GROUP_CONCAT(DISTINCT value). ORDER BY ... COLLATE
  NOCASE folds ASCII letters only.
- Native BLOB columns require bytes or a blob literal such as `X'5b5d'`.
  Declare a sequence explicitly for stable insertion order. Do not rely on
  SQLite's hidden rowid or PRAGMA write settings.
  These SQL features do not convert SQLite database files.

### Correlated queries and plans

```sql
CREATE UNIQUE INDEX current_event ON events(tenant, token)
    WHERE external_id IS NULL AND token != '';
EXPLAIN QUERY PLAN SELECT seq FROM events
    WHERE tenant = 'east' AND token = 'request-1'
      AND external_id IS NULL AND token != '';
SELECT e.seq,
       (SELECT COUNT(*) FROM events p
        WHERE p.tenant = e.tenant AND p.seq < e.seq) AS earlier
FROM events e;
```

Use explicit outer aliases in scalar, EXISTS and IN subqueries. A local
alias shadows an outer alias and bare column names stay local. Correlated
results are never reused for another outer row.

`EXPLAIN QUERY PLAN` accepts SELECT, INSERT, UPDATE and DELETE without
executing the statement. It returns `id`, `parent`, `notused` and `detail`.
The statement root has parent 0. Its children describe tinySQL operations
in plan order. Text and plan shape are engine-specific. `EXPLAIN ANALYZE`
still executes the statement.

Run `go test -race ./driver -run '^TestCompatibility'` for duplicate writes,
rollback, concurrent creation, catalog recovery and file reopen coverage.

## Ordered UPSERT targets

When importing features with several unique identifiers, list the preferred
target first. tinySQL checks the targets in order for each proposed row.

```sql
CREATE TABLE features (id INT PRIMARY KEY, source TEXT, code TEXT, label TEXT);
CREATE UNIQUE INDEX feature_code ON features (source, code);
INSERT INTO features VALUES (1, 'survey', 'a', 'Park')
    ON CONFLICT (id) DO NOTHING
    ON CONFLICT (source, code) DO UPDATE SET label = excluded.label
    RETURNING id, label;
```

Only the first matching clause runs. A false `DO UPDATE ... WHERE` condition
skips the row and its `RETURNING` result. A constraint failure during the
update aborts the statement, including earlier changes in the same batch.
Each `DO UPDATE` needs a target. A final `ON CONFLICT DO NOTHING` without a
target can skip remaining unique-key conflicts.

## Generated integer keys

Declare `AUTOINCREMENT` after the table's sole `INTEGER PRIMARY KEY` or
`INT PRIMARY KEY` when creating the table. The key cannot also have a
`DEFAULT`. Omitting the key or inserting NULL requests the next ID.

```sql
CREATE TABLE tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT DEFAULT 'untitled'
);
INSERT INTO tasks DEFAULT VALUES RETURNING id, title;     -- 1, untitled
INSERT INTO tasks (title) VALUES ('review') RETURNING id; -- 2
DELETE FROM tasks WHERE id = 2;
INSERT INTO tasks VALUES (NULL, 'publish') RETURNING id;  -- 3
```

The counter starts at zero. An explicit integer key, including zero or a
negative value, is stored as supplied. A higher key assigned by INSERT or
UPDATE advances the counter. Deleting rows or lowering a key leaves the
counter unchanged. A rollback restores the previous counter. At the maximum
signed 64-bit key, requesting another generated ID fails.

The native Go API exposes `ResultSet.Insert` for these tables. Check
`Inserted > 0` before using `LastID`, since zero is a valid explicit key.

With Go's `database/sql`, `LastInsertId()` returns the last key inserted by
the statement itself, excluding trigger writes. It returns an error if
the statement only updated or skipped rows. Use `RETURNING id` to read
each key from a multi-row insert. Cached inserts receive generated IDs
when flushed.

Use `SELECT seq FROM sqlite_sequence WHERE name = 'tasks'` to inspect
the current tenant's counter. This read-only view reports the table's
counter even after a DELETE. With access control enabled, readers need
SELECT permission on both the view and the underlying table. A concurrent
insert can change the counter, so use the statement result to identify
the row just inserted.

## Dates and clocks

Timezone-free timestamps parse as UTC. Explicit offsets and native time.Time
locations are retained by component extraction and calendar arithmetic.
There is no session language, session timezone or SET DATEFIRST setting.
NOW and related functions use one timestamp per statement execution.
Clock functions currently require parentheses in SELECT expressions. The
statement clock retains the host's local timezone; use an explicit timestamp
with an offset when a reproducible calendar date is required.

`ISODOW(date)`, `DATEPART(ISO_WEEKDAY, date)` and
`EXTRACT('ISODOW', date)` return Monday=1 through Sunday=7 in the input's
location. `DAYOFWEEK` and DATEPART(WEEKDAY, ...) retain Sunday=1 through
Saturday=7; EXTRACT('DOW', ...) retains Sunday=0 through Saturday=6.

```sql
SELECT id FROM events WHERE ISODOW(occurred_at) = 5;
```

`DATEDIFF` counts crossed boundaries; `TIMESTAMPDIFF` counts complete elapsed
units. Both compare in UTC. Months and years use calendar fields, never a
30-day or 365-day approximation. See [date/time execution](datetime-performance.md)
for examples, supported units, error behavior and the DATEDIFF migration note.

## NULL and strings

| Operation | tinySQL contract |
| --- | --- |
| `x IS NULL`, `x IS NOT NULL` | Boolean predicates; empty strings, zero and FALSE are non-NULL. |
| `ISNULL(x)` | One-argument Boolean NULL test. It does not implement T-SQL's two-argument replacement function. |
| `COALESCE(x, ...)`, `IFNULL(x, y)`, `NVL(x, y)` | First non-NULL value; discarded expressions are not evaluated. Prefer COALESCE for portable SQL. |
| `TRY_CAST(x AS type)` | Equivalent to `TRY_CONVERT(type, x)`. Invalid values become NULL. Invalid declarations and errors evaluating x still raise errors. |
| `OCTET_LENGTH(x)` | Counts UTF-8 bytes for text and raw bytes for BLOBs. Text that looks like hexadecimal remains text. NULL yields NULL. |
| `SUBSTR`, `SUBSTRING` | Positions count Unicode code points. Positions 0 and 1 start at the beginning, and -1 starts at the last character. |
| `SPLIT_PART(text, delimiter, n)` | The first field is 1. Empty fields are preserved. Missing fields return empty text. An empty delimiter splits by Unicode code point. |
| `TRIM`, `LTRIM`, `RTRIM` | One argument removes Unicode whitespace; an optional second argument specifies a set of Unicode characters, not a substring. |
| Explicit empty trim set | Removes nothing. It differs from omitting the argument. |
| NULL trim input or trim set | Returns NULL. Non-NULL input values are converted to text; a non-NULL trim set must be text. |
| `ORDER BY x` without NULL placement | NULLs last for both ASC and DESC, preserving tinySQL's previous default. |
| `ORDER BY x [ASC\|DESC] NULLS FIRST\|LAST` | Explicit placement independent of direction; also supported inside OVER. |

Empty strings and NULL remain distinct. SQL predicates retain three-valued
logic: only TRUE passes WHERE, HAVING or an aggregate FILTER. In particular,
NULL inside a NOT IN list can make its result unknown.

To find malformed quantities in an import, exclude missing values before
testing the conversion. This keeps a valid zero distinct from a failed parse.

```sql
SELECT id, quantity
FROM imported_orders
WHERE quantity IS NOT NULL AND TRY_CAST(quantity AS INT) IS NULL;
```

Explicit NULL placement applies to every sort key separately, including
DISTINCT, grouped results, compound queries and LIMIT/OFFSET. Equal complete
sort keys retain input order, including when a bounded heap selects a page.
For a portable application-level tie breaker, specify an additional unique
ORDER BY key.

ORDER BY compares integers, binary floats and exact decimals by their numeric
value. Integers keep their low bits above 2^53. A decimal and a float tie only
when their represented values are equal. Ascending float order places NaN
before negative infinity and treats signed zeros as tied. These rules also
define peers for ordered window functions.

For mixed keys, the ascending value classes are numbers, text, BLOBs,
booleans, timestamps, and other values, in that order. Text compares
lexicographically, including numeric-looking strings. Other values tie within
their class. Explicit and default NULL placement apply separately.

## Filtered and window aggregates

```sql
SELECT category,
       COUNT(*) FILTER (WHERE enabled) AS enabled_rows,
       SUM(amount) FILTER (WHERE enabled) AS enabled_total
FROM entries
GROUP BY category;

SELECT id,
       COUNT(DISTINCT category) FILTER (WHERE enabled) OVER () AS categories,
       SUM(amount) OVER (
           ORDER BY day_number
           RANGE BETWEEN 6 PRECEDING AND CURRENT ROW
       ) AS seven_day_total
FROM entries;
```

FILTER applies to one aggregate, after the query's WHERE and before argument
evaluation and DISTINCT. FALSE and NULL exclude the row. Excluded rows still
exist for grouping and for other aggregates. COUNT returns zero over no selected
rows; SUM/AVG/MIN/MAX return NULL. FILTER is supported in SELECT and HAVING and
before OVER. Scalar and ranking functions reject FILTER; its predicate cannot
contain aggregate or window calls.

The raw single-table aggregate path compiles per-aggregate predicates. It does
not use whole-table COUNT/MAX shortcuts or shared batch sample counts for
filtered projections. Join and materialized aggregate shapes that cannot
apply a per-aggregate predicate use the general aggregate evaluator.

COUNT, SUM, AVG, MIN, MAX and MEDIAN support DISTINCT, also with OVER. Aggregate
windows use the same value and NULL rules as grouped aggregates. With ORDER BY,
an omitted frame includes the partition start through the current row's peers;
without ORDER BY, it includes the whole partition.

ROWS offsets count positions. RANGE offsets count values and require exactly
one numeric ORDER BY column. Integer and decimal comparisons retain exact
precision. NULL keys form a peer group; nonnumeric or nonfinite offset keys
raise an error. PRECEDING/FOLLOWING follow the ordering direction, including
DESC. FIRST_VALUE and LAST_VALUE use these same frame bounds; empty frames
return NULL, while COUNT over an empty frame returns zero.

RANGE offsets currently accept nonnegative integers. There is no datetime
INTERVAL syntax, fractional offset or frame EXCLUDE clause. For day ranges,
order by an integer day number rather than a timestamp or a row index. Window
aggregation currently evaluates each frame with the general accumulator;
support does not imply a specialized sliding-window performance optimization.

Window functions and grouped aggregation cannot share a SELECT scope yet.
Nested aggregate/window arguments and window calls inside FILTER are rejected,
including when hidden within IN, BETWEEN or pattern predicates. Aggregate in a
subquery first, then apply windows to its result:

```sql
SELECT category, total, ROW_NUMBER() OVER (ORDER BY total DESC) AS position
FROM (SELECT category, SUM(amount) AS total FROM entries GROUP BY category) AS grouped;
```

Unknown window sort keys raise an error instead of being treated as NULL keys.
HAVING requires GROUP BY or an aggregate; it is never silently discarded on
an ordinary row query.

## PIVOT

For a table with columns `region`, `category` and `amount`, this query
returns one row per region.

```sql
SELECT region, books, music
FROM sales
PIVOT (SUM(amount) FOR category IN ('Books' AS books, 'Music' AS music))
ORDER BY region;
```

Every additional source column outside the pivot key and aggregate
argument becomes part of the grouping key. Use a subquery to remove
unwanted dimensions. A `WHERE` before `PIVOT` filters the input rows.
Regions that have sales only in other categories still appear. Missing
categories yield NULL for `SUM`, `AVG`, `MIN` and `MAX`, and zero for
`COUNT(amount)`. A NULL category never matches an entry in the list.

## UNPIVOT

`UNPIVOT` turns selected columns of the first `FROM` source into rows
before joins, filtering and aggregation. Each output row retains the
columns outside the `IN` list.

```sql
SELECT region, quarter, amount
FROM quarterly_sales
UNPIVOT (amount FOR quarter IN (q1 AS 'Q1', q2 AS 'Q2'))
ORDER BY region, quarter;
```

For a source row with `region = 'East'`, `q1 = 10` and `q2 = NULL`, this
returns `('East', 'Q1', 10)`. Use `UNPIVOT INCLUDE NULLS` to also return
`('East', 'Q2', NULL)`. The default is `EXCLUDE NULLS`.

Without an explicit label, the name column receives the column name
as written in the list. Values keep their source types. Each source
column can appear once. The two output names must be distinct and
must not collide with retained columns.

## Splitting strings into rows

```sql
SELECT value, ordinal
FROM STRING_SPLIT('alpha::beta::::', '::', 1)
ORDER BY ordinal;
```

STRING_SPLIT accepts a nonempty literal delimiter of any length, including
Unicode. Consecutive and trailing separators retain empty fields. Empty or
NULL input, or a NULL delimiter, yields zero rows while retaining output
column metadata. An empty delimiter raises an error. This is delimiter
splitting, without CSV quoting rules.

The third argument is optional integer 0 or 1. With 1, the result includes
one-based `ordinal`; otherwise it contains only `value`. Ordinals follow input
order, including empty fields. Use ORDER BY ordinal when that order is part of
the query contract. Multi-character delimiters and a parameterized ordinal flag
are tinySQL extensions to T-SQL's STRING_SPLIT behavior.

For fields across columns rather than rows, use TEXT_TO_COLUMNS, which already
supports multi-character delimiters and permits an empty delimiter to split
Unicode characters.
