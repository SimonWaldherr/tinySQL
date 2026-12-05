package engine

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func executeIndexSQL(t *testing.T, db *storage.DB, sql string) *ResultSet {
	t.Helper()
	stmt, err := NewParser(sql).ParseStatement()
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	rs, err := Execute(context.Background(), db, "default", stmt)
	if err != nil {
		t.Fatalf("execute %q: %v", sql, err)
	}
	return rs
}

func TestSingleTextIndexPointSeekRespectsStatistics(t *testing.T) {
	db := storage.NewDB()
	defer db.Close()
	executeIndexSQL(t, db, `CREATE TABLE text_lookup (key TEXT, payload TEXT)`)
	executeIndexSQL(t, db, `CREATE UNIQUE INDEX text_lookup_key ON text_lookup(key)`)
	executeIndexSQL(t, db, `INSERT INTO text_lookup VALUES ('a', 'hit')`)
	const reversed = `SELECT payload FROM text_lookup AS src WHERE 'a' = src.key`

	plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, mustParse(reversed).(*Select))
	if err != nil || !ok || plan.scanType != "INDEX POINT SEEK" || plan.indexName != "text_lookup_key" {
		t.Fatalf("point plan = %+v, handled=%v error=%v", plan, ok, err)
	}
	if hit := executeIndexSQL(t, db, reversed); len(hit.Rows) != 1 || hit.Rows[0]["payload"] != "hit" {
		t.Fatalf("reversed point lookup = %#v", hit.Rows)
	}
	if miss := executeIndexSQL(t, db, `SELECT payload FROM text_lookup WHERE key = 'missing'`); len(miss.Rows) != 0 {
		t.Fatalf("missing key lookup = %#v", miss.Rows)
	}

	// With fresh statistics this singleton is cheaper to scan than to seek.
	executeIndexSQL(t, db, `ANALYZE text_lookup`)
	plan, ok, err = buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, mustParse(reversed).(*Select))
	if err != nil || !ok || plan.scanType != "TABLE SCAN" {
		t.Fatalf("analyzed point plan = %+v, handled=%v error=%v", plan, ok, err)
	}
}

func TestTextPointSeekUsesExistingConstraintHash(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	executeIndexSQL(t, db, `CREATE VIRTUAL TABLE cache USING keyvalue`)
	executeIndexSQL(t, db, `INSERT INTO cache VALUES ('old', X'2a'), ('tail', X'7f')`)

	table, err := db.Get("default", "cache")
	if err != nil {
		t.Fatal(err)
	}
	env := ExecEnv{ctx: t.Context(), tenant: "default", db: db}
	check := func(key, wantPlan string, wantRows ...int) {
		t.Helper()
		stmt := mustParse("SELECT value FROM cache WHERE key = '" + key + "'").(*Select)
		plan, ok, err := buildSimpleSelectPlan(env, stmt)
		if err != nil || !ok {
			t.Fatalf("plan for %q: handled=%v error=%v", key, ok, err)
		}
		if plan.scanType != wantPlan || plan.rowIDs == nil {
			t.Fatalf("lookup %q used %s with rows %v", key, plan.scanType, plan.rowIDs)
		}
		if !slices.Equal(plan.rowIDs, wantRows) {
			t.Fatalf("lookup %q found rows %v, want %v", key, plan.rowIDs, wantRows)
		}
	}

	const warm = "CONSTRAINT INDEX POINT SEEK"
	check("tail", warm, 1)
	check("absent", warm)
	executeIndexSQL(t, db, `UPDATE cache SET key = 'new' WHERE key = 'old'`)
	check("old", warm)
	check("new", warm, 0)

	// A persisted table has a secondary index but no constraint hash until
	// a statement needs one. A point read can use the persisted entries.
	invalidateConstraintIndexes(table)
	const cold = "INDEX POINT SEEK"
	check("new", cold, 0)
	check("old", cold)
	table.DerivedLock()
	defer table.DerivedUnlock()
	if table.Derived() != nil {
		t.Fatal("point lookup built a cold constraint hash")
	}
}

func TestCompositeSecondaryIndexPointAndPrefixSeek(t *testing.T) {
	db := storage.NewDB()
	executeIndexSQL(t, db, `CREATE TABLE map (zoom_level INT, tile_column INT, tile_row INT, tile_id TEXT)`)
	executeIndexSQL(t, db, `INSERT INTO map VALUES (9, 270, 174, 'a'), (9, 270, 175, 'b'), (9, 271, 174, 'c'), (10, 540, 350, 'd')`)
	executeIndexSQL(t, db, `CREATE UNIQUE INDEX idx_map_zxy ON map(zoom_level, tile_column, tile_row)`)

	table, err := db.Get("default", "map")
	if err != nil {
		t.Fatal(err)
	}
	idx := table.FindSecondaryIndex([]string{"zoom_level", "tile_column", "tile_row"})
	// idx.Entries is a serialization-only artifact now (materialized only at a
	// persistence boundary, not kept in sync on every mutation), so check the
	// live skip-list key count via idx.Len() instead of reading Entries here.
	if idx == nil || idx.Len() != 4 {
		t.Fatalf("materialized index = %#v", idx)
	}

	point := executeIndexSQL(t, db, `SELECT tile_id FROM map WHERE zoom_level = 9 AND tile_column = 270 AND tile_row = 175`)
	if len(point.Rows) != 1 || point.Rows[0]["tile_id"] != "b" {
		t.Fatalf("point lookup = %#v", point.Rows)
	}
	noHit := executeIndexSQL(t, db, `SELECT tile_id FROM map WHERE zoom_level = 9 AND tile_column = 270 AND tile_row = 999`)
	if len(noHit.Rows) != 0 {
		t.Fatalf("negative lookup = %#v", noHit.Rows)
	}
	prefix := executeIndexSQL(t, db, `SELECT tile_id FROM map WHERE zoom_level = 9 AND tile_column = 270`)
	if len(prefix.Rows) != 2 || prefix.Rows[0]["tile_id"] != "a" || prefix.Rows[1]["tile_id"] != "b" {
		t.Fatalf("prefix lookup = %#v", prefix.Rows)
	}

	explain := executeIndexSQL(t, db, `EXPLAIN SELECT tile_id FROM map WHERE zoom_level = 9 AND tile_column = 270 AND tile_row = 175`)
	found := false
	for _, row := range explain.Rows {
		detail, _ := row["detail"].(string)
		if row["operation"] == "INDEX POINT SEEK" &&
			strings.Contains(detail, "index=idx_map_zxy") &&
			strings.Contains(detail, "predicates=zoom_level = ?, tile_column = ?, tile_row = ?") &&
			strings.Contains(detail, "covering_index=false") {
			found = true
		}
	}
	if !found {
		t.Fatalf("EXPLAIN did not report composite index seek: %#v", explain.Rows)
	}

	analyze := executeIndexSQL(t, db, `EXPLAIN ANALYZE SELECT tile_id FROM map WHERE zoom_level = 9 AND tile_column = 270 AND tile_row = 175`)
	if len(analyze.Rows) == 0 || analyze.Rows[len(analyze.Rows)-1]["operation"] != "ANALYZE" {
		t.Fatalf("EXPLAIN ANALYZE result = %#v", analyze.Rows)
	}
}

func TestSecondaryIndexUniqueInvalidationAndSnapshotPersistence(t *testing.T) {
	db := storage.NewDB()
	executeIndexSQL(t, db, `CREATE TABLE map (zoom_level INT, tile_column INT, tile_row INT, tile_id TEXT)`)
	executeIndexSQL(t, db, `INSERT INTO map VALUES (1, 2, 3, 'one')`)
	executeIndexSQL(t, db, `CREATE UNIQUE INDEX idx_map_zxy ON map(zoom_level, tile_column, tile_row)`)
	stmt, err := NewParser(`INSERT INTO map VALUES (1, 2, 3, 'duplicate')`).ParseStatement()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Execute(context.Background(), db, "default", stmt); err == nil {
		t.Fatal("duplicate composite key unexpectedly inserted")
	}
	executeIndexSQL(t, db, `INSERT INTO map VALUES (1, 2, 4, 'two')`)
	executeIndexSQL(t, db, `DELETE FROM map WHERE tile_id = 'one'`)
	got := executeIndexSQL(t, db, `SELECT tile_id FROM map WHERE zoom_level = 1 AND tile_column = 2 AND tile_row = 4`)
	if len(got.Rows) != 1 || got.Rows[0]["tile_id"] != "two" {
		t.Fatalf("lookup after invalidation = %#v", got.Rows)
	}

	path := filepath.Join(t.TempDir(), "snapshot.gob")
	if err := storage.SaveToFile(db, path); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.LoadFromFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Close releases the WAL handle LoadFromFile attaches; without this the
	// TempDir cleanup fails on Windows (file in use).
	defer reopened.Close()
	table, err := reopened.Get("default", "map")
	if err != nil {
		t.Fatal(err)
	}
	if table.FindSecondaryIndex([]string{"zoom_level", "tile_column", "tile_row"}) == nil {
		t.Fatal("secondary index missing after snapshot reopen")
	}
	got = executeIndexSQL(t, reopened, `SELECT tile_id FROM map WHERE zoom_level = 1 AND tile_column = 2 AND tile_row = 4`)
	if len(got.Rows) != 1 || got.Rows[0]["tile_id"] != "two" {
		t.Fatalf("reopened lookup = %#v", got.Rows)
	}
}

// TestAppendOnlyRollbackRemovesIndexEntriesOnUniqueViolation guards
// canSnapshotAppendOnly/restoreAppendOnlyTable (exec_statement.go /
// statement_snapshot.go) now allowing the cheap append-only rollback path for
// a table with secondary indexes, not just an index-free one: a multi-row
// INSERT that fails partway through — here, a later row's key colliding with
// an earlier row of the SAME statement under a UNIQUE index — must roll back
// every row this statement appended, in the table AND in every secondary
// index, exactly as the old full-table-clone snapshot did. A stale index
// entry surviving the rollback would let a later INSERT's row silently alias
// it (same rowID, different content) instead of being cleanly absent.
func TestAppendOnlyRollbackRemovesIndexEntriesOnUniqueViolation(t *testing.T) {
	db := storage.NewDB()
	executeIndexSQL(t, db, `CREATE TABLE t (id INT, val TEXT)`)
	executeIndexSQL(t, db, `CREATE UNIQUE INDEX idx_t_id ON t(id)`)
	executeIndexSQL(t, db, `INSERT INTO t VALUES (1, 'first')`)

	stmt, err := NewParser(`INSERT INTO t VALUES (2, 'a'), (3, 'b'), (2, 'c')`).ParseStatement()
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if _, err := Execute(context.Background(), db, "default", stmt); err == nil {
		t.Fatalf("want a unique-constraint error from the duplicate id=2 row, got none")
	}

	table, err := db.Get("default", "t")
	if err != nil {
		t.Fatal(err)
	}
	if len(table.Rows) != 1 {
		t.Fatalf("want the failed statement's rows fully rolled back (only the pre-existing id=1 row left), got %d rows: %#v", len(table.Rows), table.Rows)
	}

	idx := table.FindSecondaryIndex([]string{"id"})
	if idx == nil {
		t.Fatal("expected idx_t_id to still exist")
	}
	if idx.Len() != 1 {
		t.Fatalf("want exactly the pre-existing id=1 key left in the index, got %d keys", idx.Len())
	}
	// Re-insert id=2 (freed by the rollback) to prove the index has no stale
	// leftover entry: neither one that would spuriously reject it as a
	// duplicate, nor one that could alias a NEW row landing at the same row
	// position.
	executeIndexSQL(t, db, `INSERT INTO t VALUES (2, 'retry')`)
	got := executeIndexSQL(t, db, `SELECT val FROM t WHERE id = 2`)
	if len(got.Rows) != 1 || got.Rows[0]["val"] != "retry" {
		t.Fatalf("id=2 lookup after retry = %#v", got.Rows)
	}
}

func TestSecondaryIndexMixedNumericEqualityFallsBackToCorrectScan(t *testing.T) {
	db := storage.NewDB()
	executeIndexSQL(t, db, `CREATE TABLE values_by_id (id ANY, value TEXT)`)
	executeIndexSQL(t, db, `INSERT INTO values_by_id VALUES (1, 'int'), (1.0, 'float'), ('1', 'text')`)
	executeIndexSQL(t, db, `CREATE INDEX idx_values_by_id ON values_by_id(id)`)

	for _, sql := range []string{
		`SELECT value FROM values_by_id WHERE id = 1`,
		`SELECT value FROM values_by_id WHERE id = 1.0`,
	} {
		rs := executeIndexSQL(t, db, sql)
		if len(rs.Rows) != 2 || rs.Rows[0]["value"] != "int" || rs.Rows[1]["value"] != "float" {
			t.Fatalf("%s = %#v; want int and float rows", sql, rs.Rows)
		}
	}
}

func TestPrimaryKeyConstraintIndexPointSeek(t *testing.T) {
	db := storage.NewDB()
	executeIndexSQL(t, db, `CREATE TABLE users (id INT PRIMARY KEY, name TEXT)`)
	executeIndexSQL(t, db, `INSERT INTO users VALUES (1, 'Ada'), (2, 'Grace'), (3, 'Linus')`)

	stmt := mustParse(`SELECT name FROM users WHERE id = 2`).(*Select)
	plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: context.Background(), tenant: "default", db: db}, stmt)
	if err != nil || !ok {
		t.Fatalf("primary-key plan = %#v, ok=%v, err=%v", plan, ok, err)
	}
	if plan.scanType != "CONSTRAINT INDEX POINT SEEK" || plan.indexName != "id" || len(plan.rowIDs) != 1 || plan.rowIDs[0] != 1 {
		t.Fatalf("primary-key access path = %#v", plan)
	}
	if !plan.filterFullyCovered {
		t.Fatal("fully indexed primary-key lookup should skip duplicate filtering")
	}

	rs, err := Execute(context.Background(), db, "default", stmt)
	if err != nil || len(rs.Rows) != 1 || rs.Rows[0]["name"] != "Grace" {
		t.Fatalf("primary-key lookup = %#v, err=%v", rs, err)
	}

	// 2.0 compares equal to the stored integer 2. The constraint seek merges
	// compatible numeric buckets, preserving SQL's numeric equality semantics.
	floatStmt := mustParse(`SELECT name FROM users WHERE id = 2.0`).(*Select)
	floatPlan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: context.Background(), tenant: "default", db: db}, floatStmt)
	if err != nil || !ok {
		t.Fatalf("numeric compatibility plan = %#v, ok=%v, err=%v", floatPlan, ok, err)
	}
	if floatPlan.scanType != "CONSTRAINT INDEX POINT SEEK" || len(floatPlan.rowIDs) != 1 || floatPlan.rowIDs[0] != 1 {
		t.Fatalf("numeric compatibility access path = %#v", floatPlan)
	}
	rs, err = Execute(context.Background(), db, "default", floatStmt)
	if err != nil || len(rs.Rows) != 1 || rs.Rows[0]["name"] != "Grace" {
		t.Fatalf("numeric compatibility lookup = %#v, err=%v", rs, err)
	}

	residualStmt := mustParse(`SELECT name FROM users WHERE id = 2 AND name = 'Ada'`).(*Select)
	residualPlan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: context.Background(), tenant: "default", db: db}, residualStmt)
	if err != nil || !ok {
		t.Fatalf("residual primary-key plan = %#v, ok=%v, err=%v", residualPlan, ok, err)
	}
	if residualPlan.filterFullyCovered {
		t.Fatal("additional non-indexed predicate must retain filtering")
	}
	rs, err = Execute(context.Background(), db, "default", residualStmt)
	if err != nil || len(rs.Rows) != 0 {
		t.Fatalf("residual primary-key lookup = %#v, err=%v", rs, err)
	}

	missing := execSQL(t, db, `SELECT name FROM users WHERE id = 99`)
	if len(missing.Rows) != 0 {
		t.Fatalf("negative primary-key lookup = %#v", missing.Rows)
	}
}
