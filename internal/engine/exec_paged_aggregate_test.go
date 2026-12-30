package engine

import (
	"bytes"
	"context"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPagedCatalogCount(t *testing.T) {
	const n = 4097
	db := openViewportDB(t, n)
	for _, tc := range []struct {
		query string
		op    string
	}{
		{"EXPLAIN SELECT COUNT(*) FROM points", "PAGED CATALOG COUNT"},
		{"EXPLAIN SELECT COUNT(*) FROM points WHERE id > 3", "PAGED TABLE SCAN"},
		{"EXPLAIN SELECT x, SUM(y) FROM points GROUP BY x", "PAGED TABLE SCAN"},
		{"EXPLAIN SELECT COUNT(*) FROM points WHERE kind='poi' AND x=2.0 AND y=42.0", "PAGED INDEX POINT SEEK"},
		{"EXPLAIN SELECT SUM(id) FROM points WHERE kind='poi' AND x BETWEEN 1 AND 3", "PAGED INDEX RANGE SCAN"},
	} {
		rs, err := Execute(t.Context(), db, "default", mustParse(tc.query))
		if err != nil || !explainOps(rs)[tc.op] {
			t.Fatalf("%s: got %v, %v", tc.query, rs, err)
		}
	}
	// EXPLAIN has populated the schema cache. No data pages are needed.
	before := db.BackendStats()
	for _, suffix := range []string{"", " HAVING COUNT(*) > 5000", " LIMIT 1 OFFSET 1"} {
		stmt := mustParse("SELECT COUNT(*) AS all_rows, COUNT(1) AS ones, COUNT(NULL) AS nulls FROM points" + suffix)
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		if suffix != "" {
			if len(rs.Rows) != 0 {
				t.Fatalf("unexpected count after %s: %v", suffix, rs.Rows)
			}
		} else if len(rs.Rows) != 1 || expectAsInt(t, rs.Rows[0]["all_rows"]) != n ||
			expectAsInt(t, rs.Rows[0]["ones"]) != n || expectAsInt(t, rs.Rows[0]["nulls"]) != 0 {
			t.Fatalf("bad counts: %v", rs.Rows)
		}
	}
	if after := db.BackendStats(); after.PageReads != before.PageReads || after.LoadCount != 0 || after.PinnedPages != 0 {
		t.Fatalf("count accessed data pages: before=%+v after=%+v", before, after)
	}
	for _, tc := range []struct {
		predicate  string
		count, sum int
	}{
		{"x=2.0 AND y=42.0", 1, 2042},
		{"x=2.0 AND y=42.0 AND id=0", 0, 0},
		{"x BETWEEN 1 AND 3 AND y>40 AND y<43", 6, 12249},
		// The range exceeds the locator buffer. The fallback must not
		// count any of the rows in the first batch twice.
		{"x BETWEEN 0 AND 4 AND id%2=0", 2049, 2048 * 2049},
	} {
		stmt := mustParse("SELECT COUNT(*) AS n, SUM(id) AS total FROM points WHERE kind='poi' AND " + tc.predicate)
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 1 || expectAsInt(t, rs.Rows[0]["n"]) != tc.count {
			t.Fatalf("%s: wrong count, result %v, error %v", tc.predicate, rs, err)
		}
		total := rs.Rows[0]["total"]
		if (tc.count == 0 && total != nil) || (tc.count != 0 && expectAsInt(t, total) != tc.sum) {
			t.Fatalf("%s: total=%v", tc.predicate, total)
		}
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}

func TestPagedAggregateMatchesResident(t *testing.T) {
	dir := t.TempDir()
	builder, err := storage.OpenPagedArtifactBuilder(dir, 2<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer builder.Close()
	table := storage.NewTable("facts", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "category", Type: storage.TextType},
		{Name: "amount", Type: storage.IntType}, {Name: "payload", Type: storage.BlobType},
		{Name: "k", Type: storage.BlobType},
		{Name: "run", Type: storage.IntType}, {Name: "region", Type: storage.TextType},
		{Name: "coordinate", Type: storage.FloatType},
	}, false)
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	if err := builder.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	for i := range 257 {
		var amount any = int64(i%13 - 7)
		if i%7 == 0 {
			amount = nil
		}
		// Put the grouping BLOB after an overflow payload. Its storage
		// must survive reuse of the decoder scratch on subsequent rows.
		payload := bytes.Repeat([]byte{byte(i)}, 5000)
		// The unique index order differs from group encounter order.
		row := []any{
			int64(i * 127 % 257), []any{"a", "b", nil}[i%3], amount, payload, []byte{byte(i % 5)},
			int64(i / 3), string(rune('z' - i/12)), math.Copysign(float64(i/10), float64(4-i)),
		}
		table.Rows = append(table.Rows, row)
	}
	for _, rows := range [][][]any{table.Rows[:100], table.Rows[100:]} {
		if ok, err := builder.AppendRowsFast("default", table.Name, rows); err != nil || !ok {
			t.Fatalf("append: %t %v", ok, err)
		}
	}
	if err := builder.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := storage.OpenDB(storage.StorageConfig{Path: dir, Mode: storage.ModePagedIndex, ReadOnly: true, MaxMemoryBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	resident := storage.NewDB()
	defer resident.Close()
	if err := table.RebuildSecondaryIndexes(); err != nil {
		t.Fatal(err)
	}
	if err := resident.Put("default", table); err != nil {
		t.Fatal(err)
	}
	const byRun = "SELECT run, SUM(amount) AS total, MIN(amount) AS m, COUNT(*) AS n FROM facts GROUP BY run ORDER BY total DESC, n LIMIT 4 OFFSET 2"
	const byRegion = "SELECT region, COUNT(*) AS n FROM facts GROUP BY region ORDER BY n LIMIT 2"
	const byCoordinate = "SELECT coordinate, COUNT(*) AS n FROM facts GROUP BY coordinate ORDER BY n LIMIT 4"
	const unordered = "SELECT id, COUNT(*) AS n FROM facts GROUP BY id ORDER BY n LIMIT 7"
	for _, query := range []string{
		"SELECT COUNT(*) AS n FROM facts",
		"SELECT COUNT(*) AS n, COUNT(amount) AS c, SUM(amount) AS s, AVG(amount) AS a, MIN(amount) AS lo, MAX(amount) AS hi FROM facts WHERE id BETWEEN 10 AND 200",
		"SELECT COUNT(DISTINCT amount) AS n FROM facts",
		"SELECT category, MIN(id) AS first_id FROM facts WHERE id BETWEEN 10 AND 200 GROUP BY category",
		"SELECT category, COUNT(*) AS n, SUM(amount*2) AS total FROM facts GROUP BY category HAVING COUNT(*) > 1 ORDER BY total, category LIMIT 2 OFFSET 1",
		"SELECT category, amount, COUNT(*) FILTER (WHERE id < 75) AS small FROM facts GROUP BY category, amount",
		"SELECT COUNT(*) AS n, SUM(amount) AS s FROM facts WHERE id < 0",
		"SELECT amount, COUNT(*) AS n FROM facts WHERE id < 0 GROUP BY amount",
		"SELECT id % 4 AS bucket, COUNT(*) AS n FROM facts GROUP BY id % 4 ORDER BY bucket",
		"SELECT k, COUNT(*) AS n FROM facts GROUP BY k",
		"SELECT MIN(payload) AS low, MAX(payload) AS high FROM facts",
		"SELECT run, COUNT(*) AS n FROM facts GROUP BY run ORDER BY run LIMIT 1 OFFSET 100",
		byRun, byRegion, byCoordinate, unordered,
	} {
		t.Run(query, func(t *testing.T) {
			stmt := mustParse(query)
			want, err := Execute(t.Context(), resident, "default", stmt)
			if err != nil {
				t.Fatal(err)
			}
			if query == byRun || query == byRegion || query == byCoordinate || query == unordered {
				env := ExecEnv{ctx: t.Context(), db: db, tenant: "default"}
				plan, ok, err := buildSimpleAggregatePlan(env, stmt.(*Select))
				if err != nil || !ok || plan.paged == nil {
					t.Fatalf("expected a paged aggregate plan: %v", err)
				}
				_, used, err := executePagedGroupPage(env, plan, plan.pagedAggregateSource(env.tenant), nil)
				if err != nil || used != (query != unordered) {
					t.Fatalf("bounded page used=%v, error %v", used, err)
				}
			}
			got, err := Execute(t.Context(), db, "default", stmt)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("paged result differs from resident result, error %v", err)
			}
			columns, err := ExecuteColumnar(t.Context(), db, "default", stmt)
			if err != nil || !reflect.DeepEqual(*columns, columnarFromRows(want)) {
				t.Fatalf("columnar result differs from resident result, error %v", err)
			}
			if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
				t.Fatalf("unexpected table load or pin: %+v", stats)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Execute(ctx, db, "default", mustParse("SELECT SUM(amount) FROM facts")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled scan: %v", err)
	}
}
