package engine

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPagedNumericRangeViewport(t *testing.T) {
	db := openViewportDB(t, 5000)
	for _, tc := range []struct {
		predicate string
		want      []int
	}{
		{"x > 0 AND x < 4 AND y > 40 AND y < 43 AND id > 1020 ORDER BY id DESC LIMIT 3 OFFSET 1", []int{3041, 2042, 2041}},
		{"x BETWEEN 0 AND 4 AND y = 41 ORDER BY id", []int{41, 1041, 2041, 3041, 4041}},
		{"x BETWEEN 0 AND 4 AND y BETWEEN 40 AND 42 ORDER BY y DESC LIMIT 3 OFFSET 3", []int{3042, 4042, 41}},
		{"x >= 0 AND y >= 0 ORDER BY id DESC LIMIT 2", []int{4999, 4998}},
		{"x >= 0 AND y >= 0 LIMIT 2 OFFSET 1023", []int{1023, 1024}},
		{"x >= 0 AND y > 999 ORDER BY id", nil},
		{"x > 4 ORDER BY id LIMIT 2", nil},
		{"x < 0 LIMIT 2 OFFSET 10", nil},
		{"x BETWEEN 0 AND 4 AND y = 41 ORDER BY id LIMIT 3 OFFSET 100", nil},
	} {
		stmt := mustParse("SELECT id FROM points WHERE kind = 'poi' AND " + tc.predicate)
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatalf("%s: %v", tc.predicate, err)
		}
		var got []int
		for _, row := range rs.Rows {
			got = append(got, expectAsInt(t, row["id"]))
		}
		if !slices.Equal(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.predicate, got, tc.want)
		}
		cs, err := ExecuteColumnar(t.Context(), db, "default", stmt)
		if err != nil || cs.RowCount != len(tc.want) {
			t.Fatalf("%s: columnar result %v, error %v", tc.predicate, cs, err)
		}
		for i, want := range tc.want {
			if got := expectAsInt(t, cs.Values[0][i]); got != want {
				t.Fatalf("%s: columnar row %d: got %d, want %d", tc.predicate, i, got, want)
			}
		}
		if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
			t.Fatalf("%s: unexpected table load or pin: %+v", tc.predicate, stats)
		}
	}
}

func TestPagedNumericRangePhysicalTies(t *testing.T) {
	cfg := storage.StorageConfig{Mode: storage.ModePagedIndex, Path: filepath.Join(t.TempDir(), "ranges"), MaxMemoryBytes: 2 << 20}
	writer, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	for _, sql := range []string{
		"CREATE TABLE hits (id INT, x INT, score INT, v FLOAT64)",
		"CREATE INDEX by_x ON hits(x)",
		"CREATE UNIQUE INDEX by_id ON hits(id)",
		"CREATE INDEX by_v ON hits(v)",
		"INSERT INTO hits VALUES (1, 99, 2, 1), (2, 51, NULL, 1.5), (3, 3, 2, 2), (4, 3, NULL, 0), (5, 1, 2, 3.5)",
	} {
		if _, err := Execute(t.Context(), writer, "default", mustParse(sql)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.ReadOnly = true
	db, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		page string
		want []int64
	}{
		{"ORDER BY score DESC NULLS FIRST", []int64{2, 4, 1, 3, 5}},
		{"ORDER BY score LIMIT 2 OFFSET 1", []int64{3, 5}},
		{"LIMIT 2 OFFSET 1", []int64{2, 3}},
	} {
		stmt := mustParse("SELECT id FROM hits WHERE x BETWEEN 1 AND 99 " + tc.page)
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil {
			t.Fatal(err)
		}
		if len(rs.Rows) != len(tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.page, rs.Rows, tc.want)
		}
		for i, id := range tc.want {
			if got := rs.Rows[i]["id"]; got != id {
				t.Fatalf("%s row %d: got %T(%v), want int64(%d)", tc.page, i, got, got, id)
			}
		}
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
	// FLOAT64 can mix integer and real tags in a single persisted index.
	rs, err := Execute(t.Context(), db, "default", mustParse("SELECT id FROM hits WHERE v BETWEEN 1.0 AND 2.0 ORDER BY id"))
	if err != nil || len(rs.Rows) != 3 || rs.Rows[0]["id"] != int64(1) || rs.Rows[1]["id"] != int64(2) || rs.Rows[2]["id"] != int64(3) {
		t.Fatalf("mixed numeric tags: result %v, error %v", rs, err)
	}
}

func TestPagedNumericRangeUniqueOrder(t *testing.T) {
	table := storage.NewTable("locations", []storage.Column{
		{Name: "tile", Type: storage.IntType},
		{Name: "id", Type: storage.IntType},
		{Name: "keep", Type: storage.IntType},
	}, false)
	// Physical order opposes index order. Keys repeat across tiles.
	for i := 2100; i >= -100; i-- {
		for tile := range 2 {
			table.Rows = append(table.Rows, []any{int64(tile), int64(i), int64(i % 2)})
		}
	}
	if err := table.CreateSecondaryIndex("by_tile", []string{"tile", "id"}, true); err != nil {
		t.Fatal(err)
	}
	db := openPagedSpatialFixture(t, table)
	const query = "SELECT id FROM locations WHERE tile = 1 AND id > -6 AND id <= 2100 AND keep = 0 "
	for _, tc := range []struct {
		page           string
		n, start, step int
	}{
		{"ORDER BY id LIMIT 2 OFFSET 3", 2, 2, 2},
		{"ORDER BY id", 1053, -4, 2},
		{"ORDER BY id LIMIT 4 OFFSET 1051", 2, 2098, 2},
		{"ORDER BY id DESC LIMIT 3", 3, 2100, -2},
	} {
		stmt := mustParseSelect(t, query+tc.page)
		plan, ok, err := buildSimpleSelectPlan(ExecEnv{ctx: t.Context(), tenant: "default", db: db}, stmt)
		if err != nil || !ok || plan.orderedIndexPage != (tc.step > 0) {
			t.Fatalf("%s: unexpected index order, ok=%t, err=%v", tc.page, ok, err)
		}
		rs, err := Execute(t.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != tc.n {
			t.Fatalf("%s: expected %d rows, error %v", tc.page, tc.n, err)
		}
		for i, row := range rs.Rows {
			if got, want := expectAsInt(t, row["id"]), tc.start+i*tc.step; got != want {
				t.Fatalf("%s: row %d has id %d, want %d", tc.page, i, got, want)
			}
		}
	}
}

func TestPagedNumericRangeOpenEndMixedAffinity(t *testing.T) {
	table := storage.NewTable("mixed", []storage.Column{
		{Name: "id", Type: storage.IntType, Affinity: storage.AffinityInteger},
	}, false)
	table.Rows = [][]any{{int64(3)}, {1.5}, {int64(1)}}
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	db := openPagedSpatialFixture(t, table)
	rs, err := Execute(t.Context(), db, "default", mustParse("SELECT id FROM mixed WHERE id >= 1 ORDER BY id LIMIT 2"))
	if err != nil || len(rs.Rows) != 2 || rs.Rows[1]["id"] != 1.5 {
		t.Fatalf("mixed key order: result %v, error %v", rs, err)
	}
}

func BenchmarkPagedNumericRangeOrdered(b *testing.B) {
	db := openViewportDB(b, 100_000)
	stmt := mustParse("SELECT id FROM points WHERE kind='poi' AND x BETWEEN 25 AND 74 AND y BETWEEN 40 AND 42 ORDER BY id DESC LIMIT 10")
	before := db.BackendStats()
	b.ReportAllocs()
	for b.Loop() {
		rs, err := Execute(b.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 10 {
			b.Fatalf("result %v, error %v", rs, err)
		}
	}
	after := db.BackendStats()
	b.ReportMetric(float64(after.PageReads-before.PageReads)/float64(b.N), "reads/op")
	b.ReportMetric(float64(after.LoadCount), "table-loads")
}
