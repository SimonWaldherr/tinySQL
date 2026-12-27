package engine

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func openViewportDB(tb testing.TB, rows int) *storage.DB {
	tb.Helper()
	cfg := storage.StorageConfig{Mode: storage.ModePagedIndex, Path: filepath.Join(tb.TempDir(), "points"), MaxMemoryBytes: 64 << 20}
	db, err := storage.OpenDB(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	for _, query := range []string{
		"CREATE TABLE points (kind TEXT, x REAL, y REAL, id INT)",
		"CREATE INDEX xy ON points(kind,x,y)",
	} {
		if _, err := Execute(tb.Context(), db, "default", mustParse(query)); err != nil {
			tb.Fatal(err)
		}
	}
	table, err := db.Get("default", "points")
	if err != nil {
		tb.Fatal(err)
	}
	table.Rows = make([][]any, rows)
	for i := range table.Rows {
		table.Rows[i] = []any{"poi", float64(i / 1000), float64(i % 1000), i}
	}
	table.Version++
	if err := table.RebuildSecondaryIndexes(); err != nil {
		tb.Fatal(err)
	}
	if err := db.Sync(); err != nil {
		tb.Fatal(err)
	}
	if err := db.Close(); err != nil {
		tb.Fatal(err)
	}
	cfg.ReadOnly = true
	cfg.MaxMemoryBytes = 2 << 20
	reader, err := storage.OpenDB(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = reader.Close() })
	return reader
}

func BenchmarkPagedViewport(b *testing.B) {
	db := openViewportDB(b, 100_000)
	stmt := mustParse("SELECT id FROM points WHERE kind = 'poi' AND x BETWEEN 25 AND 74 AND y BETWEEN 40 AND 42")
	b.ReportAllocs()
	for b.Loop() {
		stream, err := ExecuteStreamWithOptions(b.Context(), db, "default", stmt, StreamOptions{})
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for stream.Next() {
			n++
		}
		stream.Close()
		if err := stream.Err(); err != nil {
			b.Fatal(err)
		}
		if n != 150 {
			b.Fatalf("got %d rows, want 150", n)
		}
		b.ReportMetric(float64(stream.Stats().RowsScanned), "decoded/op")
	}
}

func TestPagedViewportPrunesBeforeDecoding(t *testing.T) {
	db := openViewportDB(t, 5000)
	// The second-axis constraint spans multiple cursor batches. The remaining
	// predicate still has to run on the decoded rows before OFFSET and LIMIT.
	for _, tc := range []struct {
		filter  string
		ids     []int
		decoded uint64
	}{
		{"y > 40 AND y < 43", []int{41, 42, 1041, 1042, 2041, 2042, 3041, 3042, 4041, 4042}, 10},
		{"y >= 999", []int{999, 1999, 2999, 3999, 4999}, 5},
		{"y <= 0", []int{0, 1000, 2000, 3000, 4000}, 5},
		{"y > 999", nil, 0},
		{"y BETWEEN 31 AND 32 AND id > 1020 LIMIT 3 OFFSET 1", []int{1032, 2031, 2032}, 6},
	} {
		stmt := mustParse("SELECT id FROM points WHERE kind='poi' AND x BETWEEN 0 AND 4 AND " + tc.filter)
		stream, err := ExecuteStreamWithOptions(t.Context(), db, "default", stmt, StreamOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var got []int
		for stream.Next() {
			got = append(got, expectAsInt(t, stream.Row()["id"]))
		}
		stream.Close()
		if err := stream.Err(); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, tc.ids) {
			t.Fatalf("%s: got %v, want %v", tc.filter, got, tc.ids)
		}
		if stream.Stats().RowsScanned != tc.decoded {
			t.Fatalf("%s: decoded %d rows, want %d", tc.filter, stream.Stats().RowsScanned, tc.decoded)
		}
	}
	if loads := db.BackendStats().LoadCount; loads != 0 {
		t.Fatalf("loaded table %d times", loads)
	}
}

func TestPagedViewportPrefersSecondAxis(t *testing.T) {
	table := storage.NewTable("points", []storage.Column{
		{Name: "x", Type: storage.FloatType}, {Name: "y", Type: storage.IntType},
	}, false)
	for _, cols := range [][]string{{"x"}, {"x", "y"}} {
		if err := table.CreateSecondaryIndex(strings.Join(cols, ""), cols, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ bound, index string }{
		{"10", "xy"}, {"1.25", "x"}, {"9007199254740992.0", "x"},
	} {
		stmt := mustParseSelect(t, "SELECT x FROM points WHERE x>=0 AND y<="+tc.bound)
		plan, ok := selectRangeIndexWithBounds(table, simpleColumnIndex(table, "points"), stmt.Where, pagedStreamRangeBounds)
		if !ok || plan.index.Name != tc.index {
			t.Fatalf("bound %s: got %v, want %s", tc.bound, plan, tc.index)
		}
	}
}
