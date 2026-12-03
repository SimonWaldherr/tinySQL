package engine

import (
	"math"
	"math/big"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestDenseIntegerDistinctCountMatchesFallback(t *testing.T) {
	db := storage.NewDB()
	t.Cleanup(func() { _ = db.Close() })
	table := storage.NewTable("dense_distinct", []storage.Column{{Name: "v", Type: storage.IntType}}, false)
	for i := range aggregateBatchMinRows * 2 {
		value := i*17%aggregateBatchMinRows - aggregateBatchMinRows/2
		var raw any = value
		if i >= aggregateBatchMinRows {
			raw = int64(value)
		}
		if i%13 == 0 {
			raw = nil
		}
		table.Rows = append(table.Rows, []any{raw})
	}
	if err := db.Put("default", table); err != nil {
		t.Fatal(err)
	}
	const query = `SELECT COUNT(DISTINCT v) AS n FROM dense_distinct`
	for _, tail := range []string{"", " LIMIT 0", " LIMIT 1 OFFSET 1"} {
		got, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(query+tail))
		if err != nil || !profiledDenseIntegerDistinctCount(profile) {
			t.Fatalf("%s: expected dense integer count, err = %v", tail, err)
		}
		want := execSQL(t, db, query+" WHERE 1=1"+tail)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: dense count = %#v, fallback = %#v", tail, got, want)
		}
	}

	// An integer column may contain mixed runtime values in raw storage.
	// Late non-integer keys use the canonical text equality of the ordinary set.
	for _, mixed := range []any{"0", float64(0), big.NewRat(0, 1)} {
		table.Rows[len(table.Rows)-1][0] = mixed
		got, profile, err := ExecuteWithProfile(t.Context(), db, "default", mustParse(query))
		if err != nil || profiledDenseIntegerDistinctCount(profile) {
			t.Fatalf("mixed %T input: expected fallback, err = %v", mixed, err)
		}
		want := execSQL(t, db, query+" WHERE 1=1")
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("mixed %T count = %#v, fallback = %#v", mixed, got, want)
		}
	}
}

func TestDenseIntegerDistinctCountBounds(t *testing.T) {
	for _, tc := range []struct {
		name  string
		rows  [][]any
		count int
		used  bool
	}{
		{"low signed endpoint", [][]any{{int64(math.MinInt64)}, {nil}, {int64(math.MinInt64 + 2)}, {int64(math.MinInt64)}}, 2, true},
		{"high signed endpoint", [][]any{{int64(math.MaxInt64)}, {int64(math.MaxInt64 - 2)}, {int64(math.MaxInt64)}}, 2, true},
		{"both signed endpoints", [][]any{{int64(math.MinInt64)}, {int64(math.MaxInt64)}}, 0, false},
		{"all NULL", [][]any{{nil}, {nil}}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count, used, err := countDenseIntegerValues(t.Context(), tc.rows, 0)
			if used != tc.used || count != tc.count || err != nil {
				t.Fatalf("count=%d, used=%t, err=%v", count, used, err)
			}
		})
	}

	rows := make([][]any, aggregateBatchMinRows)
	endpoints := [2][]any{{0}, {2*aggregateBatchMinRows - 1}}
	for i := range rows {
		rows[i] = endpoints[i%2]
	}
	if _, used, err := countDenseIntegerValues(t.Context(), rows, 0); used || err != nil {
		t.Fatalf("sparse range should fall back, used=%t, err=%v", used, err)
	}
}

func profiledDenseIntegerDistinctCount(profile QueryProfile) bool {
	for _, stage := range profile.Stages {
		if stage.Detail == "dense integer bitmap" && stage.Rows == 1 {
			return true
		}
	}
	return false
}
