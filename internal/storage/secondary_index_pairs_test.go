package storage

import (
	"math"
	"reflect"
	"testing"
)

func TestBulkNumericPairs(t *testing.T) {
	table := NewTable("points", []Column{{Name: "lat", Type: FloatType}, {Name: "lon", Type: FloatType}}, false)
	for i := range 8192 {
		table.Rows = append(table.Rows, []any{float64(8 - i%17), float64(i%13 - 6)})
	}
	table.Rows[57] = []any{math.Copysign(0, -1), 0.0}
	table.Rows[58] = []any{math.Inf(-1), math.Inf(1)}
	table.Rows[59] = []any{int64(math.MinInt64), int(math.MaxInt)}
	table.Rows[60] = []any{1, int64(9007199254740993)}
	index := &SecondaryIndex{Name: "bbox", Columns: []string{"lat", "lon"}}
	check := func() {
		t.Helper()
		expected := NewSkipList()
		for i, row := range table.Rows {
			expected.Insert(CanonicalIndexKey(row), i)
		}
		got, err := table.buildSecondaryIndex(index)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got.All(), expected.All()) || got.mutations != expected.mutations {
			t.Fatal("bulk build differs from incremental inserts")
		}
	}
	check()
	index.Unique = true
	if _, err := table.buildSecondaryIndex(index); err == nil {
		t.Fatal("unique build accepted duplicate coordinates")
	}
	index.Unique = false
	table.Rows[8000][0] = nil
	table.Rows[8001][1] = "unknown"
	check()
	table.Rows[8002] = []any{1.0}
	if _, err := table.buildSecondaryIndex(index); err == nil {
		t.Fatal("accepted a short row")
	}
}
