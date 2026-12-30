package engine

import (
	"context"
	"errors"
	"slices"
	"testing"
	"unsafe"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestSpatialPointGrid(t *testing.T) {
	table := storage.NewTable("sites", []storage.Column{{Name: "geom", Type: storage.GeometryType}}, false)
	// Occupy only four cells, including negative and upper-bound coordinates.
	for range 1024 {
		for _, point := range []any{
			`{"type":"Point","coordinates":[10,20]}`, nil,
			`{"type":"Point","coordinates":[-10,-20]}`, "invalid",
			`{"type":"Point","coordinates":[10,-20]}`,
			`{"type":"Point","coordinates":[-10,20]}`,
		} {
			table.Rows = append(table.Rows, []any{point})
		}
	}
	idx, err := buildGeoGridIndex(t.Context(), table, 0)
	if err != nil {
		t.Fatal(err)
	}
	g := idx.points
	if g == nil || len(g.rows) != 4096 || len(idx.cells) != 0 || len(idx.columns) != 0 || !slices.IsSorted(g.offsets) {
		t.Fatal("expected a compact grid with one entry per valid row")
	}
	for _, tc := range []struct {
		box [4]float64
		ids []int32
	}{
		{[4]float64{10, 20, 10, 20}, []int32{0}},
		{[4]float64{-2, -2, 2, 2}, nil},
		{[4]float64{10, 20, 10, -20}, []int32{4, 0}},
		{[4]float64{-20, 20, 20, 20}, []int32{5, 0}},
		{[4]float64{-10, -20, -10, -20}, []int32{2}},
	} {
		b := tc.box
		got := idx.candidatesBBox(b[0], b[1], b[2], b[3])
		var want []int32
		for _, id := range tc.ids {
			for ; id < int32(len(table.Rows)); id += 6 {
				want = append(want, id)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("box %v returned unexpected row IDs", b)
		}
		clear(got)
		if !slices.Equal(idx.candidatesBBox(b[0], b[1], b[2], b[3]), want) {
			t.Fatal("candidates alias index")
		}
	}
	key := geoIndexCacheKey{table: table.Name}
	without := *idx
	without.points, without.postingBytes = nil, 0
	charge := idx.estimatedBytes(key) - without.estimatedBytes(key)
	if want := uint64(unsafe.Sizeof(*g)) + 4*uint64(cap(g.rows)+cap(g.offsets)); charge != want {
		t.Fatalf("charged %d for postings, want %d", charge, want)
	}
	// A late non-point geometry must not leave the trial grid visible.
	table.Rows = slices.Repeat(table.Rows, 10)
	table.Rows = append(table.Rows, []any{`{"type":"LineString","coordinates":[[-9.9,-19.9],[9.9,19.9]]}`})
	mixed, err := buildGeoGridIndex(t.Context(), table, 0)
	if err != nil {
		t.Fatal(err)
	}
	if mixed.points != nil || len(mixed.overflow) != 1 || !slices.Equal(mixed.candidatesBBox(-1, -1, 1, 1), []int32{int32(len(table.Rows) - 1)}) {
		t.Fatal("mixed layer lost the line spanning the middle cells")
	}
	if len(mixed.candidatesBBox(9.95, -1, 9.99, 1)) != 0 {
		t.Fatal("disjoint window retained an overflow geometry")
	}
}

func TestSpatialPointGridCancellation(t *testing.T) {
	idx := geoGridIndex{valid: []bool{true}, cellSizeLon: 1, cellSizeLat: 1}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ok, err := idx.buildPointGrid(ctx, 1); ok || !errors.Is(err, context.Canceled) || idx.points != nil {
		t.Fatalf("canceled build: %v, %v", ok, err)
	}
}
