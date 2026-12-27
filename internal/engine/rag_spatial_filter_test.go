package engine

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestRetrievalDenseSpatialScope(t *testing.T) {
	table := storage.NewTable("spatial_scope", []storage.Column{{Name: "geom", Type: storage.GeometryType}}, false)
	t.Cleanup(func() { purgeGeoGridCachesFor("default", table.Name) })
	geometries := []any{
		`{"type":"Point","coordinates":[179,0]}`,
		`{"type":"Point","coordinates":[-179,0]}`,
		`{"type":"Point","coordinates":[178,0]}`,
		`{"type":"Point","coordinates":[179,1]}`,
		// Its extent touches both windows, but the centroid is near Greenwich.
		`{"type":"LineString","coordinates":[[-179,0],[179,0]]}`,
		`{"type":"Point","coordinates":[0,0]}`,
		`{"type":"Point","coordinates":[539,0]}`,
		nil, "invalid",
	}
	var selected []int
	for i := range 1025 {
		table.Rows = append(table.Rows, []any{geometries[i%len(geometries)]})
		if i%2 == 0 {
			selected = append(selected, i)
		}
	}
	for _, tc := range []struct {
		name string
		opts ragSpatialFilterOptions
		want []int
	}{
		{"dateline", ragSpatialFilterOptions{BBox: []float64{178, -1, -178, 1}}, []int{0, 1, 2, 3, 4}},
		{"radius", ragSpatialFilterOptions{Center: []float64{180, 0}, RadiusMeters: 300000}, []int{0, 1, 2, 3}},
		{"polygon", ragSpatialFilterOptions{Polygon: json.RawMessage(`{"type":"Polygon","coordinates":[[[178,-1],[180,-1],[180,1],[178,1],[178,-1]]]}`)}, []int{0, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.opts.GeometryColumn = "geom"
			for _, scope := range [][]int{nil, {}, selected} {
				var want []int
				for i := range table.Rows {
					if slices.Contains(tc.want, i%len(geometries)) && (scope == nil || slices.Contains(scope, i)) {
						want = append(want, i)
					}
				}
				got, err := ragRowsForSpatialFilter(t.Context(), "default", table, &tc.opts, slices.Clone(scope), scope != nil)
				if err != nil || !slices.Equal(got, want) {
					t.Fatalf("scope %d: got %d rows, want %d in physical order, err = %v", len(scope), len(got), len(want), err)
				}
			}
		})
	}
}

func TestDenseSpatialCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	idx := &geoGridIndex{valid: make([]bool, 512), bboxes: make([]geoEditBBox, 512), centroids: make([]geoGridCentroid, 512)}
	candidates := make([]int32, len(idx.valid))
	for i := range candidates {
		candidates[i], idx.valid[i] = int32(i), true
	}
	rows, err := ragDenseSpatialRows(ctx, idx, candidates, nil, func(geoEditBBox, geoGridCentroid) bool {
		cancel()
		return true
	})
	if !errors.Is(err, context.Canceled) || len(rows) != 0 {
		t.Fatalf("got %d rows, err = %v", len(rows), err)
	}
}

func BenchmarkRetrievalSpatialScope(b *testing.B) {
	table := geoSpeedTable(b, false)
	b.Cleanup(func() { purgeGeoGridCachesFor("default", table.Name) })
	if _, err := getGeoGridIndex(b.Context(), "default", table, 1); err != nil {
		b.Fatal(err)
	}
	scope := make([]int, 1000)
	for i := range scope {
		scope[i] = i * 20
	}
	for _, tc := range []struct {
		name string
		opts ragSpatialFilterOptions
	}{
		{"bbox", ragSpatialFilterOptions{BBox: []float64{2, 2, 18, 8}}},
		{"polygon", ragSpatialFilterOptions{Polygon: json.RawMessage(`{"type":"Polygon","coordinates":[[[2,2],[18,2],[18,8],[2,8],[2,2]]]}`)}},
		{"radius", ragSpatialFilterOptions{Center: []float64{10, 5}, RadiusMeters: 700000}},
	} {
		tc.opts.GeometryColumn = "geom"
		b.Run(tc.name, func(b *testing.B) {
			buf := make([]int, len(scope))
			b.ReportAllocs()
			for b.Loop() {
				copy(buf, scope)
				got, err := ragRowsForSpatialFilter(b.Context(), "default", table, &tc.opts, buf, true)
				if err != nil || len(got) == 0 || len(got) > len(scope) {
					b.Fatalf("got %d rows, err = %v", len(got), err)
				}
			}
		})
	}
}

func TestRetrievalIndexedScopeMatchesGrid(t *testing.T) {
	table := geoSpeedTable(t, false)
	t.Cleanup(func() { purgeGeoGridCachesFor("default", table.Name) })
	table.Rows[0][1] = nil
	table.Rows[20][1] = "invalid"
	table.Rows[40][1] = `{"type":"LineString","coordinates":[[0,4],[3,4]]}`
	scope := make([]int, 1000)
	for i := range scope {
		scope[i] = i * 20
	}
	check := func(opts ragSpatialFilterOptions) {
		t.Helper()
		opts.GeometryColumn = "geom"
		all, err := ragRowsForSpatialFilter(t.Context(), "default", table, &opts, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		want := ragIntersectRowIDs(scope, all)
		got, err := ragRowsForSpatialFilter(t.Context(), "default", table, &opts, slices.Clone(scope), true)
		if err != nil || len(want) == 0 || !slices.Equal(got, want) {
			t.Fatalf("filter %+v returned %d rows, want %d in grid order, err = %v", opts, len(got), len(want), err)
		}
	}
	check(ragSpatialFilterOptions{BBox: []float64{2, 2, 18, 8}})
	check(ragSpatialFilterOptions{BBox: []float64{4, 4, 4.1, 4.1}})
	check(ragSpatialFilterOptions{Polygon: json.RawMessage(`{"type":"Polygon","coordinates":[[[2,2],[18,2],[18,8],[2,8],[2,2]],[[6,4],[6,6],[12,6],[12,4],[6,4]]]}`)})
	check(ragSpatialFilterOptions{Center: []float64{10, 5}, RadiusMeters: 700000})

	// A wrapped longitude passes the distance test but is outside the grid
	// search window. This broad query must still respect that window.
	table.Rows[0][1] = `{"type":"Point","coordinates":[370,5]}`
	table.Version++
	check(ragSpatialFilterOptions{Center: []float64{10, 5}, RadiusMeters: 15000000})
}

func retrievalViewportTable(tb testing.TB) *storage.Table {
	points := geoSpeedTable(tb, false)
	table := storage.NewTable("retrieval_viewports", []storage.Column{
		{Name: "collection", Type: storage.TextType},
		{Name: "geom", Type: storage.GeometryType},
	}, false)
	table.Rows = points.Rows
	for i, row := range table.Rows {
		row[0] = "public"
		if i%2 == 0 {
			row[0] = "private"
		}
	}
	tb.Cleanup(func() {
		purgeRAGPreFilterCachesFor(table.Name)
		purgeGeoGridCachesFor("default", table.Name)
	})
	if _, err := getGeoGridIndex(tb.Context(), "default", table, 1); err != nil {
		tb.Fatal(err)
	}
	return table
}

// Vary the viewport to miss the result cache while reusing the spatial grid.
func BenchmarkRetrievalViewportMetadata(b *testing.B) {
	table := retrievalViewportTable(b)
	box := []float64{4, 4, 4.9, 4.9}
	opts := &ragPreFilterOptions{
		Equals:  map[string]any{"collection": "public"},
		Spatial: &ragSpatialFilterOptions{GeometryColumn: "geom", BBox: box},
	}
	b.ReportAllocs()
	for b.Loop() {
		box[0] = math.Nextafter(box[0], 5)
		result, err := ragBuildRowFilterContext(b.Context(), "default", table, opts)
		if err != nil || len(result.rows) != 50 {
			b.Fatalf("unexpected viewport selection: %v, %v", result, err)
		}
	}
}

func TestRetrievalViewportMetadata(t *testing.T) {
	table := retrievalViewportTable(t)
	opts := &ragPreFilterOptions{
		Equals:  map[string]any{"collection": "public"},
		Spatial: &ragSpatialFilterOptions{GeometryColumn: "geom", BBox: []float64{4, 4, 4.3, 4.1}},
	}
	predicates, err := ragNormalizeEqualityPredicates(table, opts.Equals)
	if err != nil {
		t.Fatal(err)
	}
	if !ragPreferViewport("default", table, opts.Spatial, predicates) {
		t.Fatal("expected selective warm viewport")
	}
	check := func(want ...int) {
		t.Helper()
		got, err := ragBuildRowFilterContext(t.Context(), "default", table, opts)
		if err != nil || !slices.Equal(got.rows, want) {
			t.Fatalf("got %v, %v, want %v", got, err, want)
		}
	}
	check(8041, 8043, 8241, 8243)
	opts.IDColumn = "collection"
	opts.AllowedRowIDs = []any{"private"}
	check()
	opts.AllowedRowIDs = []any{}
	check()
	opts.IDColumn, opts.AllowedRowIDs = "", nil
	opts.Spatial.BBox = []float64{4.3, 4, 4.3, 4}
	check(8043)
	opts.Spatial.BBox = []float64{21, 1, 22, 2}
	check()
	opts.Spatial.BBox = []float64{21, 2, 22, 1}
	if _, err := ragBuildRowFilter(table, opts); err == nil {
		t.Fatal("accepted reversed latitudes outside grid")
	}
	opts.Spatial.BBox = []float64{-180, -90, 180, 90}
	if ragPreferViewport("default", table, opts.Spatial, predicates) {
		t.Fatal("expected metadata-first plan for global window")
	}
	opts.Spatial.BBox = []float64{4, 4, 4.3, 4.1}
	if err := table.CreateSecondaryIndex("collection_idx", []string{"collection"}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := getGeoGridIndex(t.Context(), "default", table, 1); err != nil {
		t.Fatal(err)
	}
	if ragPreferViewport("default", table, opts.Spatial, predicates) {
		t.Fatal("expected metadata index to keep precedence")
	}
	check(8041, 8043, 8241, 8243)
}
