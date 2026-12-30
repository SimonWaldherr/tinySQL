package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func openPagedSpatialFixture(t testing.TB, table *storage.Table) *storage.DB {
	t.Helper()
	cfg := storage.StorageConfig{Mode: storage.ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 64 << 10}
	writer, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err := writer.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.ReadOnly = true
	db, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestPagedVectorSpatialFilter(t *testing.T) {
	table := storage.NewTable("sites", []storage.Column{
		{Name: "id", Type: storage.IntType, Constraint: storage.PrimaryKey},
		{Name: "scope", Type: storage.TextType},
		{Name: "embedding", Type: storage.VectorType},
		{Name: "geom", Type: storage.GeometryType},
		{Name: "body", Type: storage.BlobType},
	}, false)
	point := func(x, y float64) string {
		return fmt.Sprintf(`{"type":"Point","coordinates":[%g,%g]}`, x, y)
	}
	table.Rows = [][]any{
		{int64(1), "private", []float64{1, 0}, point(1, 1)},
		{int64(2), "public", []float64{1, 1}, point(1, 1)},
		{int64(3), "public", "[1,2]", point(2.5, 2.5)},
		{int64(4), "public", []float64{0, 1}, `{"type":"LineString","coordinates":[[0,0],[4,4]]}`, make([]byte, 80<<10)},
		{int64(5), "public", []float64{1, 0}, nil},
		{int64(6), "public", []float64{1, 0}, "invalid"},
		{int64(7), "public", []float64{1, 0}, point(179, 0)},
		{int64(8), "public", []float64{1, 0}, point(-179, 0)},
		{int64(9), "public", []float64{1, 0}, point(539, 0)},
		{int64(10), "public", []float64{1, 0}},
		{int64(11), "public", []float64{1, 0}, point(181, 0)},
	}
	for i := range 128 {
		table.Rows = append(table.Rows, []any{int64(i + 12), "private", []float64{1, 0}, point(42, 1)})
	}
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	db := openPagedSpatialFixture(t, table)
	ref := storage.NewDB()
	defer ref.Close()
	if err := ref.Put("default", table); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { purgeGeoGridCachesFor("default", table.Name) })
	for _, fn := range []string{"VEC_SEARCH_FILTERED", "RAG_SEARCH"} {
		sql := func(selector string) string {
			return fmt.Sprintf(`SELECT id, _vec_distance, _vec_rank FROM %s('sites','embedding','[1,0]',10,'%s') ORDER BY _vec_rank`, fn, selector)
		}
		for _, options := range []string{
			`{"pre_filter":{"equals":{"scope":"public"},"spatial":{"geometry_column":"geom","bbox":[0,0,0.5,0.5]}}}`,
			`{"pre_filter":{"allowed_row_ids":[2,1,4,2,3],"equals":{"scope":"public"},"spatial":{"geometry_column":"geom","bbox":[0,0,3,3]}},"metric":"l2","max_distance":1}`,
			`{"pre_filter":{"spatial":{"geometry_column":"geom","bbox":[178,-1,-178,1]}}}`,
			`{"pre_filter":{"spatial":{"geometry_column":"geom","center":[180,0],"radius_meters":200000}}}`,
			`{"pre_filter":{"allowed_row_ids":[9,7],"spatial":{"geometry_column":"geom","center":[179,0],"radius_meters":1}}}`,
			`{"pre_filter":{"equals":{"scope":"public"},"spatial":{"geometry_column":"geom","polygon":{"type":"Polygon","coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]],[[2,2],[2,3],[3,3],[3,2],[2,2]]]}}}}`,
			`{"pre_filter":{"allowed_row_ids":[],"spatial":{"geometry_column":"geom","bbox":[1,1,1,1]}}}`,
		} {
			query := sql(options)
			want, err := Execute(t.Context(), ref, "default", mustParse(query))
			if err != nil {
				t.Fatal(err)
			}
			got, err := Execute(t.Context(), db, "default", mustParse(query))
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: paged rows %v, resident rows %v (%v)", query, got, want, err)
			}
			cols, err := ExecuteColumnar(t.Context(), db, "default", mustParse(query))
			if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(want)) {
				t.Fatalf("%s: columnar result differs from resident rows (%v)", query, err)
			}
		}
		for _, invalid := range []string{
			`{"geometry_column":"unknown","bbox":[1,1,2,2]}`,
			`{"geometry_column":"geom","bbox":[0,1]}`,
			`{"geometry_column":"geom","center":[181,0],"radius_meters":1}`,
			`{"geometry_column":"geom","bbox":[0,0,1,1],"polygon":{}}`,
		} {
			query := sql(`{"pre_filter":{"allowed_row_ids":[],"spatial":` + invalid + `}}`)
			if _, err := Execute(t.Context(), db, "default", mustParse(query)); err == nil {
				t.Fatal("invalid selector accepted on an empty scope", query)
			}
		}
	}
	// The large BLOB is eligible but outside max_distance. Its row should
	// never reach the materialized table, even when k covers the entire scope.
	args := vecSearchArgs{tableName: table.Name, colName: "embedding", queryVec: []float64{1, 0}, metric: "l2", indexMode: vecIndexFlat, k: 1000}
	opts := &ragPreFilterOptions{Equals: map[string]any{"scope": "public"}, Spatial: &ragSpatialFilterOptions{GeometryColumn: "geom", BBox: []float64{0, 0, 4, 4}}}
	limit := 1.0
	rows, hits, err := pagedFilteredVectors(t.Context(), ExecEnv{db: db}, args, opts, &limit)
	if err != nil || rows == nil || len(rows.Rows) != 1 || len(hits) != 1 || hits[0].distance != 1 || rows.Rows[0][0] != int64(2) {
		t.Fatalf("unexpected materialized winners: %v, %v", hits, err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	stop := errors.New("stop spatial scan")
	cancel(stop)
	if _, _, err := pagedFilteredVectors(ctx, ExecEnv{db: db}, args, opts, nil); !errors.Is(err, stop) {
		t.Fatalf("scan cancellation: %v", err)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 || stats.TransientFrames != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}

// A narrow viewport selects 16 points, each with a large trailing document.
// The baseline materializes the complete relation before applying the grid.
func BenchmarkPagedVectorSpatial(b *testing.B) {
	table := storage.NewTable("sites", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "geom", Type: storage.GeometryType},
		{Name: "embedding", Type: storage.VectorType},
		{Name: "body", Type: storage.BlobType},
	}, false)
	body := make([]byte, 4096)
	for i := range 4096 {
		point := fmt.Sprintf(`{"type":"Point","coordinates":[%d,%d]}`, i%64, i/64)
		table.Rows = append(table.Rows, []any{int64(i), point, []float64{1, float64(i)}, body})
	}
	db := openPagedSpatialFixture(b, table)
	stmt := mustParse(`SELECT id FROM VEC_SEARCH_FILTERED('sites','embedding','[1,0]',10,
		'{"pre_filter":{"spatial":{"geometry_column":"geom","bbox":[0,0,3,3]}}}') ORDER BY _vec_rank`)
	b.ReportAllocs()
	for b.Loop() {
		rs, err := Execute(b.Context(), db, "default", stmt)
		if err != nil || len(rs.Rows) != 10 {
			b.Fatalf("unexpected result %v, %v", rs, err)
		}
		for i, row := range rs.Rows {
			if id, err := toInt(row["id"]); err != nil || id != i/4*64+i%4 {
				b.Fatalf("rank %d: unexpected row %v", i, row)
			}
		}
	}
	b.ReportMetric(float64(db.BackendStats().LoadCount), "table-loads")
}
