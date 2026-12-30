package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPagedVectorSearch(t *testing.T) {
	enableIsolatedVectorResultCache(t)
	cfg := storage.StorageConfig{Mode: storage.ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 64 << 10}
	writer, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	table := storage.NewTable("chunks", []storage.Column{
		{Name: "id", Type: storage.IntType},
		{Name: "body", Type: storage.TextType},
		{Name: "embedding", Type: storage.VectorType},
		{Name: "payload", Type: storage.BlobType},
	}, false)
	packed := func(x, y float32) []byte {
		buf := binary.LittleEndian.AppendUint32(nil, math.Float32bits(x))
		return binary.LittleEndian.AppendUint32(buf, math.Float32bits(y))
	}
	const id = int64(1<<53 + 1)
	for i, v := range []any{
		nil, []float64{0, 1}, "invalid", []byte{1}, []float64{1}, packed(1, 0),
		[]float64{1, 0}, "[2,0]", packed(0, 0), packed(float32(math.NaN()), 1), packed(-1, 0),
	} {
		table.Rows = append(table.Rows, []any{id + int64(i), "text", v, []byte{byte(i)}})
	}
	table.Rows[5][1] = strings.Repeat("z", 80<<10)
	table.Rows = append(table.Rows, []any{id + 20, "missing"})
	if err := table.CreateSecondaryIndex("by_id", []string{"id"}, true); err != nil {
		t.Fatal(err)
	}
	if err := writer.Backend().SaveTable("default", table); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	// Reference queries run against the same cells in a resident table.
	ref := storage.NewDB()
	defer ref.Close()
	if err := ref.Put("default", table); err != nil {
		t.Fatal(err)
	}
	cfg.ReadOnly = true
	db, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	queries := []string{
		"SELECT _vec_rank, _vec_distance FROM VEC_SEARCH('chunks','embedding','[1,0]',4) ORDER BY _vec_rank DESC",
		"SELECT v.id FROM VEC_SEARCH('chunks','embedding','[1,0]',4) v ORDER BY v.body",
		"SELECT payload, embedding FROM VEC_SEARCH('chunks','embedding','[1,0]',2) ORDER BY _vec_rank",
		"SELECT * FROM VEC_SEARCH('chunks','embedding','[1,0]',2)",
		"SELECT id FROM VEC_TOP_K('chunks','embedding','[1,0]',2) ORDER BY _vec_rank DESC",
		"SELECT id, _vec_distance FROM RAG_SEARCH('chunks','embedding','[1,0]',2)",
		"SELECT id FROM VEC_SEARCH('chunks','embedding','[0,0]',5)",
	}
	for _, metric := range []string{"cosine", "dot", "manhattan", "l2"} {
		queries = append(queries, fmt.Sprintf("SELECT id, _vec_distance, _vec_rank FROM VEC_SEARCH('chunks','embedding','[1,0]',1000000000,'%s') ORDER BY _vec_rank", metric))
	}
	for _, query := range queries {
		want, err := Execute(t.Context(), ref, "default", mustParse(query))
		if err != nil {
			t.Fatal(err)
		}
		got, err := Execute(t.Context(), db, "default", mustParse(query))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: paged rows differ from resident rows, err=%v", query, err)
		}
		cols, err := ExecuteColumnar(t.Context(), db, "default", mustParse(query))
		if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(want)) {
			t.Fatalf("%s: columnar result differs from resident rows, err=%v", query, err)
		}
	}
	if VectorCacheAnalytics().Hits == 0 {
		t.Fatal("expected repeated searches to reuse physical IDs")
	}
	if _, err := Execute(t.Context(), db, "default", mustParse("SELECT * FROM VEC_SEARCH('chunks','missing','[1,0]',1)")); err == nil {
		t.Fatal("missing column accepted")
	}

	backend := db.Backend().(*storage.PagedIndexBackend)
	ctx, cancel := context.WithCancelCause(t.Context())
	stop := errors.New("stop scan")
	defer cancel(nil)
	err = backend.ScanVectorColumn(ctx, "default", "chunks", 2, 2, storage.VectorScanFilter{}, func(int, []float64, []byte, string) { cancel(stop) })
	if !errors.Is(err, stop) {
		t.Fatalf("scan cancellation: %v", err)
	}
	if _, err := backend.ReadTableRows(ctx, "default", "chunks", []int64{1}); !errors.Is(err, stop) {
		t.Fatalf("fetch cancellation: %v", err)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 || stats.TransientFrames != 0 {
		t.Fatalf("unexpected full table load or retained pages: %+v", stats)
	}
}

func TestPagedVectorWinnerColumns(t *testing.T) {
	table := storage.NewTable("docs", []storage.Column{
		{Name: "id", Type: storage.IntType}, {Name: "embedding", Type: storage.VectorType}, {Name: "body", Type: storage.BlobType}, {Name: "label", Type: storage.TextType},
	}, false)
	table.Rows = [][]any{
		{int64(1), []float64{1, 0}, make([]byte, 150<<10), "first"},
		{int64(2), []float64{0, 1}},
	}
	db := openPagedSpatialFixture(t, table)
	b := db.Backend().(*storage.PagedIndexBackend)
	for _, tc := range []struct {
		fields, order string
		width, short  int
	}{
		{"id, _vec_distance", "_vec_rank", 1, 1},
		{"id", "label", 4, 2},
		{"_vec_distance", "_vec_rank", 0, 0},
	} {
		stmt := mustParseSelect(t, "SELECT "+tc.fields+" FROM VEC_SEARCH('docs','embedding','[1,0]',2) ORDER BY "+tc.order)
		hits := []vecScoredRow{{rowIdx: 1}, {rowIdx: 0}}
		got, err := readPagedWinners(t.Context(), b, "default", table, hits, stmt)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Rows[0]) != tc.short || len(got.Rows[1]) != tc.width || hits[0].rowIdx != 0 || hits[1].rowIdx != 1 {
			t.Fatalf("%s: wrong widths or hit order", tc.fields)
		}
		if tc.width == 4 && (got.Rows[1][1] != nil || got.Rows[1][2] != nil || got.Rows[1][3] != "first") {
			t.Fatal("unexpected winner columns")
		}
	}
}
