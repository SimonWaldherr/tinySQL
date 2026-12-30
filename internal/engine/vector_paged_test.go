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
