package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/SimonWaldherr/tinySQL/internal/storage"
)

func TestPagedVectorPreFilter(t *testing.T) {
	enableIsolatedVectorResultCache(t)
	cfg := storage.StorageConfig{Mode: storage.ModePagedIndex, Path: t.TempDir(), MaxMemoryBytes: 64 << 10}
	writer, err := storage.OpenDB(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	table := storage.NewTable("docs", []storage.Column{
		{Name: "id", Type: storage.IntType, Constraint: storage.PrimaryKey},
		{Name: "name", Type: storage.TextType},
		{Name: "embedding", Type: storage.VectorType},
		{Name: "scope", Type: storage.TextType},
		{Name: "page", Type: storage.IntType},
	}, false)
	const big = int64(1 << 53)
	table.Rows = [][]any{
		{big, "denied", []float64{1, 0}, "other", int64(1)},
		{big + 1, "first", []float64{1, 1}, "local", int64(1)},
		{int64(3), "second", "[1,1]", "local", int64(2)},
		{int64(4), "third", []float64{0, 1}, "local", int64(2)},
		{int64(5), "null", []float64{1, 0}, nil, nil},
		{int64(6), "short", []float64{1, 0}},
		{int64(7), "wide", []float64{-1, 0}, strings.Repeat("x", 80<<10), int64(3)},
	}
	for _, col := range []string{"id", "name"} {
		if err := table.CreateSecondaryIndex("by_"+col, []string{col}, true); err != nil {
			t.Fatal(err)
		}
	}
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
	defer db.Close()
	ref := storage.NewDB()
	defer ref.Close()
	if err := ref.Put("default", table); err != nil {
		t.Fatal(err)
	}
	// The unfiltered cache contains a perfect match outside the allowed set.
	unfiltered := "SELECT name FROM VEC_SEARCH('docs','embedding','[1,0]',3) ORDER BY _vec_rank"
	check := func(query string, names ...string) {
		t.Helper()
		got, err := Execute(t.Context(), db, "default", mustParse(query))
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		var actual []string
		for _, row := range got.Rows {
			actual = append(actual, row["name"].(string))
		}
		if !slices.Equal(actual, names) {
			t.Fatalf("%s: got %v, want %v", query, actual, names)
		}
		want, err := Execute(t.Context(), ref, "default", mustParse(query))
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: paged rows %v, resident rows %v (%v)", query, got, want, err)
		}
		cols, err := ExecuteColumnar(t.Context(), db, "default", mustParse(query))
		if err != nil || !reflect.DeepEqual(*cols, columnarFromRows(want)) {
			t.Fatalf("%s: columnar result differs from resident rows (%v)", query, err)
		}
	}
	check(unfiltered, "denied", "null", "short")
	for _, fn := range []string{"VEC_SEARCH_FILTERED", "RAG_SEARCH"} {
		sql := func(options string) string {
			return fmt.Sprintf("SELECT name, _vec_distance, _vec_rank FROM %s('docs','embedding','[1,0]',3,'%s') ORDER BY _vec_rank", fn, options)
		}
		check(sql(`{"pre_filter":{"equals":{"scope":"local"}}}`), "first", "second", "third")
		check(sql(`{"pre_filter":{"allowed_row_ids":[9007199254740993]}}`), "first")
		check(sql(`{"pre_filter":{"id_column":"name","allowed_row_ids":["second","first","first","missing","denied"],"equals":{"scope":"local"}}}`), "first", "second")
		check(sql(`{"pre_filter":{"allowed_row_ids":[3,4],"equals":{"id":4}}}`), "third")
		check(sql(`{"pre_filter":{"id_column":"page","allowed_row_ids":[1,2],"equals":{"scope":"local"}},"max_distance":0.5}`), "first", "second")
		check(sql(`{"pre_filter":{"equals":{"scope":"local","page":2}},"metric":"l2"}`), "second", "third")
		check(sql(`{"pre_filter":{"allowed_row_ids":[7]}}`), "wide")
		check(sql(`{"pre_filter":{"allowed_row_ids":[100]}}`))
		check(sql(`{"pre_filter":{"allowed_row_ids":[]}}`))
		check(sql(`{"pre_filter":{"equals":{"scope":"other"}}}`), "denied")
		for _, invalid := range []string{`{}`, `{"allowed_row_ids":[null]}`, `{"allowed_row_ids":[],"equals":{"missing":42}}`, `{"equals":{"scope":null}}`, `{"id_column":"name","equals":{"page":2}}`} {
			_, err := Execute(t.Context(), db, "default", mustParse(sql(`{"pre_filter":`+invalid+`}`)))
			if err == nil {
				t.Fatalf("%s accepted %s", fn, invalid)
			}
		}
	}
	check(unfiltered, "denied", "null", "short")
	ctx, cancel := context.WithCancelCause(t.Context())
	stop := errors.New("stop probing")
	cancel(stop)
	_, _, err = pagedFilteredVectors(ctx, ExecEnv{db: db}, vecSearchArgs{tableName: "docs", indexMode: vecIndexFlat}, &ragPreFilterOptions{AllowedRowIDs: []any{3}}, nil)
	if !errors.Is(err, stop) {
		t.Fatalf("cancelled ID lookup: %v", err)
	}
	if stats := db.BackendStats(); stats.LoadCount != 0 || stats.PinnedPages != 0 || stats.TransientFrames != 0 {
		t.Fatalf("unexpected table load or pin: %+v", stats)
	}
}
